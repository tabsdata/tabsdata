//
// Copyright 2026 Tabsdata Inc.
//

//! The door through which a worker's status changes: either an internal
//! [`WorkerCommand`] (every worker given must move) or a worker callback
//! report (late reports drop cleanly; same-status reports are written again).
//! Every write is keyed on the status the unit read.

use crate::{Queries, WritesTo};
use ta_objects::errors::SqlError;
use td_database::access::LockInstant;
use td_objects::and;
use td_objects::dxo::worker::{WorkerDB, WorkerExecutionUpdate, WorkerUpdateDB};
use td_objects::machine::Event;
use td_objects::types::basic::{WorkerId, WorkerStatus};
use tracing::debug;

/// Worker status door, opened through [`Queries::workers`].
pub struct Workers<E> {
    pub(crate) executor: E,
}

/// One internal command moving workers through [`WorkerStatus`]'s machine,
/// carrying any instant its database write needs so event and payload cannot
/// drift apart.
#[derive(Debug, Clone, Copy)]
pub enum WorkerCommand {
    /// Dispatcher sent a trigger's workload (`Scheduled -> Requested`).
    Request,
    /// Stop an unstarted trigger (`Scheduled -> Stopped`).
    Halt(LockInstant),
    /// Schedule a stop for a trigger whose workload may exist.
    Stop,
    /// Supervisor stop queued (`StopScheduled -> StopRequested`).
    StopSent,
    /// Kubernetes stop sent (`StopScheduled | StopRequested -> Stopped`).
    Stopped(LockInstant),
    /// Fail a function runner whose attempt ended (`Requested | Running -> Failed`).
    FailRunner(LockInstant),
}

impl WorkerCommand {
    /// The machine event this command applies.
    pub fn event(&self) -> &'static Event<WorkerStatus> {
        match self {
            Self::Request => &WorkerStatus::REQUEST,
            Self::Halt(_) => &WorkerStatus::HALT,
            Self::Stop => &WorkerStatus::STOP,
            Self::StopSent => &WorkerStatus::STOP_SENT,
            Self::Stopped(_) => &WorkerStatus::STOPPED,
            Self::FailRunner(_) => &WorkerStatus::RUNNER_FAIL,
        }
    }

    fn update(&self) -> WorkerUpdateDB {
        match *self {
            Self::Request => WorkerUpdateDB::requested(),
            Self::Halt(at) | Self::Stopped(at) => WorkerUpdateDB::stopped(at),
            Self::Stop => WorkerUpdateDB::stop_scheduled(),
            Self::StopSent => WorkerUpdateDB::stop_requested(),
            Self::FailRunner(at) => WorkerUpdateDB::failed_at(at),
        }
    }
}

/// On `&mut E`, not `E`: callers pass `&mut DomainConnection` inside spawned
/// tasks where a lifetime-carrying executor type does not prove `Send`.
impl<E> Workers<&mut E>
where
    E: WritesTo<WorkerUpdateDB>,
{
    /// Applies `command` to `workers`, each keyed on the status it was read in.
    /// Every worker must be admitted by `command`'s event and must move: an
    /// un-admitted status fails with [`SqlError::InvalidTransition`], and one
    /// another unit moved first fails with [`SqlError::Moved`], so the unit
    /// applies nothing. Returns how many moved.
    pub async fn apply(
        self,
        command: WorkerCommand,
        workers: &[(WorkerId, WorkerStatus)],
    ) -> Result<u64, SqlError> {
        if workers.is_empty() {
            return Ok(0);
        }
        let event = command.event();
        for (_, status) in workers {
            if !event.admits(status) {
                return Err(SqlError::invalid_transition::<WorkerDB>(event.name, status));
            }
        }
        let update = command.update();
        let keys: Vec<_> = workers
            .iter()
            .map(|(id, status)| and!(id.clone(), *status))
            .collect();
        let moved = self
            .executor
            .chunked()
            .transition(&update, &keys)
            .await?
            .rows_affected();
        SqlError::unless_all_moved::<WorkerDB>(moved, keys.len() as u64)?;
        Ok(moved)
    }

    /// Applies a worker's report to `worker`, keyed on the status it was read
    /// in; a report of the status it already has is written again. Returns
    /// `false` when the report is late or another unit moved the worker first.
    pub async fn reported(
        self,
        worker: &WorkerDB,
        update: &WorkerExecutionUpdate,
    ) -> Result<bool, SqlError> {
        let audit = WorkerUpdateDB::try_from(update).map_err(SqlError::DtoConversionError)?;
        let from = worker.status;
        let Some(event) = WorkerStatus::reported(&worker.worker_type, &audit.status)
            .filter(|event| event.accepts(&from))
        else {
            debug!(
                worker_id = %worker.id,
                %from,
                to = %audit.status,
                "worker.callback: dropped a late report"
            );
            return Ok(false);
        };
        let moved = self
            .executor
            .chunked()
            .transition(&audit, &[and!(&worker.id, from)])
            .await?
            .rows_affected()
            > 0;
        debug!(
            worker_id = %worker.id,
            event = event.name,
            moved,
            "worker.callback: applied"
        );
        Ok(moved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{SeedEntry, begin_locked};
    use td_common::execution_status::WorkerCallbackStatus;
    use td_database::access::Grant;
    use td_database::pool::TdPool;
    use td_error::TdError;
    use td_objects::dxo::function::FunctionRegister;
    use td_objects::types::basic::{AtTime, CollectionName, UserId, WorkerType};

    #[test]
    fn every_worker_command_matches_its_event_target() {
        let at = LockInstant::asserted(*AtTime::now());
        for command in [
            WorkerCommand::Request,
            WorkerCommand::Halt(at),
            WorkerCommand::Stop,
            WorkerCommand::StopSent,
            WorkerCommand::Stopped(at),
            WorkerCommand::FailRunner(at),
        ] {
            assert_eq!(command.event().to, command.update().status, "{command:?}");
        }
    }

    #[td_test::test(db)]
    async fn test_workers_apply_and_reported_reject_invalid_and_stale_status(
        db: TdPool,
    ) -> Result<(), TdError> {
        let p = db.seed().test_project().await?;
        let collection = db
            .scoped(p.project_id)
            .seed()
            .collection(
                &CollectionName::try_from("c_worker_door")?,
                &UserId::admin(),
            )
            .await?;
        let function = db
            .scoped(p.project_id)
            .seed()
            .function(
                &collection,
                &FunctionRegister::transformer("f_worker_door", &[]),
            )
            .await?;
        let worker = db
            .scoped(p.project_id)
            .seed()
            .worker(
                &collection,
                &function,
                &WorkerType::CronTrigger,
                &WorkerStatus::Scheduled,
            )
            .await?;

        let mut trx = begin_locked(&db, p.project_id).await?;
        let conn = trx.get(Grant::asserted("worker door invalid + request"));
        let err = conn
            .workers()
            .apply(
                WorkerCommand::Request,
                &[(worker.id.clone(), WorkerStatus::Running)],
            )
            .await
            .expect_err("Request is not admitted from Running");
        assert!(matches!(err, SqlError::InvalidTransition(..)), "{err}");

        conn.workers()
            .apply(
                WorkerCommand::Request,
                &[(worker.id.clone(), WorkerStatus::Scheduled)],
            )
            .await?;
        trx.commit().await?;

        let requested_snapshot: WorkerDB = db.scoped(p.project_id).fetch_one(&worker.id).await?;
        assert_eq!(requested_snapshot.status, WorkerStatus::Requested);

        let mut trx = begin_locked(&db, p.project_id).await?;
        let at = trx.locked_at();
        let conn = trx.get(Grant::asserted("worker door stale + stop"));
        let err = conn
            .workers()
            .apply(
                WorkerCommand::Request,
                &[(worker.id.clone(), WorkerStatus::Scheduled)],
            )
            .await
            .expect_err("stale Scheduled status must fail with Moved");
        assert!(matches!(err, SqlError::Moved(..)), "{err}");

        conn.workers()
            .apply(
                WorkerCommand::Stop,
                &[(worker.id.clone(), WorkerStatus::Requested)],
            )
            .await?;
        conn.workers()
            .apply(
                WorkerCommand::Stopped(at),
                &[(worker.id.clone(), WorkerStatus::StopScheduled)],
            )
            .await?;
        trx.commit().await?;

        let running_update = WorkerExecutionUpdate {
            started_on: Some(AtTime::now().into()),
            ended_on: None,
            status: WorkerCallbackStatus::Running,
        };
        let mut trx = begin_locked(&db, p.project_id).await?;
        let conn = trx.get(Grant::asserted("worker door stale report"));
        assert!(
            !conn
                .workers()
                .reported(&requested_snapshot, &running_update)
                .await?,
            "Running report using a stale Requested snapshot must drop once worker Stopped"
        );
        trx.commit().await?;

        let after: WorkerDB = db.scoped(p.project_id).fetch_one(&worker.id).await?;
        assert_eq!(after.status, WorkerStatus::Stopped);
        Ok(())
    }
}
