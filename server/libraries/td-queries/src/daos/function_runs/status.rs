//
// Copyright 2026 Tabsdata Inc.
//

//! The doors through which a logical run's status and a physical run's
//! instants change. Each writes the row, then what follows from it: the
//! parents' status roll-up and the metrics facts, which for a reported
//! attempt [`ended`](PhysicalRuns::ended) writes once its run is written too.
//! A status changes only by an event of its machine
//! ([`td_objects::machine`]) admitting the status the unit read, written as an
//! `ops(transition)` DAO keyed on that status. They need the project's lock,
//! which makes the unit the only writer of the project's runs.

use crate::Queries;
use crate::daos::function_runs::{LogicalRuns, PhysicalRuns};
use crate::daos::metrics::write::{WritesFacts, attempts_ended, runs_status_changed};
use crate::daos::status_rollup::{RollsUp, logical_runs_changed, physical_runs_changed};
use crate::daos::workers::WorkerCommand;
use crate::{Serves, WritesTo};
use ta_objects::errors::SqlError;
use td_database::access::LockInstant;
use td_objects::and;
use td_objects::dxo::logical::{LogicalFunctionRunDB, LogicalFunctionRunStatusUpdateDB};
use td_objects::dxo::physical_function_run::{PhysicalFunctionRunDB, PhysicalFunctionRunUpdateDB};
use td_objects::dxo::worker::{WorkerDBWithNames, WorkerExecutionUpdate, WorkerUpdateDB};
use td_objects::machine::Event;
use td_objects::types::basic::{
    LogicalFunctionRunId, LogicalFunctionRunStatus, PhysicalFunctionRunId,
    PhysicalFunctionRunStatus, WorkerStatus, WorkerType,
};

/// On `&mut E`, not `E`: these call each other's helpers inside spawned
/// tasks, where an executor type carrying a lifetime does not prove `Send`.
impl<E> LogicalRuns<&mut E>
where
    E: WritesTo<LogicalFunctionRunStatusUpdateDB> + WritesFacts + RollsUp,
{
    /// Applies `event` to `runs`, each keyed on the status it was read in.
    /// Every run must be admitted by `event` and must move: an un-admitted
    /// status fails with [`SqlError::InvalidTransition`], and one another unit
    /// moved first fails with [`SqlError::Moved`], so the unit applies nothing.
    pub async fn apply(
        self,
        event: &Event<LogicalFunctionRunStatus>,
        runs: &[(LogicalFunctionRunId, LogicalFunctionRunStatus)],
    ) -> Result<(), SqlError> {
        if runs.is_empty() {
            return Ok(());
        }
        for (_, status) in runs {
            if !event.admits(status) {
                return Err(SqlError::invalid_transition::<LogicalFunctionRunDB>(
                    event.name, status,
                ));
            }
        }
        let conn = self.executor;
        let update = LogicalFunctionRunStatusUpdateDB { status: event.to };
        let keys: Vec<_> = runs
            .iter()
            .map(|(id, status)| and!(id.clone(), *status))
            .collect();
        let moved = conn
            .chunked()
            .transition(&update, &keys)
            .await?
            .rows_affected();
        SqlError::unless_all_moved::<LogicalFunctionRunDB>(moved, runs.len() as u64)?;
        let ids: Vec<LogicalFunctionRunId> = runs.iter().map(|(id, _)| id.clone()).collect();
        runs_status_changed(conn, &ids, &event.to).await?;
        logical_runs_changed(conn, &ids).await?;
        Ok(())
    }
}

impl<E> PhysicalRuns<&mut E>
where
    E: WritesTo<PhysicalFunctionRunUpdateDB>
        + Serves<WorkerDBWithNames>
        + WritesTo<WorkerUpdateDB>
        + WritesFacts
        + RollsUp,
{
    /// Attempts the unit just minted or claimed, still `Requested`.
    pub async fn dispatched(
        self,
        pfr_ids: &[PhysicalFunctionRunId],
        at: LockInstant,
    ) -> Result<(), SqlError> {
        if pfr_ids.is_empty() {
            return Ok(());
        }
        let event = &PhysicalFunctionRunStatus::DISPATCH;
        debug_assert_eq!(event.from.len(), 1);
        let from = event.from[0];
        let update = PhysicalFunctionRunUpdateDB::dispatched(at);
        debug_assert_eq!(event.to, update.status);
        let keys: Vec<_> = pfr_ids.iter().map(|id| and!(id.clone(), from)).collect();
        let moved = self
            .executor
            .scd2()
            .chunked()
            .transition(&update, &keys)
            .await?
            .rows_affected();
        SqlError::unless_all_moved::<PhysicalFunctionRunDB>(moved, pfr_ids.len() as u64)
    }

    /// Applies a worker's report to its attempt, keyed on the status it was
    /// read in; a report of the status it already has is written again. The
    /// attempt is the arbiter of its run's progress: `false` when the report
    /// is late or another unit moved the attempt first, and then nothing
    /// else may move on its account.
    pub async fn reported(
        self,
        physical_run: &PhysicalFunctionRunDB,
        update: &WorkerExecutionUpdate,
    ) -> Result<bool, SqlError> {
        let conn = self.executor;
        let audit =
            PhysicalFunctionRunUpdateDB::try_from(update).map_err(SqlError::DtoConversionError)?;
        let from = physical_run.status;
        let Some(event) = PhysicalFunctionRunStatus::reported(&audit.status) else {
            return Ok(false);
        };
        if !event.accepts(&from) {
            return Ok(false);
        }
        let moved = conn
            .scd2()
            .chunked()
            .transition(&audit, &[and!(&physical_run.id, from)])
            .await?
            .rows_affected()
            > 0;
        if moved {
            physical_runs_changed(conn, std::slice::from_ref(&physical_run.id)).await?;
        }
        Ok(moved)
    }

    pub async fn ended(self, pfr_ids: &[PhysicalFunctionRunId]) -> Result<(), SqlError> {
        attempts_ended(self.executor, pfr_ids).await
    }

    /// Ends `attempts`, each keyed on the status it was read in, then fails
    /// their live workers the same way. Every attempt and live worker must
    /// move. Returns the workers, to stop once the caller commits.
    pub async fn end(
        self,
        attempts: &[(PhysicalFunctionRunId, PhysicalFunctionRunStatus)],
        at: LockInstant,
    ) -> Result<Vec<WorkerDBWithNames>, SqlError> {
        if attempts.is_empty() {
            return Ok(Vec::new());
        }
        let event = &PhysicalFunctionRunStatus::END;
        for (_, status) in attempts {
            if !event.admits(status) {
                return Err(SqlError::invalid_transition::<PhysicalFunctionRunDB>(
                    event.name, status,
                ));
            }
        }
        let conn = self.executor;
        let update = PhysicalFunctionRunUpdateDB::failed_at(at);
        let keys: Vec<_> = attempts
            .iter()
            .map(|(id, status)| and!(id.clone(), *status))
            .collect();
        let moved = conn
            .scd2()
            .chunked()
            .transition(&update, &keys)
            .await?
            .rows_affected();
        SqlError::unless_all_moved::<PhysicalFunctionRunDB>(moved, attempts.len() as u64)?;

        let pfr_ids: Vec<PhysicalFunctionRunId> =
            attempts.iter().map(|(id, _)| id.clone()).collect();
        let keys: Vec<Option<PhysicalFunctionRunId>> = pfr_ids.iter().cloned().map(Some).collect();
        let workers: Vec<WorkerDBWithNames> = conn.chunked().fetch_all(&keys, ()).await?;
        debug_assert!(
            workers
                .iter()
                .all(|worker| worker.worker_type == WorkerType::FunctionRunner),
            "attempt workers must be function runners"
        );
        let live: Vec<_> = workers
            .iter()
            .filter(|worker| WorkerStatus::RUNNER_FAIL.admits(&worker.status))
            .map(|worker| (worker.id.clone(), worker.status))
            .collect();
        conn.workers()
            .apply(WorkerCommand::FailRunner(at), &live)
            .await?;
        physical_runs_finished(conn, &pfr_ids).await?;
        Ok(workers)
    }
}

async fn physical_runs_finished(
    conn: &mut (impl WritesFacts + RollsUp),
    pfr_ids: &[PhysicalFunctionRunId],
) -> Result<(), SqlError> {
    attempts_ended(conn, pfr_ids).await?;
    physical_runs_changed(conn, pfr_ids).await
}

#[cfg(test)]
mod tests {
    use crate::Queries;
    use crate::test_utils::{SeedEntry, begin_locked, derive_status_rollup, seed_run};
    use td_common::execution_status::WorkerCallbackStatus;
    use td_database::access::LockInstant;
    use td_database::access::{Grant, InProject, ProjectLock, RW};
    use td_database::domain::{Apiserver, DomainConnection};
    use td_database::pool::TdPool;
    use td_error::TdError;
    use td_objects::dxo::execution::ExecutionDB;
    use td_objects::dxo::logical::LogicalFunctionRunDB;
    use td_objects::dxo::physical_function_run::PhysicalFunctionRunDB;
    use td_objects::dxo::transaction::TransactionDB;
    use td_objects::dxo::worker::WorkerExecutionUpdate;
    use td_objects::test_utils::transitions::walk;
    use td_objects::types::basic::{
        AtTime, ExecutionId, ExecutionStatus, LogicalFunctionRunStatus, PhysicalFunctionRunStatus,
        ProjectId, ProjectName, TransactionId, TransactionStatus,
    };

    async fn in_project<F>(db: &TdPool, project: ProjectId, body: F) -> Result<(), TdError>
    where
        F: AsyncFnOnce(
            &mut DomainConnection<Apiserver, InProject, RW<ProjectLock>>,
        ) -> Result<(), TdError>,
    {
        let mut trx = begin_locked(db, project).await?;
        body(trx.get(Grant::asserted("status rollup test"))).await?;
        trx.commit().await?;
        Ok(())
    }

    async fn runs_to(
        db: &TdPool,
        project: ProjectId,
        execution: &ExecutionId,
        status: LogicalFunctionRunStatus,
    ) -> Result<(), TdError> {
        let lfrs: Vec<LogicalFunctionRunDB> = db.scoped(project).fetch_all(execution).await?;
        let ids: Vec<_> = lfrs.iter().map(|lfr| lfr.id.clone()).collect();
        in_project(db, project, async |conn| {
            let steps = walk(
                LogicalFunctionRunStatus::EVENTS,
                LogicalFunctionRunStatus::Scheduled,
                status,
            );
            for (event, from) in steps {
                let runs: Vec<_> = ids.iter().map(|id| (id.clone(), from)).collect();
                conn.logical_runs().apply(event, &runs).await?;
            }
            Ok(())
        })
        .await
    }

    async fn reported(
        db: &TdPool,
        project: ProjectId,
        physical_run: &PhysicalFunctionRunDB,
        update: &WorkerExecutionUpdate,
    ) -> Result<(), TdError> {
        in_project(db, project, async |conn| {
            let current: PhysicalFunctionRunDB =
                conn.timeline().fetch_one(&physical_run.id).await?;
            let to = PhysicalFunctionRunStatus::try_from(update.status.clone())?;
            if conn.physical_runs().reported(&current, update).await? && to.is_ended() {
                conn.physical_runs()
                    .ended(std::slice::from_ref(&current.id))
                    .await?;
            }
            Ok(())
        })
        .await
    }

    async fn run_at(
        db: &TdPool,
        project: ProjectId,
        status: LogicalFunctionRunStatus,
    ) -> Result<(ExecutionId, TransactionId), TdError> {
        let run = seed_run(db, project).await?;
        runs_to(db, project, &run.execution, status).await?;
        Ok((run.execution, run.transaction))
    }

    async fn rolled_up_execution(
        db: &TdPool,
        project: ProjectId,
        id: &ExecutionId,
    ) -> Result<ExecutionDB, TdError> {
        Ok(db.scoped(project).fetch_one(id).await?)
    }

    async fn rolled_up_transaction(
        db: &TdPool,
        project: ProjectId,
        id: &TransactionId,
    ) -> Result<TransactionDB, TdError> {
        Ok(db.scoped(project).fetch_one(id).await?)
    }

    #[td_test::test(db)]
    async fn test_a_transaction_canceled_before_any_attempt_ended_has_an_end(
        db: TdPool,
    ) -> Result<(), TdError> {
        let p = db.seed().test_project().await?;
        let (execution, transaction) =
            run_at(&db, p.project_id, LogicalFunctionRunStatus::Canceled).await?;

        let transaction = rolled_up_transaction(&db, p.project_id, &transaction).await?;
        assert_eq!(transaction.status, TransactionStatus::Canceled);
        assert!(transaction.ended_on.is_some());
        let execution = rolled_up_execution(&db, p.project_id, &execution).await?;
        assert_eq!(
            execution.ended_on, transaction.ended_on,
            "an execution ends with its last transaction"
        );
        assert_eq!(execution.started_on, transaction.started_on);
        Ok(())
    }

    #[td_test::test(db)]
    async fn test_a_planned_run_starts_scheduled(db: TdPool) -> Result<(), TdError> {
        let p = db.seed().test_project().await?;
        let run = seed_run(&db, p.project_id).await?;

        let rolled_up = rolled_up_execution(&db, p.project_id, &run.execution).await?;
        assert_eq!(rolled_up.status, ExecutionStatus::Scheduled);
        assert!(rolled_up.started_on.is_none(), "nothing has started yet");
        assert!(rolled_up.ended_on.is_none(), "nothing has ended yet");
        assert_eq!(
            rolled_up_transaction(&db, p.project_id, &run.transaction)
                .await?
                .status,
            TransactionStatus::Scheduled
        );
        Ok(())
    }

    #[td_test::test(db)]
    async fn test_the_ladder_maps_every_run_status(db: TdPool) -> Result<(), TdError> {
        let cases = [
            (
                LogicalFunctionRunStatus::Scheduled,
                ExecutionStatus::Scheduled,
                TransactionStatus::Scheduled,
            ),
            (
                LogicalFunctionRunStatus::Running,
                ExecutionStatus::Running,
                TransactionStatus::Running,
            ),
            (
                LogicalFunctionRunStatus::Committed,
                ExecutionStatus::Finished,
                TransactionStatus::Committed,
            ),
            (
                LogicalFunctionRunStatus::Canceled,
                ExecutionStatus::Finished,
                TransactionStatus::Canceled,
            ),
            (
                LogicalFunctionRunStatus::Yanked,
                ExecutionStatus::Finished,
                TransactionStatus::Yanked,
            ),
            (
                LogicalFunctionRunStatus::Failed,
                ExecutionStatus::Stalled,
                TransactionStatus::Stalled,
            ),
            (
                LogicalFunctionRunStatus::OnHold,
                ExecutionStatus::Stalled,
                TransactionStatus::Stalled,
            ),
        ];
        for (i, (run, expected_execution, expected_transaction)) in cases.into_iter().enumerate() {
            let p = db
                .seed()
                .project(ProjectName::try_from(format!("p{i}").as_str())?)
                .await?;
            let (execution_id, transaction_id) = run_at(&db, p.project_id, run).await?;
            assert_eq!(
                rolled_up_execution(&db, p.project_id, &execution_id)
                    .await?
                    .status,
                expected_execution,
                "execution for {run:?}"
            );
            assert_eq!(
                rolled_up_transaction(&db, p.project_id, &transaction_id)
                    .await?
                    .status,
                expected_transaction,
                "transaction for {run:?}"
            );
        }
        Ok(())
    }

    #[td_test::test(db)]
    async fn test_instants_follow_the_physical_run_and_end_only_once_finished(
        db: TdPool,
    ) -> Result<(), TdError> {
        let p = db.seed().test_project().await?;
        let run = seed_run(&db, p.project_id).await?;
        let lfrs: Vec<LogicalFunctionRunDB> =
            db.scoped(p.project_id).fetch_all(&run.execution).await?;
        let physical_run: PhysicalFunctionRunDB = db
            .scoped(p.project_id)
            .scd2()
            .fetch_one(&lfrs[0].id)
            .await?;
        in_project(&db, p.project_id, async |conn| {
            conn.physical_runs()
                .dispatched(
                    std::slice::from_ref(&physical_run.id),
                    LockInstant::asserted(*AtTime::now()),
                )
                .await?;
            Ok(())
        })
        .await?;

        let started = AtTime::now();
        let running = WorkerExecutionUpdate {
            started_on: Some(started.into()),
            ended_on: None,
            status: WorkerCallbackStatus::Running,
        };
        reported(&db, p.project_id, &physical_run, &running).await?;

        let rolled_up = rolled_up_execution(&db, p.project_id, &run.execution).await?;
        assert_eq!(
            rolled_up.started_on.as_deref(),
            Some(&started),
            "the physical run's start is the execution's"
        );
        assert!(
            rolled_up.ended_on.is_none(),
            "an unfinished execution has no end even with an ended physical run"
        );

        let ended = AtTime::now();
        let done = WorkerExecutionUpdate {
            started_on: Some(started.into()),
            ended_on: Some(ended.into()),
            status: WorkerCallbackStatus::Done,
        };
        reported(&db, p.project_id, &physical_run, &done).await?;
        assert!(
            rolled_up_execution(&db, p.project_id, &run.execution)
                .await?
                .ended_on
                .is_none(),
            "the physical run ended but the logical run has not committed"
        );

        runs_to(
            &db,
            p.project_id,
            &run.execution,
            LogicalFunctionRunStatus::Committed,
        )
        .await?;
        assert_eq!(
            rolled_up_execution(&db, p.project_id, &run.execution)
                .await?
                .ended_on
                .as_deref(),
            Some(&ended),
            "a finished execution ends at its last physical run"
        );
        Ok(())
    }

    #[td_test::test(db)]
    async fn test_the_door_agrees_with_the_rung(db: TdPool) -> Result<(), TdError> {
        let mut projects = Vec::new();
        for (i, status) in [
            LogicalFunctionRunStatus::Scheduled,
            LogicalFunctionRunStatus::Running,
            LogicalFunctionRunStatus::Committed,
            LogicalFunctionRunStatus::Failed,
        ]
        .into_iter()
        .enumerate()
        {
            let project = db
                .seed()
                .project(ProjectName::try_from(format!("p{i}").as_str())?)
                .await?;
            run_at(&db, project.project_id, status).await?;
            projects.push(project.project_id);
        }
        let untouched = db.seed().test_project().await?;
        seed_run(&db, untouched.project_id).await?;
        projects.push(untouched.project_id);

        let door = rollup_rows(&db, &projects).await?;
        derive_status_rollup(&db).await?;
        let rung = rollup_rows(&db, &projects).await?;
        assert_eq!(door.len(), rung.len());
        for (door, rung) in door.iter().zip(&rung) {
            let stamped_by_door =
                rung.3.is_none() && door.0 == rung.0 && door.1 == rung.1 && door.2 == rung.2;
            assert!(
                door == rung || stamped_by_door,
                "the rung's backfill disagrees with the door: {door:?} vs {rung:?}"
            );
        }
        Ok(())
    }

    async fn rollup_rows(
        db: &TdPool,
        projects: &[ProjectId],
    ) -> Result<Vec<(String, String, String, Option<String>)>, TdError> {
        let mut rows = Vec::new();
        for &project in projects {
            let executions: Vec<ExecutionDB> = db.scoped(project).fetch_all(()).await?;
            for execution in executions {
                rows.push((
                    execution.id.to_string(),
                    execution.status.to_string(),
                    format!("{:?}", execution.started_on),
                    execution.ended_on.map(|ended| format!("{ended:?}")),
                ));
            }
            let transactions: Vec<TransactionDB> = db.scoped(project).fetch_all(()).await?;
            for transaction in transactions {
                rows.push((
                    transaction.id.to_string(),
                    transaction.status.to_string(),
                    format!("{:?}", transaction.started_on),
                    transaction.ended_on.map(|ended| format!("{ended:?}")),
                ));
            }
        }
        rows.sort();
        Ok(rows)
    }

    #[td_test::test(db)]
    async fn test_logical_runs_apply_rejects_invalid_transition_and_stale_status(
        db: TdPool,
    ) -> Result<(), TdError> {
        use ta_objects::errors::SqlError;

        let p = db.seed().test_project().await?;
        let run = seed_run(&db, p.project_id).await?;
        let [lfr]: [LogicalFunctionRunDB; 1] =
            <[_; 1]>::try_from(db.scoped(p.project_id).fetch_all(&run.execution).await?)
                .expect("one run");
        assert_eq!(lfr.status, LogicalFunctionRunStatus::Scheduled);

        in_project(&db, p.project_id, async |conn| {
            let err = conn
                .logical_runs()
                .apply(
                    &LogicalFunctionRunStatus::FINISH,
                    &[(lfr.id.clone(), lfr.status)],
                )
                .await
                .expect_err("FINISH is not admitted from Scheduled");
            assert!(matches!(err, SqlError::InvalidTransition(..)), "{err}");

            conn.logical_runs()
                .apply(
                    &LogicalFunctionRunStatus::REQUEST,
                    &[(lfr.id.clone(), LogicalFunctionRunStatus::Scheduled)],
                )
                .await?;
            Ok(())
        })
        .await?;

        in_project(&db, p.project_id, async |conn| {
            let err = conn
                .logical_runs()
                .apply(
                    &LogicalFunctionRunStatus::CANCEL,
                    &[(lfr.id.clone(), LogicalFunctionRunStatus::Scheduled)],
                )
                .await
                .expect_err("stale Scheduled status must fail with Moved");
            assert!(matches!(err, SqlError::Moved(..)), "{err}");
            Ok(())
        })
        .await?;

        let after: LogicalFunctionRunDB = db.scoped(p.project_id).fetch_one(&lfr.id).await?;
        assert_eq!(after.status, LogicalFunctionRunStatus::Requested);
        Ok(())
    }

    #[td_test::test(db)]
    async fn test_physical_runs_end_and_reported_reject_invalid_and_stale_status(
        db: TdPool,
    ) -> Result<(), TdError> {
        use ta_objects::errors::SqlError;

        let p = db.seed().test_project().await?;
        let run = seed_run(&db, p.project_id).await?;
        let [lfr]: [LogicalFunctionRunDB; 1] =
            <[_; 1]>::try_from(db.scoped(p.project_id).fetch_all(&run.execution).await?)
                .expect("one run");
        let attempt: PhysicalFunctionRunDB =
            db.scoped(p.project_id).scd2().fetch_one(&lfr.id).await?;

        let at = LockInstant::asserted(*AtTime::now());
        in_project(&db, p.project_id, async |conn| {
            let err = conn
                .physical_runs()
                .end(&[(attempt.id.clone(), PhysicalFunctionRunStatus::Done)], at)
                .await
                .expect_err("END is not admitted from Done");
            assert!(matches!(err, SqlError::InvalidTransition(..)), "{err}");

            conn.physical_runs()
                .dispatched(std::slice::from_ref(&attempt.id), at)
                .await?;
            Ok(())
        })
        .await?;

        let dispatched: PhysicalFunctionRunDB = db
            .scoped(p.project_id)
            .timeline()
            .fetch_one(&attempt.id)
            .await?;
        let running_update = WorkerExecutionUpdate {
            started_on: Some(AtTime::now().into()),
            ended_on: None,
            status: WorkerCallbackStatus::Running,
        };
        in_project(&db, p.project_id, async |conn| {
            assert!(
                conn.physical_runs()
                    .reported(&dispatched, &running_update)
                    .await?
            );
            Ok(())
        })
        .await?;

        let running_snapshot: PhysicalFunctionRunDB = db
            .scoped(p.project_id)
            .timeline()
            .fetch_one(&attempt.id)
            .await?;
        assert_eq!(running_snapshot.status, PhysicalFunctionRunStatus::Running);

        in_project(&db, p.project_id, async |conn| {
            let err = conn
                .physical_runs()
                .end(
                    &[(attempt.id.clone(), PhysicalFunctionRunStatus::Dispatched)],
                    at,
                )
                .await
                .expect_err("stale Dispatched status must fail with Moved");
            assert!(matches!(err, SqlError::Moved(..)), "{err}");

            conn.physical_runs()
                .end(
                    &[(attempt.id.clone(), PhysicalFunctionRunStatus::Running)],
                    at,
                )
                .await?;
            Ok(())
        })
        .await?;

        let done_update = WorkerExecutionUpdate {
            started_on: running_update.started_on,
            ended_on: Some(AtTime::now().into()),
            status: WorkerCallbackStatus::Done,
        };
        in_project(&db, p.project_id, async |conn| {
            assert!(
                !conn
                    .physical_runs()
                    .reported(&running_snapshot, &done_update)
                    .await?,
                "Done report using a stale Running snapshot must drop once attempt Failed"
            );
            Ok(())
        })
        .await?;

        let after: PhysicalFunctionRunDB = db
            .scoped(p.project_id)
            .timeline()
            .fetch_one(&attempt.id)
            .await?;
        assert_eq!(after.status, PhysicalFunctionRunStatus::Failed);
        Ok(())
    }
}
