//
// Copyright 2026 Tabsdata Inc.
//

//! A failed stream restarts with backoff: one minute after its first failure
//! in a row, doubling up to thirty. A run that lasted thirty minutes before
//! failing starts the count over, so a crash right after start never does.

use chrono::{DateTime, Duration, Utc};
use td_common::datetime::Timestamp;
use td_database::access::{Holds, InProject, ProjectLock};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::TdError;
use td_objects::and;
use td_objects::dxo::worker::{WorkerDB, WorkerExecutionUpdate, WorkerRetryUpdateDB};
use td_objects::errors::SqlError;
use td_objects::types::basic::{AtTime, Retry, WorkerFailures};
use td_queries::Queries;

const FIRST_RETRY: Duration = Duration::minutes(1);
const LAST_RETRY: Duration = Duration::minutes(30);
const HEALTHY_RUN: Duration = Duration::minutes(30);

pub(crate) fn after_failure(
    previous: &WorkerFailures,
    update: &WorkerExecutionUpdate,
    now: &AtTime,
) -> WorkerRetryUpdateDB {
    let ended: DateTime<Utc> = **update.ended_on.map(|ended| *ended).unwrap_or(*now);
    let lasted = update
        .started_on
        .map(|started| ended.signed_duration_since(***started));
    let failures = match lasted {
        Some(lasted) if lasted >= HEALTHY_RUN => 1,
        _ => **previous + 1,
    };
    let backoff = FIRST_RETRY
        .checked_mul(1 << (failures - 1).min(16))
        .map_or(LAST_RETRY, |backoff| backoff.min(LAST_RETRY));
    WorkerRetryUpdateDB {
        failures: WorkerFailures::try_from(failures).unwrap_or_default(),
        retry_at: Retry::from(AtTime::from(Timestamp::from(ended + backoff))),
    }
}

/// Records a stage trigger's failure count and next retry time, keyed on the
/// failure count read so two concurrent failures never count once.
pub(crate) async fn record_failure<M: Holds<ProjectLock>>(
    conn: &mut DomainConnection<Apiserver, InProject, M>,
    worker: &WorkerDB,
    update: &WorkerExecutionUpdate,
    now: &AtTime,
) -> Result<(), TdError> {
    let retry = after_failure(&worker.failures, update, now);
    let moved = conn
        .update(&retry, and!(&worker.id, &worker.failures))
        .await?
        .rows_affected();
    SqlError::unless_all_moved::<WorkerDB>(moved, 1)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use td_common::execution_status::WorkerCallbackStatus;
    use td_objects::types::basic::{Ended, Started};

    fn at(minutes: i64) -> AtTime {
        AtTime::from(Timestamp::from(
            DateTime::<Utc>::UNIX_EPOCH + Duration::minutes(minutes),
        ))
    }

    fn failed(started: i64, ended: i64) -> WorkerExecutionUpdate {
        WorkerExecutionUpdate {
            started_on: Some(Started::from(at(started))),
            ended_on: Some(Ended::from(at(ended))),
            status: WorkerCallbackStatus::Failed,
        }
    }

    fn retry(previous: i32, update: &WorkerExecutionUpdate) -> (i32, AtTime) {
        let previous = WorkerFailures::try_from(previous).unwrap();
        let retry = after_failure(&previous, update, &at(0));
        (*retry.failures, *retry.retry_at)
    }

    #[test]
    fn retries_back_off_from_one_minute_doubling_to_thirty() {
        let quick = failed(100, 101);
        assert_eq!(retry(0, &quick), (1, at(102)));
        assert_eq!(retry(1, &quick), (2, at(103)));
        assert_eq!(retry(3, &quick), (4, at(109)));
        assert_eq!(retry(5, &quick), (6, at(131)));
        assert_eq!(retry(40, &quick), (41, at(131)));
    }

    #[test]
    fn a_run_that_lasted_starts_the_count_over() {
        let long = failed(0, 30);
        assert_eq!(retry(7, &long), (1, at(31)));
    }

    #[td_test::test(db)]
    async fn test_record_failure_rejects_stale_failure_count(
        db: td_database::pool::TdPool,
    ) -> Result<(), TdError> {
        use crate::tests::fixtures::project_gate;
        use std::error::Error;
        use td_database::access::Grant;
        use td_objects::dxo::function::FunctionRegister;
        use td_objects::types::basic::{CollectionName, UserId, WorkerStatus, WorkerType};
        use td_queries::test_utils::SeedEntry;

        let p = db.seed().test_project().await?;
        let collection = db
            .scoped(p.project_id)
            .seed()
            .collection(
                &CollectionName::try_from("c_stage_fail_cas")?,
                &UserId::admin(),
            )
            .await?;
        let function = db
            .scoped(p.project_id)
            .seed()
            .function(
                &collection,
                &FunctionRegister::transformer("f_stage_fail_cas", &[]),
            )
            .await?;
        let stale_worker = db
            .scoped(p.project_id)
            .seed()
            .worker(
                &collection,
                &function,
                &WorkerType::StageTrigger,
                &WorkerStatus::Failed,
            )
            .await?;
        assert_eq!(*stale_worker.failures, 0);

        let now = AtTime::now();
        let update = WorkerExecutionUpdate {
            started_on: None,
            ended_on: Some(now.into()),
            status: WorkerCallbackStatus::Failed,
        };

        let (mut unit, _) = project_gate(&db, p.project_id).await?;
        record_failure(
            unit.get(Grant::asserted("first failure")),
            &stale_worker,
            &update,
            &now,
        )
        .await?;
        unit.commit().await?;

        let (mut unit, _) = project_gate(&db, p.project_id).await?;
        let err = record_failure(
            unit.get(Grant::asserted("stale second failure")),
            &stale_worker,
            &update,
            &now,
        )
        .await
        .expect_err("stale failure count must fail with Moved");
        let mut cause: Option<&(dyn Error + 'static)> = Some(&err);
        let mut is_moved = false;
        while let Some(current) = cause {
            if matches!(
                current.downcast_ref::<SqlError>(),
                Some(SqlError::Moved(..))
            ) {
                is_moved = true;
                break;
            }
            cause = current.source();
        }
        assert!(is_moved, "{err}");
        drop(unit);

        let after: WorkerDB = db.fetch_one(&stale_worker.id).await?;
        assert_eq!(*after.failures, 1);
        Ok(())
    }
}
