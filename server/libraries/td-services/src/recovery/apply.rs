//
// Copyright 2026 Tabsdata Inc.
//

use crate::execution::cancellation::function_stops;
use crate::execution::update_status::{RunReport, apply_run_report, auto_recover_runs};
use crate::recovery::attempt_cap::count_recoveries;
use crate::recovery::{
    RecoveryActions, fail_lfrs_from_actions, fail_recovered_attempts, finalize_recovery_actions,
    recover_lfrs_from_actions,
};
use crate::worker::retry::record_failure;
use itertools::Itertools;
use ta_services::ctx_service::ReqCtx;
use td_common::execution_status::WorkerCallbackStatus;
use td_database::access::{Holds, InProject, LockInstant, ProjectLock};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::TdError;
use td_objects::dxo::worker::{WorkerDB, WorkerDBWithNames, WorkerExecutionUpdate};
use td_objects::types::basic::{AtTime, WorkerId};
use td_queries::Queries;
use tracing::instrument;

/// One short write transaction for the surviving function actions: finalize
/// re-reads run state (a concurrently-terminalized attempt drops out — the
/// callback wins), then attempts → Failed with their workers, and the LFRs
/// recover or fail. Returns the actions that survived, whose workloads the
/// caller stops once it commits.
#[instrument(
    name = "recovery.apply",
    skip_all,
    level = "debug",
    err(Debug, level = "debug")
)]
pub async fn apply_recovery_actions(
    msgs: &mut ReqCtx,
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    at: LockInstant,
    actions: &RecoveryActions,
) -> Result<RecoveryActions, TdError> {
    let actions = finalize_recovery_actions(conn, actions).await?;

    let unobserved: Vec<WorkerId> = actions
        .fn_actions
        .iter()
        .filter(|action| action.unobserved)
        .filter_map(|action| action.worker_id.clone())
        .unique()
        .collect();
    let unobserved: Vec<WorkerDBWithNames> = conn.chunked().fetch_all(&unobserved, ()).await?;
    let worker_stops = function_stops(conn, unobserved).await?;

    // Attempts → Failed, then their workers; late callbacks find the attempt
    // ended and drop.
    fail_recovered_attempts(conn, at, &actions).await?;

    // Requested and Running LFRs with a recover verdict → ReScheduled.
    let to_recover = recover_lfrs_from_actions(&actions)?;
    count_recoveries(conn, &to_recover).await?;
    auto_recover_runs(msgs, conn, &to_recover).await?;

    // The rest → Failed, with the downstream on-hold cascade.
    let to_fail = fail_lfrs_from_actions(&actions)?;
    apply_run_report(msgs, conn, &to_fail, RunReport::Fail).await?;

    fail_exited_streams(conn, at, &actions.stage_exits).await?;
    let cron_recreates = still_as_read(conn, &actions.cron_recreates).await?;
    let stage_recreates = still_as_read(conn, &actions.stage_recreates).await?;
    Ok(RecoveryActions {
        cron_recreates,
        stage_recreates,
        worker_stops,
        ..actions
    })
}

/// The trigger workers to recreate that nothing moved since recovery read
/// them, locked until the commit, since recovery recreates them after it: a
/// rotation that stopped one since is seen and the worker left out, one that
/// comes later waits for it, and recovery never starts a worker a newer one
/// displaced.
async fn still_as_read(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    read: &[WorkerDBWithNames],
) -> Result<Vec<WorkerDBWithNames>, TdError> {
    let mut kept = Vec::with_capacity(read.len());
    for worker in read {
        let current: Option<WorkerDB> = conn.for_update().fetch_optional(&worker.id).await?;
        if current.is_some_and(|current| current.status == worker.status && *current.worker_enabled)
        {
            kept.push(worker.clone());
        }
    }
    Ok(kept)
}

/// A streamer whose workload ended without reporting failed: it is marked so,
/// with its next restart due by the same backoff as a reported failure. A
/// worker a callback or a stop moved meanwhile is left as it is.
async fn fail_exited_streams(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    at: LockInstant,
    exited: &[WorkerDBWithNames],
) -> Result<(), TdError> {
    let now = AtTime::from(at);
    let exit = WorkerExecutionUpdate {
        started_on: None,
        ended_on: Some(now.into()),
        status: WorkerCallbackStatus::Failed,
    };
    for worker in exited {
        let current: WorkerDB = conn.fetch_one(&worker.id).await?;
        if current.status != worker.status || !conn.workers().reported(&current, &exit).await? {
            continue;
        }
        record_failure(conn, &current, &exit, &now).await?;
    }
    Ok(())
}
