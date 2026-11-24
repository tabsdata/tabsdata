//
// Copyright 2026 Tabsdata Inc.
//

//! Settling transactions: a transaction publishes all its tables or none.
//! One whose runs are all Done commits; Done runs beside a Canceled one are
//! discarded. The Done callback settles its own executions at once, and the
//! dispatcher tick settles whatever any other path left behind.

use crate::execution::cancellation::cancel_runs;
use td_bridge::messaging::FunctionStopRequest;
use td_database::access::{Holds, InProject, LockInstant, ProjectLock};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::TdError;
use td_objects::types::basic::{ExecutionId, LogicalFunctionRunStatus};
use td_queries::Queries;
use tracing::debug;

/// Commits the transactions of `execution_ids` whose runs are all Done and
/// whose inputs come from Committed runs or their own. Committing one can make
/// another eligible, so it repeats until nothing more commits.
pub async fn commit_done_transactions(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    execution_ids: &[ExecutionId],
) -> Result<(), TdError> {
    loop {
        let to_commit = conn.logical_runs().to_commit(execution_ids).await?;
        if to_commit.is_empty() {
            return Ok(());
        }
        let done: Vec<_> = to_commit
            .iter()
            .map(|id| (id.clone(), LogicalFunctionRunStatus::Done))
            .collect();
        conn.logical_runs()
            .apply(&LogicalFunctionRunStatus::COMMIT, &done)
            .await?;
        debug!(
            committed_count = to_commit.len(),
            "execution.commit: committed LFR(s)"
        );
    }
}

/// Discards the Done runs of transactions holding a Canceled run, then
/// commits what is left to commit. Returns the stops of the runs the discard
/// reached, to send once the unit of work commits.
pub async fn settle_transactions(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    at: LockInstant,
) -> Result<Vec<FunctionStopRequest>, TdError> {
    let discarded = conn.logical_runs().done_beside_canceled().await?;
    let stops = cancel_runs(conn, at, &discarded).await?.stops;
    let awaiting = conn.logical_runs().awaiting_commit().await?;
    if !awaiting.is_empty() {
        commit_done_transactions(conn, &awaiting).await?;
    }
    Ok(stops)
}
