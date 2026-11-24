//
// Copyright 2025 Tabsdata Inc.
//

use crate::execution::cancellation::function_stops;
use crate::execution::holds::HoldEvaluator;
use itertools::Itertools;
use std::collections::HashSet;
use ta_services::ctx_service::{Message, ReqCtx};
use td_bridge::messaging::FunctionStopRequest;
use td_common::execution_status::WorkerCallbackStatus;
use td_database::access::{
    AccessMode, Holds, InProject, LockInstant, ProjectLock, SeesProjectRows,
};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::{TdError, td_error};
use td_objects::and;
use td_objects::dxo::callback::CallbackRequest;
use td_objects::dxo::logical::LogicalFunctionRunDB;
use td_objects::dxo::physical_function_run::PhysicalFunctionRunDB;
use td_objects::dxo::physical_table_data_version::{
    PhysicalTableDataVersionDBWithNames, PhysicalTableDataVersionUpdateDB,
};
use td_objects::dxo::worker_input::function::WrittenTable;
use td_objects::machine::Event;
use td_objects::types::basic::{
    ExecutionId, FunctionId, HasData, LogicalFunctionRunId, LogicalFunctionRunStatus,
    PhysicalFunctionRunId, PhysicalFunctionRunStatus, SchemaChanged,
};
use td_queries::Queries;

use crate::execution::release::release_unblocked;
use crate::execution::settlement::commit_done_transactions;

use tracing::{debug, instrument};

#[td_error]
pub(crate) enum UpdateStatusRunError {
    #[error("Cannot change final '{1:?}' status for LFR [{0}]")]
    StickyFinalStatus(LogicalFunctionRunId, LogicalFunctionRunStatus) = 0,
    #[error("Unexpected LFR status transition for LFR [{0}]: {1:?} -> {2:?}")]
    UnexpectedFunctionRunStatusTransition(
        LogicalFunctionRunId,
        LogicalFunctionRunStatus,
        LogicalFunctionRunStatus,
    ) = 3,
    #[error("No LFR status update was performed")]
    NoOpStatusUpdate = 4,
    #[error("Absorbed replay-attempt callback for terminal LFR [{0}] (status {1:?})")]
    ReplayCallbackAbsorbed(LogicalFunctionRunId, LogicalFunctionRunStatus) = 5,
}

/// The three attempt-driven outcomes that advance a logical run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunReport {
    Start,
    Finish,
    Fail,
}

impl RunReport {
    fn event(self) -> &'static Event<LogicalFunctionRunStatus> {
        match self {
            Self::Start => &LogicalFunctionRunStatus::START,
            Self::Finish => &LogicalFunctionRunStatus::FINISH,
            Self::Fail => &LogicalFunctionRunStatus::FAIL,
        }
    }
}

/// Recover of an LFR stuck in `Requested` re-dispatches it, but its
/// original attempt may still materialize later (a parked queue message
/// finally spawning a pod). Ending it here makes its late callbacks drop
/// instead of racing the new attempt. Returns its workers' stops.
#[instrument(
    name = "execution.recover_abandon",
    skip_all,
    level = "debug",
    err(Debug, level = "debug")
)]
pub async fn abandon_requested_physical_runs(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    at: LockInstant,
    logical_function_runs: &[LogicalFunctionRunDB],
) -> Result<Vec<FunctionStopRequest>, TdError> {
    let requested: HashSet<(&ExecutionId, &FunctionId)> = logical_function_runs
        .iter()
        .filter(|lfr| lfr.status == LogicalFunctionRunStatus::Requested)
        .map(|lfr| (&lfr.execution_id, &lfr.function_id))
        .collect();
    if requested.is_empty() {
        return Ok(Vec::new());
    }

    let execution_ids: Vec<ExecutionId> = requested
        .iter()
        .map(|(execution_id, _)| (*execution_id).clone())
        .unique()
        .collect();
    let physical_function_runs: Vec<PhysicalFunctionRunDB> = conn
        .timeline()
        .chunked()
        .fetch_all::<PhysicalFunctionRunDB>(&execution_ids, ())
        .await?;
    let abandoned: Vec<(PhysicalFunctionRunId, PhysicalFunctionRunStatus)> = physical_function_runs
        .iter()
        .filter(|pfr| {
            PhysicalFunctionRunStatus::END.admits(&pfr.status)
                && requested.contains(&(&pfr.execution_id, &pfr.function_id))
        })
        .map(|pfr| (pfr.id.clone(), pfr.status))
        .collect();
    if abandoned.is_empty() {
        return Ok(Vec::new());
    }

    let workers = conn.physical_runs().end(&abandoned, at).await?;
    debug!(
        abandoned_count = abandoned.len(),
        "execution.recover_abandon: terminalized in-flight PFR(s) of Requested LFR(s)"
    );
    function_stops(conn, workers).await
}

/// The runs a report moves: those in a status `event` admits. Of the rest, a
/// finished run absorbs with a warning (its replay attempt produced the
/// report), a run already there is a no-op, and any other status is refused.
fn moved_by_report(
    msgs: &mut ReqCtx,
    runs: &[LogicalFunctionRunDB],
    event: &Event<LogicalFunctionRunStatus>,
) -> Result<Vec<(LogicalFunctionRunId, LogicalFunctionRunStatus)>, TdError> {
    let mut moved = Vec::new();
    for run in runs {
        let status = run.status;
        if event.admits(&status) {
            moved.push((run.id.clone(), status));
        } else if status.is_terminal() {
            msgs.warning(Message::of(UpdateStatusRunError::StickyFinalStatus(
                run.id.clone(),
                status,
            )));
        } else if matches!(
            status,
            LogicalFunctionRunStatus::Failed | LogicalFunctionRunStatus::Done
        ) {
            msgs.warning(Message::of(UpdateStatusRunError::ReplayCallbackAbsorbed(
                run.id.clone(),
                status,
            )));
        } else if status != event.to {
            return Err(UpdateStatusRunError::UnexpectedFunctionRunStatusTransition(
                run.id.clone(),
                status,
                event.to,
            )
            .into());
        }
    }
    Ok(moved)
}

/// Rescheduling a run opens a new attempt, which the database refuses while
/// the run's current one is in flight (a replay still running, say); those
/// runs keep their status.
pub(crate) async fn without_attempt_in_flight(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    runs: Vec<(LogicalFunctionRunId, LogicalFunctionRunStatus)>,
) -> Result<Vec<(LogicalFunctionRunId, LogicalFunctionRunStatus)>, TdError> {
    let lfr_ids: Vec<LogicalFunctionRunId> = runs.iter().map(|(id, _)| id.clone()).collect();
    let current: Vec<PhysicalFunctionRunDB> = conn
        .scd2()
        .chunked()
        .fetch_all::<PhysicalFunctionRunDB>(&lfr_ids, ())
        .await?;
    let busy: HashSet<&LogicalFunctionRunId> = current
        .iter()
        .filter(|pfr| PhysicalFunctionRunStatus::IN_FLIGHT.contains(&pfr.status))
        .map(|pfr| &pfr.logical_function_run_id)
        .collect();
    if !busy.is_empty() {
        debug!(
            busy = busy.len(),
            "execution.update_status: runs with an attempt in flight are not rescheduled"
        );
    }
    Ok(runs
        .into_iter()
        .filter(|(id, _)| !busy.contains(id))
        .collect())
}

/// The `runs` a recover may reschedule. An OnHold run stays on hold while
/// something holds it other than those runs or the `recovered` ones:
/// rescheduling it would only wait on that failure. A run left on hold keeps
/// holding what it holds, to a fixpoint.
async fn recoverable(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    all: &[LogicalFunctionRunDB],
    runs: Vec<(LogicalFunctionRunId, LogicalFunctionRunStatus)>,
    recovered: &HashSet<LogicalFunctionRunId>,
) -> Result<Vec<(LogicalFunctionRunId, LogicalFunctionRunStatus)>, TdError> {
    let mut kept: HashSet<LogicalFunctionRunId> = runs.iter().map(|(id, _)| id.clone()).collect();
    let on_hold: Vec<LogicalFunctionRunId> = all
        .iter()
        .filter(|lfr| lfr.status == LogicalFunctionRunStatus::OnHold && kept.contains(&lfr.id))
        .map(|lfr| lfr.id.clone())
        .collect();
    if on_hold.is_empty() {
        return Ok(runs);
    }
    let mut evaluator = HoldEvaluator::default();
    loop {
        let candidates: Vec<LogicalFunctionRunId> = on_hold
            .iter()
            .filter(|run| kept.contains(*run))
            .cloned()
            .collect();
        let not_blocking: HashSet<LogicalFunctionRunId> = kept.union(recovered).cloned().collect();
        let held = evaluator.held(conn, &candidates, &not_blocking).await?;
        if held.is_empty() {
            break;
        }
        for run in held.keys() {
            kept.remove(run);
        }
    }
    if kept.len() < runs.len() {
        debug!(
            held = runs.len() - kept.len(),
            "execution.update_status: runs blocked by a failure outside the recover stay on hold"
        );
    }
    Ok(runs
        .into_iter()
        .filter(|(id, _)| kept.contains(id))
        .collect())
}

/// Applies an attempt's report (or recovery's failure verdict) to `runs`,
/// settling transactions and releasing readers on `Finish`, and holding
/// downstream runs on `Fail`.
#[instrument(
    name = "execution.update_status",
    skip_all,
    fields(event = report.event().name, input_count = logical_function_runs.len()),
    level = "debug",
    err(Debug, level = "debug")
)]
pub async fn apply_run_report(
    msgs: &mut ReqCtx,
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    logical_function_runs: &[LogicalFunctionRunDB],
    report: RunReport,
) -> Result<(), TdError> {
    let event = report.event();
    let moved = moved_by_report(msgs, logical_function_runs, event)?;
    debug!(
        input_count = logical_function_runs.len(),
        actionable_count = moved.len(),
        "execution.update_status: runs the report moves"
    );
    if moved.is_empty() {
        debug!("execution.update_status: no-op (all filtered)");
        msgs.warning(Message::of(UpdateStatusRunError::NoOpStatusUpdate));
        return Ok(());
    }

    conn.logical_runs().apply(event, &moved).await?;
    debug!(
        updated_count = moved.len(),
        "execution.update_status: updated LFR(s)"
    );
    let lfr_ids: Vec<LogicalFunctionRunId> = moved.iter().map(|(id, _)| id.clone()).collect();

    match report {
        RunReport::Start => {}
        RunReport::Finish => {
            let updated_set: HashSet<&LogicalFunctionRunId> = lfr_ids.iter().collect();
            let execution_ids: Vec<ExecutionId> = logical_function_runs
                .iter()
                .filter(|f| updated_set.contains(&f.id))
                .map(|f| f.execution_id.clone())
                .unique()
                .collect();
            commit_done_transactions(conn, &execution_ids).await?;

            let healed = moved
                .iter()
                .any(|(_, from)| *from == LogicalFunctionRunStatus::Failed);
            if healed {
                release_unblocked(conn).await?;
            }
        }
        RunReport::Fail => {
            cascade_downstream(msgs, conn, &lfr_ids, &LogicalFunctionRunStatus::HOLD).await?;
        }
    }
    Ok(())
}

/// Operator recover: reschedules failed, held, or stuck-requested runs and
/// cascades `RESCHEDULE` downstream.
pub async fn recover_runs(
    msgs: &mut ReqCtx,
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    logical_function_runs: &[LogicalFunctionRunDB],
) -> Result<(), TdError> {
    reschedule_runs(
        msgs,
        conn,
        logical_function_runs,
        &LogicalFunctionRunStatus::RECOVER,
    )
    .await
}

/// Automatic recovery: reschedules in-flight runs (`Requested` or `Running`)
/// whose workload was lost and cascades `RESCHEDULE` downstream.
pub async fn auto_recover_runs(
    msgs: &mut ReqCtx,
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    logical_function_runs: &[LogicalFunctionRunDB],
) -> Result<(), TdError> {
    reschedule_runs(
        msgs,
        conn,
        logical_function_runs,
        &LogicalFunctionRunStatus::AUTO_RECOVER,
    )
    .await
}

#[instrument(
    name = "execution.recover_runs",
    skip_all,
    fields(event = event.name, input_count = logical_function_runs.len()),
    level = "debug",
    err(Debug, level = "debug")
)]
async fn reschedule_runs(
    msgs: &mut ReqCtx,
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    logical_function_runs: &[LogicalFunctionRunDB],
    event: &'static Event<LogicalFunctionRunStatus>,
) -> Result<(), TdError> {
    let mut moved: Vec<_> = logical_function_runs
        .iter()
        .filter(|run| event.admits(&run.status))
        .map(|run| (run.id.clone(), run.status))
        .collect();
    moved = without_attempt_in_flight(conn, moved).await?;
    moved = recoverable(conn, logical_function_runs, moved, &HashSet::new()).await?;
    debug!(
        input_count = logical_function_runs.len(),
        actionable_count = moved.len(),
        "execution.recover_runs: runs to reschedule"
    );
    if moved.is_empty() {
        debug!("execution.recover_runs: no-op (all filtered)");
        msgs.warning(Message::of(UpdateStatusRunError::NoOpStatusUpdate));
        return Ok(());
    }
    conn.logical_runs().apply(event, &moved).await?;
    debug!(
        updated_count = moved.len(),
        "execution.recover_runs: rescheduled LFR(s)"
    );
    let lfr_ids: Vec<LogicalFunctionRunId> = moved.iter().map(|(id, _)| id.clone()).collect();
    cascade_downstream(msgs, conn, &lfr_ids, &LogicalFunctionRunStatus::RESCHEDULE).await?;
    release_unblocked(conn).await
}

/// The cone crosses executions (`downstream_one_hop` has no `execution_id`
/// bound), so it reaches rows the caller never named. A run the event does
/// not admit is left as it is, a finished one with a warning: the operator
/// named the ancestor.
#[instrument(
    name = "execution.cascade_status",
    skip_all,
    fields(event = event.name, from_count = starting.len()),
    level = "debug",
    err(Debug, level = "debug")
)]
async fn cascade_downstream(
    msgs: &mut ReqCtx,
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    starting: &[LogicalFunctionRunId],
    event: &'static Event<LogicalFunctionRunStatus>,
) -> Result<(), TdError> {
    cascade_over_data(msgs, conn, starting, event).await?;
    if event.to == LogicalFunctionRunStatus::OnHold {
        hold_commit_waiters(msgs, conn).await?;
    }
    Ok(())
}

/// Applies `event` to the runs reading what `starting` wrote, transitively.
async fn cascade_over_data(
    msgs: &mut ReqCtx,
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    starting: &[LogicalFunctionRunId],
    event: &'static Event<LogicalFunctionRunStatus>,
) -> Result<(), TdError> {
    let downstream_ids = bfs_downstream_lfrs(&mut *conn, starting).await?;
    if downstream_ids.is_empty() {
        return Ok(());
    }
    let downstream: Vec<LogicalFunctionRunDB> = conn
        .chunked()
        .fetch_all::<LogicalFunctionRunDB>(&downstream_ids, ())
        .await?;

    let mut to_update = Vec::new();
    for current in &downstream {
        if event.admits(&current.status) {
            to_update.push((current.id.clone(), current.status));
        } else if current.status.is_terminal() {
            msgs.warning(Message::of(UpdateStatusRunError::StickyFinalStatus(
                current.id.clone(),
                current.status,
            )));
        }
    }
    if event.to == LogicalFunctionRunStatus::ReScheduled {
        to_update = without_attempt_in_flight(conn, to_update).await?;
        let recovered: HashSet<LogicalFunctionRunId> = starting.iter().cloned().collect();
        to_update = recoverable(conn, &downstream, to_update, &recovered).await?;
    }
    if to_update.is_empty() {
        return Ok(());
    }
    conn.logical_runs().apply(event, &to_update).await?;
    debug!(
        event = event.name,
        cascade_count = to_update.len(),
        skipped_count = downstream.len() - to_update.len(),
        "execution.cascade_status: propagated to downstream LFR(s)"
    );
    Ok(())
}

/// Puts on hold the runs that have not started and wait, through a
/// `FunctionCommitted` input, for a transaction that cannot commit, with their
/// readers. One pass finds them all: a run behind one put on hold here is
/// behind the same stuck transaction.
async fn hold_commit_waiters(
    msgs: &mut ReqCtx,
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
) -> Result<(), TdError> {
    let waiting = conn.logical_runs().commit_waiters().await?;
    let held = HoldEvaluator::default()
        .held(conn, &waiting, &HashSet::new())
        .await?;
    let held: Vec<LogicalFunctionRunId> = waiting
        .into_iter()
        .filter(|run| held.contains_key(run))
        .collect();
    if held.is_empty() {
        return Ok(());
    }
    let runs: Vec<_> = conn
        .chunked()
        .fetch_all::<LogicalFunctionRunDB>(&held, ())
        .await?
        .into_iter()
        .map(|run| (run.id.clone(), run.status))
        .collect();
    conn.logical_runs()
        .apply(&LogicalFunctionRunStatus::HOLD, &runs)
        .await?;
    debug!(
        held_count = held.len(),
        "execution.cascade_status: held run(s) waiting for a stuck transaction to commit"
    );
    cascade_over_data(msgs, conn, &held, &LogicalFunctionRunStatus::HOLD).await
}

/// BFS over the logic dependency graph from `starting`. Each iteration
/// runs a one-hop downstream query against the current frontier, threading
/// the visited set in as a SQL `NOT IN` exclusion so already-walked LFRs
/// aren't re-emitted. Loop ends when no new LFR ids surface. Returns the
/// union of all reachable downstream LFRs, excluding the starting set
/// itself.
async fn bfs_downstream_lfrs<S: SeesProjectRows, M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    starting: &[LogicalFunctionRunId],
) -> Result<Vec<LogicalFunctionRunId>, TdError> {
    let starting_set: HashSet<LogicalFunctionRunId> = starting.iter().cloned().collect();
    let mut visited: HashSet<LogicalFunctionRunId> = starting_set.clone();
    let mut frontier: Vec<LogicalFunctionRunId> = starting.to_vec();

    while !frontier.is_empty() {
        let exclude: Vec<LogicalFunctionRunId> = visited.iter().cloned().collect();
        let next: Vec<LogicalFunctionRunId> = conn
            .logical_runs()
            .downstream_one_hop(&frontier, &exclude)
            .await?;
        let mut new_frontier = Vec::new();
        for id in next {
            if visited.insert(id.clone()) {
                new_frontier.push(id);
            }
        }
        frontier = new_frontier;
    }

    Ok(visited
        .into_iter()
        .filter(|id| !starting_set.contains(id))
        .collect())
}

/// On Done, settles the attempt's pending materializations into their logical
/// versions' timelines at `at`, with what the worker reported for each. Any
/// other report leaves them pending: the data they would replace stays current.
pub async fn update_table_data_version_status<M: Holds<ProjectLock>>(
    conn: &mut DomainConnection<Apiserver, InProject, M>,
    physical_function_run_id: &PhysicalFunctionRunId,
    callback: &CallbackRequest,
    at: LockInstant,
) -> Result<(), TdError> {
    if callback.status != WorkerCallbackStatus::Done {
        return Ok(());
    }
    if let Some(output) = &callback.output {
        for written in &output.output {
            let (table_name, table_info) = match written {
                WrittenTable::NoData { table } => (table, None),
                WrittenTable::Data { table, info } => (table, Some(info)),
                // TODO partitions should be handled differently, creating partitions and setting
                // the table to has_data = true and partition = true.
                WrittenTable::Partitions { table, info, .. } => (table, Some(info)),
            };

            // one because single table data version per execution
            let data_version = conn
                .timeline()
                .fetch_one::<PhysicalTableDataVersionDBWithNames>(and!(
                    physical_function_run_id.clone(),
                    table_name,
                ))
                .await?;

            let latest_version_with_data = conn
                .table_data_versions()
                .committed_data_before(&data_version.logical_table_data_version_id)
                .await?;

            let update = if let Some(table_info) = table_info {
                let schema_changed = match &latest_version_with_data {
                    Some(prev) => SchemaChanged::from(
                        prev.schema_hash.as_ref() != Some(&table_info.schema_hash),
                    ),
                    None => SchemaChanged::FALSE,
                };

                PhysicalTableDataVersionUpdateDB {
                    has_data: Some(HasData::TRUE),
                    schema_changed: Some(schema_changed),
                    column_count: Some(table_info.column_count),
                    row_count: Some(table_info.row_count),
                    data_bytes: table_info.data_bytes,
                    schema_hash: Some(table_info.schema_hash.clone()),
                    with_data_table_data_version_id: Some(data_version.id.clone().into()),
                }
            } else if let Some(latest_version_with_data) = latest_version_with_data {
                PhysicalTableDataVersionUpdateDB {
                    has_data: Some(HasData::FALSE),
                    schema_changed: Some(SchemaChanged::FALSE),
                    column_count: latest_version_with_data.column_count,
                    row_count: latest_version_with_data.row_count,
                    data_bytes: latest_version_with_data.data_bytes,
                    schema_hash: latest_version_with_data.schema_hash.clone(),
                    with_data_table_data_version_id: Some(
                        latest_version_with_data.id.clone().into(),
                    ),
                }
            } else {
                PhysicalTableDataVersionUpdateDB {
                    has_data: Some(HasData::FALSE),
                    schema_changed: Some(SchemaChanged::FALSE),
                    column_count: None,
                    row_count: None,
                    data_bytes: None,
                    schema_hash: None,
                    with_data_table_data_version_id: None,
                }
            };

            conn.table_data_versions()
                .settle(&update, &data_version.id, at)
                .await?;
        }
    }

    let unreported = PhysicalTableDataVersionUpdateDB {
        has_data: None,
        schema_changed: None,
        column_count: None,
        row_count: None,
        data_bytes: None,
        schema_hash: None,
        with_data_table_data_version_id: None,
    };
    conn.table_data_versions()
        .settle(&unreported, physical_function_run_id, at)
        .await?;
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use itertools::Itertools;
    use std::collections::{HashMap, HashSet};
    use std::future::Future;
    use td_database::pool::TdPool;
    use td_error::TdError;
    use td_objects::and;
    use td_objects::dxo::collection::CollectionDB;
    use td_objects::dxo::execution::{ExecutionDB, ExecutionDBWithNames};
    use td_objects::dxo::function::{FunctionDBWithNames, FunctionRegister};
    use td_objects::dxo::logical::LogicalFunctionRunDB;
    use td_objects::dxo::physical_function_run::PhysicalFunctionRunDB;
    use td_objects::dxo::physical_table_data_version::{
        PhysicalTableDataVersionDB, PhysicalTableDataVersionDBWithFunction,
    };
    use td_objects::dxo::table::TableDB;
    use td_objects::dxo::transaction::{TransactionDB, TransactionDBWithNames};
    use td_objects::dxo::worker::WorkerDB;
    use td_objects::types::basic::FunctionIdName;
    use td_objects::types::basic::{
        CollectionName, Decorator, DependencyPos, ExecutionStatus, FunctionName,
        FunctionRuntimeValues, LogicalFunctionRunStatus, ProjectId, TableName, TableNameDto,
        TransactionStatus, UserId, VersionPos,
    };
    use td_objects::types::composed::TableDependencyDto;
    use td_queries::Queries;
    use td_queries::test_utils::{SeedEntry, derive_status_rollup};

    #[derive(Debug, Clone, Eq, PartialEq, Hash)]
    pub(crate) struct TestExecution {
        pub(crate) expected_status: ExecutionStatus,
        pub(crate) transactions: Vec<TestTransaction>,
    }

    #[derive(Debug, Clone, Eq, PartialEq, Hash)]
    pub(crate) struct TestTransaction {
        pub(crate) expected_status: TransactionStatus,
        pub(crate) functions: Vec<TestFunction>,
    }

    #[derive(Debug, Clone, Eq, PartialEq, Hash)]
    pub(crate) struct TestFunction {
        pub(crate) collection: CollectionName,
        pub(crate) name: FunctionName,
        pub(crate) dependencies: Vec<TableDependencyDto>,
        pub(crate) tables: Vec<TableNameDto>,
        pub(crate) initial_status: LogicalFunctionRunStatus,
        pub(crate) expected_status: LogicalFunctionRunStatus,
    }

    // Creates proper setup for status update tests. It creates entities in test_executions. If names
    // are the same, they are not recreated, but reused.
    pub(crate) async fn test_status_update<F, Fut>(
        db: TdPool,
        project_id: ProjectId,
        test_executions: &Vec<TestExecution>,
        test_run: F,
    ) -> Result<(), TdError>
    where
        F: Fn(
            &HashMap<&CollectionName, CollectionDB>,
            &HashMap<&TestExecution, ExecutionDB>,
            &HashMap<&TestTransaction, TransactionDB>,
            &HashMap<&TestFunction, PhysicalFunctionRunDB>,
            &HashMap<&TestFunction, WorkerDB>,
        ) -> Fut,
        Fut: Future<Output = Result<(), TdError>>,
    {
        let (executions, transactions, physical_function_runs) =
            run_status_scenario(db.clone(), project_id, test_executions, test_run).await?;
        for test_execution in test_executions {
            let executions = db
                .fetch_all::<ExecutionDBWithNames>(&executions.get(test_execution).unwrap().id)
                .await?;
            assert_eq!(executions.len(), 1);
            let execution = &executions[0];
            assert_eq!(execution.status, test_execution.expected_status);
        }

        for test_transaction in test_executions.iter().flat_map(|e| &e.transactions) {
            let transactions = db
                .fetch_all::<TransactionDBWithNames>(
                    &transactions.get(test_transaction).unwrap().id,
                )
                .await?;
            assert_eq!(transactions.len(), 1);
            let transaction = &transactions[0];
            assert_eq!(transaction.status, test_transaction.expected_status);
        }

        for test_function in test_executions
            .iter()
            .flat_map(|e| &e.transactions)
            .flat_map(|t| &t.functions)
        {
            let physical_function_run = physical_function_runs.get(test_function).unwrap();

            // Assert all physical_function_runs are in expected state. The LFR
            // carries the canonical flow-control status; derive it via
            // (execution_id, function_id).
            let physical_function_runs = db
                .timeline()
                .fetch_all::<PhysicalFunctionRunDB>(&physical_function_run.id)
                .await?;
            assert_eq!(physical_function_runs.len(), 1);
            let physical_function_run = &physical_function_runs[0];
            let lfr: LogicalFunctionRunDB = db
                .fetch_one::<LogicalFunctionRunDB>(and!(
                    &physical_function_run.execution_id,
                    &physical_function_run.function_id
                ))
                .await?;
            assert_eq!(lfr.status, test_function.expected_status);

            // Per-attempt status on physical_table_data_versions__with_function
            // mirrors FR.status (the producer attempt's lifecycle).
            // Canonical (sticky-Committed) status lives on the producer LFR.
            let physical_table_data_versions = db
                .timeline()
                .fetch_all::<PhysicalTableDataVersionDBWithFunction>(&physical_function_run.id)
                .await?;
            for physical_table_data_version in &physical_table_data_versions {
                assert_eq!(
                    physical_table_data_version.status,
                    physical_function_run.status
                );
            }
        }

        Ok(())
    }

    /// [`test_status_update`] without its final expected-status checks, for
    /// tests that assert an invariant instead of one particular outcome.
    pub(crate) async fn run_status_scenario<F, Fut>(
        db: TdPool,
        project_id: ProjectId,
        test_executions: &[TestExecution],
        test_run: F,
    ) -> Result<
        (
            HashMap<&TestExecution, ExecutionDB>,
            HashMap<&TestTransaction, TransactionDB>,
            HashMap<&TestFunction, PhysicalFunctionRunDB>,
        ),
        TdError,
    >
    where
        F: Fn(
            &HashMap<&CollectionName, CollectionDB>,
            &HashMap<&TestExecution, ExecutionDB>,
            &HashMap<&TestTransaction, TransactionDB>,
            &HashMap<&TestFunction, PhysicalFunctionRunDB>,
            &HashMap<&TestFunction, WorkerDB>,
        ) -> Fut,
        Fut: Future<Output = Result<(), TdError>>,
    {
        run_status_scenario_with(db, project_id, test_executions, &[], test_run).await
    }

    /// [`run_status_scenario`] with the functions named in `subscribers`
    /// registered as subscribers; every other one is a transformer.
    pub(crate) async fn run_status_scenario_with<'a, F, Fut>(
        db: TdPool,
        project_id: ProjectId,
        test_executions: &'a [TestExecution],
        subscribers: &[&str],
        test_run: F,
    ) -> Result<
        (
            HashMap<&'a TestExecution, ExecutionDB>,
            HashMap<&'a TestTransaction, TransactionDB>,
            HashMap<&'a TestFunction, PhysicalFunctionRunDB>,
        ),
        TdError,
    >
    where
        F: Fn(
            &HashMap<&CollectionName, CollectionDB>,
            &HashMap<&TestExecution, ExecutionDB>,
            &HashMap<&TestTransaction, TransactionDB>,
            &HashMap<&TestFunction, PhysicalFunctionRunDB>,
            &HashMap<&TestFunction, WorkerDB>,
        ) -> Fut,
        Fut: Future<Output = Result<(), TdError>>,
    {
        let collections: HashSet<_> = test_executions
            .iter()
            .flat_map(|e| &e.transactions)
            .flat_map(|t| &t.functions)
            .map(|f| &f.collection)
            .collect();
        let collections_futures = collections
            .into_iter()
            .map(|c| {
                let db = db.clone();
                async move {
                    let existing = db.scd2().fetch_optional::<CollectionDB>(c).await.unwrap();

                    if let Some(existing) = existing {
                        (c, existing)
                    } else {
                        (
                            c,
                            db.scoped(project_id)
                                .seed()
                                .collection(c, &UserId::admin())
                                .await
                                .unwrap(),
                        )
                    }
                }
            })
            .collect::<Vec<_>>();
        let collections = futures::future::join_all(collections_futures)
            .await
            .into_iter()
            .collect::<HashMap<_, _>>();

        // Every function also gets a table of its own, so it has a requirement
        // of its own, similar to fn_state.
        let mut function_versions = HashMap::new();
        for test_function in test_executions
            .iter()
            .flat_map(|e| &e.transactions)
            .flat_map(|t| &t.functions)
        {
            let collection = collections.get(&test_function.collection).unwrap();
            let existing = db
                .scd2()
                .fetch_optional::<FunctionDBWithNames>(and!(
                    &collection.collection_id,
                    &FunctionIdName::Name(test_function.name.clone())
                ))
                .await?
                .map(|f| f.base);

            if let Some(existing) = existing {
                function_versions.insert(test_function, existing);
            } else {
                let tables = test_function
                    .tables
                    .iter()
                    .cloned()
                    .chain(std::iter::once(TableNameDto::try_from(format!(
                        "{}_default",
                        test_function.name
                    ))?))
                    .collect::<Vec<_>>();

                let create = FunctionRegister {
                    decorator: if subscribers.contains(&test_function.name.as_str()) {
                        Decorator::Subscriber
                    } else {
                        Decorator::Transformer
                    },
                    dependencies: Some(test_function.dependencies.clone()),
                    tables: Some(tables),
                    runtime_values: FunctionRuntimeValues::default(),
                    ..FunctionRegister::transformer(test_function.name.clone(), &[])
                };

                let function_version = db
                    .scoped(project_id)
                    .seed()
                    .function(collection, &create)
                    .await?;
                function_versions.insert(test_function, function_version);
            }
        }

        let executions_futures = test_executions
            .iter()
            .map(|e| {
                let function_versions = function_versions.clone();
                {
                    let value = db.clone();
                    async move {
                        // use first as the function version for the execution is informational
                        let (_, function) =
                            function_versions.iter().find_or_first(|_| false).unwrap();
                        (
                            e,
                            value
                                .scoped(project_id)
                                .seed()
                                .execution(function)
                                .await
                                .unwrap(),
                        )
                    }
                }
            })
            .collect::<Vec<_>>();
        let executions = futures::future::join_all(executions_futures)
            .await
            .into_iter()
            .collect::<HashMap<_, _>>();

        let transactions: HashSet<_> = test_executions
            .iter()
            .flat_map(|e| e.transactions.iter().map(move |t| (e, t)))
            .collect();
        let transactions_futures = transactions
            .iter()
            .enumerate()
            .map(|(i, (e, t))| {
                let db = db.clone();
                {
                    let executions = executions.clone();
                    async move {
                        (
                            *t,
                            db.scoped(project_id)
                                .seed()
                                .transaction(
                                    executions.get(e).unwrap(),
                                    &i.to_string().try_into().unwrap(),
                                )
                                .await
                                .unwrap(),
                        )
                    }
                }
            })
            .collect::<Vec<_>>();
        let transactions = futures::future::join_all(transactions_futures)
            .await
            .into_iter()
            .collect::<HashMap<_, _>>();

        let physical_function_runs: HashSet<_> = test_executions
            .iter()
            .flat_map(|e| e.transactions.iter().map(move |t| (e, t, &t.functions)))
            .flat_map(|(e, t, f)| f.iter().map(move |f| (e, t, f)))
            .collect();
        let function_runs_futures = physical_function_runs
            .iter()
            .map(|(e, t, f)| {
                let db = db.clone();
                let function_versions = function_versions.clone();
                let collections = collections.clone();
                let executions = executions.clone();
                let transactions = transactions.clone();
                async move {
                    let physical_function_run = db
                        .scoped(project_id)
                        .seed()
                        .physical_function_run(
                            collections.get(&f.collection).unwrap(),
                            function_versions.get(f).unwrap(),
                            executions.get(e).unwrap(),
                            transactions.get(t).unwrap(),
                            &f.initial_status,
                        )
                        .await
                        .unwrap();

                    let tables = db
                        .timeline()
                        .fetch_all::<TableDB>(&function_versions.get(f).unwrap().id)
                        .await
                        .unwrap();

                    for table in &tables {
                        let _ = db
                            .scoped(project_id)
                            .seed()
                            .physical_table_data_version(
                                collections.get(&f.collection).unwrap(),
                                executions.get(e).unwrap(),
                                transactions.get(t).unwrap(),
                                &physical_function_run,
                                table,
                            )
                            .await
                            .unwrap();
                    }

                    let _ = db
                        .scoped(project_id)
                        .seed()
                        .logical_input(
                            collections.get(&f.collection).unwrap(),
                            executions.get(e).unwrap(),
                            transactions.get(t).unwrap(),
                            &physical_function_run,
                            None,
                            None,
                            &VersionPos::try_from(0).unwrap(),
                        )
                        .await
                        .unwrap();

                    (*f, physical_function_run)
                }
            })
            .collect::<Vec<_>>();
        let physical_function_runs = futures::future::join_all(function_runs_futures)
            .await
            .into_iter()
            .collect::<HashMap<_, _>>();

        let function_reqs: HashSet<_> = test_executions
            .iter()
            .flat_map(|e| e.transactions.iter().map(move |t| (e, t, &t.functions)))
            .flat_map(|(e, t, f)| f.iter().map(move |f| (e, t, f)))
            .flat_map(|(e, t, f)| f.dependencies.iter().map(move |d| (e, t, f, d)))
            .collect();
        let function_reqs_futures = function_reqs
            .iter()
            .map(|(e, t, f, d)| {
                let db = db.clone();
                let function_versions = function_versions.clone();
                let physical_function_runs = physical_function_runs.clone();
                let collections = collections.clone();
                let executions = executions.clone();
                let transactions = transactions.clone();
                async move {
                    let dependency_f = test_executions
                        .iter()
                        .flat_map(|e| e.transactions.iter().map(move |t| &t.functions))
                        .flatten()
                        .find(|&f| {
                            let collection = d.collection.as_ref().unwrap_or(&f.collection);
                            f.collection == *collection
                                && f.tables.iter().any(|tbl| *tbl == d.table)
                        })
                        .unwrap();

                    let physical_table_data_versions = db
                        .timeline()
                        .fetch_all::<PhysicalTableDataVersionDB>(
                            &function_versions.get(dependency_f).unwrap().id,
                        )
                        .await
                        .unwrap();
                    let physical_table_data_versions = physical_table_data_versions
                        .iter()
                        .map(|tdv| (&tdv.name, tdv))
                        .collect::<HashMap<_, _>>();

                    let req = db
                        .scoped(project_id)
                        .seed()
                        .logical_input(
                            collections.get(&f.collection).unwrap(),
                            executions.get(e).unwrap(),
                            transactions.get(t).unwrap(),
                            physical_function_runs.get(f).unwrap(),
                            physical_table_data_versions
                                .get(&TableName::try_from(&d.table).unwrap())
                                .cloned(),
                            Some(&DependencyPos::try_from(0).unwrap()),
                            &VersionPos::try_from(0).unwrap(),
                        )
                        .await
                        .unwrap();

                    (*f, req)
                }
            })
            .collect::<Vec<_>>();
        let _function_reqs = futures::future::join_all(function_reqs_futures)
            .await
            .into_iter()
            .collect::<HashMap<_, _>>();

        let workers: HashSet<_> = test_executions
            .iter()
            .flat_map(|e| e.transactions.iter().map(move |t| (e, t, &t.functions)))
            .flat_map(|(e, t, f)| f.iter().map(move |f| (e, t, f)))
            .collect();
        let workers_futures = workers
            .iter()
            .map(|(e, t, f)| {
                let db = db.clone();
                let executions = executions.clone();
                let transactions = transactions.clone();
                let physical_function_runs = physical_function_runs.clone();
                async move {
                    let req = db
                        .scoped(project_id)
                        .seed()
                        .function_runner_worker(
                            executions.get(e).unwrap(),
                            transactions.get(t).unwrap(),
                            physical_function_runs.get(f).unwrap(),
                        )
                        .await
                        .unwrap();

                    (*f, req)
                }
            })
            .collect::<Vec<_>>();
        let workers = futures::future::join_all(workers_futures)
            .await
            .into_iter()
            .collect::<HashMap<_, _>>();

        derive_status_rollup(&db).await?;
        test_run(
            &collections,
            &executions,
            &transactions,
            &physical_function_runs,
            &workers,
        )
        .await?;

        Ok((executions, transactions, physical_function_runs))
    }
}
