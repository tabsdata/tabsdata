//
// Copyright 2025 Tabsdata Inc.
//

pub mod services;

use crate::execution::execution_version::{external_uid_holder, running_execution};
use crate::execution::plan::assert_function_status;
use crate::execution::plan::response::{build_response, fetch_relations_info};
use crate::execution::plan::rows::{
    build_logical_function_run_inputs, build_logical_function_runs,
    build_logical_table_data_versions, build_transaction_map, build_transactions,
    update_initial_function_run_status,
};
use crate::execution::plan::versions::resolve_execution_plan_versions;
use crate::function::children::ensure_user_managed;
use ta_services::ctx_service::ReqCtx;
use td_database::access::LockInstant;
use td_database::access::{Holds, InProject, ProjectLock};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::{TdError, td_error};
use td_execution::TransactionBy;
use td_execution::topology::FunctionState;
use td_execution::topology::ProjectTopology;
use td_objects::and;
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::execution::{
    ExecutionDB, ExecutionInsertDB, ExecutionRequest, ExecutionResponse, TriggerResponse,
};
use td_objects::dxo::function::FunctionDBWithNames;
use td_objects::dxo::worker::WorkerDB;
use td_objects::types::basic::TriggerOutcome;
use td_objects::types::basic::{ExecutionId, FunctionName, TriggerType, TriggeredOn, WorkerType};
use td_objects::types::plan::PlanOptions;
use td_queries::Queries;

pub(crate) mod cancellation;
pub(crate) mod execution_version;
pub(crate) mod holds;
pub(crate) mod plan;
pub(crate) mod release;
pub(crate) mod settlement;
pub(crate) mod update_status;

#[td_error]
pub enum TriggerError {
    #[error(
        "Function '{0}' is a stream publisher; its stream trigger runs it once per batch, so it cannot be triggered manually. Its runs are listed by 'tdk stream plans'"
    )]
    StageTriggered(FunctionName) = 2000,
}

/// The trigger gates shared by the function- and version-trigger services,
/// run under the project's lock before planning. `Some` names the
/// execution that stops this trigger: `Busy` when `skip_if_running` finds the
/// function running, `Held` or `Consumed` when its `external_uid` is taken.
pub(crate) async fn trigger_gate(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    request: &ExecutionRequest,
    function: &FunctionDBWithNames,
    trigger_type: &TriggerType,
) -> Result<Option<TriggerResponse>, TdError> {
    let latest_execution: Option<ExecutionDB> =
        conn.fetch_first(and!(&function.id, trigger_type)).await?;
    if let Some(execution_id) =
        running_execution(conn, &request.skip_if_running, &latest_execution).await?
    {
        return Ok(Some(TriggerResponse {
            outcome: TriggerOutcome::Busy,
            execution_id,
        }));
    }
    external_uid_holder(conn, &function.function_id, &request.external_uid).await
}

async fn ensure_triggerable(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    function: &FunctionDBWithNames,
    trigger_type: &TriggerType,
) -> Result<(), TdError> {
    match trigger_type {
        TriggerType::Manual => {
            let stage_trigger: Option<WorkerDB> = conn
                .fetch_first(and!(&function.id, WorkerType::StageTrigger))
                .await?;
            if stage_trigger.is_some() {
                Err(TriggerError::StageTriggered(function.name.clone()))?
            }
        }
        TriggerType::CronTrigger => {}
        TriggerType::StageTrigger => {}
    }
    Ok(())
}

/// The full trigger flow shared by both trigger services, once
/// [`trigger_gate`] let the trigger through: plan, and insert the execution +
/// its transactions and (logical) function runs. Yields the
/// `ExecutionResponse`; the caller commits and then notifies the dispatcher of
/// the new runs.
///
/// The caller has already authorized `DevelopProject` on the request's project,
/// before reading anything: an unauthorized request must not observe the
/// trigger gates.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    msgs: &mut ReqCtx,
    transaction_by: &TransactionBy,
    request_context: RequestContext,
    at: LockInstant,
    request: ExecutionRequest,
    function: FunctionDBWithNames,
    trigger_type: TriggerType,
) -> Result<ExecutionResponse, TdError> {
    let override_disabled_trigger = request.override_disabled_trigger;
    assert_function_status(msgs, &function, &override_disabled_trigger)?;

    let function_id = function.function_id;
    let options = PlanOptions {
        function_only: request.function_only,
        override_disabled_trigger,
    };
    let topology = ProjectTopology::current(conn, &function.project_id).await?;
    ensure_user_managed(&function, topology.parent_of(&function_id))?;
    ensure_triggerable(conn, &function, &trigger_type).await?;
    let execution_plan = topology.plan(FunctionState::Executable, &function_id, &options)?;
    execution_plan.validate(transaction_by)?;

    let execution = ExecutionInsertDB {
        id: ExecutionId::new(),
        name: request.name,
        collection_id: function.collection_id,
        function_id: function.function_id,
        function_version_id: function.id.clone(),
        triggered_on: TriggeredOn::from(at),
        triggered_by_id: request_context.user_id,
        trigger_type,
        external_uid: request.external_uid,
        topology_version_id: topology.version.id,
    };
    conn.insert(&execution).await?;

    let transaction_map = build_transaction_map(transaction_by, &execution, &execution_plan)?;
    let transactions = build_transactions(&transaction_map, &execution)?;
    conn.chunked().insert(&transactions).await?;

    let logical_function_runs = build_logical_function_runs(
        transaction_by,
        &transaction_map,
        &execution_plan,
        &execution,
    )?;
    conn.chunked().insert(&logical_function_runs).await?;

    let logical_table_data_versions = build_logical_table_data_versions(
        transaction_by,
        &transaction_map,
        &execution_plan,
        &execution,
        &logical_function_runs,
    )?;
    conn.chunked().insert(&logical_table_data_versions).await?;

    let resolved_plan = resolve_execution_plan_versions(
        conn,
        &execution,
        &execution_plan,
        &logical_table_data_versions,
    )
    .await?;
    let inputs = build_logical_function_run_inputs(
        transaction_by,
        &transaction_map,
        &resolved_plan,
        &logical_function_runs,
    )?;
    conn.chunked().insert(&inputs).await?;
    let runs = logical_function_runs
        .iter()
        .map(|lfr| lfr.id.clone())
        .collect();
    update_initial_function_run_status(conn, &execution, runs).await?;
    let relations_info = fetch_relations_info(conn, &resolved_plan).await?;

    build_response(
        transaction_by,
        &transaction_map,
        &execution,
        &resolved_plan,
        &logical_function_runs,
        &inputs,
        relations_info,
    )
    .await
}
