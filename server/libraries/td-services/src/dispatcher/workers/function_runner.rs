//
// Copyright 2025 Tabsdata Inc.
//

use crate::dispatcher::message_builder::{build_function_input, prefetch_dispatch};
use crate::dispatcher::partial::Partial;
use crate::function::topology::RunnableVersion;
use crate::internal_api::InternalApi;
use crate::logical::dispatch_mint::MintedDispatch;
use crate::logical::index_lfrs_by_exec_fn;
use std::collections::HashMap;
use td_bridge::messaging::{FunctionRequest, FunctionStartRequest, OrchestratorMessagePayload};
use td_bridge::{BridgeProviderHandle, Orchestrator};
use td_common::worker::{MessageAction, RequestMessagePayload, WorkerClass, WorkerName};
use td_database::access::{AccessMode, SeesProjectRows};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::{ApiError, TdError, api_error};
use td_execution::DispatcherConfig;
use td_objects::dxo::logical::LogicalFunctionRunDB;
use td_objects::dxo::physical_function_run::{PhysicalFunctionRunDB, PhysicalFunctionRunToExecute};
use td_objects::dxo::physical_table_data_version::PhysicalTableDataVersionDB;
use td_objects::dxo::physical_table_data_version::PhysicalTableDataVersionInsertDB;
use td_objects::dxo::worker::WorkerInsertDB;
use td_objects::dxo::worker_input::WorkerInput;
use td_objects::types::basic::{
    AtTime, Enabled, ExecutionId, LogicalFunctionRunId, LogicalFunctionRunStatus,
    PhysicalFunctionRunId, WorkerId, WorkerStatus, WorkerType,
};
use td_queries::Queries;
use td_storage::Storage;
use tracing::{debug, info, instrument, warn};

/// Logical runs ready to dispatch, oldest first, capped at
/// `max_functions_per_tick`.
#[instrument(
    name = "dispatcher.fetch_lfr_to_dispatch",
    skip_all,
    level = "debug",
    err(Debug, level = "debug")
)]
pub async fn fetch_lfr_to_dispatch<S: SeesProjectRows, M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    at: &AtTime,
    config: &DispatcherConfig,
    saturated: &mut bool,
) -> Result<Vec<LogicalFunctionRunDB>, TdError> {
    let limit = config.max_functions_per_tick.0;
    let result = conn.logical_runs().to_execute(at, limit).await?;
    if result.is_empty() {
        debug!("dispatcher.dispatch: 0 LFRs ready");
    } else {
        debug!(
            ready_count = result.len(),
            "dispatcher.dispatch: {} LFR(s) ready to dispatch",
            result.len()
        );
    }
    if result.len() as u64 >= limit {
        info!(
            limit,
            "dispatcher.dispatch: LFR readiness fetch returned a full batch; \
             the backlog continues on the next pass"
        );
        *saturated = true;
    }
    Ok(result)
}

/// Attempts in `Requested` with no worker yet: those the replay endpoint
/// minted, and those whose message a pass parked. Oldest first, capped at
/// `max_functions_per_tick`.
#[instrument(
    name = "dispatcher.fetch_pfrs_to_dispatch",
    skip_all,
    level = "debug",
    err(Debug, level = "debug")
)]
pub async fn fetch_pfrs_to_dispatch<S: SeesProjectRows, M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    config: &DispatcherConfig,
    saturated: &mut bool,
) -> Result<Vec<PhysicalFunctionRunDB>, TdError> {
    let limit = config.max_functions_per_tick.0;
    let result = conn.physical_runs().to_dispatch(limit).await?;
    if result.is_empty() {
        debug!("dispatcher.dispatch: 0 replay PFRs ready");
    } else {
        debug!(
            ready_count = result.len(),
            "dispatcher.dispatch: {} replay PFR(s) ready",
            result.len()
        );
    }
    if result.len() as u64 >= limit {
        info!(
            limit,
            "dispatcher.dispatch: replay readiness fetch returned a full batch; \
             the backlog continues on the next pass"
        );
        *saturated = true;
    }
    Ok(result)
}

/// Already-minted attempts as `MintedDispatch`: reads their LFRs and output
/// PTDVs, inserts nothing.
#[instrument(
    name = "dispatcher.materialize_replay_dispatch",
    skip_all,
    level = "debug",
    err(Debug, level = "debug")
)]
pub async fn materialize_replay_dispatch<S: SeesProjectRows, M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    pfrs: &[PhysicalFunctionRunDB],
) -> Result<Vec<MintedDispatch>, TdError> {
    if pfrs.is_empty() {
        return Ok(Vec::new());
    }

    let pfr_ids: Vec<PhysicalFunctionRunId> = pfrs.iter().map(|p| p.id.clone()).collect();

    let exec_ids: Vec<ExecutionId> = pfrs
        .iter()
        .map(|p| p.execution_id.clone())
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect();
    let all_lfrs: Vec<LogicalFunctionRunDB> = conn
        .chunked()
        .fetch_all::<LogicalFunctionRunDB>(&exec_ids, ())
        .await?;
    let lfr_by_exec_fn = index_lfrs_by_exec_fn(all_lfrs);

    let tdvs: Vec<PhysicalTableDataVersionDB> = conn
        .timeline()
        .chunked()
        .fetch_all::<PhysicalTableDataVersionDB>(&pfr_ids, ())
        .await?;
    let mut tdvs_by_fr: HashMap<PhysicalFunctionRunId, Vec<PhysicalTableDataVersionInsertDB>> =
        HashMap::new();
    for t in tdvs {
        tdvs_by_fr
            .entry(t.physical_function_run_id.clone())
            .or_default()
            .push(t.base);
    }

    let output = Partial::build(pfrs.iter(), |pfr| {
        let lfr = lfr_by_exec_fn
            .get(&pfr.execution_id)
            .and_then(|inner| inner.get(&pfr.function_id))
            .ok_or_else(|| {
                api_error!(
                    ApiError::InternalError,
                    "replay-dispatch: no LFR for PFR {} via (execution_id={}, function_id={})",
                    pfr.id,
                    pfr.execution_id,
                    pfr.function_id,
                )
            })?;
        let runnable = RunnableVersion {
            function_version_id: pfr.function_version_id.clone(),
            function_version_patch_id: pfr.function_version_patch_id.clone(),
        };
        let tdvs = tdvs_by_fr.remove(&pfr.id).unwrap_or_default();
        Ok(MintedDispatch {
            lfr: lfr.clone(),
            fr: pfr.base.clone(),
            runnable,
            tdvs,
        })
    })
    .left_for_next_pass("replays", |pfr| pfr.id.to_string());

    debug!(
        replay_count = output.len(),
        "dispatcher.dispatch: materialized replay PFRs for dispatch"
    );
    Ok(output)
}

/// The minted runs as `PhysicalFunctionRunToExecute`, the shape their worker
/// messages are built from.
#[instrument(
    name = "dispatcher.enrich_minted_dispatch",
    skip_all,
    level = "debug",
    err(Debug, level = "debug")
)]
pub async fn enrich_minted_dispatch<S: SeesProjectRows, M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    minted: &[MintedDispatch],
) -> Result<Vec<PhysicalFunctionRunToExecute>, TdError> {
    if minted.is_empty() {
        return Ok(Vec::new());
    }
    let fr_ids: Vec<PhysicalFunctionRunId> = minted.iter().map(|m| m.fr.id.clone()).collect();
    let result = conn.logical_runs().for_dispatch(&fr_ids).await?;
    Ok(result)
}

/// The minted runs, each with the status it was claimed in.
pub fn lfr_ids_from_minted_dispatch(
    minted: &[MintedDispatch],
) -> Result<Vec<(LogicalFunctionRunId, LogicalFunctionRunStatus)>, TdError> {
    Ok(minted
        .iter()
        .map(|m| (m.lfr.id.clone(), m.lfr.status))
        .collect())
}

/// The runs that got a worker, the only ones to flip `Requested → Dispatched`:
/// a parked run stays `Requested` with no worker, and the next pass picks it
/// up again.
pub fn pfr_ids_from_dispatched_workers(
    workers: &[WorkerInsertDB],
) -> Result<Vec<PhysicalFunctionRunId>, TdError> {
    Ok(workers
        .iter()
        .filter_map(|w| w.physical_function_run_id.clone())
        .collect())
}

/// Queue puts reach the orchestrator's API, so a step collects them inside its
/// transaction and puts them once it commits.
pub type WorkerMessages = Vec<(String, OrchestratorMessagePayload<serde_yaml::Value>)>;

/// A failed put leaves the run `Dispatched` with no callback, or the trigger
/// worker with no workload; recovery re-dispatches or recreates it.
pub async fn put_worker_messages(bridge: &BridgeProviderHandle, messages: WorkerMessages) {
    for (id, payload) in messages {
        if let Err(e) = bridge.message_queue().put(id.clone(), payload).await {
            warn!(
                worker_id = %id,
                "dispatcher.dispatch: worker message put failed after commit; \
                 recovery will re-dispatch or recreate it: {e:#?}"
            );
        }
    }
}

#[instrument(
    name = "dispatcher.start_function_runner_workers",
    skip_all,
    level = "debug",
    err(Debug, level = "debug")
)]
pub async fn start_function_runner_workers<S: SeesProjectRows, M: AccessMode>(
    orchestrator: Orchestrator,
    storage: &Storage,
    internal_api: &InternalApi,
    conn: &mut DomainConnection<Apiserver, S, M>,
    at: &AtTime,
    physical_function_runs: &Vec<PhysicalFunctionRunToExecute>,
    messages: &mut WorkerMessages,
) -> Result<Vec<WorkerInsertDB>, TdError> {
    let prefetch = match orchestrator {
        Orchestrator::Supervisor => {
            Some(prefetch_dispatch(&mut *conn, physical_function_runs.as_slice(), at).await?)
        }
        Orchestrator::Kubernetes => None,
    };

    let mut partial = Partial::default();
    for f in physical_function_runs.iter() {
        let result = async {
            let worker_id = WorkerId::new();

            let responder = internal_api.function_run_responder(&f.id, &worker_id)?;

            let payload = match prefetch.as_ref() {
                Some(prefetch) => {
                    let function_input =
                        build_function_input(&mut *conn, storage, f, prefetch).await?;
                    let function_input = WorkerInput::Function(Box::new(function_input));
                    let context = serde_yaml::to_value(&function_input).map_err(|e| {
                        api_error!(
                            ApiError::InternalError,
                            "Failed to serialize function input: {e}"
                        )
                    })?;
                    OrchestratorMessagePayload::OrchestratorRequestMessagePayload(
                        RequestMessagePayload::<serde_yaml::Value> {
                            class: WorkerClass::Ephemeral,
                            worker: WorkerName::Function.as_ref().to_string(),
                            worker_id: worker_id.to_string(),
                            action: MessageAction::Start,
                            arguments: Vec::new(),
                            callback: Some(responder),
                            context: Some(context),
                        },
                    )
                }
                None => {
                    let resolver = internal_api.worker_resolver(&worker_id)?;
                    OrchestratorMessagePayload::OrchestratorFunctionRequestMessagePayload(
                        FunctionRequest::Start(FunctionStartRequest {
                            worker: WorkerName::Function,
                            worker_id: worker_id.clone(),
                            decorator: f.decorator.to_message(),
                            resolver,
                            responder,
                            project_id: f.project_id,
                            project: f.project.as_ref().map(|p| p.name()).transpose()?,
                            collection_id: f.collection_id,
                            collection: f.collection.name()?,
                            connection_id: f.connection_id,
                            connection: f.connection.clone(),
                            function_id: f.function_id,
                            function: f.name.clone(),
                        }),
                    )
                }
            };

            // The worker takes the run's project, which scopes its callbacks.
            let message = WorkerInsertDB {
                id: worker_id,
                collection_id: f.collection_id,
                execution_id: Some(f.execution_id.clone()),
                transaction_id: Some(f.transaction_id.clone()),
                physical_function_run_id: Some(f.id.clone()),
                function_version_id: f.function_version_id.clone(),
                started_on: None,
                ended_on: None,
                status: WorkerStatus::Requested,
                worker_type: WorkerType::FunctionRunner,
                worker_enabled: Enabled::TRUE,
                worker_config: None,
            };

            Ok::<
                (
                    WorkerInsertDB,
                    OrchestratorMessagePayload<serde_yaml::Value>,
                ),
                TdError,
            >((message, payload))
        }
        .await;
        match result {
            Ok(built) => partial.built.push(built),
            Err(error) => partial.park(f, error),
        }
    }
    let mut results = Vec::new();
    for (message, payload) in partial.left_for_next_pass("function runners", |f| f.id.to_string()) {
        messages.push((message.id.to_string(), payload));
        results.push(message);
    }

    if !results.is_empty() {
        debug!(
            dispatched_count = results.len(),
            "dispatcher.dispatch: dispatched {} worker(s)",
            results.len()
        );
    }
    Ok(results)
}
