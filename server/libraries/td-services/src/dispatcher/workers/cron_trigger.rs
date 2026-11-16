//
// Copyright 2025 Tabsdata Inc.
//

use crate::dispatcher::partial::Partial;
use crate::dispatcher::workers::function_runner::WorkerMessages;
use crate::internal_api::InternalApi;
use std::collections::HashMap;
use td_bridge::messaging::{
    CronRequest, CronStartRequest, CronStopRequest, OrchestratorMessagePayload,
};
use td_bridge::{BridgeProviderHandle, Orchestrator};
use td_common::id;
use td_common::worker::{Callback, MessageAction, RequestMessagePayload, WorkerClass, WorkerName};
use td_error::{ApiError, TdError, api_error};
use td_objects::dxo::worker::{CronTriggerConfig, WorkerDBWithNames};
use td_objects::dxo::worker_input::cron_trigger::CronTriggerInput;
use td_objects::dxo::worker_input::{WorkerInput, cron_trigger};
use td_objects::types::basic::{AtTime, WorkerConfig};
use tracing::instrument;

#[instrument(
    name = "dispatcher.start_cron_trigger_workers",
    skip_all,
    level = "debug",
    err(Debug, level = "debug")
)]
pub fn start_cron_trigger_workers(
    orchestrator: Orchestrator,
    internal_api: &InternalApi,
    cron_trigger_workers: Vec<WorkerDBWithNames>,
    messages: &mut WorkerMessages,
) -> Result<Vec<WorkerDBWithNames>, TdError> {
    let kubernetes = matches!(orchestrator, Orchestrator::Kubernetes);

    let mut kept = Vec::with_capacity(cron_trigger_workers.len());
    let built = Partial::build(cron_trigger_workers, |worker| {
        let message = cron_trigger_start_message(internal_api, kubernetes, worker)?;
        Ok((worker.clone(), message))
    })
    .left_for_next_pass("cron trigger starts", |worker| worker.id.to_string());
    for (worker, (id, payload)) in built {
        messages.push((id, payload));
        kept.push(worker);
    }
    Ok(kept)
}

pub(crate) fn cron_trigger_start_message(
    internal_api: &InternalApi,
    kubernetes: bool,
    cron_trigger_worker: &WorkerDBWithNames,
) -> Result<(String, OrchestratorMessagePayload<serde_yaml::Value>), TdError> {
    let worker_id = cron_trigger_worker.id.to_string();
    let callback = internal_api.worker_responder(&cron_trigger_worker.id)?;

    let task = internal_api.function_version_execute(
        &cron_trigger_worker.function_version_id,
        HashMap::from([("content-type".to_string(), "application/json".to_string())]),
    )?;

    let payload = if kubernetes {
        let resolver = internal_api.worker_resolver(&cron_trigger_worker.id)?;
        // The gateway needs the schedule to create the CronJob, so it travels
        // in the start message, read from the worker's serialized
        // `CronTriggerConfig`.
        let cron_config: CronTriggerConfig = cron_trigger_worker
            .base
            .base
            .worker_config
            .as_ref()
            .ok_or_else(|| {
                api_error!(
                    ApiError::InternalError,
                    "Cron trigger worker '{worker_id}' is missing its worker config"
                )
            })
            .and_then(|config| {
                serde_json::from_str(config.as_str()).map_err(|e| {
                    api_error!(
                        ApiError::InternalError,
                        "Could not parse cron trigger worker config for '{worker_id}': {e}"
                    )
                })
            })?;
        OrchestratorMessagePayload::OrchestratorCronRequestMessagePayload(CronRequest::Start(
            CronStartRequest {
                worker: WorkerName::CronTrigger,
                worker_id: cron_trigger_worker.id.clone(),
                resolver,
                trigger: Callback::Http(task),
                responder: callback,
                project_id: cron_trigger_worker.project_id,
                project: cron_trigger_worker
                    .project
                    .as_ref()
                    .map(|p| p.name())
                    .transpose()?,
                collection_id: cron_trigger_worker.collection_id,
                collection: cron_trigger_worker.collection.name()?,
                connection_id: cron_trigger_worker.connection_id,
                connection: cron_trigger_worker.connection.clone(),
                function_id: cron_trigger_worker.function_id,
                function_version_id: cron_trigger_worker.function_version_id.clone(),
                function: cron_trigger_worker.function.clone(),
                schedule: cron_config.mask,
            },
        ))
    } else {
        let info = cron_trigger::Info {
            worker_id: cron_trigger_worker.id.clone(),
            collection_id: cron_trigger_worker.collection_id,
            collection: cron_trigger_worker.collection.name()?,
            function_version_id: cron_trigger_worker.function_version_id.clone(),
            function: cron_trigger_worker.function.clone(),
            scheduled_on: AtTime::now(),
            task,
            config: WorkerConfig::serialize(&cron_trigger_worker.worker_config)?,
        };
        let cron_trigger_input = CronTriggerInput { info };
        let context = WorkerInput::CronTrigger(Box::new(cron_trigger_input));

        let message_payload = RequestMessagePayload::<serde_yaml::Value> {
            class: WorkerClass::Ephemeral,
            worker: WorkerName::CronTrigger.as_ref().to_string(),
            worker_id: worker_id.clone(),
            action: MessageAction::Start,
            arguments: Vec::new(),
            callback: Some(callback),
            context: Some(serde_yaml::to_value(&context).map_err(|e| {
                api_error!(
                    ApiError::InternalError,
                    "Failed to serialize cron trigger input: {e}"
                )
            })?),
        };
        OrchestratorMessagePayload::OrchestratorRequestMessagePayload(message_payload)
    };

    Ok((worker_id, payload))
}

pub(crate) async fn put_cron_trigger_start(
    bridge: &BridgeProviderHandle,
    internal_api: &InternalApi,
    cron_trigger_worker: &WorkerDBWithNames,
) -> Result<(), TdError> {
    let kubernetes = matches!(bridge.orchestrator(), Orchestrator::Kubernetes);
    let (id, payload) = cron_trigger_start_message(internal_api, kubernetes, cron_trigger_worker)?;
    bridge.message_queue().put(id, payload).await?;
    Ok(())
}

#[instrument(
    name = "dispatcher.stop_cron_trigger_workers",
    skip_all,
    level = "debug",
    err(Debug, level = "debug")
)]
pub fn stop_cron_trigger_workers(
    orchestrator: Orchestrator,
    cron_trigger_workers: Vec<WorkerDBWithNames>,
    messages: &mut WorkerMessages,
) -> Result<Vec<WorkerDBWithNames>, TdError> {
    let kubernetes = matches!(orchestrator, Orchestrator::Kubernetes);

    let mut kept = Vec::with_capacity(cron_trigger_workers.len());
    let built = Partial::build(cron_trigger_workers, |cron_trigger_worker| {
        let message = (|| {
            let worker_id = cron_trigger_worker.id.to_string();

            // Keyed by the worker id, from which the gateway derives the
            // workload to delete.
            let (message_id, payload) = if kubernetes {
                (
                    worker_id,
                    OrchestratorMessagePayload::OrchestratorCronRequestMessagePayload(
                        CronRequest::Stop(CronStopRequest {
                            worker: WorkerName::CronTrigger,
                            worker_id: cron_trigger_worker.id.clone(),
                            function_id: cron_trigger_worker.function_id,
                            function: cron_trigger_worker.function.clone(),
                        }),
                    ),
                )
            } else {
                let message_payload = RequestMessagePayload::<serde_yaml::Value> {
                    class: WorkerClass::Ephemeral,
                    worker: WorkerName::CronTrigger.as_ref().to_string(),
                    worker_id,
                    action: MessageAction::Stop,
                    arguments: Vec::new(),
                    callback: None,
                    context: None,
                };
                (
                    id::id().to_string(),
                    OrchestratorMessagePayload::OrchestratorRequestMessagePayload(message_payload),
                )
            };

            Ok::<_, TdError>((message_id, payload))
        })()?;
        Ok((cron_trigger_worker.clone(), message))
    })
    .left_for_next_pass("cron trigger stops", |worker| worker.id.to_string());
    for (worker, (id, payload)) in built {
        messages.push((id, payload));
        kept.push(worker);
    }
    Ok(kept)
}
