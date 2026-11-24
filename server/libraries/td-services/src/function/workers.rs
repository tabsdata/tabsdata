//
// Copyright 2026 Tabsdata Inc.
//

//! A function version's cron and stage workers: the previous version's stop,
//! the new version's start. Workers are not versioned rows, so they sit beside
//! the SCD2 engine rather than in it.

use std::collections::HashMap;
use td_bridge::BridgeProviderHandle;
use td_bridge::validator::WorkloadDefinition;
use td_database::access::{
    AccessMode, Holds, InProject, LockInstant, ProjectLock, SeesProjectRows,
};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::{ApiError, TdError, api_error};
use td_objects::dxo::function::FunctionInsertDB;
use td_objects::dxo::worker::{WorkerDB, WorkerInsertDB};
use td_objects::machine::Event;
use td_objects::types::basic::{
    FunctionVersionId, WorkerConfig, WorkerId, WorkerStatus, WorkerType, WorkerTypeDto,
};
use td_objects::{and, or};
use td_queries::{Queries, WorkerCommand};
use tracing::{debug, error};

pub fn validate_workers(
    bridge: &BridgeProviderHandle,
    workers: &Option<HashMap<WorkerTypeDto, WorkerConfig>>,
) -> Result<(), TdError> {
    let (Some(validator), Some(workers)) = (bridge.workload_validator(), workers) else {
        return Ok(());
    };
    for (worker_type, worker_config) in workers {
        validator.validate(&WorkloadDefinition {
            worker_type,
            worker_config,
        })?;
    }
    Ok(())
}

pub async fn register_workers(
    conn: &mut DomainConnection<Apiserver, InProject, impl Holds<ProjectLock>>,
    function: &FunctionInsertDB,
    previous_function_version_id: &Option<FunctionVersionId>,
    new_workers: &Option<HashMap<WorkerTypeDto, WorkerConfig>>,
    at: LockInstant,
) -> Result<(), TdError> {
    stop_current_workers(conn, previous_function_version_id, at).await?;
    let workers = build_workers(conn, function, previous_function_version_id, new_workers).await?;
    conn.chunked().insert(&workers).await?;
    Ok(())
}

pub async fn stop_current_workers<M: Holds<ProjectLock>>(
    conn: &mut DomainConnection<Apiserver, InProject, M>,
    function_version_id: &Option<FunctionVersionId>,
    at: LockInstant,
) -> Result<(), TdError> {
    if let Some(function_version_id) = function_version_id {
        // Function-runner workers cannot be stopped here.
        let to_stop = and!(
            function_version_id,
            or!(WorkerType::CronTrigger, WorkerType::StageTrigger),
        );
        let workers = conn.fetch_all::<WorkerDB>(to_stop).await?;
        let stopped = stop_triggers(conn, &workers, at).await?;
        debug!(
            function_version_id = %function_version_id,
            stopped,
            "Stopped the previous version's triggers"
        );
    }

    Ok(())
}

/// Stops cron and stage `workers`: halts those never started, and schedules
/// the stop of those whose workload may still exist; the rest are stopping
/// or stopped already.
pub async fn stop_triggers<M: Holds<ProjectLock>>(
    conn: &mut DomainConnection<Apiserver, InProject, M>,
    workers: &[WorkerDB],
    at: LockInstant,
) -> Result<u64, TdError> {
    let admitted = |event: &Event<WorkerStatus>| -> Vec<(WorkerId, WorkerStatus)> {
        workers
            .iter()
            .filter(|w| event.admits(&w.status))
            .map(|w| (w.id.clone(), w.status))
            .collect()
    };
    let unstarted = admitted(&WorkerStatus::HALT);
    let started: Vec<_> = admitted(&WorkerStatus::STOP)
        .into_iter()
        .filter(|(_, status)| !WorkerStatus::HALT.admits(status))
        .collect();
    let halted = conn
        .workers()
        .apply(WorkerCommand::Halt(at), &unstarted)
        .await?;
    let stopping = conn.workers().apply(WorkerCommand::Stop, &started).await?;
    Ok(halted + stopping)
}

pub async fn build_workers<S: SeesProjectRows, M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    function: &FunctionInsertDB,
    function_version_id: &Option<FunctionVersionId>,
    new: &Option<HashMap<WorkerTypeDto, WorkerConfig>>,
) -> Result<Vec<WorkerInsertDB>, TdError> {
    let new_worker =
        |worker_type: WorkerType, worker_config: Option<WorkerConfig>| WorkerInsertDB {
            id: WorkerId::new(),
            collection_id: function.collection_id,
            execution_id: None,
            transaction_id: None,
            physical_function_run_id: None,
            function_version_id: function.id.clone(),
            started_on: None,
            ended_on: None,
            status: WorkerStatus::Scheduled,
            worker_type,
            worker_enabled: function.enabled,
            worker_config,
        };
    let mut new_workers = vec![];
    if let Some(new) = new {
        match new.len() {
            0 => {
                debug!("No workers specified.");
            }
            1 => {
                for (worker_type, worker_config) in new {
                    let worker_db =
                        new_worker(worker_type.clone().into(), Some(worker_config.clone()));
                    new_workers.push(worker_db);
                    debug!(worker_type = %worker_type, "function.register: new worker created");
                }
            }
            _ => {
                error!("Multiple workers specified. This is not supported.");
                Err(api_error!(
                    ApiError::InputError,
                    "Multiple workers are not supported."
                ))?
            }
        }
    } else if let Some(function_version_id) = function_version_id {
        // No worker info in the request: carry the previous version's forward.
        let to_recreate = and!(
            function_version_id,
            or!(WorkerType::CronTrigger, WorkerType::StageTrigger),
        );
        let current_workers = conn.fetch_all::<WorkerDB>(to_recreate).await?;
        for worker in current_workers {
            let worker_db = new_worker(worker.worker_type, worker.worker_config.clone());
            new_workers.push(worker_db);
        }
    }

    debug!("Created {} new workers.", new_workers.len());
    Ok(new_workers)
}
