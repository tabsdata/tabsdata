//
// Copyright 2026 Tabsdata Inc.
//

use td_bridge::Orchestrator;
use td_database::access::LockInstant;
use td_error::TdError;
use td_objects::dxo::worker::WorkerUpdateDB;

/// The status of trigger workers whose stop was queued. A kubernetes stop is
/// put-and-forget: the gateway never calls the stop responder, so the worker is
/// `Stopped` at once, and recovery covers a deletion that never lands.
pub fn stop_worker_update(
    orchestrator: Orchestrator,
    at: LockInstant,
) -> Result<WorkerUpdateDB, TdError> {
    match orchestrator {
        Orchestrator::Kubernetes => Ok(WorkerUpdateDB::stopped(at)),
        Orchestrator::Supervisor => Ok(WorkerUpdateDB::stop_requested()),
    }
}
