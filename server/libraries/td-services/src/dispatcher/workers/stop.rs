//
// Copyright 2026 Tabsdata Inc.
//

use td_bridge::Orchestrator;
use td_database::access::LockInstant;
use td_queries::WorkerCommand;

/// The command for trigger workers whose stop was queued. A kubernetes stop is
/// put-and-forget: the gateway never calls the stop responder, so the worker
/// is `Stopped` at once, and recovery covers a deletion that never lands.
pub fn stop_worker_command(orchestrator: Orchestrator, at: LockInstant) -> WorkerCommand {
    match orchestrator {
        Orchestrator::Kubernetes => WorkerCommand::Stopped(at),
        Orchestrator::Supervisor => WorkerCommand::StopSent,
    }
}
