//
// Copyright 2026 Tabsdata Inc.
//

use td_error::TdError;
use td_objects::dxo::worker::{WorkerDB, WorkerDBWithNames, WorkerInsertDB};
use td_objects::dxo::worker_input::cron::{CronInfo, CronInput};
use td_objects::types::basic::{AtTime, WorkerConfig};

/// A cron trigger's `request.yaml`, from the worker row alone: its identity
/// and its cron `config`. It carries no `task`: the pod gets its trigger from
/// its environment.
pub(crate) fn build_cron_input(worker: WorkerDBWithNames) -> Result<CronInput, TdError> {
    let WorkerDBWithNames {
        base:
            WorkerDB {
                base:
                    WorkerInsertDB {
                        id,
                        collection_id,
                        function_version_id,
                        worker_config,
                        ..
                    },
                ..
            },
        collection,
        function,
        ..
    } = worker;
    let info = CronInfo {
        worker_id: id,
        collection_id,
        collection: collection.name()?,
        function_version_id,
        function,
        scheduled_on: AtTime::now(),
        config: WorkerConfig::serialize(&worker_config)?,
    };
    Ok(CronInput { info })
}
