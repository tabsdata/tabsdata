//
// Copyright 2026 Tabsdata Inc.
//

use super::build_external_location;
use td_database::access::{AccessMode, SeesProjectRows};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::{ApiError, TdError, api_error};
use td_objects::dxo::worker::{WorkerDB, WorkerDBWithNames, WorkerInsertDB};
use td_objects::dxo::worker_input::stream::{StreamerInfo, StreamerInput};
use td_objects::types::basic::AtTime;
use td_queries::Queries;
use td_storage::Storage;
use td_storage::location::StorageLocation;

/// A stage trigger's `request.yaml`: its identity and its bundle and stage
/// locations. It carries no callbacks: the streamer reads them from its
/// environment.
pub(crate) async fn build_streamer_input<S: SeesProjectRows, M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    storage: &Storage,
    worker: WorkerDBWithNames,
) -> Result<StreamerInput, TdError> {
    let WorkerDBWithNames {
        base:
            WorkerDB {
                base:
                    WorkerInsertDB {
                        id,
                        collection_id,
                        function_version_id,
                        ..
                    },
                project_id,
                ..
            },
        collection,
        function_id,
        function,
        project,
        ..
    } = worker;
    let f = conn
        .logical_runs()
        .with_bundle_base_path(std::slice::from_ref(&function_version_id))
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| {
            api_error!(
                ApiError::InternalError,
                "stage trigger worker [{}] references unknown function_version_id {}",
                id,
                function_version_id
            )
        })?;

    let storage_location = StorageLocation::from(&f.storage_version);

    let (path, _) = storage_location
        .builder(&f.bundle_base_path)
        .collection(&f.collection_id)
        .function(&f.bundle_id)
        .build()?;
    let (function_bundle, _) = build_external_location(storage, &path)?;

    // The function's own stamped stage_base_path, so the stage doesn't move
    // when the collection's base_path changes.
    let (path, _) = storage_location
        .builder(&f.stage_base_path)
        .collection(&f.collection_id)
        .stage(&f.stage_id)
        .build()?;
    let (function_stage, _) = build_external_location(storage, &path)?;

    let project = project
        .ok_or_else(|| {
            api_error!(
                ApiError::InternalError,
                "stage trigger worker [{}] references unknown project {}",
                id,
                project_id
            )
        })?
        .name()?;

    let info = StreamerInfo {
        project_id,
        project,
        collection_id,
        collection: collection.name()?,
        function_id,
        function,
        function_version_id,
        function_defined_on: f.interval.valid_from.into(),
        function_bundle,
        function_stage,
        worker_id: id,
        scheduled_on: AtTime::now(),
    };
    Ok(StreamerInput { info })
}
