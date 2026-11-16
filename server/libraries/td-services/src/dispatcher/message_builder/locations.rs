//
// Copyright 2026 Tabsdata Inc.
//

use td_error::TdError;
use td_objects::dxo::worker_input::location::Location;
use td_objects::types::basic::EnvPrefix;
use td_storage::{SPath, Storage};

/// Resolves `path` through `storage` into the worker-facing `Location`.
pub(crate) fn build_external_location(
    storage: &Storage,
    path: &SPath,
) -> Result<(Location, EnvPrefix), TdError> {
    let (external_path, mount_def) = storage.to_external_uri(path)?;
    let env_prefix = EnvPrefix::try_from(mount_def.id.as_str())?;
    let location = Location {
        uri: external_path,
        env_prefix: Some(env_prefix.clone()),
    };
    Ok((location, env_prefix))
}
