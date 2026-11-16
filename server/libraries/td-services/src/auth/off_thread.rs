//
// Copyright 2026 Tabsdata Inc.
//

use crate::auth::AuthError;
use td_error::TdError;

/// Runs a password hash or check on a blocking thread, before any unit of
/// work opens: it is slow by design, and inside a unit it would hold the
/// unit's connection and locks for as long as it takes.
pub async fn off_thread<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, TdError> + Send + 'static,
) -> Result<T, TdError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| TdError::from(AuthError::InternalError(e.to_string())))?
}
