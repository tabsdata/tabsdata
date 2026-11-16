//
// Copyright 2026 Tabsdata Inc.
//

use std::sync::Arc;
use td_authz::rbac::AuthzRegistry;
use td_authz::security::representability::check_representability;
use td_database::access::{DbPool, Global, Grant};
use td_error::{TdError, td_error};
use tracing::{error, info};

#[td_error]
pub enum AuthzBootstrapError {
    #[error(
        "Cannot start in 'simple' security mode: the current RBAC configuration is not \
         representable on the Simple surface. Revert the offending configuration or start in \
         'rbac' security mode. Offending rows ({count}):\n{reasons}"
    )]
    NotRepresentable { count: usize, reasons: String } = 5002,
}

/// Build the [`AuthzRegistry`] and, in `simple` security mode, verify the RBAC
/// configuration is representable on the Simple surface.
pub async fn enable(
    pools: &DbPool<Global>,
    simple_mode: bool,
) -> Result<Arc<AuthzRegistry>, TdError> {
    if simple_mode {
        ensure_representable(pools).await?;
    } else {
        info!("Security mode 'rbac': RBAC management endpoints enabled");
    }

    Ok(Arc::new(AuthzRegistry::default()))
}

/// Simple Security Mode requires the current RBAC configuration to be
/// representable on the flat Simple surface; refuse to start otherwise and list
/// the offending rows so the operator can revert or boot in `rbac` mode.
async fn ensure_representable(pools: &DbPool<Global>) -> Result<(), TdError> {
    let mut conn = pools.read().await?;
    let reasons =
        check_representability(conn.get(Grant::asserted("authz representability check"))).await?;
    if reasons.is_empty() {
        info!("Security mode 'simple': RBAC configuration is representable");
        Ok(())
    } else {
        let detail = reasons
            .iter()
            .map(|reason| format!("  - {reason}"))
            .collect::<Vec<_>>()
            .join("\n");
        error!(
            "Cannot start in 'simple' security mode; RBAC configuration is not representable:\n{detail}"
        );
        Err(AuthzBootstrapError::NotRepresentable {
            count: reasons.len(),
            reasons: detail,
        })?
    }
}
