//
// Copyright 2026 Tabsdata Inc.
//

use crate::connection_catalog::explorer::{CALL_GRACE, CheckCall, ExplorerError};
use crate::connection_catalog::ingest::{CheckRead, write_check};
use crate::connection_catalog::{
    CHECK_TIMEOUT, ConnectionCatalog, MAX_RESULT_BYTES, OUTCOME_ENVELOPE_BYTES, explorer_error,
    rate_limited, require_developer, resolve_catalog,
};
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_authz::AuthzContext;
use td_bridge::BridgeProviderHandle;
use td_database::access::{DbPool, InProject};
use td_error::TdError;
use td_objects::dxo::collection::CollectionParam;
use td_objects::dxo::connection_catalog::{ConnectionCatalogDBWithNames, ConnectionCheck};
use td_objects::dxo::crudl::{CreateRequest, WithinProject};
use td_objects::types::basic::AtTime;
use td_queries::Queries;

/// Checks the connection now and stamps its catalog; a connection the check
/// could not reach is answered as such, not as an error. `DevelopProject`,
/// like every explorer call but a maintainer's sample. The explorer is
/// called with no database connection or lock held.
#[service_factory]
async fn check_connection(
    authz: Ctx<AuthzContext>,
    catalog: Ctx<ConnectionCatalog>,
    bridge: Ctx<BridgeProviderHandle>,
    db: DbPool<InProject>,
    request: WithinProject<CreateRequest<(), CollectionParam>>,
) -> Result<ConnectionCheck, TdError> {
    let (project, request) = request.into_parts();
    let (ctx, param, ()) = request.into_parts();

    let (names, grant) = {
        let mut conn = db.read().await?;
        let grant = require_developer(&authz, &mut conn, &ctx, &project, "checks").await?;
        (resolve_catalog(conn.get(grant), &param).await?, grant)
    };

    let explorer = catalog
        .explorer
        .as_ref()
        .ok_or(ExplorerError::Unconfigured)?;
    catalog.limiter.admit(&ctx.user_id).map_err(rate_limited)?;
    let connection = bridge
        .connection_store()
        .fetch_hydrated(&project, &names.connection_id)
        .await?;
    let answer = explorer
        .check(
            &CheckCall {
                connection: &connection.connection,
                secrets: &connection.secrets,
                timeout_seconds: CHECK_TIMEOUT.as_secs(),
                grace_seconds: CALL_GRACE.as_secs(),
            },
            MAX_RESULT_BYTES + OUTCOME_ENVELOPE_BYTES,
        )
        .await
        .map_err(explorer_error)?;
    let check = CheckRead::of(&answer)?;

    let now = AtTime::now();
    let mut trx = db.lock_project().begin().await?;
    let conn = trx.get(grant);
    let names: ConnectionCatalogDBWithNames = conn.fetch_one(&names.connection_id).await?;
    let written = write_check(conn, &names, &check, &now).await?;
    trx.commit().await?;
    Ok(ConnectionCheck {
        connection_id: names.connection_id,
        collection: names.collection,
        check_status: written.check_status,
        check_error: written.check_error,
        checked_on: written.checked_on,
    })
}
