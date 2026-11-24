//
// Copyright 2026 Tabsdata Inc.
//

use super::read::answer;
use crate::connection_catalog::explorer::ExplorerError;
use crate::connection_catalog::refresh_request::request_refresh;
use crate::connection_catalog::{
    ConnectionCatalog, rate_limited, require_developer, resolve_catalog,
};
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_authz::AuthzContext;
use td_database::access::{DbPool, InProject};
use td_error::TdError;
use td_objects::dxo::collection::CollectionParam;
use td_objects::dxo::connection_catalog::{
    CatalogWaitParams, ConnectionCatalogDBWithNames, ConnectionCatalogRead,
};
use td_objects::dxo::crudl::{CreateRequest, WithinProject};
use td_objects::types::basic::AtTime;
use td_queries::Queries;

/// Asks for the connection's schema to be read again: the explorer reads it
/// next, past the backoff of a failing one. `?wait=N` (at most 55 s) holds
/// the answer until the read is stored.
#[service_factory]
async fn refresh_connection(
    authz: Ctx<AuthzContext>,
    catalog: Ctx<ConnectionCatalog>,
    db: DbPool<InProject>,
    request: WithinProject<CreateRequest<CatalogWaitParams, CollectionParam>>,
) -> Result<ConnectionCatalogRead, TdError> {
    let (project, request) = request.into_parts();
    let (ctx, param, wait) = request.into_parts();
    let stored = catalog.stored.subscribe();
    let (names, grant) = {
        let mut conn = db.read().await?;
        let grant = require_developer(&authz, &mut conn, &ctx, &project, "refreshes").await?;
        (resolve_catalog(conn.get(grant), &param).await?, grant)
    };

    if catalog.explorer.is_none() {
        return Err(ExplorerError::Unconfigured.into());
    }
    catalog.limiter.admit(&ctx.user_id).map_err(rate_limited)?;
    let names = {
        let mut trx = db.lock_project().begin().await?;
        let conn = trx.get(grant);
        request_refresh(conn, &names.connection_id, &AtTime::now()).await?;
        let names: ConnectionCatalogDBWithNames = conn.fetch_one(&names.connection_id).await?;
        trx.commit().await?;
        names
    };
    answer(&catalog, stored, &db, grant, &param, names, &wait).await
}
