//
// Copyright 2026 Tabsdata Inc.
//

use crate::connection_catalog::{ConnectionCatalog, MAX_WAIT_SECS, resolve_catalog};
use std::time::Duration;
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_authz::AuthzContext;
use td_authz::rbac::{MaintainCatalog, Project, ViewProject};
use td_database::access::{DbPool, Grant, InProject};
use td_error::TdError;
use td_objects::FromDao;
use td_objects::dxo::collection::CollectionParam;
use td_objects::dxo::connection_catalog::{
    CatalogWaitParams, ConnectionCatalogDBWithNames, ConnectionCatalogRead,
};
use td_objects::dxo::crudl::{ReadRequest, WithinProject};
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

/// Answers what the catalog holds now; `?wait=N` (at most 55 s) holds the
/// answer until a re-read asked for is stored. No connection is held while
/// waiting.
#[service_factory]
async fn read_connection_catalog(
    authz: Ctx<AuthzContext>,
    catalog: Ctx<ConnectionCatalog>,
    db: DbPool<InProject>,
    request: WithinProject<ReadRequest<(CollectionParam, CatalogWaitParams)>>,
) -> Result<ConnectionCatalogRead, TdError> {
    let (project, request) = request.into_parts();
    let (ctx, (param, wait)) = request.into_parts();
    let stored = catalog.stored.subscribe();
    let (names, grant) = {
        let mut conn = db.read().await?;
        let grant = authz
            .require::<Project, (ViewProject, MaintainCatalog)>(&mut conn, &ctx, &project)
            .await?;
        (resolve_catalog(conn.get(grant), &param).await?, grant)
    };
    answer(&catalog, stored, &db, grant, &param, names, &wait).await
}

/// The catalog read, once a re-read asked for is stored or `wait` is up,
/// read again on every store of this process. `stored` is subscribed to
/// before `names` is read, so no store in between is missed.
pub(super) async fn answer(
    catalog: &ConnectionCatalog,
    mut stored: watch::Receiver<u64>,
    db: &DbPool<InProject>,
    grant: Grant,
    param: &CollectionParam,
    mut names: ConnectionCatalogDBWithNames,
    wait: &CatalogWaitParams,
) -> Result<ConnectionCatalogRead, TdError> {
    let wait = (*wait.wait.unwrap_or_default()).max(0) as u64;
    let deadline = Instant::now() + Duration::from_secs(wait.min(MAX_WAIT_SECS));
    while wait > 0 && refreshing(catalog, &names) {
        if !matches!(timeout_at(deadline, stored.changed()).await, Ok(Ok(()))) {
            break;
        }
        let mut conn = db.read().await?;
        names = resolve_catalog(conn.get(grant), param).await?;
    }
    let refreshing = refreshing(catalog, &names);
    let mut read = ConnectionCatalogRead::from_dao(names)?;
    read.refreshing = refreshing;
    Ok(read)
}

/// A re-read was asked for and is not stored yet. With no explorer
/// configured none is ever read.
fn refreshing(catalog: &ConnectionCatalog, names: &ConnectionCatalogDBWithNames) -> bool {
    catalog.explorer.is_some() && names.refresh_requested_on.is_some()
}
