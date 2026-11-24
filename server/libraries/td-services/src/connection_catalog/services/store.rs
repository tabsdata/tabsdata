//
// Copyright 2026 Tabsdata Inc.
//

use crate::connection_catalog::claims::{Settled, settle};
use crate::connection_catalog::ingest::MetadataRead;
use crate::connection_catalog::{ConnectionCatalog, require_explorer};
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_database::access::{AcrossProjects, DbPool};
use td_database::pool::SystemPool;
use td_error::{ApiError, TdError, api_error};
use td_objects::dxo::connection_catalog::{
    ConnectionCatalogDBWithNames, ConnectionIdParam, MetadataClaimParams, MetadataOutcome,
};
use td_objects::dxo::crudl::UpdateRequest;
use td_queries::Queries;
use tokio::task::spawn_blocking;

/// Stores the outcome of the schema read claimed as `claim` under the
/// project lock, and wakes the requests of this process waiting on it.
/// Storing it again is harmless. Only the explorer's identity may call it.
#[service_factory]
async fn store_metadata(
    catalog: Ctx<ConnectionCatalog>,
    db: DbPool<AcrossProjects, SystemPool>,
    request: UpdateRequest<MetadataOutcome, (ConnectionIdParam, MetadataClaimParams)>,
) -> Result<(), TdError> {
    let (ctx, (param, claim), outcome) = request.into_parts();
    let grant = require_explorer(&ctx)?;
    let gone = || {
        api_error!(
            ApiError::NotFound,
            "connection_gone: connection '{}' no longer exists",
            param.connection
        )
    };
    let names: Option<ConnectionCatalogDBWithNames> = {
        let mut conn = db.read().await?;
        conn.get(grant).fetch_optional(&param.connection).await?
    };
    let names = names.ok_or_else(gone)?;
    let read = spawn_blocking(move || MetadataRead::of(outcome.0))
        .await
        .map_err(|e| api_error!(ApiError::InternalError, "metadata parse task failed: {e}"))?;
    let settled = settle(
        &db.in_project(&names.project_id),
        grant,
        &param.connection,
        &claim.claim,
        read,
    )
    .await?;
    match settled {
        Settled::Stored => {
            catalog.stored.notify();
            Ok(())
        }
        Settled::Gone => Err(gone()),
        Settled::Unclaimed => Err(api_error!(
            ApiError::Any(409),
            "not_claimed: connection '{}' is not claimed as {}",
            param.connection,
            *claim.claim
        )),
    }
}
