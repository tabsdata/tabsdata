//
// Copyright 2026 Tabsdata Inc.
//

use crate::connection_catalog::claims::{claim, settle};
use crate::connection_catalog::due::DueRule;
use crate::connection_catalog::ingest::MetadataRead;
use crate::connection_catalog::{
    ConnectionCatalog, DUE_PAGE, DUE_PAGES, MAX_ENTITIES, MAX_ENTITIES_BYTES, METADATA_GRACE_SECS,
    METADATA_TIMEOUT, STORE_WINDOW_SECS, require_explorer,
};
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_bridge::BridgeProviderHandle;
use td_database::access::{AcrossProjects, DbPool};
use td_database::pool::SystemPool;
use td_error::TdError;
use td_objects::dxo::connection_catalog::MetadataDue;
use td_objects::dxo::crudl::ReadRequest;
use td_objects::types::basic::AtTime;
use td_objects::types::catalog::CatalogConfig;
use td_queries::Queries;
use tracing::warn;

/// Claims the catalog most due a schema re-read for the explorer and hands
/// it the connection with its secrets; none when nothing is due. A
/// connection that cannot be read from its store is stored as a failed
/// read, and the next one is claimed instead. Every catalog the due query
/// answers is due, so one claimed by another caller, or stored as a failed
/// read, is gone from the next page: a full page with none claimed is read
/// again, at most `DUE_PAGES` times. Only the explorer's identity may call
/// it.
#[service_factory]
async fn next_due_metadata(
    catalog: Ctx<ConnectionCatalog>,
    catalog_config: Ctx<CatalogConfig>,
    bridge: Ctx<BridgeProviderHandle>,
    db: DbPool<AcrossProjects, SystemPool>,
    request: ReadRequest<()>,
) -> Result<Option<MetadataDue>, TdError> {
    let (ctx, ()) = request.into_parts();
    let grant = require_explorer(&ctx)?;
    let rule = DueRule::new(catalog_config.refresh_interval);
    for _ in 0..DUE_PAGES {
        let now = AtTime::now();
        let bounds = rule.query_bounds(&now);
        let candidates = {
            let mut conn = db.read().await?;
            conn.get(grant)
                .connection_catalogs()
                .due(
                    &now,
                    &bounds.retried_before,
                    &bounds.landed_before,
                    bounds.read_before.as_ref(),
                    DUE_PAGE,
                )
                .await?
        };
        let full = candidates.len() as u64 == DUE_PAGE;
        for row in candidates {
            let (project, connection_id) = (row.project_id, row.connection_id);
            let project_db = db.in_project(&project);
            let Some((names, claimed)) =
                claim(&project_db, grant, &connection_id, &rule, &AtTime::now()).await?
            else {
                continue;
            };
            match bridge
                .connection_store()
                .fetch_hydrated(&project, &connection_id)
                .await
            {
                Ok(connection) => {
                    return Ok(Some(MetadataDue {
                        project_id: project,
                        connection_id,
                        claim: claimed,
                        connection: connection.connection,
                        secrets: connection.secrets,
                        known_schema_hash: names.schema_hash,
                        max_entities: MAX_ENTITIES,
                        max_entities_bytes: MAX_ENTITIES_BYTES,
                        timeout_seconds: METADATA_TIMEOUT.as_secs(),
                        grace_seconds: METADATA_GRACE_SECS,
                        store_window_seconds: STORE_WINDOW_SECS,
                    }));
                }
                Err(e) => {
                    warn!(%connection_id, "cannot read the connection to explore it: {e}");
                    let unreadable = MetadataRead::failed(
                        "connection_unreadable",
                        "the connection could not be read from its store",
                    );
                    settle(&project_db, grant, &connection_id, &claimed, unreadable).await?;
                    catalog.stored.notify();
                }
            }
        }
        if !full {
            break;
        }
    }
    Ok(None)
}
