//
// Copyright 2026 Tabsdata Inc.
//

use td_database::access::{Holds, InProject, ProjectLock};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::TdError;
use td_objects::dxo::connection_catalog::{
    CatalogRefreshRequestWriteDB, ConnectionCatalogDBWithNames,
};
use td_objects::types::basic::{AtTime, ConnectionCatalogId, ConnectionId, RefreshRequestedOn};
use td_queries::Queries;

/// Asks for a schema re-read of `connection_id` at `now`: its catalog is
/// due, past any failure backoff, until a read claimed after it is stored.
/// A connection whose collection is gone has nothing to ask for.
pub(crate) async fn request_refresh<M: Holds<ProjectLock>>(
    conn: &mut DomainConnection<Apiserver, InProject, M>,
    connection_id: &ConnectionId,
    now: &AtTime,
) -> Result<(), TdError> {
    let names: Option<ConnectionCatalogDBWithNames> = conn.fetch_optional(connection_id).await?;
    if let Some(names) = names {
        conn.upsert(&CatalogRefreshRequestWriteDB {
            id: ConnectionCatalogId::default(),
            connection_id: names.connection_id,
            collection_id: names.collection_id,
            kind: names.kind,
            refresh_requested_on: RefreshRequestedOn::try_from(*now)?,
        })
        .await?;
    }
    Ok(())
}
