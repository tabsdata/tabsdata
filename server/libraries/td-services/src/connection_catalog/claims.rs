//
// Copyright 2026 Tabsdata Inc.
//

//! The explorer's schema reads: a due catalog is claimed for it, and the
//! outcome it reads is stored against that claim. Both run under the
//! project lock, so two callers never claim the same catalog, and a claim
//! is the instant it stamps as `metadata_attempted_on`, which a later claim
//! replaces. A claim counts a failure until its outcome is stored, so a
//! read that never reports backs off like any failure, unless a re-read
//! asked for is still pending: that one is handed out again once the read
//! can no longer be in flight.

use crate::connection_catalog::due::{DueRule, DueState};
use crate::connection_catalog::ingest::{MetadataRead, write_metadata_read};
use td_database::access::{DbPool, Grant, InProject};
use td_database::pool::ServingPool;
use td_error::TdError;
use td_objects::dxo::connection_catalog::{CatalogClaimWriteDB, ConnectionCatalogDBWithNames};
use td_objects::types::basic::{
    AtTime, ConnectionCatalogId, ConnectionId, MetadataAttemptedOn, MetadataFailures,
    MetadataInFlight,
};
use td_queries::Queries;

/// Claims `connection_id`'s catalog if it is still due at `now`.
pub(crate) async fn claim<P: ServingPool>(
    db: &DbPool<InProject, P>,
    grant: Grant,
    connection_id: &ConnectionId,
    rule: &DueRule,
    now: &AtTime,
) -> Result<Option<(ConnectionCatalogDBWithNames, MetadataAttemptedOn)>, TdError> {
    let mut trx = db.lock_project().begin().await?;
    let conn = trx.get(grant);
    let names: Option<ConnectionCatalogDBWithNames> = conn.fetch_optional(connection_id).await?;
    let Some(names) =
        names.filter(|names| rule.is_due(&DueState::from(names), now.timestamp_millis()))
    else {
        return Ok(None);
    };
    let claim = MetadataAttemptedOn::try_from(*now)?;
    conn.upsert(&CatalogClaimWriteDB {
        id: ConnectionCatalogId::default(),
        connection_id: names.connection_id,
        collection_id: names.collection_id,
        kind: names.kind.clone(),
        metadata_attempted_on: claim,
        metadata_failures: MetadataFailures::try_from(*names.metadata_failures + 1)?,
        metadata_in_flight: MetadataInFlight::TRUE,
    })
    .await?;
    trx.commit().await?;
    Ok(Some((names, claim)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Settled {
    Stored,
    /// The connection was deleted.
    Gone,
    /// The catalog was not claimed with this claim, or was claimed again.
    Unclaimed,
}

/// Stores `read` as the outcome of `claim`; storing it again is harmless.
pub(crate) async fn settle<P: ServingPool>(
    db: &DbPool<InProject, P>,
    grant: Grant,
    connection_id: &ConnectionId,
    claim: &MetadataAttemptedOn,
    read: MetadataRead,
) -> Result<Settled, TdError> {
    let now = AtTime::now();
    let mut trx = db.lock_project().begin().await?;
    let conn = trx.get(grant);
    let names: Option<ConnectionCatalogDBWithNames> = conn.fetch_optional(connection_id).await?;
    let Some(names) = names else {
        return Ok(Settled::Gone);
    };
    if names.metadata_attempted_on.as_ref() != Some(claim) {
        return Ok(Settled::Unclaimed);
    }
    if write_metadata_read(conn, &names, read, claim, &now).await? {
        conn.connection_catalogs()
            .text_changed(&names.connection_id)
            .await?;
    }
    trx.commit().await?;
    Ok(Settled::Stored)
}
