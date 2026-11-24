//
// Copyright 2026 Tabsdata Inc.
//

//! The connection catalog: what the connection explorer found in each
//! connection, and the calls that ask it. The apiserver sends the explorer
//! the connection with its secrets on every call.
//!
//! A check and a sample are calls answered in the same request; a sample's
//! rows are never stored, and every sample served is audit-logged. Schema
//! re-reads are the explorer's: it asks for the next catalog due one, which
//! is claimed for it, reads the schema and posts the outcome back, which is
//! written under the project lock (see [`claims`] and [`due`]). The
//! apiserver starts no read itself: creating or changing a connection, or
//! refreshing it, only asks for one. Every change to a catalog's texts
//! gives it a new `text_revision`, which a derived index follows.

mod claims;
mod due;
mod explorer;
mod ingest;
mod limits;
mod outcome;
pub(crate) mod refresh_request;
pub(crate) mod services;
mod stored;

use crate::collection::services::connection::{ensure_connectable, require_connection_id};
use std::time::Duration;
use td_authz::AuthzContext;
use td_authz::identity::EXPLORER;
use td_authz::rbac::{DevelopProject, MaintainCatalog, Project};
use td_database::access::{AccessMode, Gated, Grant, InProject};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::{ApiError, TdError, api_error};
use td_objects::dxo::collection::{CollectionDB, CollectionParam};
use td_objects::dxo::connection_catalog::ConnectionCatalogDBWithNames;
use td_objects::dxo::crudl::RequestContext;
use td_objects::types::basic::ProjectId;
use td_queries::Queries;

pub use explorer::{Explorer, ExplorerError};
pub use limits::CallLimiter;
pub use stored::StoredReads;

pub(crate) const CALLS_PER_MINUTE: u32 = 30;

/// The entities a catalog keeps; a metadata read past it keeps the first by
/// fqn and says `truncated`.
pub(crate) const MAX_ENTITIES: usize = 20_000;
/// What a metadata read may spend per entity on average; the explorer drops
/// the last entities by fqn (and says `truncated`) past the budget.
pub(crate) const ENTITY_BYTES: usize = 4 * 1024;
/// The entities' byte budget the explorer is sent: about 78 MiB.
pub(crate) const MAX_ENTITIES_BYTES: usize = MAX_ENTITIES * ENTITY_BYTES;
/// The outcome envelope, on top of its result.
const OUTCOME_ENVELOPE_BYTES: usize = 64 * 1024;
/// The most the outcome of a schema read the explorer posts may take: the
/// entities' budget plus the envelope.
pub const MAX_METADATA_ANSWER_BYTES: usize = MAX_ENTITIES_BYTES + OUTCOME_ENVELOPE_BYTES;

/// The entities one sample may read.
pub(crate) const MAX_SAMPLE_ENTITIES: usize = 10;
pub(crate) const MAX_SAMPLE_BYTES: usize = 1024 * 1024;
/// The most a check result, or a sample, may take as sent; past it the call
/// fails unread. Twice a sample's cap: the explorer counts rows in the form it
/// sends, but not a single sample's column names.
const MAX_RESULT_BYTES: usize = 2 * MAX_SAMPLE_BYTES;
/// How long the explorer lets each call, or schema read, take; sent to it
/// with each.
pub(crate) const CHECK_TIMEOUT: Duration = Duration::from_secs(20);
pub(crate) const METADATA_TIMEOUT: Duration = Duration::from_secs(90);
pub(crate) const SAMPLE_TIMEOUT: Duration = Duration::from_secs(30);
/// The longest a catalog read or a refresh waits for a re-read, under the
/// request timeout.
pub(crate) const MAX_WAIT_SECS: u64 = 55;

/// The due catalogs one next-due call reads at a time, and the pages it reads
/// before answering that none is due.
pub(crate) const DUE_PAGE: u64 = 8;
pub(crate) const DUE_PAGES: usize = 4;

pub(crate) const MAX_BACKOFF: Duration = Duration::from_secs(7 * 24 * 3600);
/// The longest a claimed schema read can still be in flight: the explorer's
/// timeout, its grace for a read it cut short, and the window it stores the
/// outcome in. It keeps a read in flight from being handed out a second time
/// while a re-read asked for is pending, which does not wait out the failure
/// backoff.
pub(crate) const MAX_READ_IN_FLIGHT: Duration =
    Duration::from_secs(METADATA_TIMEOUT.as_secs() + METADATA_GRACE_SECS + STORE_MARGIN_SECS);
/// What the explorer lets a schema read take past its timeout, sent with
/// each, before it kills the worker.
pub(crate) const METADATA_GRACE_SECS: u64 = 20;
/// The explorer's window to store a read's outcome once the read ends,
/// retries included; sent with each read.
pub(crate) const STORE_WINDOW_SECS: u64 = 75;
/// The store window and the last store it lets start.
const STORE_MARGIN_SECS: u64 = 80;
const _: () = assert!(STORE_WINDOW_SECS < STORE_MARGIN_SECS);

pub struct ConnectionCatalog {
    pub limiter: CallLimiter,
    pub stored: StoredReads,
    /// Where the connections are explored; none configured, nothing is.
    pub explorer: Option<Explorer>,
}

impl Default for ConnectionCatalog {
    fn default() -> Self {
        Self {
            limiter: CallLimiter::new(CALLS_PER_MINUTE),
            stored: StoredReads::default(),
            explorer: None,
        }
    }
}

/// The explorer's routes are its identity's alone.
pub fn require_explorer(context: &RequestContext) -> Result<Grant, TdError> {
    if context.user_id == EXPLORER.user_id() {
        Ok(Grant::asserted("connection_explorer service-identity gate"))
    } else {
        Err(api_error!(
            ApiError::Forbidden,
            "the schema read routes are restricted to the connection explorer"
        ))
    }
}

/// Requires `DevelopProject`; `MaintainCatalog` alone is told it `refused`
/// no connections.
pub(crate) async fn require_developer(
    authz: &AuthzContext,
    conn: &mut impl Gated<Apiserver>,
    context: &RequestContext,
    project: &ProjectId,
    refused: &str,
) -> Result<Grant, TdError> {
    let grant = authz
        .require::<Project, (DevelopProject, MaintainCatalog)>(conn, context, project)
        .await?;
    if !authz
        .satisfies::<Project, DevelopProject>(conn, context, project)
        .await?
    {
        return Err(api_error!(
            ApiError::Forbidden,
            "maintain_catalog {refused} no connections"
        ));
    }
    Ok(grant)
}

/// The connection of a source/destination collection, with its catalog view
/// row (defaults until the first explorer call lands).
pub(crate) async fn resolve_catalog<M: AccessMode>(
    conn: &mut DomainConnection<Apiserver, InProject, M>,
    param: &CollectionParam,
) -> Result<ConnectionCatalogDBWithNames, TdError> {
    let collection: CollectionDB = conn.scd2().fetch_one(&param.collection).await?;
    ensure_connectable(&collection)?;
    let connection_id = require_connection_id(&collection)?;
    Ok(conn.fetch_one(&connection_id).await?)
}

pub(crate) fn rate_limited(retry_after: Duration) -> TdError {
    let seconds = (retry_after.as_secs() + u64::from(retry_after.subsec_nanos() > 0)).max(1);
    api_error!(
        ApiError::Any(429),
        "rate_limited: too many connection calls, retry after {seconds}s"
    )
    .with_retry_after(Duration::from_secs(seconds))
}

pub(crate) fn explorer_error(error: ExplorerError) -> TdError {
    match error {
        ExplorerError::Busy(seconds) => {
            TdError::from(error).with_retry_after(Duration::from_secs(seconds))
        }
        error => TdError::from(error),
    }
}

pub(crate) fn entity_not_in_catalog(fqn: &str) -> TdError {
    api_error!(
        ApiError::NotFound,
        "entity_not_in_catalog: '{fqn}' is not in the catalog; refresh the connection first"
    )
}
