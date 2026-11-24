//
// Copyright 2026 Tabsdata Inc.
//

//! The connection catalog: per-connection check and metadata status and
//! fingerprint (`connection_catalogs`) and the explored entities
//! (`connection_entities`). `connection_catalogs__with_names` shows every
//! connected collection, explored or not.

use crate::dxo::connection::KeyValue;
use crate::types::basic::{
    AtTime, CatalogEntityKind, CatalogSchemaHash, CatalogTruncated, CatalogUpdatedOn,
    CatalogWaitSecs, CheckError, CheckStatus, CheckedOn, CollectionId, CollectionName,
    CollectionType, ConnectionCatalogId, ConnectionEntityId, ConnectionId, ConnectionKind,
    Description, EntityCount, EntityDoc, EntityFqn, FieldCount, FieldNames, IncludeFields,
    MetadataAttemptedOn, MetadataError, MetadataFailures, MetadataInFlight, MetadataOn,
    MetadataStatus, ProjectId, ProjectName, RefreshRequestedOn, SampleRows, TagValue, TextRevision,
    UserTagKey,
};
use crate::types::json::Json;
use sea_query::{Expr, ExprTrait};
use std::collections::BTreeMap;
use ta_objects::sql_condition::SqlCondition;
use ta_objects::{FromDao, HasColumn, SeaValue};
use td_error::TdError;

#[ta_objects::Dao]
#[dao(
    table = "connection_catalogs",
    ops(select),
    project_scoped(unique(ConnectionId))
)]
pub struct ConnectionCatalogDB {
    #[dao(pk)]
    pub id: ConnectionCatalogId,
    pub connection_id: ConnectionId,
    pub project_id: ProjectId,
    pub collection_id: CollectionId,
    pub kind: ConnectionKind,
    pub check_status: CheckStatus,
    pub check_error: Option<CheckError>,
    pub checked_on: Option<CheckedOn>,
    pub schema_hash: Option<CatalogSchemaHash>,
    pub entity_count: EntityCount,
    pub truncated: CatalogTruncated,
    pub metadata_on: Option<MetadataOn>,
    pub metadata_status: MetadataStatus,
    pub metadata_error: Option<MetadataError>,
    pub metadata_attempted_on: Option<MetadataAttemptedOn>,
    pub metadata_failures: MetadataFailures,
    pub metadata_in_flight: MetadataInFlight,
    pub refresh_requested_on: Option<RefreshRequestedOn>,
    pub updated_on: CatalogUpdatedOn,
    pub text_revision: TextRevision,
}

/// A check outcome, creating the catalog row when it has none.
#[ta_objects::Dao]
#[dao(
    table = "connection_catalogs",
    ops(insert, upsert(ConnectionId)),
    project_scoped
)]
pub struct CatalogCheckWriteDB {
    #[dao(pk)]
    pub id: ConnectionCatalogId,
    pub connection_id: ConnectionId,
    pub collection_id: CollectionId,
    pub kind: ConnectionKind,
    pub check_status: CheckStatus,
    pub check_error: Option<CheckError>,
    pub checked_on: CheckedOn,
    pub updated_on: CatalogUpdatedOn,
}

/// A successful metadata read: it connected, so it also stamps the check.
#[ta_objects::Dao]
#[dao(
    table = "connection_catalogs",
    ops(insert, upsert(ConnectionId)),
    project_scoped
)]
pub struct CatalogMetadataWriteDB {
    #[dao(pk)]
    pub id: ConnectionCatalogId,
    pub connection_id: ConnectionId,
    pub collection_id: CollectionId,
    pub kind: ConnectionKind,
    pub check_status: CheckStatus,
    pub check_error: Option<CheckError>,
    pub checked_on: CheckedOn,
    pub schema_hash: CatalogSchemaHash,
    pub entity_count: EntityCount,
    pub truncated: CatalogTruncated,
    pub metadata_on: MetadataOn,
    pub metadata_status: MetadataStatus,
    pub metadata_error: Option<MetadataError>,
    pub metadata_attempted_on: MetadataAttemptedOn,
    pub metadata_failures: MetadataFailures,
    pub metadata_in_flight: MetadataInFlight,
    pub refresh_requested_on: Option<RefreshRequestedOn>,
    pub updated_on: CatalogUpdatedOn,
}

/// A metadata read that found nothing to keep (failed, timed out,
/// unsupported) keeps the last good entities and fingerprint.
#[ta_objects::Dao]
#[dao(
    table = "connection_catalogs",
    ops(insert, upsert(ConnectionId)),
    project_scoped
)]
pub struct CatalogMetadataFailureWriteDB {
    #[dao(pk)]
    pub id: ConnectionCatalogId,
    pub connection_id: ConnectionId,
    pub collection_id: CollectionId,
    pub kind: ConnectionKind,
    pub metadata_status: MetadataStatus,
    pub metadata_error: Option<MetadataError>,
    pub metadata_attempted_on: MetadataAttemptedOn,
    pub metadata_failures: MetadataFailures,
    pub metadata_in_flight: MetadataInFlight,
    pub refresh_requested_on: Option<RefreshRequestedOn>,
    pub updated_on: CatalogUpdatedOn,
}

/// A schema read handed to the explorer: it counts as a failure until its
/// outcome is stored.
#[ta_objects::Dao]
#[dao(
    table = "connection_catalogs",
    ops(insert, upsert(ConnectionId)),
    project_scoped
)]
pub struct CatalogClaimWriteDB {
    #[dao(pk)]
    pub id: ConnectionCatalogId,
    pub connection_id: ConnectionId,
    pub collection_id: CollectionId,
    pub kind: ConnectionKind,
    pub metadata_attempted_on: MetadataAttemptedOn,
    pub metadata_failures: MetadataFailures,
    pub metadata_in_flight: MetadataInFlight,
}

#[ta_objects::Dao]
#[dao(
    table = "connection_catalogs",
    ops(insert, upsert(ConnectionId)),
    project_scoped
)]
pub struct CatalogRefreshRequestWriteDB {
    #[dao(pk)]
    pub id: ConnectionCatalogId,
    pub connection_id: ConnectionId,
    pub collection_id: CollectionId,
    pub kind: ConnectionKind,
    pub refresh_requested_on: RefreshRequestedOn,
}

#[ta_objects::Dao]
#[dao(view = "connection_catalogs__with_names", project_scoped)]
pub struct ConnectionCatalogDBWithNames {
    #[dao(pk)]
    pub connection_id: ConnectionId,
    pub project_id: ProjectId,
    pub collection_id: CollectionId,
    pub kind: ConnectionKind,
    pub check_status: CheckStatus,
    pub check_error: Option<CheckError>,
    pub checked_on: Option<CheckedOn>,
    pub schema_hash: Option<CatalogSchemaHash>,
    pub entity_count: EntityCount,
    pub truncated: CatalogTruncated,
    pub metadata_on: Option<MetadataOn>,
    pub metadata_status: MetadataStatus,
    pub metadata_error: Option<MetadataError>,
    pub metadata_attempted_on: Option<MetadataAttemptedOn>,
    pub metadata_failures: MetadataFailures,
    pub metadata_in_flight: MetadataInFlight,
    pub refresh_requested_on: Option<RefreshRequestedOn>,
    pub text_revision: TextRevision,
    pub collection: CollectionName,
    pub collection_type: CollectionType,
    pub project: ProjectName,
}

#[ta_objects::Dao]
#[dao(table = "connection_entities", ops(insert), project_scoped)]
pub struct ConnectionEntityInsertDB {
    #[dao(pk)]
    pub id: ConnectionEntityId,
    pub connection_id: ConnectionId,
    #[dao(order_by)]
    pub fqn: EntityFqn,
    pub entity_kind: CatalogEntityKind,
    pub field_names: FieldNames,
    pub field_count: FieldCount,
    pub doc: Json<EntityDoc>,
}

#[ta_objects::Dao]
#[dao(
    table = "connection_entities",
    ops(select, delete),
    project_scoped(unique(ConnectionId, EntityFqn))
)]
pub struct ConnectionEntityDB {
    #[dao(flatten)]
    pub base: ConnectionEntityInsertDB,
    pub project_id: ProjectId,
}

/// An entity without its document.
#[ta_objects::Dao]
#[dao(table = "connection_entities", ops(select), project_scoped)]
pub struct ConnectionEntitySummaryDB {
    #[dao(pk)]
    pub id: ConnectionEntityId,
    pub connection_id: ConnectionId,
    pub project_id: ProjectId,
    #[dao(order_by)]
    pub fqn: EntityFqn,
    pub entity_kind: CatalogEntityKind,
    pub field_count: FieldCount,
}

/// The entities of a listed page, to fill in their documents.
pub struct EntitiesIn(pub Vec<ConnectionEntityId>);

impl SqlCondition<ConnectionEntityDB> for EntitiesIn {
    fn resolve(&self) -> sea_query::Condition {
        sea_query::Condition::all().add(
            Expr::col(<ConnectionEntityDB as HasColumn<ConnectionEntityId>>::COL)
                .is_in(self.0.iter().map(|id| id.as_sea_expr())),
        )
    }
}

#[ta_objects::Dto]
#[dto(list(on = ConnectionCatalogDBWithNames))]
pub struct ConnectionSummary {
    #[dto(list(pagination_by = "+"))]
    pub connection_id: ConnectionId,
    #[dto(list(filter))]
    pub project_id: ProjectId,
    #[dto(list(filter, filter_like, order_by))]
    pub project: ProjectName,
    #[dto(list(filter, filter_like, order_by))]
    pub collection: CollectionName,
    #[dto(list(filter, filter_like, order_by))]
    pub kind: ConnectionKind,
    #[dto(list(filter))]
    pub collection_type: CollectionType,
    #[dto(list(filter, order_by))]
    pub check_status: CheckStatus,
    pub checked_on: Option<CheckedOn>,
    #[dto(list(filter, order_by))]
    pub metadata_status: MetadataStatus,
    pub metadata_on: Option<MetadataOn>,
    pub entity_count: EntityCount,
    pub schema_hash: Option<CatalogSchemaHash>,
    pub truncated: CatalogTruncated,
}

impl FromDao for ConnectionSummary {
    type Dao = ConnectionCatalogDBWithNames;

    fn from_dao(dao: ConnectionCatalogDBWithNames) -> Result<Self, TdError> {
        Ok(Self {
            connection_id: dao.connection_id,
            project_id: dao.project_id,
            project: dao.project,
            collection: dao.collection,
            kind: dao.kind,
            collection_type: dao.collection_type,
            check_status: dao.check_status,
            checked_on: dao.checked_on,
            metadata_status: dao.metadata_status,
            metadata_on: dao.metadata_on,
            entity_count: dao.entity_count,
            schema_hash: dao.schema_hash,
            truncated: dao.truncated,
        })
    }
}

#[ta_objects::Dto]
pub struct ConnectionCatalogRead {
    pub connection_id: ConnectionId,
    pub project_id: ProjectId,
    pub project: ProjectName,
    pub collection: CollectionName,
    pub kind: ConnectionKind,
    pub collection_type: CollectionType,
    pub check_status: CheckStatus,
    pub check_error: Option<CheckError>,
    pub checked_on: Option<CheckedOn>,
    pub metadata_status: MetadataStatus,
    pub metadata_error: Option<MetadataError>,
    pub metadata_on: Option<MetadataOn>,
    pub entity_count: EntityCount,
    pub schema_hash: Option<CatalogSchemaHash>,
    pub truncated: CatalogTruncated,
    pub refreshing: bool,
}

impl FromDao for ConnectionCatalogRead {
    type Dao = ConnectionCatalogDBWithNames;

    fn from_dao(dao: ConnectionCatalogDBWithNames) -> Result<Self, TdError> {
        Ok(Self {
            connection_id: dao.connection_id,
            project_id: dao.project_id,
            project: dao.project,
            collection: dao.collection,
            kind: dao.kind,
            collection_type: dao.collection_type,
            check_status: dao.check_status,
            check_error: dao.check_error,
            checked_on: dao.checked_on,
            metadata_status: dao.metadata_status,
            metadata_error: dao.metadata_error,
            metadata_on: dao.metadata_on,
            entity_count: dao.entity_count,
            schema_hash: dao.schema_hash,
            truncated: dao.truncated,
            refreshing: false,
        })
    }
}

/// `doc` is the explorer's entity verbatim, returned only when asked for.
#[ta_objects::Dto]
#[dto(list(on = ConnectionEntitySummaryDB))]
pub struct EntityRead {
    #[dto(list(pagination_by = "+"))]
    pub id: ConnectionEntityId,
    #[dto(list(filter, filter_like, order_by))]
    pub fqn: EntityFqn,
    #[dto(list(filter, order_by))]
    pub entity_kind: CatalogEntityKind,
    pub field_count: FieldCount,
    #[schema(value_type = Option<Object>)]
    pub doc: Option<serde_json::Value>,
}

impl FromDao for EntityRead {
    type Dao = ConnectionEntitySummaryDB;

    fn from_dao(dao: ConnectionEntitySummaryDB) -> Result<Self, TdError> {
        Ok(Self {
            id: dao.id,
            fqn: dao.fqn,
            entity_kind: dao.entity_kind,
            field_count: dao.field_count,
            doc: None,
        })
    }
}

#[ta_objects::QueryParam]
pub struct EntityListParams {
    #[serde(default)]
    pub fields: IncludeFields,
}

/// A connection sample: one `entity`, or 1 to 10 `entities`, `limit` rows
/// each.
#[ta_objects::Dto]
pub struct SampleSubmit {
    #[serde(default)]
    pub entity: Option<EntityFqn>,
    #[serde(default)]
    pub entities: Option<Vec<EntityFqn>>,
    #[serde(default)]
    pub limit: Option<SampleRows>,
}

/// The rows a connection sample read: `{entity, columns, rows, truncated}`
/// for one entity, `{samples: [...]}` for several.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(transparent)]
#[schema(value_type = Object)]
pub struct ConnectionSample(pub serde_json::Value);

#[ta_objects::Dto]
pub struct ConnectionCheck {
    pub connection_id: ConnectionId,
    pub collection: CollectionName,
    pub check_status: CheckStatus,
    pub check_error: Option<CheckError>,
    pub checked_on: CheckedOn,
}

/// `wait` (seconds, at most 55) holds the request until a schema re-read
/// asked for is stored.
#[ta_objects::QueryParam]
pub struct CatalogWaitParams {
    #[serde(default)]
    pub wait: Option<CatalogWaitSecs>,
}

#[derive(Debug, Clone, Default)]
pub struct CatalogFilter {
    pub kind: Option<ConnectionKind>,
    pub collection_type: Option<CollectionType>,
    pub project: Option<ProjectName>,
    pub metadata_since: Option<AtTime>,
}

/// One catalog a caller sees, with its collection's name: `develop` when the
/// caller develops in its project and so may read its entities.
#[ta_objects::Dlo]
#[derive(sqlx::FromRow)]
pub struct CatalogVisibleRow {
    pub connection_id: ConnectionId,
    pub collection: CollectionName,
    pub develop: bool,
}

/// A catalog's texts at `text_revision`: its collection's name,
/// description and open user tags (key to value) and its kind. Its entities
/// are [`CatalogEntityTextRow`]s.
#[ta_objects::Dlo]
#[derive(sqlx::FromRow)]
pub struct CatalogTextRow {
    pub connection_id: ConnectionId,
    pub text_revision: TextRevision,
    pub collection: CollectionName,
    pub collection_description: Description,
    pub kind: ConnectionKind,
    pub collection_tags: Json<BTreeMap<UserTagKey, TagValue>>,
}

#[ta_objects::Dlo]
#[derive(sqlx::FromRow)]
pub struct CatalogEntityTextRow {
    pub id: ConnectionEntityId,
    pub connection_id: ConnectionId,
    pub fqn: EntityFqn,
    pub entity_kind: CatalogEntityKind,
    pub field_names: FieldNames,
}

/// A live catalog's text revision and schema fingerprint.
#[ta_objects::Dlo]
#[derive(sqlx::FromRow)]
pub struct CatalogRevisionRow {
    pub connection_id: ConnectionId,
    pub text_revision: TextRevision,
    pub schema_hash: Option<CatalogSchemaHash>,
}

/// A catalog that may be due a schema re-read, as the due rule reads it.
#[ta_objects::Dlo]
#[derive(sqlx::FromRow)]
pub struct CatalogDueRow {
    pub connection_id: ConnectionId,
    pub project_id: ProjectId,
    pub metadata_on: Option<MetadataOn>,
    pub metadata_status: MetadataStatus,
    pub metadata_attempted_on: Option<MetadataAttemptedOn>,
    pub metadata_failures: MetadataFailures,
    pub metadata_in_flight: MetadataInFlight,
    pub refresh_requested_on: Option<RefreshRequestedOn>,
}

#[ta_objects::UrlParam]
pub struct ConnectionIdParam {
    pub connection: ConnectionId,
}

/// The claim a schema read was handed with, which its outcome is stored
/// against.
#[ta_objects::QueryParam]
pub struct MetadataClaimParams {
    pub claim: MetadataAttemptedOn,
}

/// A schema read for the explorer: the connection with its secrets, the
/// fingerprint it answers `unchanged` for, its caps, timeout and grace, and
/// the claim to store its outcome against within its store window.
#[ta_objects::Dto]
pub struct MetadataDue {
    pub project_id: ProjectId,
    pub connection_id: ConnectionId,
    pub claim: MetadataAttemptedOn,
    #[schema(value_type = Object)]
    pub connection: serde_json::Value,
    pub secrets: Vec<KeyValue>,
    pub known_schema_hash: Option<CatalogSchemaHash>,
    pub max_entities: usize,
    pub max_entities_bytes: usize,
    pub timeout_seconds: u64,
    pub grace_seconds: u64,
    pub store_window_seconds: u64,
}

/// The outcome of a schema read as the explorer posted it, its text read
/// only by the ingest. Its `Debug` shows its size alone: it may run to tens
/// of MiB.
#[derive(Clone)]
pub struct MetadataOutcome(pub String);

impl std::fmt::Debug for MetadataOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MetadataOutcome({} bytes)", self.0.len())
    }
}
