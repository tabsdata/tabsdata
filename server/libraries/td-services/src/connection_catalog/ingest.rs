//
// Copyright 2026 Tabsdata Inc.
//

//! What a check or a metadata read answered, read before any lock is taken,
//! and written to the catalog under the project lock.

use crate::connection_catalog::MAX_ENTITIES;
use crate::connection_catalog::explorer::ExplorerError;
use crate::connection_catalog::outcome::{
    Ending, Unsuccessful, explorer_fault, external_failure, outcome_ending, unsupported,
};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::HashMap;
use td_database::access::{Holds, InProject, ProjectLock};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::TdError;
use td_objects::dxo::connection_catalog::{
    CatalogCheckWriteDB, CatalogMetadataFailureWriteDB, CatalogMetadataWriteDB,
    ConnectionCatalogDBWithNames, ConnectionEntityDB, ConnectionEntityInsertDB,
};
use td_objects::types::basic::{
    AtTime, CatalogEntityKind, CatalogSchemaHash, CatalogTruncated, CatalogUpdatedOn, CheckError,
    CheckStatus, CheckedOn, ConnectionCatalogId, ConnectionEntityId, EntityCount, EntityDoc,
    EntityFqn, FieldCount, FieldNames, MetadataAttemptedOn, MetadataError, MetadataFailures,
    MetadataInFlight, MetadataOn, MetadataStatus, OutcomeError, RefreshRequestedOn,
};
use td_objects::types::json::Json;
use td_queries::Queries;

/// A metadata result as the explorer sends it.
#[derive(Debug, Deserialize)]
struct MetadataAnswer {
    #[serde(default = "supported")]
    supported: bool,
    schema_hash: Option<String>,
    #[serde(default)]
    truncated: bool,
    #[serde(default)]
    unchanged: bool,
    #[serde(default)]
    entities: Vec<EntityRow>,
}

#[derive(Debug, Deserialize)]
struct EntityRow {
    fqn: String,
    entity_kind: String,
    #[serde(default)]
    field_names: String,
    #[serde(default)]
    field_count: i32,
    doc: Box<RawValue>,
}

/// A metadata result, its values within the catalog's limits. `unchanged`
/// says the explorer found the fingerprint it was sent and so carries no
/// entities; the fingerprint covers the entities kept within the caps, and
/// `truncated` says whether the source has more.
#[derive(Debug)]
pub(crate) struct MetadataResult {
    schema_hash: CatalogSchemaHash,
    truncated: bool,
    unchanged: bool,
    entities: Vec<FoundEntity>,
}

#[derive(Debug)]
struct FoundEntity {
    fqn: EntityFqn,
    entity_kind: CatalogEntityKind,
    field_names: FieldNames,
    field_count: FieldCount,
    doc: EntityDoc,
}

impl FoundEntity {
    fn of(row: EntityRow) -> Result<Self, String> {
        let invalid = |e: TdError| match row.fqn.as_str() {
            "" => format!("an entity with no fqn: {e}"),
            fqn => format!("entity '{}': {e}", shown_fqn(fqn)),
        };
        Ok(Self {
            fqn: EntityFqn::try_from(row.fqn.as_str()).map_err(invalid)?,
            entity_kind: CatalogEntityKind::try_from(row.entity_kind.as_str()).map_err(invalid)?,
            field_names: FieldNames::try_from(row.field_names.as_str()).map_err(invalid)?,
            field_count: FieldCount::try_from(row.field_count).map_err(invalid)?,
            doc: EntityDoc(row.doc),
        })
    }
}

/// An fqn as an error names it: at most [`SHOWN_FQN_BYTES`].
fn shown_fqn(fqn: &str) -> String {
    if fqn.len() <= SHOWN_FQN_BYTES {
        fqn.to_owned()
    } else {
        format!("{}...", &fqn[..fqn.floor_char_boundary(SHOWN_FQN_BYTES)])
    }
}

const SHOWN_FQN_BYTES: usize = 200;

fn supported() -> bool {
    true
}

/// A metadata answer, its entities parsed, sorted and capped, their
/// documents left as text.
#[derive(Debug)]
pub(crate) enum MetadataRead {
    Found(MetadataResult),
    Unsupported,
    Ended(Unsuccessful, OutcomeError),
}

impl MetadataRead {
    pub(crate) fn failed(code: &str, message: impl Into<String>) -> Self {
        MetadataRead::Ended(Unsuccessful::Failed, OutcomeError::new(code, message))
    }

    pub(crate) fn of(answer: impl AsRef<str>) -> Self {
        let invalid = |e: serde_json::Error| {
            MetadataRead::failed("invalid_answer", format!("not a metadata outcome: {e}"))
        };
        let metadata: MetadataAnswer = match outcome_ending(answer) {
            Ok(Ending::Succeeded(metadata)) => metadata,
            Ok(Ending::Ended(how, error)) => return MetadataRead::Ended(how, error),
            Err(e) => return invalid(e),
        };
        if !metadata.supported {
            return MetadataRead::Unsupported;
        }
        match MetadataResult::of(metadata) {
            Ok(metadata) => MetadataRead::Found(metadata),
            Err(problem) => MetadataRead::failed(
                "invalid_answer",
                format!("not a valid metadata result: {problem}"),
            ),
        }
    }
}

impl MetadataResult {
    /// The entities sorted and capped first, so the one named as invalid is
    /// the first kept by fqn.
    fn of(answer: MetadataAnswer) -> Result<Self, String> {
        let schema_hash =
            CatalogSchemaHash::try_from(answer.schema_hash.unwrap_or_default().as_str())
                .map_err(|e| format!("schema_hash: {e}"))?;
        let (entities, truncated) = kept_entities(answer.entities, answer.truncated, MAX_ENTITIES);
        let entities = entities
            .into_iter()
            .map(FoundEntity::of)
            .collect::<Result<_, _>>()?;
        Ok(Self {
            schema_hash,
            truncated,
            unchanged: answer.unchanged,
            entities,
        })
    }
}

pub(crate) struct CheckRead {
    pub status: CheckStatus,
    pub error: Option<String>,
}

impl CheckRead {
    /// The check's answer; a failure that is the explorer's own fault stamps
    /// nothing and is the call's error.
    pub(crate) fn of(answer: &str) -> Result<Self, ExplorerError> {
        let invalid = |e: serde_json::Error| ExplorerError::Answer(e.to_string());
        Ok(
            match outcome_ending::<Box<RawValue>>(answer).map_err(invalid)? {
                Ending::Ended(Unsuccessful::Failed, error)
                    if !external_failure("check", &error) =>
                {
                    return Err(explorer_fault(error));
                }
                Ending::Ended(how, error) => CheckRead {
                    status: match how {
                        Unsuccessful::TimedOut => CheckStatus::Timeout,
                        Unsuccessful::Failed => CheckStatus::Error,
                    },
                    error: Some(error.message),
                },
                Ending::Succeeded(result) => {
                    let result: serde_json::Value =
                        serde_json::from_str(result.get()).map_err(invalid)?;
                    if unsupported(&result) {
                        CheckRead {
                            status: CheckStatus::Unsupported,
                            error: None,
                        }
                    } else if result.get("ok") == Some(&serde_json::Value::Bool(true)) {
                        CheckRead {
                            status: CheckStatus::Ok,
                            error: None,
                        }
                    } else {
                        CheckRead {
                            status: CheckStatus::Error,
                            error: result
                                .get("error")
                                .and_then(|e| e.as_str())
                                .map(|e| OutcomeError::bound(e.to_owned())),
                        }
                    }
                }
            },
        )
    }
}

pub(crate) async fn write_check<M: Holds<ProjectLock>>(
    conn: &mut DomainConnection<Apiserver, InProject, M>,
    names: &ConnectionCatalogDBWithNames,
    check: &CheckRead,
    now: &AtTime,
) -> Result<CatalogCheckWriteDB, TdError> {
    let write = CatalogCheckWriteDB {
        id: ConnectionCatalogId::default(),
        connection_id: names.connection_id,
        collection_id: names.collection_id,
        kind: names.kind.clone(),
        check_status: check.status,
        check_error: check
            .error
            .as_deref()
            .filter(|message| !message.is_empty())
            .map(CheckError::try_from)
            .transpose()?,
        checked_on: CheckedOn::try_from(*now)?,
        updated_on: CatalogUpdatedOn::try_from(*now)?,
    };
    conn.upsert(&write).await?;
    Ok(write)
}

/// Writes the metadata read handed out as `claim` to the catalog: a success
/// (`unchanged` too) stamps it and clears the failures, replacing the
/// entities when the fingerprint changed; anything else keeps the last good
/// entities and fingerprint, and the failure the claim counted. A re-read
/// asked for after the claim stays asked for. `names` is the catalog as read
/// under the same lock. Whether the entities changed.
pub(crate) async fn write_metadata_read<M: Holds<ProjectLock>>(
    conn: &mut DomainConnection<Apiserver, InProject, M>,
    names: &ConnectionCatalogDBWithNames,
    read: MetadataRead,
    claim: &MetadataAttemptedOn,
    now: &AtTime,
) -> Result<bool, TdError> {
    let failures = *names.metadata_failures;
    let stamps = ReadStamps {
        attempted: *claim,
        requested: names
            .refresh_requested_on
            .filter(|requested| **requested >= **claim),
    };
    let (status, error, failures) = match read {
        MetadataRead::Found(metadata) => {
            match write_metadata(conn, names, metadata, &stamps, now).await? {
                Some(changed) => return Ok(changed),
                None => (
                    MetadataStatus::Error,
                    "catalog_changed: the catalog changed while the connection was read; refresh again"
                        .to_owned(),
                    failures,
                ),
            }
        }
        MetadataRead::Unsupported => (MetadataStatus::Unsupported, String::new(), 0),
        MetadataRead::Ended(how, error) => (
            match how {
                Unsuccessful::TimedOut => MetadataStatus::Timeout,
                Unsuccessful::Failed => MetadataStatus::Error,
            },
            error.message,
            failures,
        ),
    };
    conn.upsert(&CatalogMetadataFailureWriteDB {
        id: ConnectionCatalogId::default(),
        connection_id: names.connection_id,
        collection_id: names.collection_id,
        kind: names.kind.clone(),
        metadata_status: status,
        metadata_error: (!error.is_empty())
            .then(|| MetadataError::try_from(OutcomeError::bound(error)))
            .transpose()?,
        metadata_attempted_on: stamps.attempted,
        metadata_failures: MetadataFailures::try_from(failures)?,
        metadata_in_flight: MetadataInFlight::FALSE,
        refresh_requested_on: stamps.requested,
        updated_on: CatalogUpdatedOn::try_from(*now)?,
    })
    .await?;
    Ok(false)
}

/// What a stored read stamps besides its outcome: the claim it was handed
/// out with, and a request made after it.
struct ReadStamps {
    attempted: MetadataAttemptedOn,
    requested: Option<RefreshRequestedOn>,
}

/// The entities by fqn, without repeats, at most `max`; and whether any were
/// dropped, here or by the explorer.
fn kept_entities(
    mut entities: Vec<EntityRow>,
    truncated: bool,
    max: usize,
) -> (Vec<EntityRow>, bool) {
    entities.sort_by(|a, b| a.fqn.cmp(&b.fqn));
    entities.dedup_by(|a, b| a.fqn == b.fqn);
    let truncated = truncated || entities.len() > max;
    entities.truncate(max);
    (entities, truncated)
}

/// An unchanged fingerprint only stamps the catalog; a changed one replaces
/// the entities in the same transaction. Whether the entities were replaced,
/// or `None` when the explorer skipped them for a fingerprint the catalog no
/// longer holds.
async fn write_metadata<M: Holds<ProjectLock>>(
    conn: &mut DomainConnection<Apiserver, InProject, M>,
    names: &ConnectionCatalogDBWithNames,
    metadata: MetadataResult,
    stamps: &ReadStamps,
    now: &AtTime,
) -> Result<Option<bool>, TdError> {
    let schema_hash = metadata.schema_hash;
    let changed = names.schema_hash.as_ref() != Some(&schema_hash);
    if metadata.unchanged && changed {
        return Ok(None);
    }

    let (entities, truncated) = (metadata.entities, metadata.truncated);
    let entity_count = if changed {
        entities.len()
    } else {
        *names.entity_count as usize
    };

    conn.upsert(&CatalogMetadataWriteDB {
        id: ConnectionCatalogId::default(),
        connection_id: names.connection_id,
        collection_id: names.collection_id,
        kind: names.kind.clone(),
        check_status: CheckStatus::Ok,
        check_error: None,
        checked_on: CheckedOn::try_from(*now)?,
        schema_hash,
        entity_count: EntityCount::try_from(entity_count as i32)?,
        truncated: CatalogTruncated::from(truncated),
        metadata_on: MetadataOn::try_from(*now)?,
        metadata_status: MetadataStatus::Ok,
        metadata_error: None,
        metadata_attempted_on: stamps.attempted,
        metadata_failures: MetadataFailures::try_from(0)?,
        metadata_in_flight: MetadataInFlight::FALSE,
        refresh_requested_on: stamps.requested,
        updated_on: CatalogUpdatedOn::try_from(*now)?,
    })
    .await?;

    if changed {
        replace_entities(conn, names, entities).await?;
    }
    Ok(Some(changed))
}

/// Makes the connection's entities the ones given: an entity found again
/// unchanged keeps its row and id, a changed one is written anew, one no
/// longer found is removed.
async fn replace_entities<M: Holds<ProjectLock>>(
    conn: &mut DomainConnection<Apiserver, InProject, M>,
    names: &ConnectionCatalogDBWithNames,
    entities: Vec<FoundEntity>,
) -> Result<(), TdError> {
    let rows = entities
        .into_iter()
        .map(|entity| ConnectionEntityInsertDB {
            id: ConnectionEntityId::default(),
            connection_id: names.connection_id,
            fqn: entity.fqn,
            entity_kind: entity.entity_kind,
            field_names: entity.field_names,
            field_count: entity.field_count,
            doc: Json(entity.doc),
        })
        .collect();
    let existing: Vec<ConnectionEntityDB> = conn.fetch_all(&names.connection_id).await?;
    let (stale, inserts) = entity_changes(existing, rows);
    conn.chunked().delete::<ConnectionEntityDB>(&stale).await?;
    conn.chunked().insert(&inserts).await?;
    Ok(())
}

/// The ids of the stored entities to remove, and the rows to insert.
fn entity_changes(
    existing: Vec<ConnectionEntityDB>,
    rows: Vec<ConnectionEntityInsertDB>,
) -> (Vec<ConnectionEntityId>, Vec<ConnectionEntityInsertDB>) {
    let mut existing: HashMap<EntityFqn, ConnectionEntityDB> = existing
        .into_iter()
        .map(|entity| (entity.fqn.clone(), entity))
        .collect();
    let mut stale = Vec::new();
    let mut inserts = Vec::new();
    for row in rows {
        match existing.remove(&row.fqn) {
            Some(old)
                if old.entity_kind == row.entity_kind
                    && old.field_names == row.field_names
                    && old.field_count == row.field_count
                    && same_doc(&old.doc.0.0, &row.doc.0.0) => {}
            Some(old) => {
                stale.push(old.id);
                inserts.push(row);
            }
            None => inserts.push(row),
        }
    }
    stale.extend(existing.into_values().map(|entity| entity.id));
    stale.sort();
    (stale, inserts)
}

/// The stored text is jsonb's normal form, so documents are compared as
/// values, one pair at a time.
fn same_doc(stored: &RawValue, found: &RawValue) -> bool {
    let parse = |doc: &RawValue| serde_json::from_str::<serde_json::Value>(doc.get());
    matches!((parse(stored), parse(found)), (Ok(stored), Ok(found)) if stored == found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use td_objects::types::basic::{ConnectionId, ProjectId};

    fn raw(value: serde_json::Value) -> Box<RawValue> {
        serde_json::value::to_raw_value(&value).unwrap()
    }

    fn entity_row(connection: ConnectionId, fqn: &str, columns: i32) -> ConnectionEntityInsertDB {
        ConnectionEntityInsertDB {
            id: ConnectionEntityId::default(),
            connection_id: connection,
            fqn: EntityFqn::try_from(fqn).unwrap(),
            entity_kind: CatalogEntityKind::try_from("table").unwrap(),
            field_names: FieldNames::try_from("a b").unwrap(),
            field_count: FieldCount::try_from(columns).unwrap(),
            doc: Json(EntityDoc(raw(
                serde_json::json!({"fqn": fqn, "columns": columns}),
            ))),
        }
    }

    #[test]
    fn a_refresh_keeps_unchanged_entities_and_their_ids() {
        let connection = ConnectionId::default();
        let stored = |fqn: &str, columns: i32| ConnectionEntityDB {
            base: entity_row(connection, fqn, columns),
            project_id: ProjectId::default(),
        };
        let (same, changed, gone) = (stored("db.a", 2), stored("db.b", 2), stored("db.c", 2));
        let (changed_id, gone_id) = (changed.id, gone.id);
        let rows = vec![
            entity_row(connection, "db.a", 2),
            entity_row(connection, "db.b", 3),
            entity_row(connection, "db.d", 1),
        ];

        let (stale, inserts) = entity_changes(vec![same, changed, gone], rows);

        let mut expected = vec![changed_id, gone_id];
        expected.sort();
        assert_eq!(stale, expected);
        let inserted: Vec<_> = inserts.iter().map(|row| row.fqn.to_string()).collect();
        assert_eq!(inserted, ["db.b", "db.d"]);
    }

    #[test]
    fn documents_compare_as_values_whatever_their_key_order() {
        let stored = raw(serde_json::json!({"a": 1, "b": [1, 2]}));
        let found = RawValue::from_string(r#"{"b":[1,2],"a":1}"#.to_owned()).unwrap();
        assert!(same_doc(&stored, &found));
        let other = RawValue::from_string(r#"{"b":[2,1],"a":1}"#.to_owned()).unwrap();
        assert!(!same_doc(&stored, &other));
    }

    #[test]
    fn entities_past_the_cap_keep_the_first_by_fqn() {
        let row = |fqn: &str| EntityRow {
            fqn: fqn.to_owned(),
            entity_kind: "table".to_owned(),
            field_names: String::new(),
            field_count: 0,
            doc: RawValue::NULL.to_owned(),
        };
        let fqns =
            |entities: &[EntityRow]| entities.iter().map(|e| e.fqn.clone()).collect::<Vec<_>>();
        let (kept, truncated) =
            kept_entities(vec![row("c"), row("a"), row("b"), row("a")], false, 2);
        assert_eq!(fqns(&kept), ["a", "b"]);
        assert!(truncated);
        let (kept, truncated) = kept_entities(vec![row("b"), row("a")], false, 2);
        assert_eq!(fqns(&kept), ["a", "b"]);
        assert!(!truncated);
        assert!(
            kept_entities(vec![row("a")], true, 2).1,
            "the explorer's own truncation holds"
        );
    }

    #[test]
    fn a_metadata_answer_reads_as_found_unsupported_or_ended() {
        let found = MetadataRead::of(
            r#"{"status": "succeeded", "result": {"schema_hash": "h", "unchanged": true}}"#,
        );
        assert!(matches!(found, MetadataRead::Found(m) if m.unchanged && m.entities.is_empty()));
        assert!(matches!(
            MetadataRead::of(r#"{"status": "succeeded", "result": {"supported": false}}"#),
            MetadataRead::Unsupported
        ));
        assert!(matches!(
            MetadataRead::of(r#"{"status": "timeout", "error": {"code": "t", "message": "m"}}"#),
            MetadataRead::Ended(Unsuccessful::TimedOut, _)
        ));
        assert!(matches!(
            MetadataRead::of(r#"{"status": "succeeded", "result": {"entities": []}}"#),
            MetadataRead::Ended(Unsuccessful::Failed, OutcomeError { code, .. }) if code == "invalid_answer"
        ));
    }

    #[test]
    fn an_entity_past_the_catalog_limits_fails_the_read_naming_it() {
        let found = |entities: serde_json::Value| {
            MetadataRead::of(
                serde_json::json!({"status": "succeeded",
                    "result": {"schema_hash": "h", "entities": entities}})
                .to_string(),
            )
        };
        let entity =
            |fqn: &str, kind: &str| serde_json::json!({"fqn": fqn, "entity_kind": kind, "doc": {}});
        let long = "é".repeat(5000);
        for (entities, named) in [
            (
                serde_json::json!([entity("b", "table"), entity("a", &"k".repeat(101))]),
                "entity 'a'".to_owned(),
            ),
            (
                serde_json::json!([entity(&long, "table")]),
                format!("entity '{}...'", "é".repeat(100)),
            ),
            (
                serde_json::json!([entity("", "table")]),
                "an entity with no fqn".to_owned(),
            ),
            (
                serde_json::json!([{"fqn": "a", "entity_kind": "table", "field_count": -1,
                                    "doc": {}}]),
                "entity 'a'".to_owned(),
            ),
        ] {
            let MetadataRead::Ended(Unsuccessful::Failed, error) = found(entities) else {
                panic!("{named}: an invalid entity fails the read");
            };
            assert_eq!(error.code, "invalid_answer");
            assert!(error.message.contains(&named), "{}", error.message);
        }
        for result in [
            r#"{"schema_hash": "", "entities": []}"#,
            r#"{"entities": []}"#,
        ] {
            let MetadataRead::Ended(Unsuccessful::Failed, error) =
                MetadataRead::of(format!(r#"{{"status": "succeeded", "result": {result}}}"#))
            else {
                panic!("{result}: a read with no fingerprint fails");
            };
            assert!(error.message.contains("schema_hash"), "{}", error.message);
        }
        assert!(matches!(
            MetadataRead::of(r#"{"status": "succeeded"}"#),
            MetadataRead::Ended(Unsuccessful::Failed, OutcomeError { code, .. }) if code == "invalid_answer"
        ));
        assert!(matches!(
            found(serde_json::json!([entity("a", "table")])),
            MetadataRead::Found(m) if m.entities.len() == 1
        ));
    }

    #[test]
    fn a_check_answer_reads_as_its_status() {
        let status = |answer: &str| CheckRead::of(answer).unwrap().status;
        assert_eq!(
            status(r#"{"status": "succeeded", "result": {"ok": true}}"#),
            CheckStatus::Ok
        );
        assert_eq!(
            status(r#"{"status": "succeeded", "result": {"supported": false}}"#),
            CheckStatus::Unsupported
        );
        assert_eq!(
            status(r#"{"status": "timeout", "error": {"code": "t", "message": "m"}}"#),
            CheckStatus::Timeout
        );
        let refused =
            CheckRead::of(r#"{"status": "succeeded", "result": {"ok": false, "error": "no"}}"#)
                .unwrap();
        assert_eq!(refused.status, CheckStatus::Error);
        assert_eq!(refused.error.as_deref(), Some("no"));
        assert!(CheckRead::of("[]").is_err());
        let failed = CheckRead::of(
            r#"{"status": "failed", "error": {"code": "check_failed", "message": "boom"}}"#,
        )
        .unwrap();
        assert_eq!(failed.status, CheckStatus::Error);
        assert_eq!(failed.error.as_deref(), Some("boom"));
        let fault = CheckRead::of(
            r#"{"status": "failed", "error": {"code": "worker_died", "message": "exited"}}"#,
        );
        assert!(
            matches!(&fault, Err(ExplorerError::Unreachable(m)) if m == "worker_died: exited"),
            "{:?}",
            fault.err()
        );
    }
}
