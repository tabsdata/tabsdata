//
// Copyright 2026 Tabsdata Inc.
//

use serde::{Deserialize, Serialize};
use ta_objects::{Typed, TypedEnum, TypedOpenApi, TypedSerde, TypedSqlx};

#[derive(TypedEnum, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq, Copy)]
pub enum CheckStatus {
    #[typed_enum(rename = "unknown")]
    Unknown,
    #[typed_enum(rename = "ok")]
    Ok,
    #[typed_enum(rename = "error")]
    Error,
    #[typed_enum(rename = "timeout")]
    Timeout,
    #[typed_enum(rename = "unsupported")]
    Unsupported,
}

#[derive(TypedEnum, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq, Copy)]
pub enum MetadataStatus {
    #[typed_enum(rename = "none")]
    None,
    #[typed_enum(rename = "ok")]
    Ok,
    #[typed_enum(rename = "error")]
    Error,
    #[typed_enum(rename = "timeout")]
    Timeout,
    #[typed_enum(rename = "unsupported")]
    Unsupported,
}

/// The `schema_fingerprint` of a metadata read (sha256 hex).
#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(min_len = 1, max_len = 128)]
pub struct CatalogSchemaHash(String);

#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(max_len = 2048)]
pub struct CheckError(String);

#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(max_len = 2048)]
pub struct MetadataError(String);

#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(min = 0, default = 0)]
pub struct EntityCount(i32);

#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(default = false)]
pub struct CatalogTruncated(bool);

/// The metadata reads that failed in a row since the last one that did not.
#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(min = 0, default = 0)]
pub struct MetadataFailures(i32);

#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(default = false)]
pub struct MetadataInFlight(bool);

/// The catalog's text revision: a value of one sequence, set anew whenever the
/// texts of the catalog (its collection's name and description, its kind or
/// its entities) change, 0 while it has no catalog row.
#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq, Ord, PartialOrd)]
#[typed(min = 0, default = 0)]
pub struct TextRevision(i64);

#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[typed(min_len = 1, max_len = 4096)]
pub struct EntityFqn(String);

/// The explorer's entity level: `table`, `view`, `object`, `file`, ...
#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(min_len = 1, max_len = 100)]
pub struct CatalogEntityKind(String);

/// ` `-joined lowercase field names.
#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(default = "")]
pub struct FieldNames(String);

#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(min = 0, default = 0)]
pub struct FieldCount(i32);

/// Whether an entity listing carries each entity's document.
#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(default = false)]
pub struct IncludeFields(bool);

/// The rows a connection sample reads from each entity.
#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq, Ord, PartialOrd)]
#[typed(min = 1, max = 100, default = 20)]
pub struct SampleRows(i32);

/// How long a catalog read or refresh waits for a running schema re-read
/// to end, in seconds.
#[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi, Eq, PartialEq)]
#[typed(min = 0, default = 0)]
pub struct CatalogWaitSecs(i64);

/// An entity's document as the explorer wrote it, kept as JSON text: a
/// catalog holds up to tens of thousands, and a parsed tree takes several
/// times its text.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EntityDoc(pub Box<serde_json::value::RawValue>);

/// A failed explorer outcome's error. The explorer scrubs the connection's
/// secret values; the server holds `code` and `message` to
/// [`OutcomeError::MAX_BYTES`] whatever it is sent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutcomeError {
    pub code: String,
    pub message: String,
}

impl OutcomeError {
    pub const MAX_BYTES: usize = 2048;

    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: Self::bound(code.into()),
            message: Self::bound(message.into()),
        }
    }

    pub fn bounded(self) -> Self {
        Self::new(self.code, self.message)
    }

    pub fn bound(mut text: String) -> String {
        text.truncate(text.floor_char_boundary(Self::MAX_BYTES));
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_outcome_error_is_cut_to_the_bound_on_a_char_boundary() {
        let error = OutcomeError::new("c".repeat(5000), "é".repeat(3000));
        assert_eq!(error.code.len(), OutcomeError::MAX_BYTES);
        assert!(error.message.len() <= OutcomeError::MAX_BYTES);
        assert!(error.message.chars().all(|c| c == 'é'));
        assert!(CheckError::try_from(error.message.as_str()).is_ok());
        assert!(MetadataError::try_from("x".repeat(OutcomeError::MAX_BYTES + 1)).is_err());
        assert_eq!(OutcomeError::bound("short".to_owned()), "short");
    }
}
