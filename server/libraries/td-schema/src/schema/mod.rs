//
// Copyright 2026 Tabsdata Inc.
//

//! The schema system, split by concern: `version` (authoring contract), `source`
//! (pool-facing view), `entity` (per-entity unit), `render`/`sql` (SQL
//! rendering), and `current`/`archive`/`deltas` (the built-in schema).

#[cfg(any(test, feature = "test-utils"))]
pub mod archive;
pub mod current;
pub mod deltas;
mod entity;
pub mod render;
mod source;
pub mod sql;
mod version;

#[cfg(test)]
pub(crate) mod tests;

pub use current::Source as CurrentSource;
pub use entity::Entity;
pub use source::{SchemaSource, derived_script, install_script, tabsdata_system_ddl};
pub use version::SchemaDelta;
