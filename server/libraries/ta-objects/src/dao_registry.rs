//
// Copyright 2026 Tabsdata Inc.
//

//! Every readable DAO, submitted by the macro, so one test can validate every
//! projection against the live schema without a curated list.
//!
//! Coverage is load-bearing but unenforced: registration is emitted under
//! `cfg(not(test))`, so a DAO defined in the validating test's own crate never
//! registers, and only DAOs linked into the test binary register at all.

use crate::{Dao, ProjectScoped, SelectDao};
use sea_query::Iden;
use td_database::access::Guard;

/// The SQL identifiers a DAO actually emits.
pub struct DaoProjection {
    pub name: &'static str,
    pub table: String,
    pub columns: Vec<String>,
    /// Whether the DAO claims the `project_isolation` policy governs it.
    pub project_scoped: bool,
    /// Whether its rows are guarded by row locks, not by the project's lock.
    pub row_locked: bool,
    /// The keys it addresses one row by, which an index must back.
    pub unique_keys: Vec<UniqueKey>,
}

/// A `unique(..)` set, or a `project_scoped(unique(..))` one, which is unique
/// only among one project's rows.
pub struct UniqueKey {
    pub columns: Vec<String>,
    pub in_project: bool,
}

/// The unique sets a DAO declares, read off its attribute.
pub trait UniqueKeys: Dao {
    fn unique_keys() -> Vec<UniqueKey>;
}

impl UniqueKey {
    pub fn of<I: Iden>(columns: impl IntoIterator<Item = I>, in_project: bool) -> Self {
        Self {
            columns: columns.into_iter().map(|c| c.to_string()).collect(),
            in_project,
        }
    }
}

/// A monomorphized fn rather than the type, so the registry is iterable.
pub struct RegisteredDao {
    pub describe: fn() -> DaoProjection,
}

inventory::collect!(RegisteredDao);

/// Read off the DAO's own impl, so the registry cannot drift from it.
pub fn dao_projection<D: SelectDao + UniqueKeys>() -> DaoProjection {
    DaoProjection {
        name: D::display_name(),
        table: D::TABLE.to_string(),
        columns: D::columns().into_iter().map(|c| c.to_string()).collect(),
        project_scoped: false,
        row_locked: <D::Guard as Guard>::ROW_LOCKED,
        unique_keys: D::unique_keys(),
    }
}

/// As [`dao_projection`], for a DAO that declares `#[dao(project_scoped)]`.
pub fn scoped_dao_projection<D: SelectDao + ProjectScoped + UniqueKeys>() -> DaoProjection {
    DaoProjection {
        project_scoped: true,
        ..dao_projection::<D>()
    }
}

/// All registered read DAOs, in unspecified order.
pub fn registered_daos() -> impl Iterator<Item = &'static RegisteredDao> {
    inventory::iter::<RegisteredDao>()
}
