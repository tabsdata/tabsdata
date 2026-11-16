//
// Copyright 2026 Tabsdata Inc.
//

//! The pool-facing schema view: [`SchemaSource`] (structured schema content),
//! the script builders the pool drives ([`install_script`],
//! [`derived_script`]), and the shared `tabsdata_system` ledger DDL
//! ([`tabsdata_system_ddl`]).

use crate::TabsdataSystem;
use crate::schema::render::render_schema;
use sea_query::{ColumnDef, Table};
use tracing::debug;

/// Object-safe, structured view of a schema's content, so the pool composes the
/// install and the derived-object lifecycle for *any* component's schema — a
/// source cannot have a view or trigger the pool does not know about.
///
/// Parts return **only the schema's own content**: the pool creates the
/// `tabsdata_system` ledger ([`tabsdata_system_ddl`]) and writes `db_version`
/// itself, around them. The ledger resolves per-schema via each connection's
/// pinned `search_path`. A [`delta`](Self::delta) additionally bumps
/// `db_version` itself — see [`SchemaDelta`](super::SchemaDelta).
pub trait SchemaSource: Send + Sync + 'static {
    /// Version this binary builds to.
    fn current_version(&self) -> usize;
    /// `CREATE TABLE` statements, FK-safe order.
    fn tables(&self) -> Vec<String>;
    /// Triggers, creation order. Defaults to none.
    fn triggers(&self) -> Vec<String> {
        vec![]
    }
    /// Views, creation order (consumers after producers). Defaults to none.
    fn views(&self) -> Vec<String> {
        vec![]
    }
    /// Indexes, as derived objects: dropped before an upgrade ladder and
    /// rebuilt from the target after it, so a delta carries only columns and
    /// data and an upgraded database indexes exactly like a fresh install.
    /// Defaults to none.
    fn indexes(&self) -> Vec<String> {
        vec![]
    }
    /// Extended statistics, as derived objects on the same lifecycle as
    /// indexes. Defaults to none.
    fn statistics(&self) -> Vec<String> {
        vec![]
    }
    /// Seed inserts. Defaults to none.
    fn seeds(&self) -> Vec<String> {
        vec![]
    }
    /// PostgreSQL row-level security statements. Defaults to none.
    fn rls(&self) -> Vec<String> {
        vec![]
    }
    /// The statements migrating the schema's own content to `target`.
    /// Defaults to a no-op step.
    fn delta(&self, _target: usize) -> Vec<String> {
        vec![]
    }
}

/// The fresh-install script: tables, triggers, views, indexes, seeds, RLS.
/// Triggers precede seeds so seed inserts fire them; RLS runs last so
/// `FORCE RLS` never rejects the un-scoped seed inserts.
pub fn install_script(source: &dyn SchemaSource) -> Vec<String> {
    let mut out = source.tables();
    let tables = out.len();
    out.extend(source.triggers());
    out.extend(source.views());
    out.extend(source.indexes());
    out.extend(source.statistics());
    out.extend(source.seeds());
    out.extend(source.rls());
    debug!(version = source.current_version(), tables, total = out.len(), "Install script composed");
    out
}

/// The statements rebuilding the derived objects after a delta ladder:
/// indexes, statistics, triggers, then views. The pool drops whatever derived
/// objects stand in the schema before the ladder, reading them from the
/// catalog, so a source declares only what it creates.
pub fn derived_script(source: &dyn SchemaSource) -> Vec<String> {
    let mut create = source.indexes();
    create.extend(source.statistics());
    create.extend(source.triggers());
    create.extend(source.views());
    create
}

/// The shared `tabsdata_system(name, value)` ledger DDL for `backend`. The pool
/// runs it (idempotently) before any schema's content — the single place the
/// ledger is created.
pub fn tabsdata_system_ddl() -> String {
    render_schema(
        Table::create()
            .table(TabsdataSystem::Table)
            .if_not_exists()
            .col(ColumnDef::new(TabsdataSystem::Name).text().not_null().primary_key())
            .col(ColumnDef::new(TabsdataSystem::Value).text().null())
            .to_owned(),
    )
}
