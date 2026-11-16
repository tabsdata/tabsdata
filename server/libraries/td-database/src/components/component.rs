//
// Copyright 2026 Tabsdata Inc.
//

//! The schema-component contract and the [`Registry`] of the components a
//! binary manages: the built-in apiserver component and the ones the edition
//! passes in.

use crate::components::extensions::OptionalExtension;
use crate::components::{ApiserverComponent, SchemaOwner, UpgradeTransaction};
use crate::domain::DomainPools;
use crate::error::DbError;
use crate::pool::TdPool;
use crate::pool::state::check_db_version;
use async_trait::async_trait;
use futures_util::future::BoxFuture;
pub use td_schema::SchemaSource;

/// Each phase takes the handle whose privilege it needs, so an
/// already-upgraded apiserver verifies with just its serving pool.
#[async_trait]
pub trait SchemaComponent: Send + Sync + 'static {
    /// Its key in the registry and in the `database:` map.
    fn key(&self) -> &'static str;

    fn schema_source(&self) -> &'static dyn SchemaSource;

    /// Used when the database has them; `db create` and `db upgrade` never
    /// create one.
    fn extensions(&self) -> &'static [OptionalExtension] {
        &[]
    }

    /// Read-only gates, before the upgrade transaction opens.
    async fn preflight(&self, _owner: &SchemaOwner) -> Result<(), DbError> {
        Ok(())
    }

    /// Inside the one transaction [`SchemaOwner::upgrade`] owns: every step
    /// commits together or not at all.
    async fn upgrade(&self, tx: &mut UpgradeTransaction<'_>) -> Result<(), DbError> {
        tx.upgrade_db_version(self.schema_source()).await?;
        tx.grant_rls_role_privileges().await
    }

    async fn check(&self, serving: &TdPool) -> Result<(), DbError> {
        check_db_version(serving, self.schema_source()).await
    }

    /// Must be an idempotent full sync: it runs on every create and upgrade,
    /// prunes orphaned baseline rows and keeps what users added.
    async fn seed(&self, _serving: &TdPool) -> Result<(), DbError> {
        Ok(())
    }
}

/// Baseline content a crate above `td-database` seeds into a component's
/// schema, after the component's own seed. An error fails the create or
/// upgrade.
pub struct BaselineSeeder {
    pub component: &'static str,
    pub name: &'static str,
    pub seed: fn(DomainPools) -> BoxFuture<'static, Result<(), String>>,
}

/// The built-in apiserver component is always first.
#[derive(Clone)]
pub struct Registry {
    components: Vec<&'static dyn SchemaComponent>,
    seeders: &'static [BaselineSeeder],
}

impl Registry {
    pub fn new(
        components: &'static [&'static dyn SchemaComponent],
        seeders: &'static [BaselineSeeder],
    ) -> Self {
        let mut all: Vec<&'static dyn SchemaComponent> = vec![&ApiserverComponent];
        all.extend_from_slice(components);
        Self {
            components: all,
            seeders,
        }
    }

    pub fn components(&self) -> impl Iterator<Item = &'static dyn SchemaComponent> + '_ {
        self.components.iter().copied()
    }

    pub fn component(&self, key: &str) -> Result<&'static dyn SchemaComponent, DbError> {
        self.components()
            .find(|c| c.key() == key)
            .ok_or_else(|| DbError::UnknownSchemaEntry(key.to_owned()))
    }

    pub fn seeders<'a>(
        &self,
        component: &'a str,
    ) -> impl Iterator<Item = &'static BaselineSeeder> + 'a {
        self.seeders
            .iter()
            .filter(move |seeder| seeder.component == component)
    }
}
