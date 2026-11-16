//
// Copyright 2026 Tabsdata Inc.
//

//! The built-in apiserver schema component.

use crate::components::{SchemaComponent, SchemaOwner, SchemaSource, UpgradeTransaction};
use crate::error::DbError;
use crate::pool::TdPool;
use crate::pool::state::{
    check_db_version, check_pg_min_version, check_tabsdata_edition, check_tabsdata_version,
};
use async_trait::async_trait;
use tracing::debug;

/// Registry/override key identifying the apiserver component.
pub const APISERVER_COMPONENT_KEY: &str = "apiserver";

/// The apiserver component: `td-schema`'s current schema plus the edition
/// gate and RLS/app-role steps.
pub struct ApiserverComponent;

#[async_trait]
impl SchemaComponent for ApiserverComponent {
    fn key(&self) -> &'static str {
        APISERVER_COMPONENT_KEY
    }

    fn schema_source(&self) -> &'static dyn SchemaSource {
        &td_schema::CurrentSource
    }

    /// Fail fast on server version and upgrader privileges before any delta.
    async fn preflight(&self, owner: &SchemaOwner) -> Result<(), DbError> {
        check_pg_min_version(&owner.pool).await?;
        owner.check_upgrader_permissions().await
    }

    async fn upgrade(&self, tx: &mut UpgradeTransaction<'_>) -> Result<(), DbError> {
        tx.upgrade_db_version(self.schema_source()).await?;
        tx.upgrade_tabsdata_edition().await?;
        tx.grant_rls_role_privileges().await
    }

    async fn check(&self, serving: &TdPool) -> Result<(), DbError> {
        check_tabsdata_version(serving).await?;
        debug!("db.check: tabsdata version OK");
        check_db_version(serving, self.schema_source()).await?;
        debug!("db.check: db version OK");
        check_tabsdata_edition(serving).await?;
        debug!("db.check: edition OK");
        Ok(())
    }
}
