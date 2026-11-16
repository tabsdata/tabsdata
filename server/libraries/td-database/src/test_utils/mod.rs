//
// Copyright 2026 Tabsdata Inc.
//

//! Test database factories: a fresh schema per test, on a server that is
//! already running. Nothing here starts one. A returned database is not
//! upgraded; a test that needs the schema calls [`TestDb::upgrade`].

use crate::components::{ApiserverComponent, SchemaOwner, ServerAdmin};
use crate::config::{PoolConfig, PoolsConfig, Schema, ServerTarget};
use crate::error::DbError;
use crate::pool::TdPool;
use sqlx::PgPool;
use std::ops::Deref;
use std::time::Duration;
use tracing::warn;

#[cfg(test)]
pub(crate) mod domain;
pub mod poll;
pub mod postgres;

pub use crate::access::in_process::waiting_on;
pub use crate::generated_sql::generated;
/// One server backs the whole suite, across many test processes: no resident
/// connections, a small cap, and a long acquire timeout so a test waits out
/// a busy server.
pub fn test_pool_config() -> PoolsConfig {
    let pool = PoolConfig {
        min_connections: 0,
        max_connections: 2,
        idle_timeout: Some(Duration::from_secs(1)),
        acquire_timeout: Duration::from_secs(120),
        ..Default::default()
    };
    PoolsConfig {
        regular: Some(pool.clone()),
        system: None,
        admin: Some(pool),
    }
}

/// Best-effort: a failure is logged, and the next test setup starts clean.
pub enum TestDbCleanup {
    /// The shared RLS roles are left standing.
    PostgresSchemas {
        admin: Box<ServerTarget>,
        schemas: Vec<String>,
    },
    Noop,
}

impl TestDbCleanup {
    pub async fn run(self) {
        let TestDbCleanup::PostgresSchemas { admin, schemas } = self else {
            return;
        };
        match ServerAdmin::connect(&admin).await {
            Ok(pool) => {
                for schema in &schemas {
                    if let Err(error) = pool.drop_schema_cascade(schema).await {
                        warn!(%schema, %error, "failed to drop test schema");
                    }
                }
                pool.close().await;
            }
            Err(error) => warn!(%error, "failed to connect to drop test schemas"),
        }
    }
}

/// Bound to this test's own schema, which [`Drop`] drops.
pub struct TestDb {
    pub serving: TdPool,
    pub(crate) owner: SchemaOwner,
    schema: Schema,
    cleanup: TestDbCleanup,
}

impl Drop for TestDb {
    /// `Drop` is sync and `#[tokio::test]` runs a current-thread runtime, so
    /// the async cleanup runs on a short-lived thread with its own runtime.
    fn drop(&mut self) {
        let cleanup = std::mem::replace(&mut self.cleanup, TestDbCleanup::Noop);
        if matches!(cleanup, TestDbCleanup::Noop) {
            return;
        }
        let _ = std::thread::spawn(move || {
            if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                rt.block_on(cleanup.run());
            }
        })
        .join();
    }
}

impl Deref for TestDb {
    type Target = TdPool;

    fn deref(&self) -> &Self::Target {
        &self.serving
    }
}

impl AsRef<PgPool> for TestDb {
    fn as_ref(&self) -> &PgPool {
        self.serving.as_ref()
    }
}

pub struct MultiTestDb {
    /// One serving pool per requested component, in request order.
    pub serving: Vec<TdPool>,
    pub cleanup: TestDbCleanup,
}

impl TestDb {
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub async fn upgrade(&self) -> Result<(), DbError> {
        self.owner.upgrade(&ApiserverComponent).await?;
        Ok(())
    }
}
