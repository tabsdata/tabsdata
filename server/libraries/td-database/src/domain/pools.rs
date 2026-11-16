//
// Copyright 2026 Tabsdata Inc.
//

//! [`DomainPools`] — the application's long-lived serving pools, one set per
//! registered component, opened once at startup.

use crate::access::lock::{InProcessLocker, Locker};
#[cfg(any(test, feature = "test-utils"))]
use crate::domain::Apiserver;
use crate::domain::DbDomain;
use crate::error::DbError;
use crate::pool::{ComponentPools, PoolKind, TdPool};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Keyed by each domain's [`SCHEMA_KEY`](DbDomain::SCHEMA_KEY).
#[derive(Clone)]
pub struct DomainPools {
    pools: BTreeMap<&'static str, ComponentPools>,
    locker: Arc<dyn Locker>,
}

#[cfg(any(test, feature = "test-utils"))]
impl Default for DomainPools {
    fn default() -> Self {
        Self::from_map(BTreeMap::new())
    }
}

impl DomainPools {
    pub(crate) fn from_map(pools: BTreeMap<&'static str, ComponentPools>) -> Self {
        Self {
            pools,
            locker: Arc::new(InProcessLocker),
        }
    }

    /// `None` if the deployment never registered `D`'s component.
    pub fn max_connections<D: DbDomain>(&self, kind: PoolKind) -> Option<u32> {
        self.get::<D>(kind)
            .ok()
            .map(|pool| pool.pool.options().get_max_connections())
    }

    pub(crate) fn locker(&self) -> &dyn Locker {
        self.locker.as_ref()
    }

    /// The caller asserts `pool` is `D`'s; it serves every kind.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with<D: DbDomain>(mut self, pool: TdPool) -> Self {
        self.pools.insert(
            D::SCHEMA_KEY,
            ComponentPools {
                regular: pool,
                system: None,
            },
        );
        self
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn of_apiserver(pool: TdPool) -> Self {
        Self::default().with::<Apiserver>(pool)
    }

    /// Errors only if the deployment never registered `D`'s component.
    pub(crate) fn get<D: DbDomain>(&self, kind: PoolKind) -> Result<&TdPool, DbError> {
        Ok(self.component(D::SCHEMA_KEY)?.get(kind))
    }

    pub(crate) fn component(&self, key: &str) -> Result<&ComponentPools, DbError> {
        self.pools
            .get(key)
            .ok_or_else(|| DbError::UnknownSchemaEntry(key.to_owned()))
    }

    pub async fn shutdown(&self) {
        for pools in self.pools.values() {
            pools.shutdown().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;
    use std::time::Duration;

    const REGULAR: u32 = 10;
    const SYSTEM: u32 = 4;

    /// Never connects: the tests only ask which pool a kind draws from, and
    /// tell the two apart by their size.
    fn pool(max: u32) -> TdPool {
        TdPool {
            pool: PgPoolOptions::new()
                .max_connections(max)
                .connect_lazy("postgres://127.0.0.1/none")
                .unwrap(),
            acquire_timeout: Duration::from_secs(1),
            lock_ranks: Default::default(),
        }
    }

    fn pools(system: Option<TdPool>) -> DomainPools {
        DomainPools::from_map(BTreeMap::from([(
            Apiserver::SCHEMA_KEY,
            ComponentPools {
                regular: pool(REGULAR),
                system,
            },
        )]))
    }

    fn drawn_from(pools: &DomainPools, kind: PoolKind) -> Option<u32> {
        pools.max_connections::<Apiserver>(kind)
    }

    #[tokio::test]
    async fn each_kind_draws_from_its_pool() {
        let pools = pools(Some(pool(SYSTEM)));
        assert_eq!(drawn_from(&pools, PoolKind::Regular), Some(REGULAR));
        assert_eq!(drawn_from(&pools, PoolKind::System), Some(SYSTEM));
    }

    #[tokio::test]
    async fn without_a_system_pool_the_system_kind_draws_from_the_regular_one() {
        let pools = pools(None);
        assert_eq!(drawn_from(&pools, PoolKind::System), Some(REGULAR));
    }
}
