//
// Copyright 2026 Tabsdata Inc.
//

use super::Locks;
use crate::sea_query::executor::SeaExecutor;
use sqlx::Error;

#[derive(Debug, Clone, Default)]
pub struct SharedLockRanks;

#[derive(Debug, Default)]
pub struct LockOrder;

impl LockOrder {
    pub(crate) fn sharing(_ranks: SharedLockRanks) -> Self {
        Self
    }

    pub async fn check<E: SeaExecutor>(
        _executor: &mut E,
        _relation: &str,
        _locks: Locks,
    ) -> Result<Result<(), String>, Error> {
        Ok(Ok(()))
    }
}
