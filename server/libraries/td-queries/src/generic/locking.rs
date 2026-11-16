//
// Copyright 2026 Tabsdata Inc.
//

//! [`locking`](LockingExt::locking): where a statement that takes row locks
//! reports them, to be checked against the one order units take them in
//! ([`lock_order`](td_database::access::lock_order)). The generic statements
//! report themselves; a hand-written one reports before it runs. Without
//! td-database's `debug-lock` feature a report does nothing.

use ta_objects::Dao;
use ta_objects::errors::SqlError;
use td_database::access::lock_order::Locks;
use td_database::access::{Guard, LockOrder};
use td_database::sea_query::executor::SeaExecutor;

pub struct Locking<'e, E> {
    executor: &'e mut E,
}

pub trait LockingExt: SeaExecutor {
    fn locking(&mut self) -> Locking<'_, Self> {
        Locking { executor: self }
    }
}

impl<E: SeaExecutor> LockingExt for E {}

impl<E: SeaExecutor> Locking<'_, E> {
    /// A locking read or an update of `D`'s rows.
    pub async fn rows<D: Dao>(self) -> Result<(), SqlError> {
        self.check::<D>(Locks::Rows).await
    }

    /// An insert of `D`'s rows, which key-share locks the parent rows its
    /// foreign keys reference.
    pub async fn insert<D: Dao>(self) -> Result<(), SqlError> {
        self.check::<D>(Locks::Insert).await
    }

    /// A delete of `D`'s rows, which also deletes the rows of every table
    /// whose foreign key to `D` cascades.
    pub async fn delete<D: Dao>(self) -> Result<(), SqlError> {
        self.check::<D>(Locks::Delete).await
    }

    async fn check<D: Dao>(self, locks: Locks) -> Result<(), SqlError> {
        if !<D::Guard as Guard>::ROW_LOCKED {
            return Ok(());
        }
        LockOrder::check(self.executor, D::RELATION, locks)
            .await
            .map_err(|e| SqlError::AnySqlxError("lock order".to_owned(), e))?
            .map_err(SqlError::LockOrder)
    }
}
