//
// Copyright 2026 Tabsdata Inc.
//

//! [`DomainConnection`] — a connection to one domain. `&mut
//! DomainConnection<D, S, M>` IS the domain's executor: query it directly
//! (`conn...`). Opening and closing the transaction it runs in belong to
//! its [`AccessMode`] `M`, which the type keeps: a write needs a
//! [`WriteMode`](crate::access::WriteMode), and work that must run under a
//! lock asks for it with [`Holds`](crate::access::Holds).

use crate::access::{AccessMode, DbScope, LockOrder};
use crate::domain::{DbDomain, Domained};
use crate::sea_query::executor::{RunOp, SeaExecutor};
use futures_util::future::BoxFuture;
use sea_query_sqlx::SqlxValues;
use sqlx::Error;
use sqlx::Postgres;
use sqlx::Transaction;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};

pub struct DomainConnection<D: DbDomain, S: DbScope, M: AccessMode> {
    conn: Transaction<'static, Postgres>,
    order: LockOrder,
    _d: PhantomData<D>,
    _s: PhantomData<S>,
    _m: PhantomData<M>,
}

impl<D: DbDomain, S: DbScope, M: AccessMode> DomainConnection<D, S, M> {
    /// Only the access layer opens one, so its mode is what the unit holds.
    pub(crate) fn new(conn: Transaction<'static, Postgres>, order: LockOrder) -> Self {
        Self {
            conn,
            order,
            _d: PhantomData,
            _s: PhantomData,
            _m: PhantomData,
        }
    }

    /// Tests stand in for the access layer: the caller asserts `conn` is
    /// pointed at `D`'s schema, in scope `S`, opened as `M`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn asserted(conn: Transaction<'static, Postgres>) -> Self {
        Self::new(conn, LockOrder::default())
    }

    pub async fn commit(self) -> Result<(), Error> {
        self.conn.commit().await
    }

    pub async fn rollback(self) -> Result<(), Error> {
        self.conn.rollback().await
    }

    /// The transaction itself, for a re-typing that keeps the unit of work —
    /// see `GatedConnection::enter_project`.
    pub(crate) fn into_transaction(self) -> (Transaction<'static, Postgres>, LockOrder) {
        (self.conn, self.order)
    }
}

impl<D: DbDomain, S: DbScope, M: AccessMode> Deref for DomainConnection<D, S, M> {
    type Target = Transaction<'static, Postgres>;

    fn deref(&self) -> &Self::Target {
        &self.conn
    }
}

impl<D: DbDomain, S: DbScope, M: AccessMode> DerefMut for DomainConnection<D, S, M> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.conn
    }
}

impl<D: DbDomain, S: DbScope, M: AccessMode> Domained for DomainConnection<D, S, M> {
    type Domain = D;
    type Scope = S;
    type Mode = M;
}

impl<D: DbDomain, S: DbScope, M: AccessMode> SeaExecutor for DomainConnection<D, S, M> {
    fn run<'e, T: Send + 'e>(
        &'e mut self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>> {
        op(sql, values, &mut self.conn)
    }

    fn lock_order(&mut self) -> Option<&mut LockOrder> {
        Some(&mut self.order)
    }
}
