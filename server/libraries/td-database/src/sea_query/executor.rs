//
// Copyright 2026 Tabsdata Inc.
//

//! [`SeaExecutor`] — running a sea-query statement against one database domain.
//! An implementor supplies [`run`](SeaExecutor::run), which obtains a
//! [`PgConnection`] and applies a [`RunOp`]; the fetch terminals of
//! [`builder`](crate::sea_query::builder) pick the op.
//!
//! [`RunOp`] is a `fn` pointer rather than a closure on purpose: it makes the
//! `for<'a>` binding explicit, which closure inference will not produce for a
//! future borrowing its connection argument.
//!
//! The SQL is owned: sqlx takes only `'static` or generated text.

use crate::access::LockOrder;
use crate::domain::Domained;
use crate::generated_sql::generated;
use crate::pool::TdPool;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use sea_query_sqlx::SqlxValues;
use sqlx::postgres::{PgConnection, PgPool, PgQueryResult, PgRow};
use sqlx::{Decode, Error, FromRow, Postgres, Type};

/// The `'a` binds the connection and the future together, so the future may
/// borrow it.
pub type RunOp<T> =
    for<'a> fn(String, SqlxValues, &'a mut PgConnection) -> BoxFuture<'a, Result<T, Error>>;

pub(crate) mod op {
    use super::*;

    macro_rules! op {
        ($name:ident, $ret:ty, $query:ident, $fetch:ident) => {
            pub(crate) fn $name<'a>(
                sql: String,
                values: SqlxValues,
                conn: &'a mut PgConnection,
            ) -> BoxFuture<'a, Result<$ret, Error>> {
                async move { sqlx::$query(generated(sql), values).$fetch(conn).await }.boxed()
            }
        };
        ($name:ident, $ret:ty, $query:ident, $fetch:ident, $o:ident: $($bound:tt)+) => {
            pub(crate) fn $name<'a, $o: Send + Unpin + $($bound)+>(
                sql: String,
                values: SqlxValues,
                conn: &'a mut PgConnection,
            ) -> BoxFuture<'a, Result<$ret, Error>> {
                async move { sqlx::$query(generated(sql), values).$fetch(conn).await }.boxed()
            }
        };
    }

    /// An unnamed statement: PostgreSQL plans it at bind time with the real
    /// parameter values, where a named statement's generic plan is blind to
    /// them after its fifth execution on a connection.
    pub(crate) fn fetch_all_as_planned_per_call<
        'a,
        O: Send + Unpin + for<'r> FromRow<'r, PgRow>,
    >(
        sql: String,
        values: SqlxValues,
        conn: &'a mut PgConnection,
    ) -> BoxFuture<'a, Result<Vec<O>, Error>> {
        async move {
            sqlx::query_as_with(generated(sql), values)
                .persistent(false)
                .fetch_all(conn)
                .await
        }
        .boxed()
    }

    op!(execute, PgQueryResult, query_with, execute);
    op!(fetch_all, Vec<PgRow>, query_with, fetch_all);

    op!(fetch_all_as, Vec<O>, query_as_with, fetch_all, O: for<'r> FromRow<'r, PgRow>);
    op!(fetch_one_as, O, query_as_with, fetch_one, O: for<'r> FromRow<'r, PgRow>);
    op!(fetch_optional_as, Option<O>, query_as_with, fetch_optional, O: for<'r> FromRow<'r, PgRow>);

    op!(fetch_all_scalar, Vec<O>, query_scalar_with, fetch_all,
        O: for<'r> Decode<'r, Postgres> + Type<Postgres>);
    op!(fetch_one_scalar, O, query_scalar_with, fetch_one,
        O: for<'r> Decode<'r, Postgres> + Type<Postgres>);
    op!(fetch_optional_scalar, Option<O>, query_scalar_with, fetch_optional,
        O: for<'r> Decode<'r, Postgres> + Type<Postgres>);
}

/// Sqlx executor for SeaQueries; serves exactly one database domain
/// ([`Domained`] supertrait). Implemented by what holds the connection, so a
/// borrow of an executor is an executor too: a helper handed `&mut conn`
/// leaves `conn` to its caller.
pub trait SeaExecutor: Domained + Send + Sized {
    fn run<'e, T: Send + 'e>(
        &'e mut self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>>;

    /// [`Self::run`] on an executor the statement consumes, which is what a
    /// fetch terminal is handed.
    fn run_once<'e, T: Send + 'e>(
        mut self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>>
    where
        Self: 'e,
    {
        async move { self.run(sql, values, op).await }.boxed()
    }

    /// The row locks the unit behind this executor has taken, when it is a
    /// unit of work: a bare pool runs each statement on its own.
    fn lock_order(&mut self) -> Option<&mut LockOrder> {
        None
    }
}

impl<E: SeaExecutor> SeaExecutor for &mut E {
    fn run<'e, T: Send + 'e>(
        &'e mut self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>> {
        E::run(self, sql, values, op)
    }

    fn run_once<'e, T: Send + 'e>(
        self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>>
    where
        Self: 'e,
    {
        E::run(self, sql, values, op)
    }

    fn lock_order(&mut self) -> Option<&mut LockOrder> {
        E::lock_order(self)
    }
}

/// Per statement, as sqlx does internally when handed a pool.
impl SeaExecutor for &'_ PgPool {
    fn run<'e, T: Send + 'e>(
        &'e mut self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>> {
        (*self).run_once(sql, values, op)
    }

    fn run_once<'e, T: Send + 'e>(
        self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>>
    where
        Self: 'e,
    {
        let pool = self.clone();
        async move {
            let mut conn = pool.acquire().await?;
            op(sql, values, &mut conn).await
        }
        .boxed()
    }
}

impl SeaExecutor for &'_ TdPool {
    fn run<'e, T: Send + 'e>(
        &'e mut self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>> {
        (*self).run_once(sql, values, op)
    }

    fn run_once<'e, T: Send + 'e>(
        self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>>
    where
        Self: 'e,
    {
        self.as_ref().run_once(sql, values, op)
    }
}

impl SeaExecutor for PgConnection {
    fn run<'e, T: Send + 'e>(
        &'e mut self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>> {
        op(sql, values, self)
    }
}
