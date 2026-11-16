//
// Copyright 2026 Tabsdata Inc.
//

use crate::sea_query::executor::{SeaExecutor, op};
use futures_util::future::BoxFuture;
use sea_query::{PostgresQueryBuilder, QueryStatementWriter};
use sea_query_sqlx::SqlxValues;
use sqlx::postgres::{PgQueryResult, PgRow};
use sqlx::{Decode, Error, FromRow, Postgres, Type};
use std::marker::PhantomData;

/// QueryBuilder trait to convert from SeaQuery to String/Values tuple for sqlx.
pub trait SeaQuerySqlxBuild {
    fn build_sea_query(self) -> (String, SqlxValues);
}

impl<T> SeaQuerySqlxBuild for &mut T
where
    T: QueryStatementWriter,
{
    fn build_sea_query(self) -> (String, SqlxValues) {
        let (sql, values) = self.build(PostgresQueryBuilder);
        (sql, SqlxValues(values))
    }
}

impl SeaQuerySqlxBuild for (String, SqlxValues) {
    fn build_sea_query(self) -> (String, SqlxValues) {
        self
    }
}

/// SeaQuery builders
pub struct SeaQueryBuilder<T> {
    query: T,
}

pub struct SeaQueryAsBuilder<T, O> {
    query: T,
    _phantom: PhantomData<O>,
}

pub struct SeaQueryScalarBuilder<T, O> {
    query: T,
    _phantom: PhantomData<O>,
}

/// Extension trait for QueryStatementWriter (for fluent API)
pub trait SeaQueryExt: SeaQuerySqlxBuild + Sized {
    fn build_query(self) -> SeaQueryBuilder<Self> {
        SeaQueryBuilder { query: self }
    }

    fn build_query_as<O>(self) -> SeaQueryAsBuilder<Self, O> {
        SeaQueryAsBuilder {
            query: self,
            _phantom: PhantomData,
        }
    }

    fn build_query_scalar<O>(self) -> SeaQueryScalarBuilder<Self, O> {
        SeaQueryScalarBuilder {
            query: self,
            _phantom: PhantomData,
        }
    }
}

impl<T: SeaQuerySqlxBuild> SeaQueryExt for T {}

impl<T> SeaQueryBuilder<T>
where
    T: SeaQuerySqlxBuild,
{
    pub fn execute<'q>(
        self,
        pool: impl SeaExecutor + 'q,
    ) -> BoxFuture<'q, Result<PgQueryResult, Error>> {
        let (sql, values) = self.query.build_sea_query();
        pool.run_once(sql, values, op::execute)
    }

    pub fn fetch_all<'q>(
        self,
        pool: impl SeaExecutor + 'q,
    ) -> BoxFuture<'q, Result<Vec<PgRow>, Error>> {
        let (sql, values) = self.query.build_sea_query();
        pool.run_once(sql, values, op::fetch_all)
    }
}

impl<T, O> SeaQueryAsBuilder<T, O>
where
    T: SeaQuerySqlxBuild,
    O: Send + Unpin + for<'r> FromRow<'r, PgRow>,
{
    pub fn fetch_all<'c>(self, pool: impl SeaExecutor + 'c) -> BoxFuture<'c, Result<Vec<O>, Error>>
    where
        O: 'c,
    {
        let (sql, values) = self.query.build_sea_query();
        pool.run_once(sql, values, op::fetch_all_as::<O>)
    }

    /// Planned with the bound values on every call; for statements whose
    /// selectivity swings with them, such as a time window.
    pub fn fetch_all_planned_per_call<'c>(
        self,
        pool: impl SeaExecutor + 'c,
    ) -> BoxFuture<'c, Result<Vec<O>, Error>>
    where
        O: 'c,
    {
        let (sql, values) = self.query.build_sea_query();
        pool.run_once(sql, values, op::fetch_all_as_planned_per_call::<O>)
    }

    pub fn fetch_one<'c>(self, pool: impl SeaExecutor + 'c) -> BoxFuture<'c, Result<O, Error>>
    where
        O: 'c,
    {
        let (sql, values) = self.query.build_sea_query();
        pool.run_once(sql, values, op::fetch_one_as::<O>)
    }

    pub fn fetch_optional<'c>(
        self,
        pool: impl SeaExecutor + 'c,
    ) -> BoxFuture<'c, Result<Option<O>, Error>>
    where
        O: 'c,
    {
        let (sql, values) = self.query.build_sea_query();
        pool.run_once(sql, values, op::fetch_optional_as::<O>)
    }
}

impl<T, O> SeaQueryScalarBuilder<T, O>
where
    T: SeaQuerySqlxBuild,
    O: Send + Unpin + for<'r> Decode<'r, Postgres> + Type<Postgres>,
{
    pub fn fetch_all<'c>(self, pool: impl SeaExecutor + 'c) -> BoxFuture<'c, Result<Vec<O>, Error>>
    where
        O: 'c,
    {
        let (sql, values) = self.query.build_sea_query();
        pool.run_once(sql, values, op::fetch_all_scalar::<O>)
    }

    pub fn fetch_one<'c>(self, pool: impl SeaExecutor + 'c) -> BoxFuture<'c, Result<O, Error>>
    where
        O: 'c,
    {
        let (sql, values) = self.query.build_sea_query();
        pool.run_once(sql, values, op::fetch_one_scalar::<O>)
    }

    pub fn fetch_optional<'c>(
        self,
        pool: impl SeaExecutor + 'c,
    ) -> BoxFuture<'c, Result<Option<O>, Error>>
    where
        O: 'c,
    {
        let (sql, values) = self.query.build_sea_query();
        pool.run_once(sql, values, op::fetch_optional_scalar::<O>)
    }
}
