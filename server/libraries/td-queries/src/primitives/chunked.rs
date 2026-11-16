//
// Copyright 2026 Tabsdata Inc.
//

//! Builders over a slice of conditions, OR-joined per chunk so a caller's
//! slice may exceed the bind-parameter limit.

use crate::Serves;
use crate::primitives::scd2::{close_query, open_interval_cond, stamp};
use crate::primitives::table::in_pk_order;
use sea_query::{
    Condition, DeleteStatement, InsertStatement, LockType, Query, SelectStatement, UpdateStatement,
};
use sqlx::FromRow;
use sqlx::postgres::PgRow;
use ta_objects::errors::SqlError;
use ta_objects::sql_condition::SqlCondition;
use ta_objects::{Dao, Insertable, PkDao, Scd2Dao, Scd2OpenDao, SelectDao, TableDao, UpdateDao};
use td_database::access::LockInstant;
use td_database::sea_query::builder::SeaQueryExt;
use tracing::trace;

pub(crate) const MAX_QUERY_CONDITIONS: usize = 100;

pub(crate) const MAX_INSERT_ROWS: usize = 100;

pub(crate) fn resolve_or<D: Dao>(items: &[impl SqlCondition<D>]) -> Condition {
    items
        .iter()
        .fold(Condition::any(), |cond, item| cond.add(item.resolve()))
}

pub(crate) fn trace_if_chunked<D: Dao>(len: usize) {
    if len > MAX_QUERY_CONDITIONS {
        trace!(
            entity = D::display_name(),
            values = len,
            max = MAX_QUERY_CONDITIONS,
            chunks = len.div_ceil(MAX_QUERY_CONDITIONS),
            "chunked query exceeded the per-statement condition limit",
        );
    }
}

/// One statement per chunk of `values`; `D` names the entity in errors and
/// the chunking trace, `O` is the decoded row.
pub(crate) async fn fetch_chunked<D, O, E, C>(
    mut executor: E,
    values: &[C],
    statement: impl Fn(&[C]) -> SelectStatement,
) -> Result<Vec<O>, SqlError>
where
    D: Dao,
    O: Send + Unpin + for<'r> FromRow<'r, PgRow>,
    E: Serves<D>,
{
    trace_if_chunked::<D>(values.len());
    let mut results = Vec::new();
    for chunk in values.chunks(MAX_QUERY_CONDITIONS) {
        let rows: Vec<O> = statement(chunk)
            .build_query_as()
            .fetch_all(&mut executor)
            .await
            .map_err(SqlError::on_read::<D>)?;
        results.extend(rows);
    }
    Ok(results)
}

pub(crate) fn insert_vec_query<D: Insertable>(daos: &[D]) -> Result<InsertStatement, SqlError> {
    let mut query = Query::insert();
    query.into_table(D::TABLE).columns(D::columns());
    for dao in daos {
        query.values(dao.insert_values())?;
    }
    Ok(query)
}

pub(crate) fn open_vec_query<D: Scd2OpenDao>(
    daos: &[D],
    at: LockInstant,
) -> Result<InsertStatement, SqlError> {
    let mut query = Query::insert();
    query
        .into_table(D::TABLE)
        .columns(D::columns().into_iter().chain([D::VALID_FROM]));
    for dao in daos {
        query.values(dao.insert_values().into_iter().chain([stamp(at)]))?;
    }
    Ok(query)
}

/// Pending versions minted at `at`: outside the timeline until they settle.
pub(crate) fn pending_vec_query<D: Scd2OpenDao>(
    daos: &[D],
    at: LockInstant,
) -> Result<InsertStatement, SqlError> {
    let mut query = Query::insert();
    query
        .into_table(D::TABLE)
        .columns(D::columns().into_iter().chain([D::VALID_FROM, D::VALID_TO]));
    for dao in daos {
        query.values(
            dao.insert_values()
                .into_iter()
                .chain([stamp(at), stamp(at)]),
        )?;
    }
    Ok(query)
}

pub(crate) fn close_chunk_query<D: TableDao + Scd2Dao>(
    chunk: &[impl SqlCondition<D>],
    extra: &Condition,
    at: LockInstant,
) -> Result<UpdateStatement, SqlError> {
    close_query::<D>(
        ChunkCondition {
            chunk: resolve_or::<D>(chunk),
            extra: extra.clone(),
        },
        at,
    )
}

struct ChunkCondition {
    chunk: Condition,
    extra: Condition,
}

impl<D: Dao> SqlCondition<D> for ChunkCondition {
    fn resolve(&self) -> Condition {
        Condition::all()
            .add(self.chunk.clone())
            .add(self.extra.clone())
    }
}

pub(crate) fn update_chunk_query<U: UpdateDao>(
    dao: &U,
    chunk: &[impl SqlCondition<U::FilterBy>],
) -> UpdateStatement
where
    U::FilterBy: PkDao,
{
    Query::update()
        .table(U::TABLE)
        .values(dao.update_values())
        .cond_where(in_pk_order::<U::FilterBy>(
            resolve_or::<U::FilterBy>(chunk),
            LockType::NoKeyUpdate,
        ))
        .take()
}

pub(crate) fn delete_chunk_query<D: TableDao + PkDao>(
    chunk: &[impl SqlCondition<D>],
) -> DeleteStatement {
    Query::delete()
        .from_table(D::TABLE)
        .cond_where(in_pk_order::<D>(resolve_or::<D>(chunk), LockType::Update))
        .take()
}

pub(crate) fn update_open_chunk_query<U: UpdateDao>(
    dao: &U,
    chunk: &[impl SqlCondition<U::FilterBy>],
) -> UpdateStatement
where
    U::FilterBy: Scd2Dao,
{
    Query::update()
        .table(U::TABLE)
        .values(dao.update_values())
        .cond_where(resolve_or::<U::FilterBy>(chunk))
        .cond_where(open_interval_cond::<U::FilterBy>())
        .take()
}

pub(crate) fn select_chunk<D: SelectDao>(
    chunk: &[impl SqlCondition<D>],
    extra: Condition,
) -> SelectStatement {
    Query::select()
        .columns(D::columns())
        .from(D::TABLE)
        .cond_where(resolve_or::<D>(chunk))
        .cond_where(extra)
        .order_by_columns(D::order_by())
        .take()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generic::grain::{Current, LastVersion, Unversioned, VisibleAt, select_chunk_in};
    use sea_query::{Alias, Asterisk, PostgresQueryBuilder};
    use ta_objects::{IntervalColumns, Typed, TypedEnum, TypedOpenApi, TypedSerde, TypedSqlx};
    use td_common::datetime::Timestamp;

    #[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi)]
    struct TestId(String);

    #[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi)]
    struct TestName(String);

    #[derive(TypedEnum, TypedSerde, TypedSqlx, TypedOpenApi)]
    enum TestStatus {
        #[typed_enum(rename = "A")]
        Active,
    }

    #[ta_objects::Dao]
    #[dao(table = "test_chunked", ops(select, insert, delete))]
    struct TestDao {
        #[dao(pk)]
        pub id: TestId,
        pub name: TestName,
        pub status: TestStatus,
    }

    #[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi)]
    struct TestPartition(String);

    #[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi)]
    struct TestValidFrom(i64);

    #[derive(Typed, TypedSerde, TypedSqlx, TypedOpenApi)]
    struct TestValidTo(i64);

    #[derive(Debug, Clone, sqlx::FromRow)]
    struct Scd2Interval {
        valid_from: TestValidFrom,
        valid_to: TestValidTo,
    }

    impl IntervalColumns for Scd2Interval {
        type ValidFrom = TestValidFrom;
        type ValidTo = TestValidTo;
    }

    fn lock_at(millis: i64) -> LockInstant {
        LockInstant::asserted(Timestamp::try_from(millis).unwrap())
    }

    #[derive(TypedEnum, TypedSerde, TypedSqlx, TypedOpenApi)]
    enum TestVStatus {
        #[typed_enum(rename = "A")]
        Active,
    }

    #[ta_objects::Dao]
    #[dao(table = "test_chunked_versioned", ops(insert), scd2)]
    struct TestScd2InsertDao {
        #[dao(pk)]
        pub id: TestId,
        #[dao(partition_by)]
        pub partition_id: TestPartition,
        pub status: TestVStatus,
    }

    #[ta_objects::Dao]
    #[dao(table = "test_chunked_versioned", ops(select), scd2)]
    struct TestScd2Dao {
        #[dao(flatten)]
        pub base: TestScd2InsertDao,
        #[dao(flatten)]
        pub interval: Scd2Interval,
    }

    #[ta_objects::Dao]
    #[dao(table = "test_chunked_current_table", ops(insert), scd2)]
    struct TestCurrentInsertDao {
        #[dao(pk)]
        pub id: TestId,
        #[dao(partition_by)]
        pub partition_id: TestPartition,
        pub status: TestVStatus,
    }

    #[ta_objects::Dao]
    #[dao(table = "test_chunked_current_table", ops(select), scd2)]
    struct TestCurrentDao {
        #[dao(flatten)]
        pub base: TestCurrentInsertDao,
        #[dao(flatten)]
        pub interval: Scd2Interval,
    }

    #[test]
    fn test_insert_vec_query() {
        let dao1 = TestDao {
            id: TestId::try_from("i1").unwrap(),
            name: TestName::try_from("n1").unwrap(),
            status: TestStatus::Active,
        };
        let dao2 = TestDao {
            id: TestId::try_from("i2").unwrap(),
            name: TestName::try_from("n2").unwrap(),
            status: TestStatus::Active,
        };
        let sql = insert_vec_query::<TestDao>(&[dao1, dao2])
            .unwrap()
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"INSERT INTO "test_chunked" ("id", "name", "status") VALUES ('i1', 'n1', 'A'), ('i2', 'n2', 'A')"#
        );
    }

    #[test]
    fn test_resolve_or() {
        let ids = vec![
            TestId::try_from("a").unwrap(),
            TestId::try_from("b").unwrap(),
        ];
        let cond = resolve_or::<TestDao>(&ids);
        let sql = Query::select()
            .column(Asterisk)
            .from(Alias::new("t"))
            .cond_where(cond)
            .to_string(PostgresQueryBuilder);
        assert_eq!(sql, r#"SELECT * FROM "t" WHERE "id" = 'a' OR "id" = 'b'"#);
    }

    #[test]
    fn test_unversioned_chunk_query() {
        let ids = vec![
            TestId::try_from("x").unwrap(),
            TestId::try_from("y").unwrap(),
        ];
        let sql = select_chunk_in::<TestDao, _>(&Unversioned, &ids, &Condition::all())
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT "id", "name", "status" FROM "test_chunked" WHERE ("id" = 'x' OR "id" = 'y') AND TRUE ORDER BY "id" DESC"#
        );
    }

    #[ta_objects::Dao]
    #[dao(table = "test_chunked", ops(update(TestDao)))]
    struct TestUpdateDao {
        pub id: TestId,
        pub name: TestName,
        pub status: TestStatus,
    }

    #[test]
    fn test_update_chunk_query() {
        let dao = TestUpdateDao {
            id: TestId::try_from("i1").unwrap(),
            name: TestName::try_from("updated").unwrap(),
            status: TestStatus::Active,
        };
        let ids = vec![
            TestId::try_from("i1").unwrap(),
            TestId::try_from("i2").unwrap(),
        ];
        let sql = update_chunk_query::<TestUpdateDao>(&dao, &ids).to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"UPDATE "test_chunked" SET "id" = 'i1', "name" = 'updated', "status" = 'A' WHERE "id" IN (SELECT "id" FROM "test_chunked" WHERE "id" = 'i1' OR "id" = 'i2' ORDER BY "id" ASC FOR NO KEY UPDATE)"#
        );
    }

    #[test]
    fn test_visible_at_chunk_query() {
        let ids = vec![
            TestPartition::try_from("p1").unwrap(),
            TestPartition::try_from("p2").unwrap(),
        ];
        let on = TestValidFrom::try_from(100).unwrap();
        let sql = select_chunk_in::<TestScd2Dao, _>(&VisibleAt(&on), &ids, &Condition::all())
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT "id", "partition_id", "status", "valid_from", "valid_to" FROM "test_chunked_versioned" WHERE ("partition_id" = 'p1' OR "partition_id" = 'p2') AND ("valid_from" <= 100 AND "valid_to" > 100 AND TRUE) ORDER BY "id" DESC"#
        );
    }

    #[test]
    fn test_open_vec_query() {
        let dao1 = TestScd2InsertDao {
            id: TestId::try_from("i1").unwrap(),
            partition_id: TestPartition::try_from("p1").unwrap(),
            status: TestVStatus::Active,
        };
        let dao2 = TestScd2InsertDao {
            id: TestId::try_from("i2").unwrap(),
            partition_id: TestPartition::try_from("p2").unwrap(),
            status: TestVStatus::Active,
        };
        let sql = open_vec_query::<TestScd2InsertDao>(&[dao1, dao2], lock_at(100))
            .unwrap()
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"INSERT INTO "test_chunked_versioned" ("id", "partition_id", "status", "valid_from") VALUES ('i1', 'p1', 'A', '1970-01-01 00:00:00.100000 +00:00'), ('i2', 'p2', 'A', '1970-01-01 00:00:00.100000 +00:00')"#
        );
    }

    #[test]
    fn test_pending_vec_query_mints_empty_intervals() {
        let dao = TestScd2InsertDao {
            id: TestId::try_from("i1").unwrap(),
            partition_id: TestPartition::try_from("p1").unwrap(),
            status: TestVStatus::Active,
        };
        let sql = pending_vec_query::<TestScd2InsertDao>(&[dao], lock_at(100))
            .unwrap()
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"INSERT INTO "test_chunked_versioned" ("id", "partition_id", "status", "valid_from", "valid_to") VALUES ('i1', 'p1', 'A', '1970-01-01 00:00:00.100000 +00:00', '1970-01-01 00:00:00.100000 +00:00')"#
        );
    }

    #[test]
    fn test_close_chunk_query() {
        let ids = vec![
            TestPartition::try_from("p1").unwrap(),
            TestPartition::try_from("p2").unwrap(),
        ];
        let sql = close_chunk_query::<TestScd2Dao>(&ids, &Condition::all(), lock_at(100))
            .unwrap()
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"UPDATE "test_chunked_versioned" SET "valid_to" = '1970-01-01 00:00:00.100000 +00:00' WHERE ("partition_id" = 'p1' OR "partition_id" = 'p2') AND TRUE AND "valid_to" = ('infinity'::timestamptz)"#
        );
    }

    #[ta_objects::Dao]
    #[dao(table = "test_chunked_versioned", ops(update(TestScd2Dao)))]
    struct TestScd2Update {
        status: Option<TestVStatus>,
    }

    #[test]
    fn test_update_open_chunk_query() {
        let ids = vec![
            TestPartition::try_from("p1").unwrap(),
            TestPartition::try_from("p2").unwrap(),
        ];
        let update = TestScd2Update {
            status: Some(TestVStatus::Active),
        };
        let sql = update_open_chunk_query(&update, &ids).to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"UPDATE "test_chunked_versioned" SET "status" = 'A' WHERE ("partition_id" = 'p1' OR "partition_id" = 'p2') AND "valid_to" = ('infinity'::timestamptz)"#
        );
    }

    #[test]
    fn test_current_chunk_query() {
        let ids = vec![
            TestPartition::try_from("p1").unwrap(),
            TestPartition::try_from("p2").unwrap(),
        ];
        let sql = select_chunk_in::<TestCurrentDao, _>(&Current, &ids, &Condition::all())
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT "id", "partition_id", "status", "valid_from", "valid_to" FROM "test_chunked_current_table" WHERE ("partition_id" = 'p1' OR "partition_id" = 'p2') AND ("valid_to" = ('infinity'::timestamptz) AND TRUE) ORDER BY "id" DESC"#
        );
    }

    #[test]
    fn test_last_version_chunk_query() {
        let ids = vec![
            TestPartition::try_from("p1").unwrap(),
            TestPartition::try_from("p2").unwrap(),
        ];
        let sql = select_chunk_in::<TestCurrentDao, _>(&LastVersion, &ids, &Condition::all())
            .to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT "id", "partition_id", "status", "valid_from", "valid_to" FROM "test_chunked_current_table" WHERE ("partition_id" = 'p1' OR "partition_id" = 'p2') AND ((NOT EXISTS(SELECT 1 FROM "test_chunked_current_table" AS "later" WHERE "later"."partition_id" = "test_chunked_current_table"."partition_id" AND ("later"."valid_from", "later"."id") > ("test_chunked_current_table"."valid_from", "test_chunked_current_table"."id"))) AND TRUE) ORDER BY "id" DESC"#
        );
    }
}
