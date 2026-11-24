//
// Copyright 2026 Tabsdata Inc.
//

//! Statements tests use to observe or hold the database itself: sessions,
//! locks and triggers, rather than rows.

use sqlx::{Encode, Error, Executor, PgConnection, Postgres, Type};
use std::time::Duration;
use td_database::domain::Apiserver;
use td_database::test_utils::generated;
use td_database::test_utils::waiting_on;
use td_objects::types::basic::ProjectId;

/// A setting's value on `conn`, as `SHOW` prints it.
pub async fn show_setting(conn: &mut PgConnection, setting: &str) -> Result<String, Error> {
    sqlx::query_scalar("SELECT current_setting($1)")
        .bind(setting)
        .fetch_one(conn)
        .await
}

/// Holds `table` against every other reader and writer until `conn`'s
/// transaction ends.
pub async fn lock_table_exclusive(conn: &mut PgConnection, table: &str) -> Result<(), Error> {
    conn.execute(generated(format!(
        "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
    )))
    .await
    .map(|_| ())
}

/// Takes `id`'s row of `table` `FOR UPDATE` without waiting: an error when
/// another transaction holds it.
pub async fn lock_row_nowait<'q, I>(
    conn: &mut PgConnection,
    table: &str,
    id: I,
) -> Result<(), Error>
where
    I: 'q + Encode<'q, Postgres> + Type<Postgres> + Send,
{
    sqlx::query(generated(format!(
        "SELECT 1 FROM {table} WHERE id = $1 FOR UPDATE NOWAIT"
    )))
    .bind(id)
    .execute(conn)
    .await
    .map(|_| ())
}

/// How many locks other backends hold on `relation`.
pub async fn locks_held_by_others(conn: &mut PgConnection, relation: &str) -> Result<i64, Error> {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_locks \
         WHERE relation = $1::regclass AND pid <> pg_backend_pid()",
    )
    .bind(relation)
    .fetch_one(conn)
    .await
}

/// Whether a unit queues on `project`'s lock, not on a row, within `within`.
pub async fn wait_until_queued_on_lock(project: &ProjectId, within: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        if waiting_on::<Apiserver>(project) > 0 {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
