//
// Copyright 2026 Tabsdata Inc.
//

//! The order row locks are taken in, against a live PostgreSQL. A statement
//! locking several rows takes them in primary-key order, which PostgreSQL
//! does not document, so it is pinned here: with the highest row held
//! elsewhere, the statement waits on it already holding every lower one. A
//! unit that locks a parent table after a child fails on its own.

use crate::Queries;
use crate::test_utils::SeedEntry;
use crate::test_utils::probes::lock_row_nowait;
use sqlx::{Connection, PgConnection, PgPool};
use std::time::Duration;
use ta_objects::errors::SqlError;
use td_database::access::{Global, RW};
use td_database::connection::PgConnectionExt;
use td_database::domain::{Apiserver, DomainConnection};
use td_database::pool::TdPool;
use td_objects::dxo::ui_data::UserUiDataDB;
use td_objects::dxo::user::UserDB;
use td_objects::dxo::user_role::UserRoleDB;
use td_objects::types::basic::{
    AtTime, UiDataDocument, UiDataEtag, UserEnabled, UserId, UserName, UserUiDataId,
};

const WITHIN: Duration = Duration::from_secs(10);

async fn users(db: &TdPool) -> Vec<UserId> {
    let mut ids = Vec::new();
    for name in ["u_order_a", "u_order_b", "u_order_c"] {
        let user = db
            .seed()
            .user(&UserName::try_from(name).unwrap(), &UserEnabled::TRUE)
            .await
            .unwrap();
        ids.push(user.id);
    }
    ids.sort();
    ids
}

async fn side_connection(db: &TdPool) -> PgConnection {
    let pool: &PgPool = db.as_ref();
    let mut conn = PgConnection::connect_with(&pool.connect_options())
        .await
        .unwrap();
    let schema: String = sqlx::query_scalar("SELECT current_schema()::text")
        .fetch_one(pool)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SET search_path TO \"{schema}\""
    )))
    .execute(&mut conn)
    .await
    .unwrap();
    conn
}

async fn hold(conn: &mut PgConnection, table: &str, id: String) {
    sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
    lock_row_nowait(conn, table, id).await.unwrap();
}

async fn is_held(conn: &mut PgConnection, table: &str, id: String) -> bool {
    lock_row_nowait(conn, table, id).await.is_err()
}

fn unit(
    trx: sqlx::Transaction<'static, sqlx::Postgres>,
) -> DomainConnection<Apiserver, Global, RW> {
    DomainConnection::asserted(trx)
}

#[td_test::test(db)]
async fn test_a_locking_read_takes_its_rows_in_primary_key_order(db: TdPool) {
    let ids = users(&db).await;
    let (lowest, highest) = (ids[0], ids[2]);
    let mut holder = side_connection(&db).await;
    hold(&mut holder, "users", highest.to_string()).await;

    let mut locking = unit(db.begin().await.unwrap());
    let reading = tokio::spawn(async move {
        let rows: Vec<UserDB> = locking.for_update().fetch_all(()).await.unwrap();
        rows.len()
    });
    assert!(holder.wait_until_blocking(1, WITHIN).await.unwrap());

    let mut probe = side_connection(&db).await;
    assert!(
        is_held(&mut probe, "users", lowest.to_string()).await,
        "the read waits on the highest row without holding the lowest"
    );
    sqlx::query("ROLLBACK").execute(&mut holder).await.unwrap();
    assert!(reading.await.unwrap() >= ids.len());
}

#[td_test::test(db)]
async fn test_a_delete_of_several_rows_takes_them_in_primary_key_order(db: TdPool) {
    let ids = users(&db).await;
    let mut rows = Vec::new();
    for id in &ids {
        let row = UserUiDataId::default();
        db.insert(&UserUiDataDB {
            id: row,
            user_id: *id,
            etag: UiDataEtag::mint(),
            modified_on: AtTime::now().into(),
            data: UiDataDocument::try_from("{}").unwrap(),
        })
        .await
        .unwrap();
        rows.push(row);
    }
    rows.sort();
    let (lowest, highest) = (rows[0], rows[2]);
    let mut holder = side_connection(&db).await;
    hold(&mut holder, "user_ui_data", highest.to_string()).await;

    let mut deleting = unit(db.begin().await.unwrap());
    let wanted = ids.clone();
    let delete = tokio::spawn(async move {
        deleting
            .chunked()
            .delete::<UserUiDataDB>(&wanted)
            .await
            .map(|_| ())
    });
    assert!(holder.wait_until_blocking(1, WITHIN).await.unwrap());

    let mut probe = side_connection(&db).await;
    assert!(
        is_held(&mut probe, "user_ui_data", lowest.to_string()).await,
        "the delete waits on the highest row without holding the lowest"
    );
    sqlx::query("ROLLBACK").execute(&mut holder).await.unwrap();
    delete.await.unwrap().unwrap();
}

#[td_test::test(db)]
async fn test_a_parent_locked_after_its_child_fails_the_unit(db: TdPool) {
    let admin = UserId::admin();
    let mut conn = unit(db.begin().await.unwrap());
    let _: Vec<UserRoleDB> = conn.for_update().fetch_all(&admin).await.unwrap();
    let late = conn.for_update().fetch_one::<UserDB>(&admin).await;
    assert!(
        matches!(late, Err(SqlError::LockOrder(_))),
        "a parent locked after its child must fail: {late:?}"
    );
}

#[td_test::test(db)]
async fn test_a_parent_locked_before_its_children_passes(db: TdPool) {
    let admin = UserId::admin();
    let mut conn = unit(db.begin().await.unwrap());
    let _: UserDB = conn.for_update().fetch_one(&admin).await.unwrap();
    conn.delete::<UserUiDataDB>(&admin).await.unwrap();
    let _: Vec<UserRoleDB> = conn.for_update().fetch_all(&admin).await.unwrap();
    let _: UserDB = conn.for_update().fetch_one(&admin).await.unwrap();
}
