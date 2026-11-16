//
// Copyright 2026 Tabsdata Inc.
//

use std::collections::HashSet;
use td_database::pool::TdPool;
use td_objects::registered_daos;

/// Checks that no foreign key of the schema `db` serves joins a row-locked
/// table to one that is not: the lock an insert takes through it would be
/// one no unit orders.
pub async fn assert_foreign_keys_stay_among_row_locked_tables(db: &TdPool) {
    let mut conn = db.begin().await.expect("a connection");
    let keys: Vec<(String, String)> = sqlx::query_as(
        "SELECT DISTINCT c.relname::text, p.relname::text \
         FROM pg_constraint k \
         JOIN pg_class c ON c.oid = k.conrelid \
         JOIN pg_class p ON p.oid = k.confrelid \
         WHERE k.contype = 'f' AND c.oid <> p.oid \
           AND c.relnamespace = current_schema()::regnamespace",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("pg_constraint is readable");
    assert!(
        !keys.is_empty(),
        "no foreign keys found; the catalog query may be broken"
    );

    let mut row_locked: HashSet<String> = HashSet::new();
    for dao in registered_daos() {
        let proj = (dao.describe)();
        if proj.row_locked {
            row_locked.insert(proj.table.clone());
        }
    }

    let crossing: Vec<String> = keys
        .iter()
        .filter(|(child, parent)| row_locked.contains(child) != row_locked.contains(parent))
        .map(|(child, parent)| format!("`{child}` references `{parent}`"))
        .collect();
    assert!(
        crossing.is_empty(),
        "foreign keys between a row-locked table and one that is not take locks no unit orders:\n  {}",
        crossing.join("\n  "),
    );

    assert!(
        keys.iter()
            .any(|(child, parent)| row_locked.contains(child) && row_locked.contains(parent)),
        "no foreign key joins two row-locked tables; the DAO registry may not match the catalog"
    );
}
