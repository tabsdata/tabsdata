//
// Copyright 2026 Tabsdata Inc.
//

use std::collections::{BTreeSet, HashMap};
use td_database::pool::TdPool;
use td_objects::registered_daos;

/// The columns of every unique index (constraints included), per table.
async fn unique_indexes(db: &TdPool) -> HashMap<String, Vec<BTreeSet<String>>> {
    let mut conn = db.begin().await.expect("a connection");
    let rows: Vec<(String, Vec<String>)> = sqlx::query_as(
        "SELECT t.relname::text, \
                array_agg(a.attname::text ORDER BY k.ord) \
         FROM pg_index i \
         JOIN pg_class t ON t.oid = i.indrelid \
         JOIN pg_class x ON x.oid = i.indexrelid \
         CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) \
         JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum \
         WHERE i.indisunique AND k.ord <= i.indnkeyatts \
           AND t.relnamespace = current_schema()::regnamespace \
         GROUP BY t.relname, x.relname",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("pg_index is readable");
    let mut indexes: HashMap<String, Vec<BTreeSet<String>>> = HashMap::new();
    for (table, columns) in rows {
        indexes
            .entry(table)
            .or_default()
            .push(columns.into_iter().collect());
    }
    indexes
}

/// The tables a view reads, through the views it reads, each with its
/// columns; a table reads itself.
async fn base_tables(db: &TdPool) -> HashMap<String, Vec<(String, BTreeSet<String>)>> {
    let mut conn = db.begin().await.expect("a connection");
    let columns: Vec<(String, Vec<String>)> = sqlx::query_as(
        "SELECT c.relname::text, array_agg(a.attname::text) \
         FROM pg_class c \
         JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
         WHERE c.relkind IN ('r', 'p') AND c.relnamespace = current_schema()::regnamespace \
         GROUP BY c.relname",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("pg_attribute is readable");
    let columns: HashMap<String, BTreeSet<String>> = columns
        .into_iter()
        .map(|(table, cols)| (table, cols.into_iter().collect()))
        .collect();
    // pg_depend, not information_schema: the latter shows only views the
    // current user owns, and the test role is not their owner.
    let reads: Vec<(String, String)> = sqlx::query_as(
        "SELECT DISTINCT v.relname::text, t.relname::text \
         FROM pg_depend d \
         JOIN pg_rewrite r ON r.oid = d.objid \
         JOIN pg_class v ON v.oid = r.ev_class \
         JOIN pg_class t ON t.oid = d.refobjid \
         WHERE d.classid = 'pg_rewrite'::regclass \
           AND d.refclassid = 'pg_class'::regclass \
           AND v.relkind = 'v' AND t.relkind IN ('r', 'p', 'v') AND t.oid <> v.oid \
           AND v.relnamespace = current_schema()::regnamespace",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("pg_depend is readable");
    let mut read_by: HashMap<String, Vec<String>> = HashMap::new();
    for (view, relation) in reads {
        read_by.entry(view).or_default().push(relation);
    }
    let tables_of = |relation: &String| -> BTreeSet<String> {
        let mut found = BTreeSet::new();
        let mut pending = vec![relation.clone()];
        let mut seen = BTreeSet::new();
        while let Some(next) = pending.pop() {
            if !seen.insert(next.clone()) {
                continue;
            }
            if columns.contains_key(&next) {
                found.insert(next.clone());
            }
            pending.extend(read_by.get(&next).into_iter().flatten().cloned());
        }
        found
    };
    columns
        .keys()
        .chain(read_by.keys())
        .map(|relation| {
            let tables = tables_of(relation)
                .into_iter()
                .map(|table| {
                    let cols = columns[&table].clone();
                    (table, cols)
                })
                .collect();
            (relation.clone(), tables)
        })
        .collect()
}

/// Checks every registered DAO on the schema `db` serves: each `unique(..)`
/// and `project_scoped(unique(..))` set must be backed by a unique index on
/// the relation, or on a table its view reads, whose columns are among the
/// set's (and `project_id`, for a project's set).
pub async fn assert_unique_keys_are_index_backed(db: &TdPool) {
    let indexes = unique_indexes(db).await;
    let bases = base_tables(db).await;

    let mut checked = 0;
    let mut wrong = Vec::new();
    for dao in registered_daos() {
        let proj = (dao.describe)();
        let Some(relation_bases) = bases.get(&proj.table) else {
            continue;
        };
        for key in &proj.unique_keys {
            checked += 1;
            let mut allowed: BTreeSet<String> = key.columns.iter().cloned().collect();
            if key.in_project {
                allowed.insert("project_id".to_owned());
            }
            let candidates: Vec<&(String, BTreeSet<String>)> = relation_bases
                .iter()
                .filter(|(_, cols)| key.columns.iter().all(|c| cols.contains(c)))
                .collect();
            let backed = candidates.iter().any(|(table, _)| {
                indexes
                    .get(table)
                    .into_iter()
                    .flatten()
                    .any(|index| index.is_subset(&allowed))
            });
            if !backed {
                let tables: Vec<&str> = candidates.iter().map(|(t, _)| t.as_str()).collect();
                wrong.push(format!(
                    "`{}` (relation `{}`): {}({}) has no unique index on {}",
                    proj.name,
                    proj.table,
                    if key.in_project {
                        "project_scoped(unique"
                    } else {
                        "unique"
                    },
                    key.columns.join(", "),
                    if tables.is_empty() {
                        "a base table holding those columns".to_owned()
                    } else {
                        tables.join(" or ")
                    },
                ));
            }
        }
    }
    assert!(
        checked > 0,
        "no unique keys registered for this schema; registration may be broken"
    );
    assert!(
        wrong.is_empty(),
        "unique keys without an index:\n  {}",
        wrong.join("\n  ")
    );
}
