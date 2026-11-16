//
// Copyright 2026 Tabsdata Inc.
//

//! The derived objects standing in a schema — views, triggers and their
//! functions, indexes and extended statistics — read from PostgreSQL's
//! catalog, so an upgrade clears them whatever version left them there.

use crate::error::DbError;
use crate::sea_query::builder::SeaQueryExt;
use sea_query::{Alias, Expr, ExprTrait, JoinType, Order, Query, SelectStatement};
use sqlx::postgres::PgConnection;

const IN_SCHEMA: &str = "current_schema()::regnamespace";

fn names(catalog: &str, name: &str, namespace: &str) -> SelectStatement {
    Query::select()
        .expr(Expr::cust(format!("o.{name}::text")))
        .from_as(Alias::new(catalog), Alias::new("o"))
        .and_where(Expr::cust(format!("o.{namespace} = {IN_SCHEMA}")))
        .order_by_expr(Expr::cust(format!("o.{name}")), Order::Asc)
        .to_owned()
}

fn views() -> SelectStatement {
    names("pg_class", "relname", "relnamespace")
        .and_where(Expr::cust("o.relkind = 'v'"))
        .to_owned()
}

/// An index a constraint stands on belongs to the table, not to the derived
/// set: a primary key, a unique constraint, or the key a foreign key targets.
fn indexes() -> SelectStatement {
    names("pg_class", "relname", "relnamespace")
        .and_where(Expr::cust("o.relkind = 'i'"))
        .and_where(Expr::cust(
            "NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = o.oid)",
        ))
        .to_owned()
}

fn trigger_functions() -> SelectStatement {
    names("pg_proc", "proname", "pronamespace")
        .and_where(Expr::cust("o.prorettype = 'trigger'::regtype"))
        .to_owned()
}

fn statistics() -> SelectStatement {
    names("pg_statistic_ext", "stxname", "stxnamespace")
}

fn triggers() -> SelectStatement {
    Query::select()
        .expr(Expr::cust("o.tgname::text"))
        .expr(Expr::cust("t.relname::text"))
        .from_as(Alias::new("pg_trigger"), Alias::new("o"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("pg_class"),
            Alias::new("t"),
            Expr::cust("t.oid = o.tgrelid"),
        )
        .and_where(Expr::cust(format!("t.relnamespace = {IN_SCHEMA}")))
        .and_where(Expr::cust("o.tgisinternal").not())
        .order_by_expr(Expr::cust("t.relname"), Order::Asc)
        .order_by_expr(Expr::cust("o.tgname"), Order::Asc)
        .to_owned()
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

async fn scalars(
    conn: &mut PgConnection,
    mut query: SelectStatement,
) -> Result<Vec<String>, DbError> {
    query
        .build_query_scalar()
        .fetch_all(conn)
        .await
        .map_err(DbError::FailedToCreateOrUpgradeDatabaseSchema)
}

/// The statements dropping every derived object standing in the connection's
/// schema. Views go first and in one statement, so PostgreSQL resolves the
/// dependencies among them; a trigger goes before its function.
pub(crate) async fn standing_drops(conn: &mut PgConnection) -> Result<Vec<String>, DbError> {
    let mut drops = Vec::new();
    let views: Vec<String> = scalars(conn, views()).await?;
    if !views.is_empty() {
        let views: Vec<String> = views.iter().map(|v| quoted(v)).collect();
        drops.push(format!("DROP VIEW {}", views.join(", ")));
    }
    let triggers: Vec<(String, String)> =
        triggers()
            .build_query_as()
            .fetch_all(&mut *conn)
            .await
            .map_err(DbError::FailedToCreateOrUpgradeDatabaseSchema)?;
    for (trigger, table) in triggers {
        drops.push(format!(
            "DROP TRIGGER {} ON {}",
            quoted(&trigger),
            quoted(&table)
        ));
    }
    for function in scalars(conn, trigger_functions()).await? {
        drops.push(format!("DROP FUNCTION {}()", quoted(&function)));
    }
    for index in scalars(conn, indexes()).await? {
        drops.push(format!("DROP INDEX {}", quoted(&index)));
    }
    for statistics in scalars(conn, statistics()).await? {
        drops.push(format!("DROP STATISTICS {}", quoted(&statistics)));
    }
    Ok(drops)
}
