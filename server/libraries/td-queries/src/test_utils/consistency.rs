//
// Copyright 2026 Tabsdata Inc.
//

use crate::primitives::scd2::open_interval_at;
use sea_query::{
    Alias, Asterisk, Condition, Expr, ExprTrait, Func, JoinType, PostgresQueryBuilder, Query,
    SelectStatement,
};
use sqlx::{PgConnection, Postgres, Transaction};
use ta_objects::SeaValue;
use td_database::pool::TdPool;
use td_database::test_utils::generated;
use td_objects::types::basic::{
    ExecutionStatus, Fixed, FunctionStatus, LogicalFunctionRunStatus, PermissionEntityType,
    PhysicalFunctionRunStatus, TableStatus, TransactionStatus, TriggerStatus, WorkerStatus,
};

const SAMPLE_LENGTH: i32 = 200;

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Catalog,
    Scd2,
    Identity,
    Structure,
    Workload,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Catalog => "catalog",
            Kind::Scd2 => "scd2",
            Kind::Identity => "identity",
            Kind::Structure => "structure",
            Kind::Workload => "workload",
        }
    }
}

struct Check {
    kind: Kind,
    name: String,
    rows: SelectStatement,
    sample: Option<Expr>,
}

impl Check {
    fn new(kind: Kind, name: impl Into<String>, rows: SelectStatement) -> Self {
        Self {
            kind,
            name: name.into(),
            rows,
            sample: None,
        }
    }

    fn sampling(self, table: &str, column: &str) -> Self {
        let listed = Func::cust(Alias::new("string_agg"))
            .arg(col(table, column).cast_as(Alias::new("text")))
            .arg(Expr::val(","));
        Self {
            sample: Some(
                Func::cust(Alias::new("left"))
                    .arg(listed)
                    .arg(Expr::val(SAMPLE_LENGTH))
                    .into(),
            ),
            ..self
        }
    }

    async fn run(self, conn: &mut PgConnection) -> Option<String> {
        let mut rows = self.rows;
        rows.expr(Func::count(Expr::col(Asterisk)))
            .expr(self.sample.unwrap_or_else(|| Expr::val(None::<String>)));
        let (violations, sample): (i64, Option<String>) =
            sqlx::query_as(generated(rows.to_string(PostgresQueryBuilder)))
                .fetch_one(conn)
                .await
                .expect("a consistency check runs");
        (violations > 0).then(|| {
            format!(
                "{}: {} = {violations} {}",
                self.kind.name(),
                self.name,
                sample.unwrap_or_default()
            )
        })
    }
}

fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}

fn open(table: &str) -> Expr {
    open_interval_at((Alias::new(table), Alias::new("valid_to")))
}

fn from(table: &str, alias: &str) -> SelectStatement {
    Query::select()
        .from_as(Alias::new(table), Alias::new(alias))
        .to_owned()
}

fn status_in<V: SeaValue>(table: &str, statuses: &[V]) -> Expr {
    col(table, "status").is_in(statuses.iter().map(SeaValue::as_sea_expr))
}

fn open_project(id: Expr) -> Expr {
    Expr::exists(
        from("projects", "p")
            .expr(Expr::val(1))
            .and_where(col("p", "project_id").eq(id))
            .and_where(open("p"))
            .to_owned(),
    )
}

fn runs_of_transaction(condition: Option<Expr>) -> Expr {
    let mut runs = from("logical_function_runs", "l");
    runs.expr(Expr::val(1))
        .and_where(col("l", "transaction_id").eq(col("t", "id")));
    if let Some(condition) = condition {
        runs.and_where(condition);
    }
    Expr::exists(runs)
}

fn transactions_of_execution(statuses: &[TransactionStatus]) -> Expr {
    Expr::exists(
        from("transactions", "t")
            .expr(Expr::val(1))
            .and_where(col("t", "execution_id").eq(col("e", "id")))
            .and_where(status_in("t", statuses))
            .to_owned(),
    )
}

fn open_function_of(table: &str, statuses: &[FunctionStatus]) -> Expr {
    Expr::exists(
        from("functions", "f")
            .expr(Expr::val(1))
            .and_where(col("f", "function_id").eq(col(table, "function_id")))
            .and_where(open("f"))
            .and_where(status_in("f", statuses))
            .to_owned(),
    )
}

fn identity() -> Vec<Check> {
    vec![
        Check::new(
            Kind::Identity,
            "sessions ahead of their user's epoch",
            from("sessions", "s")
                .join_as(
                    JoinType::InnerJoin,
                    Alias::new("users"),
                    Alias::new("u"),
                    col("u", "id").eq(col("s", "user_id")),
                )
                .and_where(col("s", "user_epoch").gt(col("u", "session_epoch")))
                .to_owned(),
        ),
        Check::new(
            Kind::Identity,
            "roles of a project with no open version",
            from("roles", "ro")
                .and_where(col("ro", "project_id").is_not_null())
                .and_where(open_project(col("ro", "project_id")).not())
                .to_owned(),
        )
        .sampling("ro", "name"),
        Check::new(
            Kind::Identity,
            "users with a negative session epoch",
            from("users", "u")
                .and_where(col("u", "session_epoch").lt(0))
                .to_owned(),
        ),
        Check::new(
            Kind::Identity,
            "project permissions on a deleted project",
            from("permissions", "pe")
                .and_where(col("pe", "entity_id").is_not_null())
                .and_where(
                    col("pe", "entity_type").eq(PermissionEntityType::project().as_sea_expr()),
                )
                .and_where(col("pe", "fixed").eq(Fixed::FALSE.as_sea_expr()))
                .and_where(
                    Expr::exists(
                        from("projects", "p")
                            .expr(Expr::val(1))
                            .and_where(
                                col("p", "project_id").cast_as(Alias::new("text")).eq(col(
                                    "pe",
                                    "entity_id",
                                )
                                .cast_as(Alias::new("text"))),
                            )
                            .and_where(open("p"))
                            .to_owned(),
                    )
                    .not(),
                )
                .to_owned(),
        ),
    ]
}

fn structure() -> Vec<Check> {
    use FunctionStatus::{Active, Frozen};
    vec![
        Check::new(
            Kind::Structure,
            "active functions of a deleted collection",
            from("functions", "f")
                .and_where(open("f"))
                .and_where(status_in("f", &[Active]))
                .and_where(
                    Expr::exists(
                        from("collections", "c")
                            .expr(Expr::val(1))
                            .and_where(col("c", "collection_id").eq(col("f", "collection_id")))
                            .and_where(open("c"))
                            .to_owned(),
                    )
                    .not(),
                )
                .to_owned(),
        )
        .sampling("f", "name"),
        Check::new(
            Kind::Structure,
            "open collections of a deleted project",
            from("collections", "c")
                .and_where(open("c"))
                .and_where(open_project(col("c", "project_id")).not())
                .to_owned(),
        )
        .sampling("c", "name"),
        Check::new(
            Kind::Structure,
            "active tables without an active or frozen function",
            from("tables", "tb")
                .and_where(open("tb"))
                .and_where(status_in("tb", &[TableStatus::Active]))
                .and_where(open_function_of("tb", &[Active, Frozen]).not())
                .to_owned(),
        )
        .sampling("tb", "name"),
        Check::new(
            Kind::Structure,
            "active triggers of a function not active",
            from("triggers", "g")
                .and_where(open("g"))
                .and_where(status_in("g", &[TriggerStatus::Active]))
                .and_where(open_function_of("g", &[Active]).not())
                .to_owned(),
        ),
        Check::new(
            Kind::Structure,
            "open dependencies of a function not active",
            from("dependencies", "d")
                .and_where(open("d"))
                .and_where(open_function_of("d", &[Active]).not())
                .to_owned(),
        ),
    ]
}

fn workload() -> Vec<Check> {
    use LogicalFunctionRunStatus as Lfr;
    use TransactionStatus as Trx;
    let final_runs = [
        Lfr::Committed,
        Lfr::Canceled,
        Lfr::Yanked,
        Lfr::Failed,
        Lfr::OnHold,
    ];
    let finished = [Trx::Committed, Trx::Canceled, Trx::Yanked];
    let live_workers = [
        WorkerStatus::Scheduled,
        WorkerStatus::Requested,
        WorkerStatus::Running,
    ];
    vec![
        Check::new(
            Kind::Workload,
            "executions not final",
            from("executions", "e")
                .and_where(status_in(
                    "e",
                    &[ExecutionStatus::Scheduled, ExecutionStatus::Running],
                ))
                .to_owned(),
        )
        .sampling("e", "status"),
        Check::new(
            Kind::Workload,
            "transactions scheduled or running with every run final",
            from("transactions", "t")
                .and_where(status_in("t", &[Trx::Scheduled, Trx::Running]))
                .and_where(runs_of_transaction(None))
                .and_where(runs_of_transaction(Some(status_in("l", &final_runs).not())).not())
                .to_owned(),
        )
        .sampling("t", "id"),
        Check::new(
            Kind::Workload,
            "committed transactions with a run not committed",
            from("transactions", "t")
                .and_where(status_in("t", &[Trx::Committed]))
                .and_where(runs_of_transaction(Some(
                    status_in("l", &[Lfr::Committed]).not(),
                )))
                .to_owned(),
        )
        .sampling("t", "id"),
        Check::new(
            Kind::Workload,
            "canceled transactions with a run not canceled",
            from("transactions", "t")
                .and_where(status_in("t", &[Trx::Canceled]))
                .and_where(runs_of_transaction(Some(
                    status_in("l", &[Lfr::Canceled]).not(),
                )))
                .to_owned(),
        )
        .sampling("t", "id"),
        Check::new(
            Kind::Workload,
            "finished transactions with a run still live",
            from("transactions", "t")
                .and_where(status_in("t", &finished))
                .and_where(runs_of_transaction(Some(status_in(
                    "l",
                    &[
                        Lfr::Scheduled,
                        Lfr::Requested,
                        Lfr::ReScheduled,
                        Lfr::Running,
                        Lfr::Done,
                    ],
                ))))
                .to_owned(),
        )
        .sampling("t", "id"),
        Check::new(
            Kind::Workload,
            "final executions with a live transaction",
            from("executions", "e")
                .and_where(status_in(
                    "e",
                    &[ExecutionStatus::Finished, ExecutionStatus::Stalled],
                ))
                .and_where(transactions_of_execution(&[Trx::Scheduled, Trx::Running]))
                .to_owned(),
        )
        .sampling("e", "id"),
        Check::new(
            Kind::Workload,
            "finished executions with a stalled or unexpected transaction",
            from("executions", "e")
                .and_where(status_in("e", &[ExecutionStatus::Finished]))
                .and_where(transactions_of_execution(&[Trx::Stalled, Trx::Unexpected]))
                .to_owned(),
        )
        .sampling("e", "id"),
        Check::new(
            Kind::Workload,
            "live physical runs of a final logical run",
            from("physical_function_runs", "pr")
                .join_as(
                    JoinType::InnerJoin,
                    Alias::new("logical_function_runs"),
                    Alias::new("l"),
                    col("l", "id").eq(col("pr", "logical_function_run_id")),
                )
                .and_where(open("pr"))
                .and_where(status_in(
                    "pr",
                    &[
                        PhysicalFunctionRunStatus::Requested,
                        PhysicalFunctionRunStatus::Dispatched,
                        PhysicalFunctionRunStatus::Running,
                    ],
                ))
                .and_where(status_in("l", &final_runs))
                .to_owned(),
        )
        .sampling("pr", "id"),
        Check::new(
            Kind::Workload,
            "live workers of a finished transaction",
            from("workers", "w")
                .join_as(
                    JoinType::InnerJoin,
                    Alias::new("transactions"),
                    Alias::new("t"),
                    col("t", "id").eq(col("w", "transaction_id")),
                )
                .and_where(status_in("w", &live_workers))
                .and_where(status_in("t", &finished))
                .to_owned(),
        )
        .sampling("w", "id"),
        Check::new(
            Kind::Workload,
            "live workers of a deleted project",
            from("workers", "w")
                .and_where(status_in("w", &live_workers))
                .and_where(open_project(col("w", "project_id")).not())
                .to_owned(),
        )
        .sampling("w", "id"),
    ]
}

/// Postgres enforces validated constraints and valid indexes, so with none
/// of either left over the keys need no row-by-row re-check.
async fn catalog(conn: &mut PgConnection) -> Vec<String> {
    let (constraints, indexes): (Vec<String>, Vec<String>) = sqlx::query_as(
        "SELECT \
           ARRAY(SELECT k.conname::text FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid \
                 WHERE c.relnamespace = current_schema()::regnamespace AND NOT k.convalidated), \
           ARRAY(SELECT i.indexrelid::regclass::text FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid \
                 WHERE c.relnamespace = current_schema()::regnamespace \
                   AND (NOT i.indisvalid OR NOT i.indisready))",
    )
    .fetch_one(conn)
    .await
    .expect("the catalog is readable");
    [
        ("constraints not validated", constraints),
        ("indexes invalid or not ready", indexes),
    ]
    .into_iter()
    .filter(|(_, found)| !found.is_empty())
    .map(|(name, found)| {
        format!(
            "{}: {name} = {} {}",
            Kind::Catalog.name(),
            found.len(),
            found.join(", ")
        )
    })
    .collect()
}

/// A versioned table and the columns of one of its partial unique indexes on
/// the open version, each with whether it is `NOT NULL`.
async fn current_keys(conn: &mut PgConnection) -> Vec<(String, Vec<String>, Vec<bool>)> {
    sqlx::query_as(
        "SELECT c.relname::text, \
                array_agg(a.attname::text ORDER BY k.ord), \
                array_agg(a.attnotnull ORDER BY k.ord) \
         FROM pg_index i \
         JOIN pg_class c ON c.oid = i.indrelid \
         CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) \
         JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum \
         WHERE c.relnamespace = current_schema()::regnamespace \
           AND i.indisunique AND i.indexprs IS NULL AND k.ord <= i.indnkeyatts \
           AND pg_get_expr(i.indpred, i.indrelid) ILIKE '%valid_to%infinity%' \
           AND EXISTS (SELECT 1 FROM pg_attribute v \
                       WHERE v.attrelid = c.oid AND v.attname = 'valid_from' AND NOT v.attisdropped) \
         GROUP BY c.relname, i.indexrelid \
         ORDER BY 1, 2",
    )
    .fetch_all(conn)
    .await
    .expect("pg_index is readable")
}

fn timelines(keys: Vec<(String, Vec<String>, Vec<bool>)>) -> Vec<Check> {
    let mut checks = Vec::new();
    let mut previous: Option<String> = None;
    for (table, columns, not_null) in keys {
        if previous.as_ref() != Some(&table) {
            checks.push(Check::new(
                Kind::Scd2,
                format!("{table}: valid_from after valid_to"),
                from(&table, "a")
                    .and_where(col("a", "valid_from").gt(col("a", "valid_to")))
                    .to_owned(),
            ));
            previous = Some(table.clone());
        }
        let same_key =
            columns
                .iter()
                .zip(&not_null)
                .fold(Condition::all(), |key, (column, not_null)| {
                    let equal = col("a", column).eq(col("b", column));
                    key.add(if *not_null {
                        equal
                    } else {
                        Condition::any()
                            .add(equal)
                            .add(col("a", column).is_null().and(col("b", column).is_null()))
                            .into()
                    })
                });
        checks.push(Check::new(
            Kind::Scd2,
            format!("{table}: overlapping versions per ({})", columns.join(", ")),
            from(&table, "a")
                .join_as(
                    JoinType::InnerJoin,
                    Alias::new(table.as_str()),
                    Alias::new("b"),
                    same_key.add(col("a", "ctid").lt(col("b", "ctid"))),
                )
                .and_where(col("a", "valid_from").lt(col("b", "valid_to")))
                .and_where(col("b", "valid_from").lt(col("a", "valid_to")))
                .to_owned(),
        ));
    }
    checks
}

/// What the checks find on the schema `db` serves: leftover invalid
/// constraints or indexes, every versioned table's timeline, and the identity
/// and structural invariants. `settled` adds the run-state checks, which
/// hold only once nothing is running.
pub async fn inconsistencies(db: &TdPool, settled: bool) -> Vec<String> {
    let mut trx: Transaction<'static, Postgres> = db.begin().await.expect("a connection");
    let conn: &mut PgConnection = &mut trx;
    let mut found = catalog(conn).await;
    let keys = current_keys(conn).await;
    let checks = timelines(keys)
        .into_iter()
        .chain(identity())
        .chain(structure())
        .chain(settled.then(workload).into_iter().flatten());
    for check in checks {
        found.extend(check.run(conn).await);
    }
    found.sort();
    found
}

pub async fn assert_consistent(db: &TdPool, settled: bool) {
    let found = inconsistencies(db, settled).await;
    assert!(
        found.is_empty(),
        "the data is inconsistent:\n  {}",
        found.join("\n  ")
    );
}
