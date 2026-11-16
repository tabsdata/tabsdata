//
// Copyright 2026 Tabsdata Inc.
//

//! No lock of its own: it runs under the project's lock, so two recomputes of
//! one parent from different children's changes never overlap.
//! Transactions first: an execution reads its status from its runs, and its
//! instants from its transactions.

use std::collections::BTreeSet;

use crate::primitives::chunked::{MAX_QUERY_CONDITIONS, trace_if_chunked};
use crate::{Serves, WritesTo};
use sea_query::{Expr, ExprTrait, IntoIden, Query, SelectStatement};
use ta_objects::Dao;
use ta_objects::SeaValue;
use ta_objects::errors::SqlError;
use td_database::sea_query::builder::SeaQueryExt;
use td_objects::dxo::execution::{ExecutionDB, ExecutionInsertDB};
use td_objects::dxo::logical::{LogicalFunctionRunDB, LogicalFunctionRunDBIden};
use td_objects::dxo::physical_function_run::{PhysicalFunctionRunDB, PhysicalFunctionRunDBIden};
use td_objects::dxo::transaction::{TransactionDB, TransactionInsertDB};
use td_objects::types::basic::{
    ExecutionId, LogicalFunctionRunId, PhysicalFunctionRunId, TransactionId,
};
use td_schema::schema::current::{RollupDef, execution_rollup, transaction_rollup};

/// What a roll-up reaches: the runs it reads its parents from, and the
/// transactions and executions it rewrites under the project's lock. The
/// rewrite is generated from the schema's `RollupDef`, which no DAO models,
/// so the insert DAOs stand for writing those tables.
pub trait RollsUp:
    Serves<LogicalFunctionRunDB>
    + Serves<PhysicalFunctionRunDB>
    + WritesTo<TransactionInsertDB>
    + WritesTo<ExecutionInsertDB>
{
}

impl<E> RollsUp for E where
    E: Serves<LogicalFunctionRunDB>
        + Serves<PhysicalFunctionRunDB>
        + WritesTo<TransactionInsertDB>
        + WritesTo<ExecutionInsertDB>
{
}

pub(crate) async fn logical_runs_changed(
    conn: &mut impl RollsUp,
    lfr_ids: &[LogicalFunctionRunId],
) -> Result<(), SqlError> {
    let parents = |ids| {
        parents_of(
            LogicalFunctionRunDBIden::Table,
            LogicalFunctionRunDBIden::Id,
            LogicalFunctionRunDBIden::TransactionId,
            LogicalFunctionRunDBIden::ExecutionId,
            ids,
        )
    };
    recompute::<LogicalFunctionRunDB>(conn, parents, lfr_ids).await
}

pub(crate) async fn physical_runs_changed(
    conn: &mut impl RollsUp,
    pfr_ids: &[PhysicalFunctionRunId],
) -> Result<(), SqlError> {
    let parents = |ids| {
        parents_of(
            PhysicalFunctionRunDBIden::Table,
            PhysicalFunctionRunDBIden::Id,
            PhysicalFunctionRunDBIden::TransactionId,
            PhysicalFunctionRunDBIden::ExecutionId,
            ids,
        )
    };
    recompute::<PhysicalFunctionRunDB>(conn, parents, pfr_ids).await
}

fn parents_of(
    runs: impl IntoIden,
    id: impl IntoIden,
    transaction: impl IntoIden,
    execution: impl IntoIden,
    ids: Vec<Expr>,
) -> SelectStatement {
    Query::select()
        .distinct()
        .column(transaction)
        .column(execution)
        .from(runs)
        .and_where(Expr::col(id).is_in(ids))
        .to_owned()
}

async fn recompute<R: Dao>(
    conn: &mut impl RollsUp,
    parents_of: impl Fn(Vec<Expr>) -> SelectStatement,
    ids: &[impl SeaValue],
) -> Result<(), SqlError> {
    if ids.is_empty() {
        return Ok(());
    }
    trace_if_chunked::<ExecutionDB>(ids.len());
    let mut transactions = BTreeSet::new();
    let mut executions = BTreeSet::new();
    for chunk in ids.chunks(MAX_QUERY_CONDITIONS) {
        let parents: Vec<(TransactionId, ExecutionId)> =
            parents_of(chunk.iter().map(SeaValue::as_sea_expr).collect())
                .build_query_as()
                .fetch_all(&mut *conn)
                .await
                .map_err(SqlError::on_read::<R>)?;
        for (transaction, execution) in parents {
            transactions.insert(transaction);
            executions.insert(execution);
        }
    }
    roll_up::<TransactionDB>(conn, transaction_rollup(), &transactions).await?;
    roll_up::<ExecutionDB>(conn, execution_rollup(), &executions).await
}

async fn roll_up<D: Dao>(
    conn: &mut impl RollsUp,
    rollup: RollupDef,
    parents: &BTreeSet<impl SeaValue>,
) -> Result<(), SqlError> {
    let parents: Vec<_> = parents.iter().collect();
    for chunk in parents.chunks(MAX_QUERY_CONDITIONS) {
        rollup
            .recompute(chunk.iter().map(|parent| parent.as_sea_expr()))
            .build_query()
            .execute(&mut *conn)
            .await
            .map_err(|e| SqlError::on_write::<D>(e, &[]))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_query::{Alias, IntoIden};
    use std::collections::BTreeMap;
    use std::str::FromStr;
    use td_database::pool::TdPool;
    use td_database::test_utils::generated;
    use td_error::TdError;
    use td_objects::types::basic::{ExecutionStatus, LogicalFunctionRunStatus, TransactionStatus};
    use td_schema::schema::current::{Children, Instants, Parent, Physical, RollupArm, RollupDef};

    fn check_ladder<P: FromStr, C: FromStr>(rollup: &RollupDef)
    where
        P::Err: std::fmt::Debug,
        C::Err: std::fmt::Debug,
    {
        let children = |letters: &[&str]| {
            for letter in letters {
                C::from_str(letter).unwrap_or_else(|_| panic!("{letter} is not a child status"));
            }
        };
        for arm in rollup.ladder {
            let (all, any, status) = match arm {
                RollupArm::All { all, status } => (*all, &[][..], status),
                RollupArm::AllWithAny { all, any, status } => (*all, *any, status),
                RollupArm::Any { any, status } => (&[][..], *any, status),
            };
            children(all);
            children(any);
            P::from_str(status).unwrap_or_else(|_| panic!("{status} is not a parent status"));
        }
        P::from_str(rollup.fallback).unwrap();
        children(rollup.finished);
    }

    #[test]
    fn execution_ladder_names_real_statuses() {
        check_ladder::<ExecutionStatus, LogicalFunctionRunStatus>(&execution_rollup());
    }

    #[test]
    fn transaction_ladder_names_real_statuses() {
        check_ladder::<TransactionStatus, LogicalFunctionRunStatus>(&transaction_rollup());
    }

    const RUN_STATUSES: &[&str] = &["S", "RR", "RS", "R", "E", "D", "F", "H", "C", "X", "Y"];
    const RUN_IN_FLIGHT: &[&str] = &["S", "RR", "RS", "R", "E"];

    fn support_set(alphabet: &[&'static str], mask: u32) -> Vec<&'static str> {
        alphabet
            .iter()
            .enumerate()
            .filter(|(bit, _)| mask & (1 << bit) != 0)
            .map(|(_, status)| *status)
            .collect()
    }

    fn mask(alphabet: &[&str], set: &[&str]) -> u32 {
        set.iter()
            .map(|s| 1u32 << alphabet.iter().position(|a| a == s).unwrap())
            .sum()
    }

    /// The production ladder and its rendering, over temp tables holding one
    /// parent per set of child statuses.
    fn over_temp_tables(rollup: &RollupDef) -> RollupDef {
        let iden = |name: &str| Alias::new(name).into_iden();
        RollupDef {
            parent: Parent {
                table: iden("ladder_parents"),
                id: iden("id"),
                status: iden("status"),
                started_on: iden("started_on"),
                ended_on: iden("ended_on"),
            },
            children: Children {
                table: iden("ladder_children"),
                parent: iden("parent_id"),
                status: iden("status"),
            },
            physical: Physical {
                table: iden("ladder_attempts"),
                parent: iden("parent_id"),
                started_on: iden("started_on"),
                ended_on: iden("ended_on"),
            },
            instants: Instants::Attempts,
            ladder: rollup.ladder,
            fallback: rollup.fallback,
            finished: rollup.finished,
        }
    }

    /// Every non-empty set of `alphabet` rolled up by `rollup`'s ladder, as
    /// the database renders it.
    async fn roll_up_every_set(
        db: &TdPool,
        rollup: &RollupDef,
        alphabet: &[&str],
    ) -> BTreeMap<u32, String> {
        let sets = (1i64 << alphabet.len()) - 1;
        let letters = alphabet
            .iter()
            .map(|s| format!("'{s}'"))
            .collect::<Vec<_>>()
            .join(",");
        let mut trx = db.begin().await.expect("ladder probe");
        for statement in [
            "CREATE TEMP TABLE ladder_parents (id bigint PRIMARY KEY, status text, \
             started_on timestamptz, ended_on timestamptz) ON COMMIT DROP"
                .to_string(),
            "CREATE TEMP TABLE ladder_children (id bigint, parent_id bigint, status text) \
             ON COMMIT DROP"
                .to_string(),
            "CREATE TEMP TABLE ladder_attempts (id bigint, parent_id bigint, \
             started_on timestamptz, ended_on timestamptz) ON COMMIT DROP"
                .to_string(),
            format!(
                "INSERT INTO ladder_parents (id) SELECT mask FROM generate_series(1, {sets}) AS mask"
            ),
            format!(
                "INSERT INTO ladder_children (id, parent_id, status) \
                 SELECT mask * 16 + bit, mask, (ARRAY[{letters}])[bit + 1] \
                 FROM generate_series(1, {sets}) AS mask, generate_series(0, {}) AS bit \
                 WHERE mask & (1 << bit) <> 0",
                alphabet.len() - 1
            ),
        ] {
            sqlx::query(generated(statement))
                .execute(&mut *trx)
                .await
                .expect("ladder probe");
        }
        over_temp_tables(rollup)
            .backfill()
            .build_query()
            .execute(&mut *trx)
            .await
            .expect("ladder probe");
        let rows: Vec<(i64, String)> =
            sqlx::query_as("SELECT id, status FROM ladder_parents ORDER BY id")
                .fetch_all(&mut *trx)
                .await
                .expect("ladder probe");
        trx.rollback().await.expect("ladder probe");
        rows.into_iter()
            .map(|(mask, status)| (mask as u32, status))
            .collect()
    }

    /// Sets a tick has yet to settle: Done awaiting its transaction's commit,
    /// or Done beside Canceled awaiting the discard.
    fn awaiting_settlement(set: &[&str]) -> bool {
        set.contains(&"D")
            && !set.iter().any(|s| matches!(*s, "F" | "H" | "Y"))
            && set.iter().all(|s| matches!(*s, "D" | "C" | "X"))
    }

    /// The transaction ladder over every set of run statuses, as the
    /// rendered roll-up computes it. No set reads Unexpected; a set with
    /// nothing in flight reads a final status unless a tick has yet to settle
    /// it; and a transaction reads Canceled only when nothing in it can still
    /// publish (every run Canceled, or beside Committed ones, which atomic
    /// commits never leave).
    #[td_test::test(db)]
    async fn test_the_transaction_ladder_is_total_and_idle_sets_are_final(
        db: TdPool,
    ) -> Result<(), TdError> {
        let rolled_up = roll_up_every_set(&db, &transaction_rollup(), RUN_STATUSES).await;
        for (mask, status) in &rolled_up {
            let set = support_set(RUN_STATUSES, *mask);
            assert_ne!(status, "U", "{set:?} reads Unexpected");
            let idle = !set.iter().any(|s| RUN_IN_FLIGHT.contains(s));
            if idle && status == "R" {
                assert!(awaiting_settlement(&set), "idle {set:?} reads Running");
            }
            if status == "X" {
                assert!(
                    set.iter().all(|s| matches!(*s, "X" | "C")),
                    "{set:?} reads Canceled"
                );
            }
        }
        Ok(())
    }

    /// The execution ladder over every set of its runs' statuses. An
    /// execution may mix outcomes: it never reads Unexpected; it reads
    /// Running while a run is in flight or, with none blocked, one is Done
    /// awaiting its settlement; Stalled once none is in flight and one is
    /// blocked; and Finished once every run has ended.
    #[td_test::test(db)]
    async fn test_the_execution_ladder_is_total_and_idle_sets_are_final(
        db: TdPool,
    ) -> Result<(), TdError> {
        let rolled_up = roll_up_every_set(&db, &execution_rollup(), RUN_STATUSES).await;
        for (mask, status) in &rolled_up {
            let set = support_set(RUN_STATUSES, *mask);
            assert_ne!(status, "U", "{set:?} reads Unexpected");
            let moving = set.iter().any(|s| RUN_IN_FLIGHT.contains(s));
            let blocked = set.iter().any(|s| matches!(*s, "F" | "H"));
            let awaiting = set.contains(&"D");
            assert_eq!(status == "S", set == ["S"], "{set:?} reads {status}");
            assert_eq!(
                status == "R",
                (moving && set != ["S"]) || (!moving && !blocked && awaiting),
                "{set:?} reads {status}"
            );
            assert_eq!(status == "L", !moving && blocked, "{set:?} reads {status}");
            let ended = set.iter().all(|s| matches!(*s, "C" | "X" | "Y"));
            assert_eq!(status == "F", ended, "{set:?} reads {status}");
        }
        Ok(())
    }

    /// The mixes canceling a transaction beside a failed one produces.
    /// Transaction {Canceled, On Hold} has something to recover, so it is
    /// Stalled; so is an execution whose runs are Committed, Canceled and On
    /// Hold.
    #[td_test::test(db)]
    async fn test_canceling_beside_a_failure_reads_stalled(db: TdPool) -> Result<(), TdError> {
        let transactions = roll_up_every_set(&db, &transaction_rollup(), RUN_STATUSES).await;
        let executions = roll_up_every_set(&db, &execution_rollup(), RUN_STATUSES).await;
        assert_eq!(transactions[&mask(RUN_STATUSES, &["X", "H"])], "L");
        assert_eq!(executions[&mask(RUN_STATUSES, &["C", "X", "H"])], "L");
        Ok(())
    }

    /// Done runs await a commit that never comes behind a failed run, so
    /// the execution is Stalled; with nothing blocked it is Running.
    #[td_test::test(db)]
    async fn test_done_runs_waiting_behind_a_failure_read_stalled(
        db: TdPool,
    ) -> Result<(), TdError> {
        let transactions = roll_up_every_set(&db, &transaction_rollup(), RUN_STATUSES).await;
        let executions = roll_up_every_set(&db, &execution_rollup(), RUN_STATUSES).await;
        assert_eq!(transactions[&mask(RUN_STATUSES, &["D"])], "R");
        assert_eq!(executions[&mask(RUN_STATUSES, &["D", "F"])], "L");
        assert_eq!(executions[&mask(RUN_STATUSES, &["D", "F", "C"])], "L");
        assert_eq!(executions[&mask(RUN_STATUSES, &["D", "C"])], "R");
        assert_eq!(executions[&mask(RUN_STATUSES, &["D", "F", "R"])], "R");
        Ok(())
    }
}
