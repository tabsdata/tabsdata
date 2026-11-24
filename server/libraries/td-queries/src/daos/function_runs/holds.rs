//
// Copyright 2026 Tabsdata Inc.
//

//! What holds a run on hold, one step upstream per query for the caller to
//! walk: the Failed or OnHold producers of its inputs, and the transactions
//! it waits for. A transaction commits only once every other transaction it
//! reads from has committed, and not while it has a Failed or OnHold run.

use crate::Serves;
use crate::daos::function_runs::LogicalRuns;
use crate::daos::function_runs::chain::{ProducerLfr, producer_chain, producer_status_in_strict};
use crate::daos::function_runs::gates::{awaits_commit, waits_for_commit};
use crate::primitives::chunked::fetch_chunked;
use sea_query::{Expr, ExprTrait, JoinType, Query, SelectStatement};
use ta_objects::SeaValue;
use ta_objects::errors::SqlError;
use td_database::sea_query::builder::SeaQueryExt;
use td_objects::dxo::logical::{
    LogicalFunctionRunDB, LogicalFunctionRunDBIden, LogicalFunctionRunInputDBIden,
};
use td_objects::types::basic::{LogicalFunctionRunId, LogicalFunctionRunStatus, TransactionId};

impl<E> LogicalRuns<E>
where
    E: Serves<LogicalFunctionRunDB>,
{
    /// `(run, blocking, awaited)` for every input of `runs` whose producer is
    /// Failed or OnHold (`blocking`), or that is `FunctionCommitted` and reads
    /// from another uncommitted transaction (`awaited`). An input can be both.
    pub async fn upstream_of(
        self,
        runs: &[LogicalFunctionRunId],
    ) -> Result<
        Vec<(
            LogicalFunctionRunId,
            Option<LogicalFunctionRunId>,
            Option<TransactionId>,
        )>,
        SqlError,
    > {
        fetch_chunked::<LogicalFunctionRunDB, _, _, _>(self.executor, runs, upstream_of_query).await
    }

    /// `(transaction, read)` for every other uncommitted transaction a run of
    /// `transactions` reads from, through any input.
    pub async fn transactions_read_by(
        self,
        transactions: &[TransactionId],
    ) -> Result<Vec<(TransactionId, TransactionId)>, SqlError> {
        fetch_chunked::<LogicalFunctionRunDB, _, _, _>(
            self.executor,
            transactions,
            transactions_read_by_query,
        )
        .await
    }

    /// `(transaction, run)` for every Failed or OnHold run of `transactions`.
    pub async fn stuck_runs(
        self,
        transactions: &[TransactionId],
    ) -> Result<Vec<(TransactionId, LogicalFunctionRunId)>, SqlError> {
        fetch_chunked::<LogicalFunctionRunDB, _, _, _>(
            self.executor,
            transactions,
            stuck_runs_query,
        )
        .await
    }

    /// Every Scheduled or ReScheduled run with a `FunctionCommitted` input
    /// from another, uncommitted transaction.
    pub async fn commit_waiters(self) -> Result<Vec<LogicalFunctionRunId>, SqlError> {
        commit_waiters_query()
            .build_query_scalar()
            .fetch_all(self.executor)
            .await
            .map_err(SqlError::on_read::<LogicalFunctionRunDB>)
    }
}

/// [`producer_chain`] joined to the run reading each input, as
/// `logical_function_runs`.
fn read_by_run() -> SelectStatement {
    let mut stmt = producer_chain();
    stmt.join(
        JoinType::InnerJoin,
        LogicalFunctionRunDBIden::Table,
        Expr::col((
            LogicalFunctionRunDBIden::Table,
            LogicalFunctionRunDBIden::Id,
        ))
        .equals((
            LogicalFunctionRunInputDBIden::Table,
            LogicalFunctionRunInputDBIden::LogicalFunctionRunId,
        )),
    );
    stmt
}

fn run_col(col: LogicalFunctionRunDBIden) -> Expr {
    Expr::col((LogicalFunctionRunDBIden::Table, col))
}

pub(crate) fn upstream_of_query(runs: &[LogicalFunctionRunId]) -> SelectStatement {
    let blocking = || {
        producer_status_in_strict(&[
            LogicalFunctionRunStatus::Failed,
            LogicalFunctionRunStatus::OnHold,
        ])
    };
    let mut stmt = read_by_run();
    stmt.distinct()
        .column((
            LogicalFunctionRunDBIden::Table,
            LogicalFunctionRunDBIden::Id,
        ))
        .expr(
            Expr::case(
                blocking(),
                Expr::col((ProducerLfr, LogicalFunctionRunDBIden::Id)),
            )
            .finally(Expr::null()),
        )
        .expr(
            Expr::case(
                waits_for_commit(),
                Expr::col((ProducerLfr, LogicalFunctionRunDBIden::TransactionId)),
            )
            .finally(Expr::null()),
        )
        .and_where(
            run_col(LogicalFunctionRunDBIden::Id).is_in(runs.iter().map(SeaValue::as_sea_expr)),
        )
        .and_where(blocking().or(waits_for_commit()));
    stmt
}

pub(crate) fn transactions_read_by_query(transactions: &[TransactionId]) -> SelectStatement {
    let mut stmt = read_by_run();
    stmt.distinct()
        .column((
            LogicalFunctionRunDBIden::Table,
            LogicalFunctionRunDBIden::TransactionId,
        ))
        .column((ProducerLfr, LogicalFunctionRunDBIden::TransactionId))
        .and_where(
            run_col(LogicalFunctionRunDBIden::TransactionId)
                .is_in(transactions.iter().map(SeaValue::as_sea_expr)),
        )
        .and_where(awaits_commit());
    stmt
}

pub(crate) fn stuck_runs_query(transactions: &[TransactionId]) -> SelectStatement {
    Query::select()
        .column(LogicalFunctionRunDBIden::TransactionId)
        .column(LogicalFunctionRunDBIden::Id)
        .from(LogicalFunctionRunDBIden::Table)
        .and_where(
            Expr::col(LogicalFunctionRunDBIden::TransactionId)
                .is_in(transactions.iter().map(SeaValue::as_sea_expr)),
        )
        .and_where(Expr::col(LogicalFunctionRunDBIden::Status).is_in([
            LogicalFunctionRunStatus::Failed.as_sea_expr(),
            LogicalFunctionRunStatus::OnHold.as_sea_expr(),
        ]))
        .take()
}

pub(crate) fn commit_waiters_query() -> SelectStatement {
    let mut stmt = read_by_run();
    stmt.distinct()
        .column((
            LogicalFunctionRunDBIden::Table,
            LogicalFunctionRunDBIden::Id,
        ))
        .and_where(run_col(LogicalFunctionRunDBIden::Status).is_in([
            LogicalFunctionRunStatus::Scheduled.as_sea_expr(),
            LogicalFunctionRunStatus::ReScheduled.as_sea_expr(),
        ]))
        .and_where(waits_for_commit());
    stmt
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_query::PostgresQueryBuilder;

    fn transactions() -> Vec<TransactionId> {
        vec![TransactionId::try_from("tx20260101-0000000001").unwrap()]
    }

    #[test]
    fn test_upstream_of_query() {
        let runs = [LogicalFunctionRunId::try_from("fr20260101-0000000001").unwrap()];
        let sql = upstream_of_query(&runs).to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT DISTINCT "logical_function_runs"."id", (CASE WHEN ("producer_lfr"."id" IS NOT NULL AND "producer_lfr"."status" IN ('F', 'H')) THEN "producer_lfr"."id" ELSE NULL END), (CASE WHEN ("logical_function_run_inputs"."gate" = 'FC' AND ("producer_lfr"."id" IS NOT NULL AND "producer_lfr"."status" <> 'C' AND "producer_lfr"."transaction_id" <> "logical_function_runs"."transaction_id")) THEN "producer_lfr"."transaction_id" ELSE NULL END) FROM "logical_function_run_inputs" INNER JOIN "logical_table_data_versions" ON "logical_table_data_versions"."id" = "logical_function_run_inputs"."requirement_logical_table_data_version_id" LEFT JOIN "logical_function_runs" AS "producer_lfr" ON "logical_table_data_versions"."producer_logical_function_run_id" = "producer_lfr"."id" INNER JOIN "logical_function_runs" ON "logical_function_runs"."id" = "logical_function_run_inputs"."logical_function_run_id" WHERE ("logical_table_data_versions"."producer_logical_function_run_id" IS NULL OR "logical_table_data_versions"."producer_logical_function_run_id" <> "logical_function_run_inputs"."logical_function_run_id") AND "logical_function_runs"."id" IN (202601010000000001) AND (("producer_lfr"."id" IS NOT NULL AND "producer_lfr"."status" IN ('F', 'H')) OR ("logical_function_run_inputs"."gate" = 'FC' AND ("producer_lfr"."id" IS NOT NULL AND "producer_lfr"."status" <> 'C' AND "producer_lfr"."transaction_id" <> "logical_function_runs"."transaction_id")))"#
        );
    }

    #[test]
    fn test_transactions_read_by_query() {
        let sql = transactions_read_by_query(&transactions()).to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT DISTINCT "logical_function_runs"."transaction_id", "producer_lfr"."transaction_id" FROM "logical_function_run_inputs" INNER JOIN "logical_table_data_versions" ON "logical_table_data_versions"."id" = "logical_function_run_inputs"."requirement_logical_table_data_version_id" LEFT JOIN "logical_function_runs" AS "producer_lfr" ON "logical_table_data_versions"."producer_logical_function_run_id" = "producer_lfr"."id" INNER JOIN "logical_function_runs" ON "logical_function_runs"."id" = "logical_function_run_inputs"."logical_function_run_id" WHERE ("logical_table_data_versions"."producer_logical_function_run_id" IS NULL OR "logical_table_data_versions"."producer_logical_function_run_id" <> "logical_function_run_inputs"."logical_function_run_id") AND "logical_function_runs"."transaction_id" IN (202601010000000001) AND ("producer_lfr"."id" IS NOT NULL AND "producer_lfr"."status" <> 'C' AND "producer_lfr"."transaction_id" <> "logical_function_runs"."transaction_id")"#
        );
    }

    #[test]
    fn test_stuck_runs_query() {
        let sql = stuck_runs_query(&transactions()).to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT "transaction_id", "id" FROM "logical_function_runs" WHERE "transaction_id" IN (202601010000000001) AND "status" IN ('F', 'H')"#
        );
    }

    #[test]
    fn test_commit_waiters_query() {
        let sql = commit_waiters_query().to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT DISTINCT "logical_function_runs"."id" FROM "logical_function_run_inputs" INNER JOIN "logical_table_data_versions" ON "logical_table_data_versions"."id" = "logical_function_run_inputs"."requirement_logical_table_data_version_id" LEFT JOIN "logical_function_runs" AS "producer_lfr" ON "logical_table_data_versions"."producer_logical_function_run_id" = "producer_lfr"."id" INNER JOIN "logical_function_runs" ON "logical_function_runs"."id" = "logical_function_run_inputs"."logical_function_run_id" WHERE ("logical_table_data_versions"."producer_logical_function_run_id" IS NULL OR "logical_table_data_versions"."producer_logical_function_run_id" <> "logical_function_run_inputs"."logical_function_run_id") AND "logical_function_runs"."status" IN ('S', 'RS') AND ("logical_function_run_inputs"."gate" = 'FC' AND ("producer_lfr"."id" IS NOT NULL AND "producer_lfr"."status" <> 'C' AND "producer_lfr"."transaction_id" <> "logical_function_runs"."transaction_id"))"#
        );
    }
}
