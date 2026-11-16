//
// Copyright 2026 Tabsdata Inc.
//

use crate::Serves;
use crate::generic::grain::Unversioned;
use crate::primitives::listing::listing;
use sea_query::{Expr, ExprTrait, Query, SelectStatement};
use ta_objects::SeaValue;
use ta_objects::errors::SqlError;
use ta_objects::{Dao, FromDao};
use td_database::sea_query::builder::SeaQueryExt;
use td_error::TdError;
use td_objects::dxo::crudl::{ListParams, ListResponse};
use td_objects::dxo::execution::ExecutionDB;
use td_objects::dxo::execution::{Execution, ExecutionDBIden};
use td_objects::dxo::logical::{LogicalFunctionRunDBIden, LogicalFunctionRunInputDBIden};
use td_objects::dxo::physical_function_run::PhysicalFunctionRunDBIden;
use td_objects::list::params::ListQueryParams;
use td_objects::types::basic::{FunctionVersionId, LogicalTableDataVersionId};

type DaoOf = <Execution as FromDao>::Dao;
type Iden = <DaoOf as Dao>::Iden;

/// `executions`-table list queries whose filter walks other tables; the
/// pagination is applied in SQL.
pub struct Executions<E> {
    pub(crate) executor: E,
}

impl<E> Executions<E>
where
    E: Serves<ExecutionDB>,
{
    /// Executions that consumed `tdv_id` as an input.
    pub async fn list_by_table_data_version(
        self,
        tdv_id: &LogicalTableDataVersionId,
        request: ListParams,
    ) -> Result<ListResponse<Execution>, TdError> {
        self.list(request, list_by_tdv_query(tdv_id)).await
    }

    /// Executions that ran `fv_id`, as a head version or as a patch.
    pub async fn list_by_function_version(
        self,
        fv_id: &FunctionVersionId,
        request: ListParams,
    ) -> Result<ListResponse<Execution>, TdError> {
        self.list(request, list_by_fv_query(fv_id)).await
    }

    async fn list(
        self,
        request: ListParams,
        base: SelectStatement,
    ) -> Result<ListResponse<Execution>, TdError> {
        let params = ListQueryParams::try_from(request)?;
        let daos: Vec<DaoOf> = listing(&Unversioned, base, &params)
            .build_query_as()
            .fetch_all(self.executor)
            .await
            .map_err(SqlError::on_read::<DaoOf>)?;
        let rows = daos
            .into_iter()
            .map(|dao| Execution::from_dao(dao).map_err(SqlError::DtoConversionError))
            .collect::<Result<_, _>>()?;
        params.respond(rows)
    }
}

fn executions_where(filter: sea_query::SimpleExpr) -> SelectStatement {
    Query::select()
        .columns(DaoOf::columns().into_iter().map(|c| (Iden::Table, c)))
        .from(Iden::Table)
        .and_where(filter)
        .take()
}

fn execution_id_matches<T: sea_query::IntoIden, C: sea_query::IntoIden>(
    table: T,
    col: C,
) -> sea_query::SimpleExpr {
    Expr::col((table, col)).equals((Iden::Table, ExecutionDBIden::Id))
}

/// An EXISTS over the inputs keeps the executions columns unaliased for
/// the list params' ORDER BY.
pub(crate) fn list_by_tdv_query(tdv_id: &LogicalTableDataVersionId) -> SelectStatement {
    let consumed = Query::select()
        .expr(Expr::value(1))
        .from(LogicalFunctionRunInputDBIden::Table)
        .and_where(execution_id_matches(
            LogicalFunctionRunInputDBIden::Table,
            LogicalFunctionRunInputDBIden::ExecutionId,
        ))
        .and_where(
            Expr::col((
                LogicalFunctionRunInputDBIden::Table,
                LogicalFunctionRunInputDBIden::RequirementLogicalTableDataVersionId,
            ))
            .eq(tdv_id.as_sea_expr()),
        )
        .take();
    executions_where(Expr::exists(consumed))
}

/// LFRs only carry head fvids, so a patch fvid matches through the
/// attempts' `function_version_patch_id`.
pub(crate) fn list_by_fv_query(fv_id: &FunctionVersionId) -> SelectStatement {
    let as_head = Query::select()
        .expr(Expr::value(1))
        .from(LogicalFunctionRunDBIden::Table)
        .and_where(execution_id_matches(
            LogicalFunctionRunDBIden::Table,
            LogicalFunctionRunDBIden::ExecutionId,
        ))
        .and_where(
            Expr::col((
                LogicalFunctionRunDBIden::Table,
                LogicalFunctionRunDBIden::FunctionVersionId,
            ))
            .eq(fv_id.as_sea_expr()),
        )
        .take();
    let as_patch = Query::select()
        .expr(Expr::value(1))
        .from(PhysicalFunctionRunDBIden::Table)
        .and_where(execution_id_matches(
            PhysicalFunctionRunDBIden::Table,
            PhysicalFunctionRunDBIden::ExecutionId,
        ))
        .and_where(
            Expr::col((
                PhysicalFunctionRunDBIden::Table,
                PhysicalFunctionRunDBIden::FunctionVersionPatchId,
            ))
            .eq(fv_id.as_sea_expr()),
        )
        .take();
    executions_where(Expr::exists(as_head).or(Expr::exists(as_patch)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_query::PostgresQueryBuilder;

    #[test]
    fn test_list_by_tdv_query() {
        let tdv_id = LogicalTableDataVersionId::try_from("dv20260101-0000000001").unwrap();
        let sql = list_by_tdv_query(&tdv_id).to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT "executions__with_names"."id", "executions__with_names"."name", "executions__with_names"."collection_id", "executions__with_names"."function_id", "executions__with_names"."function_version_id", "executions__with_names"."triggered_on", "executions__with_names"."triggered_by_id", "executions__with_names"."trigger_type", "executions__with_names"."external_uid", "executions__with_names"."topology_version_id", "executions__with_names"."project_id", "executions__with_names"."status", "executions__with_names"."started_on", "executions__with_names"."ended_on", "executions__with_names"."collection", "executions__with_names"."collection_deleted", "executions__with_names"."function", "executions__with_names"."triggered_by", "executions__with_names"."project", "executions__with_names"."function_run_status_count" FROM "executions__with_names" WHERE EXISTS(SELECT 1 FROM "logical_function_run_inputs" WHERE "logical_function_run_inputs"."execution_id" = "executions__with_names"."id" AND "logical_function_run_inputs"."requirement_logical_table_data_version_id" = 202601010000000001)"#
        );
    }

    #[test]
    fn test_list_by_fv_query() {
        let fv_id = FunctionVersionId::try_from("fv20260101-0000000001").unwrap();
        let sql = list_by_fv_query(&fv_id).to_string(PostgresQueryBuilder);
        assert_eq!(
            sql,
            r#"SELECT "executions__with_names"."id", "executions__with_names"."name", "executions__with_names"."collection_id", "executions__with_names"."function_id", "executions__with_names"."function_version_id", "executions__with_names"."triggered_on", "executions__with_names"."triggered_by_id", "executions__with_names"."trigger_type", "executions__with_names"."external_uid", "executions__with_names"."topology_version_id", "executions__with_names"."project_id", "executions__with_names"."status", "executions__with_names"."started_on", "executions__with_names"."ended_on", "executions__with_names"."collection", "executions__with_names"."collection_deleted", "executions__with_names"."function", "executions__with_names"."triggered_by", "executions__with_names"."project", "executions__with_names"."function_run_status_count" FROM "executions__with_names" WHERE EXISTS(SELECT 1 FROM "logical_function_runs" WHERE "logical_function_runs"."execution_id" = "executions__with_names"."id" AND "logical_function_runs"."function_version_id" = 202601010000000001) OR EXISTS(SELECT 1 FROM "physical_function_runs" WHERE "physical_function_runs"."execution_id" = "executions__with_names"."id" AND "physical_function_runs"."function_version_patch_id" = 202601010000000001)"#
        );
    }
}
