//
// Copyright 2026 Tabsdata Inc.
//

//! v28 → v29: a run's input records the gate it waits behind. Inputs of
//! subscriber runs wait for their producer to commit; the others for it to be
//! Done.

use sea_query::{ColumnDef, Expr, ExprTrait, Iden, Query, Table};

use crate::schema::render::{render_query, render_schema, update_db_version};
use crate::schema::version::SchemaDelta;

#[derive(Iden, Clone, Copy)]
enum LogicalFunctionRunInputs {
    Table,
    LogicalFunctionRunId,
    Gate,
}

#[derive(Iden, Clone, Copy)]
enum LogicalFunctionRuns {
    Table,
    Id,
    FunctionVersionId,
}

#[derive(Iden, Clone, Copy)]
enum Functions {
    Table,
    Id,
    Decorator,
}

const GATE_COMMITTED: &str = "FC";
const GATE_DONE: &str = "FD";
const DECORATOR_SUBSCRIBER: &str = "S";

pub struct Migration;

impl SchemaDelta for Migration {
    const FROM_VERSION: usize = 28;
    const TO_VERSION: usize = 29;

    fn up() -> Vec<String> {
        let add_column = Table::alter()
            .table(LogicalFunctionRunInputs::Table)
            .add_column(ColumnDef::new(LogicalFunctionRunInputs::Gate).text().not_null().default(GATE_DONE))
            .to_owned();

        let subscriber_runs = Query::select()
            .column((LogicalFunctionRuns::Table, LogicalFunctionRuns::Id))
            .from(LogicalFunctionRuns::Table)
            .inner_join(
                Functions::Table,
                Expr::col((Functions::Table, Functions::Id)).equals((LogicalFunctionRuns::Table, LogicalFunctionRuns::FunctionVersionId)),
            )
            .and_where(Expr::col((Functions::Table, Functions::Decorator)).eq(DECORATOR_SUBSCRIBER))
            .to_owned();

        let backfill = Query::update()
            .table(LogicalFunctionRunInputs::Table)
            .value(LogicalFunctionRunInputs::Gate, GATE_COMMITTED)
            .and_where(Expr::col(LogicalFunctionRunInputs::LogicalFunctionRunId).in_subquery(subscriber_runs))
            .to_owned();

        let drop_default = Table::alter()
            .table(LogicalFunctionRunInputs::Table)
            .modify_column(ColumnDef::new(LogicalFunctionRunInputs::Gate).default(Expr::null()))
            .to_owned();

        vec![
            render_schema(add_column),
            render_query(backfill),
            render_schema(drop_default),
            update_db_version(Self::TO_VERSION),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::Migration;
    use crate::schema::tests::validate_delta;

    #[test]
    fn test_validate_delta_v28_to_v29() {
        validate_delta::<Migration>();
    }
}
