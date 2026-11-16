//
// Copyright 2026 Tabsdata Inc.
//

//! v23 → v24: an execution's status reads its runs, not its transactions,
//! so one with nothing able to move behind a blocked run is Stalled. No table
//! changes: the stored statuses are recomputed.

use sea_query::{Iden, IntoIden};

use crate::schema::render::{render_query, update_db_version};
use crate::schema::sql::{Children, Instants, Parent, Physical, RollupArm, RollupDef, Spans};
use crate::schema::version::SchemaDelta;

/// Frozen at the shape it had at v24.
#[derive(Iden, Clone, Copy)]
enum Executions {
    Table,
    Id,
    Status,
    StartedOn,
    EndedOn,
}

/// Frozen at the shape it had at v24.
#[derive(Iden, Clone, Copy)]
enum Transactions {
    Table,
    ExecutionId,
    StartedOn,
    EndedOn,
}

/// Frozen at the shape it had at v24.
#[derive(Iden, Clone, Copy)]
enum LogicalFunctionRuns {
    Table,
    ExecutionId,
    Status,
}

/// Frozen at the shape it had at v24.
#[derive(Iden, Clone, Copy)]
enum PhysicalFunctionRuns {
    Table,
    ExecutionId,
    StartedOn,
    EndedOn,
}

const EXECUTION_LADDER: &[RollupArm] = &[
    RollupArm::All { all: &["S"], status: "S" },
    RollupArm::Any {
        any: &["S", "RR", "RS", "R", "E"],
        status: "R",
    },
    RollupArm::Any {
        any: &["F", "H"],
        status: "L",
    },
    RollupArm::Any { any: &["D"], status: "R" },
];

fn execution_rollup() -> RollupDef {
    RollupDef {
        parent: Parent {
            table: Executions::Table.into_iden(),
            id: Executions::Id.into_iden(),
            status: Executions::Status.into_iden(),
            started_on: Executions::StartedOn.into_iden(),
            ended_on: Executions::EndedOn.into_iden(),
        },
        children: Children {
            table: LogicalFunctionRuns::Table.into_iden(),
            parent: LogicalFunctionRuns::ExecutionId.into_iden(),
            status: LogicalFunctionRuns::Status.into_iden(),
        },
        physical: Physical {
            table: PhysicalFunctionRuns::Table.into_iden(),
            parent: PhysicalFunctionRuns::ExecutionId.into_iden(),
            started_on: PhysicalFunctionRuns::StartedOn.into_iden(),
            ended_on: PhysicalFunctionRuns::EndedOn.into_iden(),
        },
        instants: Instants::Spans(Spans {
            table: Transactions::Table.into_iden(),
            parent: Transactions::ExecutionId.into_iden(),
            started_on: Transactions::StartedOn.into_iden(),
            ended_on: Transactions::EndedOn.into_iden(),
        }),
        ladder: EXECUTION_LADDER,
        fallback: "F",
        finished: &["C", "X", "Y"],
    }
}

/// The v24 statuses of the executions. Exposed so the DAO gate can hold the
/// live door to the rows the rung derives.
pub fn execution_status_backfill() -> String {
    render_query(execution_rollup().backfill())
}

pub struct Migration;

impl SchemaDelta for Migration {
    const FROM_VERSION: usize = 23;
    const TO_VERSION: usize = 24;

    fn retired() -> Vec<String> {
        vec![]
    }

    fn up() -> Vec<String> {
        vec![execution_status_backfill(), update_db_version(Self::TO_VERSION)]
    }
}

#[cfg(test)]
mod tests {
    use super::Migration;
    use crate::schema::tests::validate_delta;

    #[test]
    fn test_validate_delta_v23_to_v24() {
        validate_delta::<Migration>();
    }
}
