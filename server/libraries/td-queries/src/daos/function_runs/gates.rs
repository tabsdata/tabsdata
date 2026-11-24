//
// Copyright 2026 Tabsdata Inc.
//

//! What each [`GateType`] requires of the producer of an input's version,
//! over the chain's [`ProducerLfr`] and `logical_function_runs` as the run
//! that reads it. A `FunctionCommitted` input waits for every other
//! transaction it reads from to commit, so its run only ever sees data
//! certain to commit; [`GateType::of`] gives it to subscribers, whose writes
//! leave Tabsdata.

use crate::daos::function_runs::chain::{ProducerLfr, producer_status_not_in};
use sea_query::{Expr, ExprTrait, SimpleExpr};
use ta_objects::SeaValue;
use td_objects::dxo::logical::{LogicalFunctionRunDBIden, LogicalFunctionRunInputDBIden};
use td_objects::types::basic::{GateType, LogicalFunctionRunStatus};

fn gate_is(gate: GateType) -> SimpleExpr {
    Expr::col((
        LogicalFunctionRunInputDBIden::Table,
        LogicalFunctionRunInputDBIden::Gate,
    ))
    .eq(gate.as_sea_expr())
}

/// The producer is in another transaction that has not committed: the run
/// reading it cannot commit before that one does.
pub(crate) fn awaits_commit() -> SimpleExpr {
    let producer = |col| Expr::col((ProducerLfr, col));
    producer(LogicalFunctionRunDBIden::Id)
        .is_not_null()
        .and(
            producer(LogicalFunctionRunDBIden::Status)
                .ne(LogicalFunctionRunStatus::Committed.as_sea_expr()),
        )
        .and(
            producer(LogicalFunctionRunDBIden::TransactionId).ne(Expr::col((
                LogicalFunctionRunDBIden::Table,
                LogicalFunctionRunDBIden::TransactionId,
            ))),
        )
}

/// An input held to `gate` is still closed. A NULL producer closes neither.
pub(crate) fn closed(gate: GateType) -> SimpleExpr {
    let unfinished = producer_status_not_in(&[
        LogicalFunctionRunStatus::Done,
        LogicalFunctionRunStatus::Committed,
    ]);
    match gate {
        GateType::FunctionDone => unfinished,
        GateType::FunctionCommitted => unfinished.or(awaits_commit()),
    }
}

/// A `FunctionCommitted` input whose producer is in another, uncommitted
/// transaction.
pub(crate) fn waits_for_commit() -> SimpleExpr {
    gate_is(GateType::FunctionCommitted).and(awaits_commit())
}

/// The input's own gate is closed: [`closed`] at the gate it carries, as
/// `FunctionCommitted` closes wherever `FunctionDone` does.
pub(crate) fn gate_closed() -> SimpleExpr {
    closed(GateType::FunctionDone).or(waits_for_commit())
}
