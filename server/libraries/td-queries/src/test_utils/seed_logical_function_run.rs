//
// Copyright 2026 Tabsdata Inc.
//

use crate::Queries;
use crate::test_utils::seed::Seeds;
use ta_objects::and;
use td_error::TdError;
use td_objects::dxo::collection::CollectionDB;
use td_objects::dxo::execution::ExecutionDB;
use td_objects::dxo::function::FunctionDB;
use td_objects::dxo::logical::{
    LogicalFunctionRunDB, LogicalFunctionRunInsertDB, LogicalFunctionRunStatusUpdateDB,
    LogicalTableDataVersionInsertDB,
};
use td_objects::dxo::table::TableDB;
use td_objects::dxo::transaction::TransactionDB;
use td_objects::types::basic::{
    LogicalFunctionRunId, LogicalFunctionRunStatus, LogicalTableDataVersionId, Trigger,
};

/// What plan-build writes for one run: the LFR identity row plus an LTDV per
/// active output table, with no attempt yet.
///
/// LFR identity is unique per `(execution_id, function_id)`. A repeat call
/// with the same pair reuses the existing LFR and aligns its status with the
/// requested one, so the caller's intent isn't silently ignored. Aligning
/// hits the sticky-terminals trigger when the existing LFR is sticky and the
/// new `status` differs — the right failure mode for a test trying to
/// violate the invariant.
pub(crate) async fn seed_logical_function_run(
    mut executor: impl Seeds,
    collection: &CollectionDB,
    function_version: &FunctionDB,
    execution: &ExecutionDB,
    transaction: &TransactionDB,
    status: &LogicalFunctionRunStatus,
) -> Result<LogicalFunctionRunDB, TdError> {
    let existing: Option<LogicalFunctionRunDB> = (&mut executor)
        .fetch_optional(and!(&execution.id, &function_version.function_id))
        .await?;
    let logical_id = match existing {
        Some(existing) => {
            if &existing.status != status {
                let update = LogicalFunctionRunStatusUpdateDB { status: *status };
                (&mut executor).update(&update, &existing.id).await?;
            }
            existing.base.id
        }
        None => {
            let lfr = LogicalFunctionRunInsertDB {
                id: LogicalFunctionRunId::new(),
                collection_id: collection.collection_id,
                execution_id: execution.id.clone(),
                transaction_id: transaction.id.clone(),
                function_id: function_version.function_id,
                function_version_id: function_version.id.clone(),
                trigger: Trigger::Manual,
                triggered_on: transaction.triggered_on,
                triggered_by_id: transaction.triggered_by_id,
                status: *status,
                group_id: collection.group_id,
            };
            (&mut executor).insert(&lfr).await?;
            lfr.id
        }
    };
    let logical: LogicalFunctionRunDB = (&mut executor).fetch_one(&logical_id).await?;

    let tables: Vec<TableDB> = (&mut executor)
        .scd2()
        .fetch_all::<TableDB>(and!(&function_version.function_id, TableDB::active()))
        .await?;
    for t in &tables {
        let ltdv = LogicalTableDataVersionInsertDB {
            id: LogicalTableDataVersionId::new(),
            collection_id: collection.collection_id,
            execution_id: execution.id.clone(),
            transaction_id: transaction.id.clone(),
            table_id: t.table_id,
            producer_logical_function_run_id: Some(logical.id.clone()),
            function_param_pos: t.function_param_pos,
            private: t.private,
            triggered_on: transaction.triggered_on,
            triggered_by_id: transaction.triggered_by_id,
            group_id: logical.group_id,
        };
        (&mut executor).insert(&ltdv).await?;
    }

    Ok(logical)
}
