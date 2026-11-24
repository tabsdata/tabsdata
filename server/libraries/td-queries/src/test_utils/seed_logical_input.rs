//
// Copyright 2025 Tabsdata Inc.
//

use crate::Queries;
use crate::test_utils::seed::Seeds;
use td_error::TdError;
use td_objects::and;
use td_objects::dxo::collection::CollectionDB;
use td_objects::dxo::execution::ExecutionDB;
use td_objects::dxo::function::FunctionDB;
use td_objects::dxo::logical::{
    LogicalFunctionRunDB, LogicalFunctionRunInputDB, LogicalFunctionRunInputInsertDB,
};
use td_objects::dxo::physical_function_run::PhysicalFunctionRunDB;
use td_objects::dxo::physical_table_data_version::PhysicalTableDataVersionDB;
use td_objects::dxo::transaction::TransactionDB;
use td_objects::types::basic::{DependencyPos, GateType, LogicalFunctionRunInputId, VersionPos};

/// Seed an LFR_input row mirroring a `(consumer FR, upstream TDV)`
/// dependency edge into the logical layer. The requirement is the logical
/// version the upstream materialization is of, so cascade walks see a
/// complete chain. Runs on the caller's executor: if it is
/// project-scoped (`db.scoped(p)`), the field-less `LogicalFunctionRunInputDB`
/// defaults its `project_id` from the scope.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn seed_logical_input(
    mut executor: impl Seeds,
    collection: &CollectionDB,
    execution: &ExecutionDB,
    transaction: &TransactionDB,
    physical_function_run: &PhysicalFunctionRunDB,
    requirement_table_data_version: Option<&PhysicalTableDataVersionDB>,
    requirement_dependency_pos: Option<&DependencyPos>,
    requirement_version_pos: &VersionPos,
) -> Result<LogicalFunctionRunInputDB, TdError> {
    let consumer_lfr: LogicalFunctionRunDB = (&mut executor)
        .fetch_one(and!(
            &physical_function_run.execution_id,
            &physical_function_run.function_id
        ))
        .await?;
    let consumer_lfr_id = consumer_lfr.id.clone();
    let consumer_function: FunctionDB = (&mut executor)
        .timeline()
        .fetch_one(&consumer_lfr.function_version_id)
        .await?;
    // The requirement is the logical version the given materialization is
    // of — it names it, so there is nothing to mint or bind here.
    let requirement_ltdv_id =
        requirement_table_data_version.map(|tdv| tdv.logical_table_data_version_id.clone());

    let ffr_input = LogicalFunctionRunInputInsertDB {
        id: LogicalFunctionRunInputId::default(),
        collection_id: collection.collection_id,
        execution_id: execution.id.clone(),
        transaction_id: transaction.id.clone(),
        logical_function_run_id: consumer_lfr_id,
        requirement_logical_table_data_version_id: requirement_ltdv_id,
        requirement_input_idx: None,
        requirement_dependency_pos: requirement_dependency_pos.cloned(),
        requirement_version_pos: *requirement_version_pos,
        requirement_table_version_id: requirement_table_data_version
            .map(|tdv| tdv.table_version_id),
        gate: GateType::of(&consumer_function.decorator),
    };
    (&mut executor).insert(&ffr_input).await?;
    Ok((&mut executor).fetch_one(&ffr_input.id).await?)
}

#[cfg(test)]
mod tests {
    use super::LogicalFunctionRunDB;
    use super::and;
    use crate::Queries;
    use crate::test_utils::SeedEntry;
    use td_database::pool::TdPool;
    use td_objects::dxo::function::FunctionRegister;
    use td_objects::dxo::table::TableDB;
    use td_objects::types::basic::{
        CollectionName, DependencyPos, LogicalFunctionRunStatus, TransactionKey, UserId, VersionPos,
    };
    use td_security::ENCODED_ID_SYSTEM;

    #[td_test::test(db)]
    async fn test_seed_logical_input(db: TdPool) {
        let p = db.seed().test_project().await.unwrap();
        let collection = db
            .scoped(p.project_id)
            .seed()
            .collection(
                &CollectionName::try_from("collection").unwrap(),
                &UserId::try_from(ENCODED_ID_SYSTEM).unwrap(),
            )
            .await
            .unwrap();

        let create = FunctionRegister::transformer("joaquin", &["table_1"]);

        let function = db
            .scoped(p.project_id)
            .seed()
            .function(&collection, &create)
            .await
            .unwrap();
        let execution = db
            .scoped(p.project_id)
            .seed()
            .execution(&function)
            .await
            .unwrap();
        let transaction_key = TransactionKey::try_from("ANY").unwrap();
        let transaction = db
            .scoped(p.project_id)
            .seed()
            .transaction(&execution, &transaction_key)
            .await
            .unwrap();

        let physical_function_run = db
            .scoped(p.project_id)
            .seed()
            .physical_function_run(
                &collection,
                &function,
                &execution,
                &transaction,
                &LogicalFunctionRunStatus::Scheduled,
            )
            .await
            .unwrap();

        let requirement_tables = db.scd2().fetch_all::<TableDB>(&function.id).await.unwrap();
        assert_eq!(requirement_tables.len(), 1);
        let requirement_table = &requirement_tables[0];

        let requirement_table_data_version = db
            .scoped(p.project_id)
            .seed()
            .physical_table_data_version(
                &collection,
                &execution,
                &transaction,
                &physical_function_run,
                requirement_table,
            )
            .await
            .unwrap();

        let create = FunctionRegister::transformer("joaquin_2", &[]);

        let function = db
            .scoped(p.project_id)
            .seed()
            .function(&collection, &create)
            .await
            .unwrap();
        let execution = db
            .scoped(p.project_id)
            .seed()
            .execution(&function)
            .await
            .unwrap();
        let transaction = db
            .scoped(p.project_id)
            .seed()
            .transaction(&execution, &transaction_key)
            .await
            .unwrap();

        let _requirement_function_run = db
            .scoped(p.project_id)
            .seed()
            .physical_function_run(
                &collection,
                &function,
                &execution,
                &transaction,
                &LogicalFunctionRunStatus::Scheduled,
            )
            .await
            .unwrap();

        let ffri = db
            .scoped(p.project_id)
            .seed()
            .logical_input(
                &collection,
                &execution,
                &transaction,
                &physical_function_run,
                Some(&requirement_table_data_version),
                Some(&DependencyPos::try_from(0).unwrap()),
                &VersionPos::try_from(0).unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(ffri.collection_id, collection.collection_id);
        assert_eq!(ffri.execution_id, execution.id);
        let consumer_lfr: LogicalFunctionRunDB = db
            .fetch_one::<LogicalFunctionRunDB>(and!(
                &physical_function_run.execution_id,
                &physical_function_run.function_id
            ))
            .await
            .unwrap();
        assert_eq!(ffri.logical_function_run_id, consumer_lfr.id);
        assert!(
            ffri.base
                .requirement_logical_table_data_version_id
                .is_some()
        );
        assert_eq!(
            ffri.requirement_dependency_pos,
            Some(DependencyPos::try_from(0).unwrap())
        );
        assert_eq!(
            ffri.requirement_version_pos,
            VersionPos::try_from(0).unwrap()
        );
    }
}
