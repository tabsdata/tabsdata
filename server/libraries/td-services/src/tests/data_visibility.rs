//
// Copyright 2026 Tabsdata Inc.
//

//! Consumers and readers see committed data only: never an in-flight
//! replay's placeholder, never the output of a discarded run.

use crate::Services;
use crate::execution::update_status::tests::{
    TestExecution, TestFunction, TestTransaction, run_status_scenario, test_status_update,
};
use td_common::datetime::Timestamp;
use td_common::execution_status::WorkerCallbackStatus;
use td_common::status::ExitStatus;
use td_database::access::Grant;
use td_database::pool::TdPool;
use td_error::TdError;
use td_objects::and;
use td_objects::dxo::callback::CallbackRequest;
use td_objects::dxo::callback::ExecutionCallbackRequest;
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::execution::ExecutionParam;
use td_objects::dxo::logical::LogicalFunctionRunParam;
use td_objects::dxo::logical::{LogicalFunctionRunDB, LogicalFunctionRunInputInsertDB};
use td_objects::dxo::physical_function_run::{FunctionRunParam, PhysicalFunctionRunDB};
use td_objects::dxo::physical_table_data_version::PhysicalTableDataVersionDBWithNames;
use td_objects::dxo::worker::WorkerParam;
use td_objects::dxo::worker_input::WorkerInput;
use td_objects::dxo::worker_input::function::{
    FunctionOutput, InputTable, InputTableVersion, TableInfo, WrittenTable,
};
use td_objects::types::basic::{
    AccessTokenId, AtTime, CollectionName, ColumnCount, DependencyPos, ExecutionStatus,
    FunctionName, GateType, InputIdx, LogicalFunctionRunInputId, LogicalFunctionRunStatus,
    LogicalTableDataVersionId, PhysicalFunctionRunId, ProjectId, RowCount, SchemaHash, TableName,
    TableNameDto, TransactionStatus, UserId, VersionPos, WorkerId,
};
use td_objects::types::composed::TableDependencyDto;
use td_queries::Queries;
use td_queries::test_utils::{SeedEntry, begin_locked};

fn done_without_data(table: &str) -> Result<CallbackRequest, TdError> {
    Ok(CallbackRequest {
        start: Some(AtTime::from(Timestamp::try_from(123).unwrap())),
        end: Some(AtTime::from(Timestamp::try_from(456).unwrap())),
        status: WorkerCallbackStatus::Done,
        error_message: None,
        exit_status: ExitStatus::Success.code(),
        output: Some(FunctionOutput {
            output: vec![WrittenTable::NoData {
                table: TableName::try_from(table)?,
            }],
        }),
    })
}

fn done_with_data(table: &str) -> Result<CallbackRequest, TdError> {
    Ok(CallbackRequest {
        start: Some(AtTime::from(Timestamp::try_from(123).unwrap())),
        end: Some(AtTime::from(Timestamp::try_from(456).unwrap())),
        status: WorkerCallbackStatus::Done,
        error_message: None,
        exit_status: ExitStatus::Success.code(),
        output: Some(FunctionOutput {
            output: vec![WrittenTable::Data {
                table: TableName::try_from(table)?,
                info: TableInfo {
                    column_count: ColumnCount::try_from(1i64)?,
                    row_count: RowCount::try_from(2i64)?,
                    schema_hash: SchemaHash::try_from("hash")?,
                    data_bytes: None,
                },
            }],
        }),
    })
}

async fn post_callback(
    db: &TdPool,
    function_run: &PhysicalFunctionRunId,
    worker: &WorkerId,
    callback: CallbackRequest,
) -> Result<(), TdError> {
    let request = RequestContext::with(AccessTokenId::default(), UserId::admin()).update(
        (
            FunctionRunParam {
                function_run: function_run.clone(),
            },
            WorkerParam {
                worker: worker.clone(),
            },
        ),
        ExecutionCallbackRequest::report(callback),
    );
    Services::with_defaults(db.clone())
        .execution_callback(request)
        .await
        .map(|_| ())
}

/// A committed run wrote t_0 with data. Replaying it must not hide
/// that data while the replay is in flight, nor once the replay fails.
#[td_test::test(db)]
async fn test_replay_in_flight_keeps_committed_data_visible(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let test_executions = vec![TestExecution {
        expected_status: ExecutionStatus::Finished,
        transactions: vec![TestTransaction {
            expected_status: TransactionStatus::Committed,
            functions: vec![TestFunction {
                collection: CollectionName::try_from("c_0")?,
                name: FunctionName::try_from("f_0")?,
                dependencies: vec![],
                tables: vec![TableNameDto::try_from("t_0")?],
                initial_status: LogicalFunctionRunStatus::Running,
                expected_status: LogicalFunctionRunStatus::Committed,
            }],
        }],
    }];
    let project_id = p.project_id;
    test_status_update(
        db.clone(),
        p.project_id,
        &test_executions,
        |_, _, _, f, w| {
            let db = db.clone();
            let test_function = &test_executions[0].transactions[0].functions[0];
            let attempt = f[test_function].clone();
            let worker = w[test_function].id.clone();
            async move {
                post_callback(&db, &attempt.id, &worker, done_with_data("t_0")?).await?;

                let written: Vec<PhysicalTableDataVersionDBWithNames> =
                    db.timeline().fetch_all(&attempt.id).await?;
                let table_id = written
                    .iter()
                    .find(|v| v.name.as_str() == "t_0")
                    .expect("the attempt wrote t_0")
                    .base
                    .base
                    .base
                    .table_id;
                let committed = db
                    .table_data_versions()
                    .committed_data_at(&table_id, None)
                    .await?
                    .expect("the committed run's data is visible")
                    .base
                    .base
                    .base
                    .id;
                let visible = || async {
                    Ok::<_, TdError>(
                        db.table_data_versions()
                            .committed_data_at(&table_id, None)
                            .await?
                            .map(|v| v.id.clone()),
                    )
                };

                let replay = RequestContext::with(AccessTokenId::default(), UserId::admin())
                    .create(
                        LogicalFunctionRunParam {
                            logical_function_run: attempt.logical_function_run_id.clone(),
                        },
                        (),
                    );
                let replayed = Services::with_defaults(db.clone())
                    .replay_logical_function_run(replay)
                    .await?
                    .data
                    .new_function_run_id;
                assert_eq!(
                    visible().await?,
                    Some(committed.clone()),
                    "an in-flight replay must not hide the committed data"
                );

                let mut trx = begin_locked(&db, project_id).await?;
                let at = trx.locked_at();
                let conn = trx.get(Grant::asserted("a replay attempt fails"));
                let attempt: PhysicalFunctionRunDB = conn.timeline().fetch_one(&replayed).await?;
                conn.physical_runs()
                    .end(&[(attempt.id.clone(), attempt.status)], at)
                    .await?;
                trx.commit().await?;
                assert_eq!(
                    visible().await?,
                    Some(committed),
                    "a failed replay must leave the committed data current"
                );
                Ok(())
            }
        },
    )
    .await
}

/// f_0 wrote t_0 with data, then its execution was canceled before
/// the transaction committed. A later run of f_0 that writes no data must
/// not point t_0 back at the discarded data.
#[td_test::test(db)]
async fn test_no_data_version_does_not_chase_into_canceled_data(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let t_0 = TableNameDto::try_from("t_0")?;
    let canceled_execution = vec![TestExecution {
        expected_status: ExecutionStatus::Finished,
        transactions: vec![TestTransaction {
            expected_status: TransactionStatus::Canceled,
            functions: vec![
                TestFunction {
                    collection: CollectionName::try_from("c_0")?,
                    name: FunctionName::try_from("f_0")?,
                    dependencies: vec![],
                    tables: vec![t_0.clone()],
                    initial_status: LogicalFunctionRunStatus::Running,
                    expected_status: LogicalFunctionRunStatus::Canceled,
                },
                TestFunction {
                    collection: CollectionName::try_from("c_0")?,
                    name: FunctionName::try_from("f_1")?,
                    dependencies: vec![],
                    tables: vec![TableNameDto::try_from("t_1")?],
                    initial_status: LogicalFunctionRunStatus::Running,
                    expected_status: LogicalFunctionRunStatus::Canceled,
                },
            ],
        }],
    }];
    test_status_update(
        db.clone(),
        p.project_id,
        &canceled_execution,
        |_, e, _, f, w| {
            let db = db.clone();
            let test_function = &canceled_execution[0].transactions[0].functions[0];
            let attempt = f[test_function].id.clone();
            let worker = w[test_function].id.clone();
            let execution = e[&canceled_execution[0]].id.clone();
            async move {
                post_callback(&db, &attempt, &worker, done_with_data("t_0")?).await?;
                let cancel = RequestContext::with(AccessTokenId::default(), UserId::admin())
                    .update(ExecutionParam { execution }, ());
                Services::with_defaults(db.clone())
                    .execution_cancel(cancel)
                    .await?;
                Ok(())
            }
        },
    )
    .await?;

    let later_execution = vec![TestExecution {
        expected_status: ExecutionStatus::Finished,
        transactions: vec![TestTransaction {
            expected_status: TransactionStatus::Committed,
            functions: vec![TestFunction {
                collection: CollectionName::try_from("c_0")?,
                name: FunctionName::try_from("f_0")?,
                dependencies: vec![],
                tables: vec![t_0],
                initial_status: LogicalFunctionRunStatus::Running,
                expected_status: LogicalFunctionRunStatus::Committed,
            }],
        }],
    }];
    test_status_update(
        db.clone(),
        p.project_id,
        &later_execution,
        |_, _, _, f, w| {
            let db = db.clone();
            let test_function = &later_execution[0].transactions[0].functions[0];
            let attempt = f[test_function].id.clone();
            let worker = w[test_function].id.clone();
            async move {
                post_callback(&db, &attempt, &worker, done_without_data("t_0")?).await?;
                let written: Vec<PhysicalTableDataVersionDBWithNames> =
                    db.timeline().fetch_all(&attempt).await?;
                let t_0 = written
                    .iter()
                    .find(|v| v.name.as_str() == "t_0")
                    .expect("the attempt wrote t_0");
                assert_eq!(
                    t_0.with_data_table_data_version_id, None,
                    "no committed run ever wrote t_0 with data"
                );
                Ok(())
            }
        },
    )
    .await
}

/// The logical version of `t_0` that `attempt` wrote.
async fn written_t_0(
    db: &TdPool,
    attempt: &PhysicalFunctionRunId,
) -> Result<LogicalTableDataVersionId, TdError> {
    let written: Vec<PhysicalTableDataVersionDBWithNames> =
        db.timeline().fetch_all(attempt).await?;
    let t_0 = written
        .iter()
        .find(|v| v.name.as_str() == "t_0")
        .expect("the attempt wrote t_0");
    Ok(t_0.logical_table_data_version_id.clone())
}

/// Bind the reader's `t_0` input to the version of it that `writer` wrote, as
/// the plan binds an input slot (the harness seeds dependency edges only).
async fn bind_t_0(
    db: &TdPool,
    project_id: ProjectId,
    reader: &PhysicalFunctionRunDB,
    writer: &PhysicalFunctionRunId,
) -> Result<(), TdError> {
    let written: Vec<PhysicalTableDataVersionDBWithNames> = db.timeline().fetch_all(writer).await?;
    let t_0 = written
        .iter()
        .find(|v| v.name.as_str() == "t_0")
        .expect("the writer wrote t_0");
    let lfr: LogicalFunctionRunDB = db
        .fetch_one(and!(&reader.execution_id, &reader.function_id))
        .await?;
    db.scoped(project_id)
        .insert(&LogicalFunctionRunInputInsertDB {
            id: LogicalFunctionRunInputId::default(),
            collection_id: lfr.collection_id,
            execution_id: lfr.execution_id.clone(),
            transaction_id: lfr.transaction_id.clone(),
            logical_function_run_id: lfr.id.clone(),
            requirement_logical_table_data_version_id: Some(
                t_0.logical_table_data_version_id.clone(),
            ),
            requirement_input_idx: Some(InputIdx::try_from(0)?),
            requirement_dependency_pos: Some(DependencyPos::try_from(0)?),
            requirement_version_pos: VersionPos::SINGLE_VERSION,
            requirement_table_version_id: Some(t_0.table_version_id),
            gate: GateType::FunctionDone,
        })
        .await?;
    Ok(())
}

/// The `t_0` input of the run `worker` runs, as the worker receives it.
async fn read_t_0(db: &TdPool, worker: &WorkerId) -> Result<InputTableVersion, TdError> {
    let read = RequestContext::with(AccessTokenId::default(), UserId::admin()).read(WorkerParam {
        worker: worker.clone(),
    });
    let WorkerInput::Function(message) = Services::with_defaults(db.clone())
        .resolve_worker_message(read)
        .await?
        .data
    else {
        panic!("expected a function input");
    };
    let input = match &message.input[0] {
        InputTable::Table(input) => input.clone(),
        InputTable::TableVersions { versions, .. } => versions[0].clone(),
        _ => panic!("expected a table input"),
    };
    assert_eq!(input.table.as_str(), "t_0");
    Ok(input)
}

fn writer(status: LogicalFunctionRunStatus) -> Result<TestFunction, TdError> {
    Ok(TestFunction {
        collection: CollectionName::try_from("c_0")?,
        name: FunctionName::try_from("f_0")?,
        dependencies: vec![],
        tables: vec![TableNameDto::try_from("t_0")?],
        initial_status: LogicalFunctionRunStatus::Running,
        expected_status: status,
    })
}

fn reader() -> Result<TestFunction, TdError> {
    Ok(TestFunction {
        collection: CollectionName::try_from("c_0")?,
        name: FunctionName::try_from("f_1")?,
        dependencies: vec![TableDependencyDto::try_from("t_0")?],
        tables: vec![TableNameDto::try_from("t_1")?],
        initial_status: LogicalFunctionRunStatus::Running,
        expected_status: LogicalFunctionRunStatus::Running,
    })
}

/// A version whose run wrote data for the table: the request points at its
/// own data, created by that same version.
#[td_test::test(db)]
async fn test_a_version_with_data_was_created_by_itself(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let project_id = p.project_id;
    let execution = vec![TestExecution {
        expected_status: ExecutionStatus::Running,
        transactions: vec![TestTransaction {
            expected_status: TransactionStatus::Running,
            functions: vec![writer(LogicalFunctionRunStatus::Done)?, reader()?],
        }],
    }];
    run_status_scenario(db.clone(), p.project_id, &execution, |_, _, _, f, w| {
        let db = db.clone();
        let functions = &execution[0].transactions[0].functions;
        let attempt = f[&functions[0]].id.clone();
        let writer_worker = w[&functions[0]].id.clone();
        let reader_attempt = f[&functions[1]].clone();
        let reader_worker = w[&functions[1]].id.clone();
        async move {
            post_callback(&db, &attempt, &writer_worker, done_with_data("t_0")?).await?;
            bind_t_0(&db, project_id, &reader_attempt, &attempt).await?;
            let input = read_t_0(&db, &reader_worker).await?;
            let own = written_t_0(&db, &attempt).await?;
            assert_eq!(input.logical_table_data_version_id, Some(own.clone()));
            assert_eq!(input.created_logical_table_data_version_id, Some(own));
            assert!(input.location.is_some());
            Ok(())
        }
    })
    .await?;
    Ok(())
}

/// A version whose run wrote no data for the table holds the data of the
/// latest earlier version with data: the request says it was created there.
#[td_test::test(db)]
async fn test_a_version_without_data_was_created_by_an_earlier_one(
    db: TdPool,
) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let project_id = p.project_id;
    let earlier = vec![TestExecution {
        expected_status: ExecutionStatus::Finished,
        transactions: vec![TestTransaction {
            expected_status: TransactionStatus::Committed,
            functions: vec![writer(LogicalFunctionRunStatus::Committed)?],
        }],
    }];
    let created = std::sync::Mutex::new(None);
    test_status_update(db.clone(), p.project_id, &earlier, |_, _, _, f, w| {
        let db = db.clone();
        let function = &earlier[0].transactions[0].functions[0];
        let attempt = f[function].id.clone();
        let worker = w[function].id.clone();
        let created = &created;
        async move {
            post_callback(&db, &attempt, &worker, done_with_data("t_0")?).await?;
            *created.lock().unwrap() = Some(written_t_0(&db, &attempt).await?);
            Ok(())
        }
    })
    .await?;
    let created = created
        .into_inner()
        .unwrap()
        .expect("the earlier run wrote t_0");

    let later = vec![TestExecution {
        expected_status: ExecutionStatus::Running,
        transactions: vec![TestTransaction {
            expected_status: TransactionStatus::Running,
            functions: vec![writer(LogicalFunctionRunStatus::Done)?, reader()?],
        }],
    }];
    run_status_scenario(db.clone(), p.project_id, &later, |_, _, _, f, w| {
        let db = db.clone();
        let functions = &later[0].transactions[0].functions;
        let attempt = f[&functions[0]].id.clone();
        let writer_worker = w[&functions[0]].id.clone();
        let reader_attempt = f[&functions[1]].clone();
        let reader_worker = w[&functions[1]].id.clone();
        let created = created.clone();
        async move {
            post_callback(&db, &attempt, &writer_worker, done_without_data("t_0")?).await?;
            bind_t_0(&db, project_id, &reader_attempt, &attempt).await?;
            let input = read_t_0(&db, &reader_worker).await?;
            let own = written_t_0(&db, &attempt).await?;
            assert_ne!(own, created);
            assert_eq!(input.logical_table_data_version_id, Some(own));
            assert_eq!(input.created_logical_table_data_version_id, Some(created));
            assert!(input.location.is_some());
            Ok(())
        }
    })
    .await?;
    Ok(())
}

/// A version whose run wrote no data, with no earlier version that has data:
/// there is no data to read, so the request names no version that created it.
#[td_test::test(db)]
async fn test_a_version_never_written_with_data_was_created_by_none(
    db: TdPool,
) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let project_id = p.project_id;
    let execution = vec![TestExecution {
        expected_status: ExecutionStatus::Running,
        transactions: vec![TestTransaction {
            expected_status: TransactionStatus::Running,
            functions: vec![writer(LogicalFunctionRunStatus::Done)?, reader()?],
        }],
    }];
    run_status_scenario(db.clone(), p.project_id, &execution, |_, _, _, f, w| {
        let db = db.clone();
        let functions = &execution[0].transactions[0].functions;
        let attempt = f[&functions[0]].id.clone();
        let writer_worker = w[&functions[0]].id.clone();
        let reader_attempt = f[&functions[1]].clone();
        let reader_worker = w[&functions[1]].id.clone();
        async move {
            post_callback(&db, &attempt, &writer_worker, done_without_data("t_0")?).await?;
            bind_t_0(&db, project_id, &reader_attempt, &attempt).await?;
            let input = read_t_0(&db, &reader_worker).await?;
            let own = written_t_0(&db, &attempt).await?;
            assert_eq!(input.logical_table_data_version_id, Some(own));
            assert_eq!(input.created_logical_table_data_version_id, None);
            assert!(input.location.is_none());
            Ok(())
        }
    })
    .await?;
    Ok(())
}
