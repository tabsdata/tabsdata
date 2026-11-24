//
// Copyright 2026 Tabsdata Inc.
//

//! A worker's report is answered `Applied` when it moved something and
//! `Stale` when it came too late to, so the worker stops reporting instead
//! of turning the refusal into a Failed report.

use crate::Services;
use crate::execution::update_status::UpdateStatusRunError;
use crate::execution::update_status::tests::{
    TestExecution, TestFunction, TestTransaction, test_status_update,
};
use crate::tests::fixtures::{dispatched_transformer, project_gate, register};
use td_common::datetime::Timestamp;
use td_common::execution_status::WorkerCallbackStatus;
use td_common::status::ExitStatus;
use td_database::access::Grant;
use td_database::pool::TdPool;
use td_error::{ApiError, TdError};
use td_objects::dxo::callback::CallbackOutcome;
use td_objects::dxo::callback::CallbackRequest;
use td_objects::dxo::callback::ExecutionCallbackRequest;
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::logical::LogicalFunctionRunDB;
use td_objects::dxo::physical_function_run::{FunctionRunParam, PhysicalFunctionRunDB};
use td_objects::dxo::worker::{WorkerDB, WorkerParam};
use td_objects::types::basic::{
    AccessTokenId, AtTime, CollectionName, ExecutionStatus, FunctionName, LogicalFunctionRunStatus,
    PhysicalFunctionRunId, PhysicalFunctionRunStatus, TableNameDto, TransactionStatus, UserId,
    WorkerId, WorkerStatus, WorkerType,
};
use td_queries::Queries;
use td_queries::test_utils::SeedEntry;

fn report(status: WorkerCallbackStatus) -> CallbackRequest {
    report_between(status, 123, 456)
}

fn report_between(status: WorkerCallbackStatus, start: i64, end: i64) -> CallbackRequest {
    CallbackRequest {
        start: Some(AtTime::from(Timestamp::try_from(start).unwrap())),
        end: Some(AtTime::from(Timestamp::try_from(end).unwrap())),
        status,
        error_message: None,
        exit_status: ExitStatus::Success.code(),
        output: None,
    }
}

pub(crate) async fn report_attempt(
    db: &TdPool,
    function_run: &PhysicalFunctionRunId,
    worker: &WorkerId,
    status: WorkerCallbackStatus,
) -> Result<CallbackOutcome, TdError> {
    send(db, function_run, worker, report(status)).await
}

async fn send(
    db: &TdPool,
    function_run: &PhysicalFunctionRunId,
    worker: &WorkerId,
    report: CallbackRequest,
) -> Result<CallbackOutcome, TdError> {
    let request = RequestContext::with(AccessTokenId::default(), UserId::admin()).update(
        (
            FunctionRunParam {
                function_run: function_run.clone(),
            },
            WorkerParam {
                worker: worker.clone(),
            },
        ),
        ExecutionCallbackRequest::report(report),
    );
    let response = Services::with_defaults(db.clone())
        .execution_callback(request)
        .await?;
    Ok(response.data.outcome)
}

fn function(
    name: &str,
    table: &str,
    expected_status: LogicalFunctionRunStatus,
) -> Result<TestFunction, TdError> {
    Ok(TestFunction {
        collection: CollectionName::try_from("c_0")?,
        name: FunctionName::try_from(name)?,
        dependencies: vec![],
        tables: vec![TableNameDto::try_from(table)?],
        initial_status: LogicalFunctionRunStatus::Running,
        expected_status,
    })
}

#[td_test::test(db)]
async fn test_a_report_after_its_attempt_ended_is_stale(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let test_executions = vec![TestExecution {
        expected_status: ExecutionStatus::Finished,
        transactions: vec![TestTransaction {
            expected_status: TransactionStatus::Committed,
            functions: vec![function("f_0", "t_0", LogicalFunctionRunStatus::Committed)?],
        }],
    }];
    test_status_update(
        db.clone(),
        p.project_id,
        &test_executions,
        |_, _, _, f, w| {
            let db = db.clone();
            let test_function = &test_executions[0].transactions[0].functions[0];
            let function_run = f[test_function].id.clone();
            let worker = w[test_function].id.clone();
            async move {
                let done = report_attempt(&db, &function_run, &worker, WorkerCallbackStatus::Done);
                assert_eq!(done.await?, CallbackOutcome::Applied);
                let again = report_attempt(&db, &function_run, &worker, WorkerCallbackStatus::Done);
                assert_eq!(again.await?, CallbackOutcome::Applied);
                let failed =
                    report_attempt(&db, &function_run, &worker, WorkerCallbackStatus::Failed);
                assert_eq!(failed.await?, CallbackOutcome::Stale);
                Ok(())
            }
        },
    )
    .await
}

/// A pod reporting the end its attempt already has, whoever ended it,
/// changes nothing: the attempt keeps the instants it ended with.
#[td_test::test(db)]
async fn test_an_end_reported_again_changes_nothing(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let test_executions = vec![TestExecution {
        expected_status: ExecutionStatus::Stalled,
        transactions: vec![TestTransaction {
            expected_status: TransactionStatus::Stalled,
            functions: vec![function("f_0", "t_0", LogicalFunctionRunStatus::Failed)?],
        }],
    }];
    test_status_update(
        db.clone(),
        p.project_id,
        &test_executions,
        |_, _, _, f, w| {
            let db = db.clone();
            let test_function = &test_executions[0].transactions[0].functions[0];
            let function_run = f[test_function].id.clone();
            let worker = w[test_function].id.clone();
            async move {
                let failed = report_between(WorkerCallbackStatus::Failed, 1_000, 2_000);
                let first = send(&db, &function_run, &worker, failed).await?;
                assert_eq!(first, CallbackOutcome::Applied);
                let attempt: PhysicalFunctionRunDB = db.timeline().fetch_one(&function_run).await?;
                let runner: WorkerDB = db.fetch_one(&worker).await?;

                let late = report_between(WorkerCallbackStatus::Failed, 5_000, 6_000);
                let again = send(&db, &function_run, &worker, late).await?;

                assert_eq!(again, CallbackOutcome::Applied);
                let attempt_after: PhysicalFunctionRunDB =
                    db.timeline().fetch_one(&function_run).await?;
                assert_eq!(attempt_after.started_on, attempt.started_on);
                assert_eq!(attempt_after.ended_on, attempt.ended_on);
                let runner_after: WorkerDB = db.fetch_one(&worker).await?;
                assert_eq!(runner_after.started_on, runner.started_on);
                assert_eq!(runner_after.ended_on, runner.ended_on);
                Ok(())
            }
        },
    )
    .await
}

#[td_test::test(db)]
async fn test_a_worker_reporting_another_attempt_is_not_found(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let test_executions = vec![TestExecution {
        expected_status: ExecutionStatus::Running,
        transactions: vec![TestTransaction {
            expected_status: TransactionStatus::Running,
            functions: vec![
                function("f_0", "t_0", LogicalFunctionRunStatus::Running)?,
                function("f_1", "t_1", LogicalFunctionRunStatus::Running)?,
            ],
        }],
    }];
    test_status_update(
        db.clone(),
        p.project_id,
        &test_executions,
        |_, _, _, f, w| {
            let db = db.clone();
            let functions = &test_executions[0].transactions[0].functions;
            let function_run = f[&functions[0]].id.clone();
            let other_worker = w[&functions[1]].id.clone();
            async move {
                let error = report_attempt(
                    &db,
                    &function_run,
                    &other_worker,
                    WorkerCallbackStatus::Done,
                )
                .await
                .expect_err("the worker runs another attempt");
                assert_eq!(error.api_error(), ApiError::NotFound);
                Ok(())
            }
        },
    )
    .await
}

#[td_test::test(db)]
async fn test_a_trigger_report_after_its_stop_is_stale(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let collection = db
        .scoped(p.project_id)
        .seed()
        .collection(&CollectionName::try_from("c_0")?, &UserId::admin())
        .await?;
    let function = db
        .scoped(p.project_id)
        .seed()
        .function(&collection, &register("f_0", None))
        .await?;

    for (status, expected) in [
        (WorkerStatus::Requested, CallbackOutcome::Applied),
        (WorkerStatus::StopScheduled, CallbackOutcome::Stale),
    ] {
        let worker = db
            .scoped(p.project_id)
            .seed()
            .worker(&collection, &function, &WorkerType::CronTrigger, &status)
            .await?;
        let request = RequestContext::with(AccessTokenId::default(), UserId::admin()).update(
            WorkerParam {
                worker: worker.id.clone(),
            },
            report(WorkerCallbackStatus::Running),
        );
        let response = Services::with_defaults(db.clone())
            .worker_callback(request)
            .await?;
        assert_eq!(
            response.data.outcome, expected,
            "a Running report on {status:?}"
        );
    }
    Ok(())
}

/// A pod whose Running answer was lost reports it again: the attempt already
/// runs, so the report is applied, not stale, and the pod goes on.
#[td_test::test(db)]
async fn test_running_reported_again_is_applied(db: TdPool) -> Result<(), TdError> {
    let (_, attempt) = dispatched_transformer(&db, "c_running_twice", "f_running_twice").await?;
    let [worker]: [WorkerDB; 1] =
        <[_; 1]>::try_from(db.fetch_all::<WorkerDB>(&attempt.id).await?).expect("one worker");

    let first = report_attempt(&db, &attempt.id, &worker.id, WorkerCallbackStatus::Running).await?;
    let again = report_attempt(&db, &attempt.id, &worker.id, WorkerCallbackStatus::Running).await?;

    assert_eq!(
        [first, again],
        [CallbackOutcome::Applied, CallbackOutcome::Applied]
    );
    let after: PhysicalFunctionRunDB = db.timeline().fetch_one(&attempt.id).await?;
    assert_eq!(after.status, PhysicalFunctionRunStatus::Running);
    let run: LogicalFunctionRunDB = db.fetch_one(&attempt.logical_function_run_id).await?;
    assert_eq!(run.status, LogicalFunctionRunStatus::Running);
    let worker: WorkerDB = db.fetch_one(&worker.id).await?;
    assert_eq!(worker.status, WorkerStatus::Running);
    Ok(())
}

/// A report for a run held while its attempt was in flight is refused whole:
/// the attempt does not move without its run.
#[td_test::test(db)]
async fn test_a_report_for_a_held_run_is_refused(db: TdPool) -> Result<(), TdError> {
    let (project, attempt) = dispatched_transformer(&db, "c_held_report", "f_held_report").await?;
    let [worker]: [WorkerDB; 1] =
        <[_; 1]>::try_from(db.fetch_all::<WorkerDB>(&attempt.id).await?).expect("one worker");
    let run: LogicalFunctionRunDB = db.fetch_one(&attempt.logical_function_run_id).await?;
    let (mut gate, _) = project_gate(&db, project).await?;
    gate.get(Grant::asserted("the hold"))
        .logical_runs()
        .apply(
            &LogicalFunctionRunStatus::HOLD,
            &[(run.id.clone(), run.status)],
        )
        .await?;
    gate.commit().await?;

    let refused = report_attempt(&db, &attempt.id, &worker.id, WorkerCallbackStatus::Running).await;

    let refusal = refused.expect_err("a report for a held run");
    assert!(
        matches!(
            refusal.domain_err::<UpdateStatusRunError>(),
            UpdateStatusRunError::UnexpectedFunctionRunStatusTransition(..)
        ),
        "{refusal:?}"
    );
    let after: PhysicalFunctionRunDB = db.timeline().fetch_one(&attempt.id).await?;
    assert_eq!(after.status, PhysicalFunctionRunStatus::Dispatched);
    let worker: WorkerDB = db.fetch_one(&worker.id).await?;
    assert_eq!(worker.status, WorkerStatus::Requested);
    Ok(())
}
