//
// Copyright 2026 Tabsdata Inc.
//

//! A run whose attempt cannot be minted from its plan is cancelled by the
//! dispatch step, and the project's other runs still dispatch.

use crate::Services;
use crate::dispatcher::test_wiring::dispatch_services;
use crate::test_flow::post_callback;
use crate::tests::fixtures::register;
use sqlx::PgConnection;
use std::str::FromStr;
use std::sync::Arc;
use ta_services::service::Ctx;
use td_bridge::messaging::memory::InMemoryOrchestratorMessageQueue;
use td_bridge::test::TestBridgeProvider;
use td_bridge::{BridgeProviderHandle, Orchestrator};
use td_common::execution_status::WorkerCallbackStatus;
use td_database::access::Grant;
use td_database::pool::TdPool;
use td_database::pool::scoped::ScopedExt as _;
use td_database::test_utils::generated;
use td_error::TdError;
use td_objects::and;
use td_objects::dxo::collection::CollectionParam;
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::execution::{ExecutionRequest, ExecutionResponse};
use td_objects::dxo::function::{FunctionParam, FunctionRegister};
use td_objects::dxo::logical::{FunctionRunDBWithNames, LogicalFunctionRunDB};
use td_objects::dxo::physical_function_run::PhysicalFunctionRunDB;
use td_objects::dxo::worker::WorkerDB;
use td_objects::types::basic::{
    AccessTokenId, CollectionIdName, CollectionName, FunctionIdName, FunctionOnly,
    LogicalFunctionRunStatus, OverrideDisabledTrigger, PhysicalFunctionRunStatus, ProjectId,
    SkipIfRunning, TableNameDto, UserId,
};
use td_objects::types::composed::{TableDependencyDto, TableTriggerDto};
use td_queries::Queries;
use td_queries::test_utils::{SeedEntry, begin_locked};

const COLLECTION: &str = "c_unmintable";

fn kubernetes(db: &TdPool) -> Services {
    let mut services = dispatch_services(db);
    services.bridge = Ctx::new(BridgeProviderHandle::new(Arc::new(
        TestBridgeProvider::default()
            .with_orchestrator(Orchestrator::Kubernetes)
            .with_message_queue(InMemoryOrchestratorMessageQueue::default()),
    )));
    services
}

fn params(function: &str) -> Result<(CollectionParam, FunctionParam), TdError> {
    Ok((
        CollectionParam {
            collection: CollectionIdName::from_str(COLLECTION)?,
        },
        FunctionParam {
            function: FunctionIdName::from_str(function)?,
        },
    ))
}

fn context() -> RequestContext {
    RequestContext::with(AccessTokenId::default(), UserId::admin())
}

async fn setup(db: &TdPool, functions: &[&str]) -> Result<ProjectId, TdError> {
    let p = db.seed().test_project().await?;
    db.scoped(p.project_id)
        .seed()
        .collection(&CollectionName::try_from(COLLECTION)?, &UserId::admin())
        .await?;
    for function in functions {
        let register = FunctionRegister {
            tables: Some(vec![TableNameDto::try_from(format!("{function}_t0"))?]),
            ..FunctionRegister::transformer(*function, &[])
        };
        let request = context()
            .create(params(function)?.0, register)
            .in_project(p.project_id);
        Services::with_defaults(db.clone())
            .register_function(request)
            .await?;
    }
    Ok(p.project_id)
}

async fn execute(
    db: &TdPool,
    project: ProjectId,
    function: &str,
) -> Result<ExecutionResponse, TdError> {
    let request = context()
        .create(
            params(function)?,
            ExecutionRequest {
                name: None,
                function_only: FunctionOnly::default(),
                override_disabled_trigger: OverrideDisabledTrigger::default(),
                skip_if_running: SkipIfRunning::default(),
                external_uid: None,
            },
        )
        .in_project(project);
    Ok(dispatch_services(db).execute_function(request).await?.data)
}

/// Takes the planned logical versions away from `execution`'s runs, which
/// leaves dispatch nothing to mint their outputs from.
async fn unplan_outputs(
    db: &TdPool,
    project: ProjectId,
    execution: &ExecutionResponse,
) -> Result<(), TdError> {
    let runs: Vec<LogicalFunctionRunDB> = db.fetch_all(&execution.id).await?;
    let mut trx = begin_locked(db, project).await?;
    let conn: &mut PgConnection = trx.get(Grant::asserted("unmintable test"));
    for run in &runs {
        sqlx::query(generated(
            "DELETE FROM logical_table_data_versions WHERE producer_logical_function_run_id = $1"
                .to_string(),
        ))
        .bind(&run.id)
        .execute(&mut *conn)
        .await
        .map_err(td_database::access::ServiceDbError::CannotCommitTransaction)?;
    }
    trx.commit().await
}

async fn run_status(
    db: &TdPool,
    execution: &ExecutionResponse,
) -> Result<LogicalFunctionRunStatus, TdError> {
    let runs: Vec<LogicalFunctionRunDB> = db.fetch_all(&execution.id).await?;
    let [run] = <[_; 1]>::try_from(runs).expect("one run");
    Ok(run.status)
}

#[td_test::test(db)]
async fn test_an_unmintable_run_is_cancelled_and_the_rest_dispatch(
    db: TdPool,
) -> Result<(), TdError> {
    let project = setup(&db, &["f_bad", "f_good"]).await?;
    let bad = execute(&db, project, "f_bad").await?;
    let good = execute(&db, project, "f_good").await?;
    unplan_outputs(&db, project, &bad).await?;

    kubernetes(&db).tick().await?;

    assert_eq!(
        run_status(&db, &bad).await?,
        LogicalFunctionRunStatus::Canceled
    );
    assert_eq!(
        run_status(&db, &good).await?,
        LogicalFunctionRunStatus::Requested
    );
    let attempts: Vec<PhysicalFunctionRunDB> = db
        .timeline()
        .fetch_all(and!(&good.id, PhysicalFunctionRunStatus::Dispatched))
        .await?;
    assert_eq!(attempts.len(), 1, "the good run's attempt is dispatched");
    let bad_attempts: Vec<PhysicalFunctionRunDB> = db.timeline().fetch_all(&bad.id).await?;
    assert!(
        bad_attempts.is_empty(),
        "the cancelled run never got an attempt"
    );
    Ok(())
}

/// A run that cannot be minted cancels its transaction, a sibling the same
/// tick minted included: the sibling is not dispatched, and the tick goes on.
#[td_test::test(db)]
async fn test_an_unmintable_run_cancels_the_sibling_minted_with_it(
    db: TdPool,
) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let project = p.project_id;
    let collection = db
        .scoped(project)
        .seed()
        .collection(&CollectionName::try_from(COLLECTION)?, &UserId::admin())
        .await?;
    let parent = db
        .scoped(project)
        .seed()
        .function(&collection, &register("f_root", None))
        .await?;
    for child in ["f_bad", "f_good"] {
        let child = FunctionRegister {
            triggers: Some(vec![TableTriggerDto::try_from("f_root_t0")?]),
            dependencies: Some(vec![TableDependencyDto::try_from("f_root_t0")?]),
            ..register(child, None)
        };
        db.scoped(project)
            .seed()
            .child_function(&collection, &child, &parent.function_id)
            .await?;
    }
    let request = context()
        .create(
            params("f_root")?,
            ExecutionRequest {
                name: None,
                function_only: FunctionOnly::FALSE,
                override_disabled_trigger: OverrideDisabledTrigger::default(),
                skip_if_running: SkipIfRunning::default(),
                external_uid: None,
            },
        )
        .in_project(project);
    let execution = dispatch_services(&db).execute_function(request).await?.data;
    kubernetes(&db).tick().await?;
    let attempts: Vec<PhysicalFunctionRunDB> = db.timeline().fetch_all(&execution.id).await?;
    let [root] = <[_; 1]>::try_from(attempts).expect("the root's attempt");
    let [worker]: [WorkerDB; 1] =
        <[_; 1]>::try_from(db.fetch_all::<WorkerDB>(&root.id).await?).expect("one worker");
    post_callback(&db, &root.id, &worker.id, WorkerCallbackStatus::Running).await?;
    post_callback(&db, &root.id, &worker.id, WorkerCallbackStatus::Done).await?;

    let runs: Vec<FunctionRunDBWithNames> = db.fetch_all(&execution.id).await?;
    let bad = runs
        .iter()
        .find(|run| run.name.to_string() == "f_bad")
        .expect("the bad run");
    let mut trx = begin_locked(&db, project).await?;
    let conn: &mut PgConnection = trx.get(Grant::asserted("unmintable test"));
    sqlx::query(generated(
        "DELETE FROM logical_table_data_versions WHERE producer_logical_function_run_id = $1"
            .to_string(),
    ))
    .bind(&bad.base.id)
    .execute(&mut *conn)
    .await
    .map_err(td_database::access::ServiceDbError::CannotCommitTransaction)?;
    trx.commit().await?;

    kubernetes(&db).tick().await?;

    let runs: Vec<LogicalFunctionRunDB> = db.fetch_all(&execution.id).await?;
    assert_eq!(runs.len(), 3);
    for run in &runs {
        assert_eq!(run.status, LogicalFunctionRunStatus::Canceled, "{}", run.id);
    }
    let dispatched: Vec<PhysicalFunctionRunDB> = db
        .timeline()
        .fetch_all(and!(&execution.id, PhysicalFunctionRunStatus::Dispatched))
        .await?;
    assert!(dispatched.is_empty(), "a cancelled run was dispatched");
    Ok(())
}
