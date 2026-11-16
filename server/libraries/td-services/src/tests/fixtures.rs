//
// Copyright 2026 Tabsdata Inc.
//

//! Cross-module test fixtures for the mint/dispatch object graph.

use crate::dispatcher::test_wiring::dispatch_services;
use std::str::FromStr;
use std::time::Duration;
use td_database::access::{
    AcrossProjects, DbPool, DbScope, GatedConnection, Global, Grant, InProject, LockInstant,
    LockKind, ProjectLock, RW,
};
use td_database::connection::PgConnectionExt;
use td_database::domain::{Apiserver, DomainPools, ScopedBy};
use td_database::pool::TdPool;
use td_database::pool::scoped::ScopedExt as _;
use td_error::TdError;
use td_objects::dxo::collection::{CollectionDB, CollectionParam, CollectionUpdate};
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::execution::{ExecutionDB, ExecutionRequest};
use td_objects::dxo::function::{FunctionDB, FunctionParam, FunctionRegister};
use td_objects::dxo::group::GroupDB;
use td_objects::dxo::logical::LogicalFunctionRunDB;
use td_objects::dxo::physical_function_run::PhysicalFunctionRunDB;
use td_objects::dxo::project::ProjectDB;
use td_objects::dxo::transaction::TransactionDB;
use td_objects::types::basic::{
    AccessTokenId, BasePath, CollectionId, CollectionIdName, CollectionName, FunctionIdName,
    FunctionOnly, LogicalFunctionRunStatus, OverrideDisabledTrigger, PhysicalFunctionRunStatus,
    ProjectId, SkipIfRunning, TableNameDto, TransactionKey, UserId,
};
use td_queries::Queries;
use td_queries::test_utils::probes::wait_until_queued_on_lock;
use td_queries::test_utils::{SeedEntry, seed_instant};

pub(crate) const BLOCKED_WITHIN: Duration = Duration::from_secs(10);

/// The live collection named `name`.
pub(crate) async fn collection_named(
    db: &TdPool,
    name: &CollectionName,
) -> Result<CollectionId, TdError> {
    let collection: CollectionDB = db.scd2().fetch_one(name).await?;
    Ok(collection.collection_id)
}

/// A transformer registration with one regular output table, `<name>_t0`, so
/// several of them fit in one collection.
/// `base_path` becomes the function-version override.
pub(crate) fn register(name: &str, base_path: Option<BasePath>) -> FunctionRegister {
    FunctionRegister {
        base_path,
        tables: Some(vec![TableNameDto::try_from(format!("{name}_t0")).unwrap()]),
        ..FunctionRegister::transformer(name, &[])
    }
}

/// Set (or clear) a collection's `base_path` without the service: open the
/// current version's successor with the new `base_path`.
pub(crate) async fn set_collection_base_path(
    db: &TdPool,
    project_id: ProjectId,
    collection: &CollectionDB,
    base_path: Option<&BasePath>,
) -> Result<CollectionDB, TdError> {
    let request_context = RequestContext::with(AccessTokenId::default(), UserId::admin())
        .read::<String>("")
        .context;
    let update = CollectionUpdate {
        name: None,
        description: None,
        base_path: Some(base_path.cloned()),
    };
    db.scoped(project_id)
        .scd2()
        .open(
            &collection.updated(&update, &request_context),
            seed_instant(),
        )
        .await?;
    let updated = db
        .scd2()
        .fetch_one::<CollectionDB>(&collection.collection_id)
        .await?;
    Ok(updated)
}

/// Delete a project without the service, which refuses a non-empty one: close
/// its timeline and its groups'.
pub(crate) async fn delete_project(db: &TdPool, project_id: ProjectId) -> Result<(), TdError> {
    let at = seed_instant();
    db.scd2().close::<ProjectDB>(&project_id, at).await?;
    db.scoped(project_id)
        .scd2()
        .close::<GroupDB>(&project_id, at)
        .await?;
    Ok(())
}

/// Plan-build output for a transformer with one regular output table:
/// an LFR and its output LTDVs, with no attempt yet — what the dispatch tick
/// sees. `base_path` becomes the function-version override
/// (`FunctionRegister::base_path`).
pub(crate) async fn seed_ready_lfr(
    db: &TdPool,
    project_id: ProjectId,
    collection: &CollectionDB,
    name: &str,
    base_path: Option<BasePath>,
) -> Result<LogicalFunctionRunDB, TdError> {
    let (func, exec, trx) = seed_run_prelude(db, project_id, collection, name, base_path).await?;
    db.scoped(project_id)
        .seed()
        .logical_function_run(
            collection,
            &func,
            &exec,
            &trx,
            &LogicalFunctionRunStatus::Scheduled,
        )
        .await
}

/// A transformer executed and dispatched by a real tick, in a new project: its
/// one attempt is Dispatched with a worker, its pod not up yet.
pub(crate) async fn dispatched_transformer(
    db: &TdPool,
    collection: &str,
    function: &str,
) -> Result<(ProjectId, PhysicalFunctionRunDB), TdError> {
    let p = db.seed().test_project().await?;
    let seeded = db
        .scoped(p.project_id)
        .seed()
        .collection(&CollectionName::try_from(collection)?, &UserId::admin())
        .await?;
    db.scoped(p.project_id)
        .seed()
        .function(&seeded, &register(function, None))
        .await?;
    let execute = RequestContext::with(AccessTokenId::default(), UserId::admin())
        .create(
            (
                CollectionParam {
                    collection: CollectionIdName::from_str(collection)?,
                },
                FunctionParam {
                    function: FunctionIdName::from_str(function)?,
                },
            ),
            ExecutionRequest {
                name: None,
                function_only: FunctionOnly::default(),
                override_disabled_trigger: OverrideDisabledTrigger::default(),
                skip_if_running: SkipIfRunning::default(),
                external_uid: None,
            },
        )
        .in_project(p.project_id);
    let execution = dispatch_services(db).execute_function(execute).await?.data;
    dispatch_services(db).tick().await?;
    let attempts: Vec<PhysicalFunctionRunDB> = db
        .timeline()
        .fetch_all(&(&execution.manual_trigger))
        .await?;
    let [attempt] = <[_; 1]>::try_from(attempts).expect("one attempt");
    assert_eq!(attempt.status, PhysicalFunctionRunStatus::Dispatched);
    Ok((p.project_id, attempt))
}

async fn seed_run_prelude(
    db: &TdPool,
    project_id: ProjectId,
    collection: &CollectionDB,
    name: &str,
    base_path: Option<BasePath>,
) -> Result<(FunctionDB, ExecutionDB, TransactionDB), TdError> {
    let func = db
        .scoped(project_id)
        .seed()
        .function(collection, &register(name, base_path))
        .await?;
    let exec = db.scoped(project_id).seed().execution(&func).await?;
    let trx = db
        .scoped(project_id)
        .seed()
        .transaction(&exec, &TransactionKey::try_from("ANY")?)
        .await?;
    Ok((func, exec, trx))
}

pub(crate) async fn global_gate(db: &TdPool) -> Result<GatedConnection<RW>, TdError> {
    DbPool::<Global>::new(DomainPools::of_apiserver(db.clone()), Global)
        .begin()
        .await
}

/// A unit holding `project`'s lock, and its instant.
pub(crate) async fn project_gate(
    db: &TdPool,
    project: ProjectId,
) -> Result<(GatedConnection<RW<ProjectLock>, InProject>, LockInstant), TdError> {
    let pools =
        DbPool::<AcrossProjects>::new(DomainPools::of_apiserver(db.clone()), AcrossProjects);
    let gate = DbPool::in_project(&pools, &project)
        .lock_project()
        .begin()
        .await?;
    let at = gate.locked_at();
    Ok((gate, at))
}

pub(crate) async fn assert_queued_on_lock(project: &ProjectId, what: &str) {
    assert!(
        wait_until_queued_on_lock(project, BLOCKED_WITHIN).await,
        "{what} never waited on the gate"
    );
}

pub(crate) async fn assert_blocking<S: DbScope, L: LockKind>(
    gate: &mut GatedConnection<RW<L>, S>,
    what: &str,
) where
    Apiserver: ScopedBy<S>,
{
    assert!(
        gate.get(Grant::asserted("blocking probe"))
            .wait_until_blocking(1, BLOCKED_WITHIN)
            .await
            .expect("blocking probe"),
        "{what} never waited on the gate"
    );
}
