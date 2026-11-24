//
// Copyright 2026 Tabsdata Inc.
//

use crate::Services;
use crate::collection::services::connection::test_support::create_collection;
use crate::tests::fixtures::project_gate;
use std::str::FromStr;
use td_database::access::Grant;
use td_database::pool::TdPool;
use td_database::pool::scoped::ScopedExt as _;
use td_error::TdError;
use td_execution::graph::CycleError;
use td_objects::dxo::collection::CollectionParam;
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::function::{
    ChildFunction, FunctionDB, FunctionParam, FunctionRegister, FunctionUpdate,
};
use td_objects::dxo::table::TableDB;
use td_objects::dxo::trigger::{TriggerDB, TriggerInsertDB};
use td_objects::types::basic::{
    AccessTokenId, BundleId, CollectionIdName, Description, Enabled, FunctionIdName, FunctionType,
    FunctionVersionId, ProjectId, ReuseFrozen, TableNameDto, TriggerId, TriggerVersionId, UserId,
};
use td_objects::types::composed::TableTriggerDto;
use td_queries::Queries;
use td_queries::test_utils::SeedEntry;

const COLLECTION: &str = "cycles";

fn register(name: &str, table: &str, trigger: Option<&str>) -> Result<FunctionRegister, TdError> {
    Ok(FunctionRegister {
        triggers: trigger
            .map(TableTriggerDto::try_from)
            .transpose()?
            .map(|t| vec![t]),
        ..FunctionRegister::transformer(name, &[table])
    })
}

fn retrigger(table: &str, trigger: &str) -> Result<FunctionUpdate, TdError> {
    Ok(FunctionUpdate {
        tables: Some(vec![TableNameDto::try_from(table)?]),
        triggers: Some(Some(vec![TableTriggerDto::try_from(trigger)?])),
        ..Default::default()
    })
}

fn collection() -> Result<CollectionParam, TdError> {
    Ok(CollectionParam {
        collection: CollectionIdName::from_str(COLLECTION)?,
    })
}

fn function(name: &str) -> Result<FunctionParam, TdError> {
    Ok(FunctionParam {
        function: FunctionIdName::from_str(name)?,
    })
}

fn context() -> RequestContext {
    RequestContext::with(AccessTokenId::default(), UserId::admin())
}

async fn registered(
    db: &TdPool,
    project: ProjectId,
    create: FunctionRegister,
) -> Result<FunctionVersionId, TdError> {
    let request = context().create(collection()?, create).in_project(project);
    let function = Services::with_defaults(db.clone())
        .register_function(request)
        .await?;
    Ok(function.data.id)
}

async fn updated(
    db: &TdPool,
    project: ProjectId,
    name: &str,
    update: FunctionUpdate,
) -> Result<(), TdError> {
    let request = context()
        .update((collection()?, function(name)?), update)
        .in_project(project);
    Services::with_defaults(db.clone())
        .update_function(request)
        .await?;
    Ok(())
}

async fn deleted(db: &TdPool, project: ProjectId, name: &str) -> Result<(), TdError> {
    let request = context()
        .delete((collection()?, function(name)?))
        .in_project(project);
    Services::with_defaults(db.clone())
        .delete_function(request)
        .await?;
    Ok(())
}

fn refused(result: Result<(), TdError>) {
    let err = result.expect_err("a trigger cycle is refused");
    assert!(
        matches!(err.domain_err::<CycleError>(), CycleError::Trigger(_)),
        "{err}"
    );
}

#[td_test::test(db)]
async fn test_closing_a_trigger_cycle_is_refused(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    create_collection(&db, p.project_id, COLLECTION, None).await;
    registered(&db, p.project_id, register("fa", "ta", None)?).await?;
    registered(&db, p.project_id, register("fb", "tb", Some("ta"))?).await?;
    registered(&db, p.project_id, register("fc", "tc", Some("tb"))?).await?;

    refused(updated(&db, p.project_id, "fa", retrigger("ta", "tc")?).await);
    Ok(())
}

#[td_test::test(db)]
async fn test_a_cycle_through_a_disabled_function_is_refused(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    create_collection(&db, p.project_id, COLLECTION, None).await;
    registered(&db, p.project_id, register("fa", "ta", None)?).await?;
    let disabled = FunctionRegister {
        enabled: Some(Enabled::FALSE),
        ..register("fb", "tb", Some("ta"))?
    };
    registered(&db, p.project_id, disabled).await?;

    refused(updated(&db, p.project_id, "fa", retrigger("ta", "tb")?).await);
    Ok(())
}

#[td_test::test(db)]
async fn test_a_trigger_chain_without_a_cycle_is_accepted(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    create_collection(&db, p.project_id, COLLECTION, None).await;
    registered(&db, p.project_id, register("fa", "ta", None)?).await?;
    registered(&db, p.project_id, register("fb", "tb", Some("ta"))?).await?;
    registered(&db, p.project_id, register("fc", "tc", None)?).await?;

    updated(&db, p.project_id, "fa", retrigger("ta", "tc")?).await
}

#[td_test::test(db)]
async fn test_a_cycle_through_a_child_is_refused(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    create_collection(&db, p.project_id, COLLECTION, None).await;
    let child = ChildFunction {
        name: "child".try_into()?,
        function_type: FunctionType::default(),
        bundle_id: BundleId::default(),
        snippet: "s".try_into()?,
        dependencies: Some(vec!["parent_table".try_into()?]),
        tables: Some(vec![TableNameDto::try_from("child_table")?]),
        table_types: None,
    };
    let mut parent = register("parent", "parent_table", None)?;
    parent.child_functions = Some(vec![child.clone()]);
    registered(&db, p.project_id, parent).await?;

    let mut cyclic = retrigger("parent_table", "child_table")?;
    cyclic.child_functions = Some(vec![child]);
    refused(updated(&db, p.project_id, "parent", cyclic).await);
    Ok(())
}

/// Adopting a frozen table gives the triggers on it a new writer.
#[td_test::test(db)]
async fn test_adopting_a_table_that_closes_a_cycle_is_refused(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    create_collection(&db, p.project_id, COLLECTION, None).await;
    registered(&db, p.project_id, register("fa", "ta", None)?).await?;
    registered(&db, p.project_id, register("fb", "tb", Some("ta"))?).await?;
    deleted(&db, p.project_id, "fa").await?;

    let adopting = FunctionRegister {
        reuse_frozen_tables: ReuseFrozen::TRUE,
        ..register("fc", "ta", Some("tb"))?
    };
    refused(registered(&db, p.project_id, adopting).await.map(|_| ()));
    Ok(())
}

/// A cycle registered before the check refuses updates to its functions
/// until one breaks it.
#[td_test::test(db)]
async fn test_an_existing_cycle_must_be_broken(db: TdPool) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    create_collection(&db, p.project_id, COLLECTION, None).await;
    let fa = registered(&db, p.project_id, register("fa", "ta", None)?).await?;
    let fb = registered(&db, p.project_id, register("fb", "tb", Some("ta"))?).await?;
    close_a_cycle_unchecked(&db, p.project_id, &fa, &fb).await?;

    let describe = FunctionUpdate {
        description: Some(Description::try_from("still cyclic")?),
        ..Default::default()
    };
    refused(updated(&db, p.project_id, "fa", describe).await);
    updated(
        &db,
        p.project_id,
        "fa",
        FunctionUpdate {
            triggers: Some(Some(vec![])),
            ..Default::default()
        },
    )
    .await
}

async fn close_a_cycle_unchecked(
    db: &TdPool,
    project: ProjectId,
    fa: &FunctionVersionId,
    fb: &FunctionVersionId,
) -> Result<(), TdError> {
    let (mut gate, at) = project_gate(db, project).await?;
    let conn = gate.get(Grant::asserted("a cycle from before the check"));
    let topology_at = conn.topology().bump(&project, at).await?;
    let fa: FunctionDB = conn.timeline().fetch_one(fa).await?;
    let fb: FunctionDB = conn.timeline().fetch_one(fb).await?;
    let triggers: Vec<TriggerDB> = conn.scd2().fetch_all(&fb.function_id).await?;
    let tables: Vec<TableDB> = conn.scd2().fetch_all(&fb.function_id).await?;
    let tb = tables.iter().find(|t| t.name.as_str() == "tb").unwrap();
    let back = TriggerInsertDB {
        id: TriggerVersionId::default(),
        trigger_id: TriggerId::default(),
        function_id: fa.function_id,
        trigger_by_function_id: fb.function_id.into(),
        trigger_by_table_id: tb.table_id,
        ..triggers[0].base.clone()
    };
    conn.scd2().open(&back, topology_at).await?;
    gate.commit().await
}
