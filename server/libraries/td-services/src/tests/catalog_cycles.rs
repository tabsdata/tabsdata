//
// Copyright 2026 Tabsdata Inc.
//

//! A catalog write in c_0 that reaches into c_1 (freezing c_1's `reader`,
//! which depends on c_0's t_gone) and a write on `reader` in c_1 must both
//! commit, in some order, rather than surface a deadlock: the real c_0
//! service queues on the project lock the c_1 side holds. Each test holds the
//! c_1 side open in a gate until the c_0 service waits on it, then finishes it.

use crate::Services;
use crate::function::engine::{Changes, FunctionState, apply};
use crate::tests::catalog_races::{admin, delete_t_gone, setup};
use crate::tests::fixtures::{assert_queued_on_lock, project_gate, register};
use std::str::FromStr;
use td_database::access::{GatedConnection, Grant, InProject, ProjectLock, RW};
use td_database::pool::TdPool;
use td_database::pool::scoped::ScopedExt;
use td_error::TdError;
use td_objects::dxo::collection::CollectionParam;
use td_objects::dxo::function::{FunctionDB, FunctionParam, FunctionRegister, FunctionUpdate};
use td_objects::dxo::trigger::TriggerDB;
use td_objects::types::basic::{
    CollectionIdName, CollectionName, Enabled, FunctionId, FunctionIdName, FunctionStatus,
    ProjectId, TableNameDto, UserId,
};
use td_objects::types::composed::TableDependencyDto;
use td_queries::Queries;
use td_queries::test_utils::{SeedEntry, assert_consistent};

async fn finish(
    gate: GatedConnection<RW<ProjectLock>, InProject>,
    next: Result<(), TdError>,
) -> Result<(), TdError> {
    match next {
        Ok(()) => gate.commit().await,
        Err(error) => Err(error),
    }
}

/// `reader` is being updated, its new version written and
/// uncommitted, when t_gone's delete freezes it. The delete queues on the
/// project lock and runs on top of the update: both commit, neither fails
/// with a deadlock (40P01), and `reader` ends frozen.
#[td_test::test(db)]
async fn test_table_delete_and_update_of_a_dependant_do_not_deadlock(
    db: TdPool,
) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let reader = setup(&db, p.project_id).await?;

    let (mut gate, at) = project_gate(&db, p.project_id).await?;
    let conn = gate.get(Grant::asserted("update held open"));
    let topology_at = conn.topology().bump(&p.project_id, at).await?;
    let current: FunctionDB = conn.scd2().fetch_one(&reader).await?;
    conn.scd2()
        .open(&current.re_registered(&admin(), Enabled::TRUE), topology_at)
        .await?;
    let deleting = delete_t_gone(&db, p.project_id);
    assert_queued_on_lock(&p.project_id, "the table delete").await;
    let updated = gate.commit().await;
    let deleted = deleting.await.expect("delete task");
    assert!(
        updated.is_ok() && deleted.is_ok(),
        "update: {:?}, table delete: {:?}",
        updated.err(),
        deleted.err()
    );

    let after: FunctionDB = db.scd2().fetch_one(&reader).await?;
    assert_eq!(after.status, FunctionStatus::Frozen);
    assert_consistent(&db, false).await;
    Ok(())
}

/// [`setup`], with `reader` registered through the service so it also
/// triggers on c_0/t_gone: the trigger row is the edge both deletes close.
async fn setup_with_trigger(db: &TdPool, project: ProjectId) -> Result<FunctionId, TdError> {
    let c_0 = db
        .scoped(project)
        .seed()
        .collection(&CollectionName::try_from("c_0")?, &UserId::admin())
        .await?;
    db.scoped(project)
        .seed()
        .function(
            &c_0,
            &FunctionRegister {
                tables: Some(vec![
                    TableNameDto::try_from("t_gone")?,
                    TableNameDto::try_from("t_kept")?,
                ]),
                ..register("producer", None)
            },
        )
        .await?;
    db.scoped(project)
        .seed()
        .collection(&CollectionName::try_from("c_1")?, &UserId::admin())
        .await?;
    let register_reader = admin()
        .create(
            CollectionParam {
                collection: CollectionIdName::from_str("c_1")?,
            },
            FunctionRegister {
                dependencies: Some(vec![TableDependencyDto::try_from("c_0/t_gone")?]),
                ..register("reader", None)
            },
        )
        .in_project(project);
    let reader = Services::with_defaults(db.clone())
        .register_function(register_reader)
        .await?
        .data;
    let freeze_t_gone = admin()
        .update(
            (
                CollectionParam {
                    collection: CollectionIdName::from_str("c_0")?,
                },
                FunctionParam {
                    function: FunctionIdName::from_str("producer")?,
                },
            ),
            FunctionUpdate {
                tables: Some(vec![TableNameDto::try_from("t_kept")?]),
                ..Default::default()
            },
        )
        .in_project(project);
    Services::with_defaults(db.clone())
        .update_function(freeze_t_gone)
        .await?;
    Ok(reader.function_id)
}

/// `reader` is being deleted: its unit has closed `reader`'s
/// dependency and trigger on t_gone and will close `reader`'s own version
/// last. t_gone's delete locks `reader`'s version first (freezing it) and its
/// trigger on t_gone after. The two write the same rows in opposite orders;
/// both must commit.
#[td_test::test(db)]
async fn test_table_delete_and_delete_of_a_dependant_do_not_deadlock(
    db: TdPool,
) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let reader = setup_with_trigger(&db, p.project_id).await?;

    let (mut gate, at) = project_gate(&db, p.project_id).await?;
    let conn = gate.get(Grant::asserted("function delete held open"));
    let topology_at = conn.topology().bump(&p.project_id, at).await?;
    let state = FunctionState::load(conn, &reader).await?;
    apply(conn, &Changes::for_delete(&state, &admin()), topology_at).await?;

    let deleting = delete_t_gone(&db, p.project_id);
    assert_queued_on_lock(&p.project_id, "the table delete").await;

    let closed = gate
        .get(Grant::asserted("function delete held open"))
        .scd2()
        .close::<FunctionDB>(&reader, topology_at)
        .await
        .map(|_| ())
        .map_err(TdError::from);
    let function_deleted = finish(gate, closed).await;
    let table_deleted = deleting.await.expect("delete task");
    assert!(
        function_deleted.is_ok() && table_deleted.is_ok(),
        "function delete: {:?}, table delete: {:?}",
        function_deleted.err(),
        table_deleted.err()
    );
    assert_consistent(&db, false).await;
    Ok(())
}

/// The same cycle with c_0's whole collection deleted
/// instead of t_gone: the delete freezes `reader` while `reader` is being
/// updated. Both must commit and `reader` must end frozen.
#[td_test::test(db)]
async fn test_collection_delete_and_update_of_a_dependant_do_not_deadlock(
    db: TdPool,
) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let reader = setup(&db, p.project_id).await?;

    let (mut gate, at) = project_gate(&db, p.project_id).await?;
    let conn = gate.get(Grant::asserted("update held open"));
    let topology_at = conn.topology().bump(&p.project_id, at).await?;
    let current: FunctionDB = conn.scd2().fetch_one(&reader).await?;
    conn.scd2()
        .open(&current.re_registered(&admin(), Enabled::TRUE), topology_at)
        .await?;
    let services = Services::with_defaults(db.clone());
    let project = p.project_id;
    let deleting = tokio::spawn(async move {
        let request = admin()
            .delete(CollectionParam {
                collection: CollectionIdName::from_str("c_0")?,
            })
            .in_project(project);
        services.delete_collection(request).await.map(|_| ())
    });
    assert_queued_on_lock(&p.project_id, "the collection delete").await;
    gate.commit().await?;
    deleting.await.expect("delete task")?;

    let after: FunctionDB = db.scd2().fetch_one(&reader).await?;
    assert_eq!(after.status, FunctionStatus::Frozen);
    assert_consistent(&db, false).await;
    Ok(())
}

/// c_0 is deleted while `producer` in c_1 drops t_1, which flips
/// the trigger c_0's `g` has on t_1: a new trigger version in c_0. Both
/// commit, one queued on the project lock behind the other, and c_0 ends with
/// no open trigger.
#[td_test::test(db)]
async fn test_a_trigger_flip_into_a_collection_being_deleted_waits_and_completes(
    db: TdPool,
) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let c_1 = db
        .scoped(p.project_id)
        .seed()
        .collection(&CollectionName::try_from("c_1")?, &UserId::admin())
        .await?;
    db.scoped(p.project_id)
        .seed()
        .function(
            &c_1,
            &FunctionRegister {
                tables: Some(vec![
                    TableNameDto::try_from("t_1")?,
                    TableNameDto::try_from("t_kept")?,
                ]),
                ..register("producer", None)
            },
        )
        .await?;
    let c_0 = db
        .scoped(p.project_id)
        .seed()
        .collection(&CollectionName::try_from("c_0")?, &UserId::admin())
        .await?;
    let register_g = admin()
        .create(
            CollectionParam {
                collection: CollectionIdName::from_str("c_0")?,
            },
            FunctionRegister {
                dependencies: Some(vec![TableDependencyDto::try_from("c_1/t_1")?]),
                ..register("g", None)
            },
        )
        .in_project(p.project_id);
    Services::with_defaults(db.clone())
        .register_function(register_g)
        .await?;

    let services = Services::with_defaults(db.clone());
    let delete = admin()
        .delete(CollectionParam {
            collection: CollectionIdName::from_str("c_0")?,
        })
        .in_project(p.project_id);
    let update = admin()
        .update(
            (
                CollectionParam {
                    collection: CollectionIdName::from_str("c_1")?,
                },
                FunctionParam {
                    function: FunctionIdName::from_str("producer")?,
                },
            ),
            FunctionUpdate {
                tables: Some(vec![TableNameDto::try_from("t_kept")?]),
                ..Default::default()
            },
        )
        .in_project(p.project_id);
    let (deleting, updating) = (services.clone(), services.clone());
    let (deleted, updated) = tokio::join!(
        deleting.delete_collection(delete),
        updating.update_function(update),
    );
    deleted?;
    updated?;

    let open: Vec<TriggerDB> = db.scd2().fetch_all(&c_0.collection_id).await?;
    assert!(
        open.is_empty(),
        "the deleted c_0 kept {} open triggers",
        open.len()
    );
    assert_consistent(&db, false).await;
    Ok(())
}
