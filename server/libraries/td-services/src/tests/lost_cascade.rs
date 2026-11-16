//
// Copyright 2026 Tabsdata Inc.
//

//! A function registered against a table that a concurrent delete removes
//! must not end up active on the deleted table: either the delete's freeze
//! reaches it, or the registration fails.

use crate::Services;
use crate::collection::resolve_collection_id;
use crate::function::engine::dependants_of_tables;
use crate::tests::fixtures::{assert_queued_on_lock, project_gate, register};
use std::str::FromStr;
use td_database::access::Grant;
use td_database::pool::TdPool;
use td_database::pool::scoped::ScopedExt;
use td_error::TdError;
use td_objects::and;
use td_objects::dxo::collection::CollectionParam;
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::function::{
    FunctionDBWithNames, FunctionInsertDB, FunctionParam, FunctionRegister, FunctionUpdate,
};
use td_objects::dxo::table::{TableDB, TableDBWithNames};
use td_objects::dxo::trigger::TriggerDB;
use td_objects::types::basic::{
    AccessTokenId, CollectionIdName, CollectionName, FunctionIdName, FunctionName, FunctionStatus,
    TableIdName, TableNameDto, UserId,
};
use td_objects::types::composed::TableDependencyDto;
use td_queries::Queries;
use td_queries::test_utils::{SeedEntry, assert_consistent};

fn admin() -> RequestContext {
    RequestContext::with(AccessTokenId::default(), UserId::admin())
}

/// c_0's t_gone is frozen and being deleted (the table delete's
/// statements held open, uncommitted); meanwhile `late_reader` is registered
/// in c_1 with a dependency on c_0/t_gone. After both commit, `late_reader`
/// must not be active on the deleted table: it ends frozen, or its
/// registration fails.
#[td_test::test(db)]
async fn test_a_registration_racing_a_table_delete_does_not_stay_active(
    db: TdPool,
) -> Result<(), TdError> {
    let p = db.seed().test_project().await?;
    let c_0 = db
        .scoped(p.project_id)
        .seed()
        .collection(&CollectionName::try_from("c_0")?, &UserId::admin())
        .await?;
    db.scoped(p.project_id)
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
    let c_1 = db
        .scoped(p.project_id)
        .seed()
        .collection(&CollectionName::try_from("c_1")?, &UserId::admin())
        .await?;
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
        .in_project(p.project_id);
    Services::with_defaults(db.clone())
        .update_function(freeze_t_gone)
        .await?;

    let (mut gate, at) = project_gate(&db, p.project_id).await?;
    let conn = gate.get(Grant::asserted("table delete held open"));
    let topology_at = conn.topology().bump(&p.project_id, at).await?;
    let collection = resolve_collection_id(conn, &CollectionIdName::from_str("c_0")?).await?;
    let table: TableDBWithNames = conn
        .scd2()
        .fetch_one(and!(&collection, &TableIdName::from_str("t_gone")?))
        .await?;
    let table_id = table.table_id;
    let frozen: Vec<FunctionInsertDB> = dependants_of_tables(conn, &[table_id])
        .await?
        .iter()
        .map(|f| f.frozen_version(&admin()))
        .collect();
    conn.scd2().chunked().open(&frozen, topology_at).await?;
    conn.scd2()
        .close::<TriggerDB>(&table_id, topology_at)
        .await?;
    conn.scd2().close::<TableDB>(&table_id, topology_at).await?;

    let services = Services::with_defaults(db.clone());
    let project = p.project_id;
    let registering = tokio::spawn(async move {
        let request = admin()
            .create(
                CollectionParam {
                    collection: CollectionIdName::from_str("c_1")?,
                },
                FunctionRegister {
                    dependencies: Some(vec![TableDependencyDto::try_from("c_0/t_gone")?]),
                    ..register("late_reader", None)
                },
            )
            .in_project(project);
        services.register_function(request).await.map(|_| ())
    });
    assert_queued_on_lock(&project, "the register").await;
    gate.commit().await?;
    let registered = registering.await.expect("register task");

    if registered.is_ok() {
        let late_reader: Option<FunctionDBWithNames> = db
            .scd2()
            .fetch_optional(and!(
                &c_1.collection_id,
                &FunctionIdName::Name(FunctionName::try_from("late_reader")?)
            ))
            .await?;
        if let Some(late_reader) = late_reader {
            assert_eq!(
                late_reader.status,
                FunctionStatus::Frozen,
                "late_reader stays active on the deleted c_0/t_gone"
            );
        }
    }
    assert_consistent(&db, false).await;
    Ok(())
}
