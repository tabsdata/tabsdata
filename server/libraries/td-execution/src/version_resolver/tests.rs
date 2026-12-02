//
// Copyright 2026 Tabsdata Inc.
//

use super::*;
use td_database::access::{InProject, RO};
use td_database::pool::TdPool;
use td_objects::and;
use td_objects::dxo::collection::CollectionDB;
use td_objects::dxo::function::{FunctionDB, FunctionRegister};
use td_objects::parse::parse_versions;
use td_objects::types::basic::{AtTime, TriggeredOn};

use td_objects::dxo::logical::{LogicalFunctionRunInputInsertDB, LogicalFunctionRunInsertDB};

use td_objects::dxo::logical::LogicalTableDataVersionInsertDB;
use td_objects::dxo::physical_table_data_version::PhysicalTableDataVersionDB;
use td_objects::dxo::table::TableDB;
use td_objects::types::basic::LogicalFunctionRunStatus;
use td_objects::types::basic::Trigger;
use td_objects::types::basic::{
    CollectionName, DependencyPos, GateType, InputIdx, LogicalFunctionRunId,
    LogicalFunctionRunInputId, Private, ProjectId, TableName, TableNameDto, TransactionKey, UserId,
    VersionPos,
};
use td_queries::Queries;
use td_queries::test_utils::SeedEntry;

/// Insert an LTDV identity row. The resolver works over the LTDV
/// timeline alone, so these tests seed no materializations.
async fn insert_ftdv(db: &TdPool, project: &ProjectId, ltdv: &LogicalTableDataVersionInsertDB) {
    db.scoped(*project)
        .insert::<LogicalTableDataVersionInsertDB>(ltdv)
        .await
        .unwrap();
}

/// Seed a collection / function / single table with `n` LTDVs,
/// returned in chronological order.
async fn seed_ftdv_timeline(
    db: &TdPool,
    n: usize,
) -> (
    CollectionDB,
    FunctionDB,
    TableId,
    Vec<LogicalTableDataVersionInsertDB>,
) {
    let p = db.seed().test_project().await.unwrap();
    let collection = db
        .scoped(p.project_id)
        .seed()
        .collection(&CollectionName::try_from("c0").unwrap(), &UserId::admin())
        .await
        .unwrap();

    let table_name = TableNameDto::try_from("t0").unwrap();
    let create = FunctionRegister {
        tables: vec![table_name.clone()].into(),
        ..FunctionRegister::transformer("f0", &[])
    };
    let function = db
        .scoped(p.project_id)
        .seed()
        .function(&collection, &create)
        .await
        .unwrap();

    let table_name_typed = TableName::try_from(&table_name).unwrap();
    let table = db
        .scd2()
        .fetch_first::<TableDB>(and!(&collection.collection_id, &table_name_typed))
        .await
        .unwrap()
        .expect("row must exist");

    let mut ltdvs = Vec::with_capacity(n);
    for _ in 0..n {
        ltdvs.push(append_ltdv(db, &collection, &function, table.table_id).await);
    }
    (collection, function, table.table_id, ltdvs)
}

/// Append a live LTDV, produced by a new execution of `function`.
async fn append_ltdv(
    db: &TdPool,
    collection: &CollectionDB,
    function: &FunctionDB,
    table_id: TableId,
) -> LogicalTableDataVersionInsertDB {
    let execution = db
        .scoped(collection.project_id)
        .seed()
        .execution(function)
        .await
        .unwrap();
    let transaction = db
        .scoped(collection.project_id)
        .seed()
        .transaction(&execution, &TransactionKey::try_from("ANY").unwrap())
        .await
        .unwrap();

    let ltdv = LogicalTableDataVersionInsertDB {
        id: LogicalTableDataVersionId::new(),
        collection_id: collection.collection_id,
        execution_id: execution.id.clone(),
        transaction_id: transaction.id.clone(),
        table_id,
        producer_logical_function_run_id: None,
        function_param_pos: None,
        private: Private::FALSE,
        triggered_on: execution.triggered_on,
        triggered_by_id: execution.triggered_by_id,
        group_id: collection.group_id,
    };

    insert_ftdv(db, &collection.project_id, &ltdv).await;
    ltdv
}

/// With no prior execution, `Versions::New` returns the whole timeline.
#[td_test::test(db)]
async fn test_resolve_logical_new_no_prior_execution(db: TdPool) -> Result<(), TdError> {
    let (_collection, _function, table_id, ltdvs) = seed_ftdv_timeline(&db, 3).await;
    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());

    let found = VersionResolver::builder()
        .function_id(&FunctionId::default())
        .table_id(&table_id)
        .versions(&Versions::New { from: None })
        .triggered_on(&AtTime::now())
        .build()?
        .resolve(&mut conn)
        .await?;
    assert_eq!(found.len(), 3);
    assert_eq!(found[0].as_ref().unwrap().id, ltdvs[0].id);
    assert_eq!(found[2].as_ref().unwrap().id, ltdvs[2].id);
    Ok(())
}

/// `Versions::New` for a downstream consumer (never the plan's trigger)
/// returns just the delta since its prior LFR — not the whole timeline.
#[td_test::test(db)]
async fn test_resolve_logical_new_downstream_consumer(db: TdPool) -> Result<(), TdError> {
    let (collection, _publisher, table_id, ltdvs) = seed_ftdv_timeline(&db, 2).await;

    let consumer_create = FunctionRegister::transformer("c0", &["c0_out"]);
    let consumer = db
        .scoped(collection.project_id)
        .seed()
        .function(&collection, &consumer_create)
        .await?;

    // Consumer LFR aligned with run 1 is the resolution cutoff.
    let lfr_run1 = LogicalFunctionRunInsertDB {
        id: LogicalFunctionRunId::new(),
        collection_id: collection.collection_id,
        execution_id: ltdvs[0].execution_id.clone(),
        transaction_id: ltdvs[0].transaction_id.clone(),
        function_id: consumer.function_id,
        function_version_id: consumer.base.id,
        trigger: Trigger::Dependency,
        triggered_on: ltdvs[0].triggered_on,
        triggered_by_id: UserId::admin(),
        status: LogicalFunctionRunStatus::Committed,
        group_id: collection.group_id,
    };
    db.scoped(collection.project_id)
        .insert::<LogicalFunctionRunInsertDB>(&lfr_run1)
        .await?;
    seed_given(&db, &collection, &lfr_run1, &ltdvs[0]).await?;

    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());
    let found = VersionResolver::builder()
        .function_id(&consumer.base.function_id)
        .table_id(&table_id)
        .versions(&Versions::New { from: None })
        .triggered_on(&AtTime::now())
        .build()?
        .resolve(&mut conn)
        .await?;

    let found_ids: Vec<_> = found
        .iter()
        .map(|f| f.as_ref().map(|f| f.id.clone()))
        .collect();
    assert_eq!(
        found.len(),
        1,
        "downstream consumer should see only the LTDV minted after its prior run, got {found_ids:?}",
    );
    assert_eq!(found[0].as_ref().unwrap().id, ltdvs[1].id);
    Ok(())
}

/// LTDVs partition by `table_id`: a resolver call against table A must
/// not surface LTDVs minted for table B.
#[td_test::test(db)]
async fn test_resolve_logical_partition_isolation(db: TdPool) -> Result<(), TdError> {
    let (collection, _function, table_a_id, ftdvs_a) = seed_ftdv_timeline(&db, 2).await;

    let table_b_name = TableNameDto::try_from("table_b")?;
    let table_b_create = FunctionRegister {
        tables: vec![table_b_name.clone()].into(),
        ..FunctionRegister::transformer("f_b", &[])
    };
    let function_b = db
        .scoped(collection.project_id)
        .seed()
        .function(&collection, &table_b_create)
        .await?;
    let table_b_typed = TableName::try_from(&table_b_name)?;
    let table_b = db
        .scd2()
        .fetch_first::<TableDB>(and!(&collection.collection_id, &table_b_typed))
        .await?
        .expect("row must exist");
    let mut ltdvs_b = Vec::new();
    for _ in 0..2 {
        let execution = db
            .scoped(collection.project_id)
            .seed()
            .execution(&function_b)
            .await?;
        let transaction = db
            .scoped(collection.project_id)
            .seed()
            .transaction(&execution, &TransactionKey::try_from("ANY")?)
            .await?;
        let ltdv = LogicalTableDataVersionInsertDB {
            id: LogicalTableDataVersionId::new(),
            collection_id: collection.collection_id,
            execution_id: execution.id.clone(),
            transaction_id: transaction.id.clone(),
            table_id: table_b.table_id,
            producer_logical_function_run_id: None,
            function_param_pos: None,
            private: Private::FALSE,
            triggered_on: execution.triggered_on,
            triggered_by_id: execution.triggered_by_id,
            group_id: collection.group_id,
        };
        insert_ftdv(&db, &collection.project_id, &ltdv).await;
        ltdvs_b.push(ltdv);
    }

    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());
    let found = VersionResolver::builder()
        .function_id(&FunctionId::default())
        .table_id(&table_a_id)
        .versions(&Versions::Range(Version::Initial(0), Version::Head(0)))
        .triggered_on(&AtTime::now())
        .build()?
        .resolve(&mut conn)
        .await?;
    assert_eq!(found.len(), 2);
    let ids: Vec<_> = found
        .iter()
        .map(|f| f.as_ref().unwrap().id.clone())
        .collect();
    assert!(ids.contains(&ftdvs_a[0].id));
    assert!(ids.contains(&ftdvs_a[1].id));
    for ltdv in found.iter().flatten() {
        assert_eq!(ltdv.table_id, table_a_id);
    }

    let of_b = || Version::Fixed(ltdvs_b[0].id.clone());
    for versions in [
        Versions::Single(of_b()),
        Versions::List(vec![Version::Fixed(ftdvs_a[0].id.clone()), of_b()]),
        Versions::New {
            from: Some(ltdvs_b[0].id.clone()),
        },
    ] {
        let err = VersionResolver::builder()
            .function_id(&FunctionId::default())
            .table_id(&table_a_id)
            .versions(&versions)
            .triggered_on(&AtTime::now())
            .build()?
            .resolve(&mut conn)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err.domain_err::<VersionResolverError>(),
                VersionResolverError::FixedTableDataVersionsNotFound(_)
            ),
            "{versions} names a version of another table"
        );
    }
    Ok(())
}

/// LTDVs with no materialization remain visible to the resolver. The
/// planner pins whatever is the latest at `triggered_on`; the gate
/// against running on unmaterialized inputs lives at dispatch.
#[td_test::test(db)]
async fn test_resolve_ignores_materialization_state(db: TdPool) -> Result<(), TdError> {
    let (_collection, _function, table_id, ltdvs) = seed_ftdv_timeline(&db, 2).await;

    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());
    let found = VersionResolver::builder()
        .function_id(&FunctionId::default())
        .table_id(&table_id)
        .versions(&Versions::Single(Version::Head(0)))
        .triggered_on(&AtTime::now())
        .build()?
        .resolve(&mut conn)
        .await?;
    assert_eq!(found.len(), 1);
    let ltdv = found[0].as_ref().unwrap();
    assert_eq!(ltdv.id, ltdvs[1].id);
    // The resolver pins the latest logical version whether or not a
    // materialization exists for it; translating to one is the
    // caller's step.
    let current: Option<PhysicalTableDataVersionDB> = conn
        .scd2()
        .fetch_optional::<PhysicalTableDataVersionDB>(&ltdv.id)
        .await?;
    assert!(current.is_none(), "no materialization was seeded");
    Ok(())
}

/// Seed a Canceled-producer LTDV for `table_id` — the Canceled producer
/// is what makes the active view hide the returned LTDV.
async fn seed_canceled_ltdv(
    db: &TdPool,
    collection: &CollectionDB,
    function: &FunctionDB,
    table_id: TableId,
) -> LogicalTableDataVersionInsertDB {
    let execution = db
        .scoped(collection.project_id)
        .seed()
        .execution(function)
        .await
        .unwrap();
    let transaction = db
        .scoped(collection.project_id)
        .seed()
        .transaction(&execution, &TransactionKey::try_from("ANY").unwrap())
        .await
        .unwrap();
    let canceled_lfr = LogicalFunctionRunInsertDB {
        id: LogicalFunctionRunId::new(),
        collection_id: collection.collection_id,
        execution_id: execution.id.clone(),
        transaction_id: transaction.id.clone(),
        function_id: function.function_id,
        function_version_id: function.id.clone(),
        trigger: Trigger::Manual,
        triggered_on: TriggeredOn::asserted(*AtTime::now()),
        triggered_by_id: UserId::admin(),
        status: LogicalFunctionRunStatus::Canceled,
        group_id: collection.group_id,
    };
    db.scoped(collection.project_id)
        .insert::<LogicalFunctionRunInsertDB>(&canceled_lfr)
        .await
        .unwrap();
    let canceled_ltdv = LogicalTableDataVersionInsertDB {
        id: LogicalTableDataVersionId::new(),
        collection_id: collection.collection_id,
        execution_id: execution.base.id,
        transaction_id: transaction.base.id,
        table_id,
        producer_logical_function_run_id: Some(canceled_lfr.id.clone()),
        function_param_pos: None,
        private: Private::FALSE,
        triggered_on: canceled_lfr.triggered_on,
        triggered_by_id: canceled_lfr.triggered_by_id,
        group_id: collection.group_id,
    };
    db.scoped(collection.project_id)
        .insert::<LogicalTableDataVersionInsertDB>(&canceled_ltdv)
        .await
        .unwrap();
    canceled_ltdv
}

#[td_test::test(db)]
async fn test_resolve_logical_skips_canceled_producer(db: TdPool) -> Result<(), TdError> {
    let (collection, function, table_id, ltdvs) = seed_ftdv_timeline(&db, 1).await;
    let good = &ltdvs[0];

    seed_canceled_ltdv(&db, &collection, &function, table_id).await;

    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());
    let found = VersionResolver::builder()
        .function_id(&FunctionId::default())
        .table_id(&table_id)
        .versions(&Versions::None)
        .triggered_on(&AtTime::now())
        .build()?
        .resolve(&mut conn)
        .await?;
    assert_eq!(found.len(), 1);
    assert_eq!(
        found[0].as_ref().unwrap().id,
        good.id,
        "canceled-producer version must disappear; HEAD falls back to the previous live version",
    );
    Ok(())
}

/// A `Fixed` pin is filtered too (not exempt from the active view).
#[td_test::test(db)]
async fn test_resolve_logical_fixed_skips_canceled_producer(db: TdPool) -> Result<(), TdError> {
    let (collection, function, table_id, ltdvs) = seed_ftdv_timeline(&db, 1).await;
    let good = &ltdvs[0];

    let canceled_ltdv = seed_canceled_ltdv(&db, &collection, &function, table_id).await;

    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());

    let found = VersionResolver::builder()
        .function_id(&FunctionId::default())
        .table_id(&table_id)
        .versions(&Versions::Single(Version::Fixed(good.id.clone())))
        .triggered_on(&AtTime::now())
        .build()?
        .resolve(&mut conn)
        .await?;
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].as_ref().unwrap().id, good.id);

    let err = VersionResolver::builder()
        .function_id(&FunctionId::default())
        .table_id(&table_id)
        .versions(&Versions::Single(Version::Fixed(canceled_ltdv.id.clone())))
        .triggered_on(&AtTime::now())
        .build()?
        .resolve(&mut conn)
        .await
        .unwrap_err();
    assert!(matches!(
        err.domain_err::<VersionResolverError>(),
        VersionResolverError::FixedTableDataVersionsNotFound(_)
    ));
    Ok(())
}

/// The batched heads are what each table's `Versions::None` resolves to, at
/// any instant and with or without an excluded execution; a table without
/// versions has none.
#[td_test::test(db)]
async fn test_resolve_heads_matches_each_tables_head(db: TdPool) -> Result<(), TdError> {
    let (_collection, function, table_id, ltdvs) = seed_ftdv_timeline(&db, 3).await;
    let empty = TableId::default();
    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());
    for (at, before) in [
        (
            AtTime::from(ltdvs[0].triggered_on),
            Some(&ltdvs[0].execution_id),
        ),
        (AtTime::from(ltdvs[1].triggered_on), None),
        (
            AtTime::from(ltdvs[1].triggered_on),
            Some(&ltdvs[1].execution_id),
        ),
        (AtTime::now(), None),
    ] {
        let heads =
            VersionResolver::resolve_heads(&mut conn, &[table_id, empty], &at, before).await?;
        let head = VersionResolver::builder()
            .function_id(&function.function_id)
            .table_id(&table_id)
            .versions(&Versions::None)
            .triggered_on(&at)
            .before_execution(before)
            .build()?
            .resolve(&mut conn)
            .await?;
        assert_eq!(
            heads.get(&table_id).map(|l| l.id.clone()),
            head[0].as_ref().map(|l| l.id.clone()),
        );
        assert!(!heads.contains_key(&empty));
    }
    Ok(())
}

async fn seed_consumer_run(
    db: &TdPool,
    collection: &CollectionDB,
    consumer: &FunctionDB,
    at: &LogicalTableDataVersionInsertDB,
    status: LogicalFunctionRunStatus,
) {
    let lfr = LogicalFunctionRunInsertDB {
        id: LogicalFunctionRunId::new(),
        collection_id: collection.collection_id,
        execution_id: at.execution_id.clone(),
        transaction_id: at.transaction_id.clone(),
        function_id: consumer.function_id,
        function_version_id: consumer.base.id.clone(),
        trigger: Trigger::Dependency,
        triggered_on: at.triggered_on,
        triggered_by_id: UserId::admin(),
        status,
        group_id: collection.group_id,
    };
    db.scoped(collection.project_id)
        .insert::<LogicalFunctionRunInsertDB>(&lfr)
        .await
        .unwrap();
    seed_given(db, collection, &lfr, at).await.unwrap();
}

async fn new_after_second_run(
    db: &TdPool,
    second_status: LogicalFunctionRunStatus,
) -> Result<Vec<usize>, TdError> {
    let (collection, _publisher, table_id, ltdvs) = seed_ftdv_timeline(db, 3).await;
    let consumer = db
        .scoped(collection.project_id)
        .seed()
        .function(
            &collection,
            &FunctionRegister::transformer("c0", &["c0_out"]),
        )
        .await?;
    seed_consumer_run(
        db,
        &collection,
        &consumer,
        &ltdvs[0],
        LogicalFunctionRunStatus::Committed,
    )
    .await;
    seed_consumer_run(db, &collection, &consumer, &ltdvs[1], second_status).await;

    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());
    let found = VersionResolver::builder()
        .function_id(&consumer.base.function_id)
        .table_id(&table_id)
        .versions(&Versions::New { from: None })
        .triggered_on(&AtTime::now())
        .build()?
        .resolve(&mut conn)
        .await?;
    Ok(found
        .iter()
        .map(|f| {
            let id = &f.as_ref().unwrap().id;
            ltdvs.iter().position(|l| &l.id == id).unwrap()
        })
        .collect())
}

/// The positions `<from>..NEW` resolves to for a consumer whose previous
/// run read `ltdvs[previous]`, over a timeline of three versions.
async fn new_from(
    db: &TdPool,
    previous: Option<usize>,
    from: usize,
) -> Result<Vec<usize>, TdError> {
    let (collection, _publisher, table_id, ltdvs) = seed_ftdv_timeline(db, 3).await;
    let consumer = db
        .scoped(collection.project_id)
        .seed()
        .function(
            &collection,
            &FunctionRegister::transformer("c0", &["c0_out"]),
        )
        .await?;
    if let Some(previous) = previous {
        seed_consumer_run(
            db,
            &collection,
            &consumer,
            &ltdvs[previous],
            LogicalFunctionRunStatus::Committed,
        )
        .await;
    }

    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());
    let found = VersionResolver::builder()
        .function_id(&consumer.base.function_id)
        .table_id(&table_id)
        .versions(&Versions::New {
            from: Some(ltdvs[from].id.clone()),
        })
        .triggered_on(&AtTime::now())
        .build()?
        .resolve(&mut conn)
        .await?;
    Ok(positions(&found, &ltdvs).into_iter().flatten().collect())
}

#[td_test::test(db)]
async fn test_resolve_logical_new_from_first_run(db: TdPool) -> Result<(), TdError> {
    assert_eq!(new_from(&db, None, 1).await?, vec![1, 2]);
    Ok(())
}

#[td_test::test(db)]
async fn test_resolve_logical_new_from_behind_previous_run(db: TdPool) -> Result<(), TdError> {
    assert_eq!(
        new_from(&db, Some(1), 0).await?,
        vec![2],
        "a run never gets again what a previous run read"
    );
    Ok(())
}

#[td_test::test(db)]
async fn test_resolve_logical_new_from_at_previous_run(db: TdPool) -> Result<(), TdError> {
    assert_eq!(new_from(&db, Some(1), 1).await?, vec![2]);
    Ok(())
}

#[td_test::test(db)]
async fn test_resolve_logical_new_from_ahead_of_previous_run(db: TdPool) -> Result<(), TdError> {
    assert_eq!(new_from(&db, Some(0), 2).await?, vec![2]);
    Ok(())
}

#[td_test::test(db)]
async fn test_resolve_logical_new_from_canceled_is_not_found(db: TdPool) -> Result<(), TdError> {
    let (collection, function, table_id, _ltdvs) = seed_ftdv_timeline(&db, 2).await;
    let canceled = seed_canceled_ltdv(&db, &collection, &function, table_id).await;
    append_ltdv(&db, &collection, &function, table_id).await;

    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());
    let err = VersionResolver::builder()
        .function_id(&FunctionId::default())
        .table_id(&table_id)
        .versions(&Versions::New {
            from: Some(canceled.id.clone()),
        })
        .triggered_on(&AtTime::now())
        .build()?
        .resolve(&mut conn)
        .await
        .unwrap_err();
    assert!(matches!(
        err.domain_err::<VersionResolverError>(),
        VersionResolverError::FixedTableDataVersionsNotFound(_)
    ));
    Ok(())
}

#[td_test::test(db)]
async fn test_resolve_logical_new_after_canceled_run(db: TdPool) -> Result<(), TdError> {
    let got = new_after_second_run(&db, LogicalFunctionRunStatus::Canceled).await?;
    assert_eq!(got, vec![1, 2], "R3 must take the cancelled R2's v2 and v3");
    Ok(())
}

#[td_test::test(db)]
async fn test_resolve_logical_new_after_in_flight_run(db: TdPool) -> Result<(), TdError> {
    let got = new_after_second_run(&db, LogicalFunctionRunStatus::Running).await?;
    assert_eq!(got, vec![2]);
    Ok(())
}

#[td_test::test(db)]
async fn test_resolve_logical_new_after_failed_run(db: TdPool) -> Result<(), TdError> {
    let got = new_after_second_run(&db, LogicalFunctionRunStatus::Failed).await?;
    assert_eq!(got, vec![2]);
    Ok(())
}

#[td_test::test(db)]
async fn test_resolve_logical_new_after_yanked_run(db: TdPool) -> Result<(), TdError> {
    let got = new_after_second_run(&db, LogicalFunctionRunStatus::Yanked).await?;
    assert_eq!(got, vec![1, 2], "R3 must take the yanked R2's v2 and v3");
    Ok(())
}

async fn seed_given(
    db: &TdPool,
    collection: &CollectionDB,
    run: &LogicalFunctionRunInsertDB,
    ltdv: &LogicalTableDataVersionInsertDB,
) -> Result<(), TdError> {
    let input = LogicalFunctionRunInputInsertDB {
        id: LogicalFunctionRunInputId::default(),
        collection_id: collection.collection_id,
        execution_id: run.execution_id.clone(),
        transaction_id: run.transaction_id.clone(),
        logical_function_run_id: run.id.clone(),
        requirement_logical_table_data_version_id: Some(ltdv.id.clone()),
        requirement_input_idx: Some(InputIdx::try_from(0)?),
        requirement_dependency_pos: Some(DependencyPos::try_from(0)?),
        requirement_version_pos: VersionPos::try_from(0)?,
        requirement_table_version_id: None,
        gate: GateType::FunctionDone,
    };
    db.scoped(collection.project_id).insert(&input).await?;
    Ok(())
}

fn positions(
    found: &[Option<ActiveLogicalTableDataVersionDB>],
    ltdvs: &[LogicalTableDataVersionInsertDB],
) -> Vec<Option<usize>> {
    found
        .iter()
        .map(|f| {
            f.as_ref()
                .map(|f| ltdvs.iter().position(|l| l.id == f.id).unwrap())
        })
        .collect()
}

fn expected_slots(
    versions: &Versions,
    visible: &[usize],
    ltdvs: &[LogicalTableDataVersionInsertDB],
) -> Option<Vec<Option<usize>>> {
    let len = visible.len() as isize;
    let fixed = |id: &LogicalTableDataVersionId| {
        visible
            .iter()
            .position(|v| ltdvs[*v].id == *id)
            .map(|pos| pos as isize)
    };
    let relative = |version: &Version| match version {
        Version::Fixed(id) => fixed(id).map(|pos| Version::Head(pos - (len - 1))),
        other => Some(other.clone()),
    };
    let position = |version: &Version| match version {
        Version::Head(back) => len - 1 + back,
        Version::Initial(forward) => *forward,
        Version::Fixed(_) => unreachable!(),
    };
    let at = |pos: isize| {
        usize::try_from(pos)
            .ok()
            .and_then(|p| visible.get(p).copied())
    };
    Some(match versions {
        Versions::None => vec![at(len - 1)],
        Versions::Single(version) => vec![at(position(&relative(version)?))],
        Versions::List(list) => list
            .iter()
            .map(|version| relative(version).map(|version| at(position(&version))))
            .collect::<Option<_>>()?,
        Versions::Range(from, to) => {
            let (from, to) = (relative(from)?, relative(to)?);
            let (from_pos, to_pos) = (position(&from), position(&to));
            match (&from, &to) {
                (Version::Head(f), Version::Head(t))
                | (Version::Initial(f), Version::Initial(t))
                    if f > t =>
                {
                    vec![]
                }
                (Version::Head(_), Version::Head(_))
                | (Version::Initial(_), Version::Initial(_)) => {
                    (from_pos..=to_pos).map(at).collect()
                }
                _ => (from_pos.max(0)..=to_pos.min(len - 1)).map(at).collect(),
            }
        }
        Versions::New { from } => {
            let start = match from {
                None => 0,
                Some(id) => fixed(id)?,
            };
            (start.max(0)..len).map(at).collect()
        }
    })
}

#[td_test::test(db)]
async fn test_resolve_logical_matrix(db: TdPool) -> Result<(), TdError> {
    let (collection, function, table_id, first) = seed_ftdv_timeline(&db, 1).await;
    let canceled = seed_canceled_ltdv(&db, &collection, &function, table_id).await;
    let mut ltdvs = first;
    for _ in 0..2 {
        ltdvs.push(append_ltdv(&db, &collection, &function, table_id).await);
    }
    let mut conn =
        DomainConnection::<Apiserver, InProject, RO>::asserted(db.begin().await.unwrap());
    let mut specs: Vec<String> = [
        "",
        "HEAD",
        "HEAD^",
        "HEAD~2",
        "INITIAL",
        "INITIAL^",
        "INITIAL~2",
        "INITIAL..HEAD",
        "INITIAL^..HEAD",
        "HEAD^..HEAD",
        "HEAD~2..HEAD",
        "INITIAL..INITIAL^",
        "INITIAL..INITIAL~2",
        "HEAD..HEAD^",
        "HEAD^,INITIAL",
        "HEAD,HEAD^,HEAD~2",
        "HEAD^,HEAD~2,HEAD~3",
        "INITIAL~2,INITIAL^,INITIAL~3",
        "HEAD,HEAD~2,INITIAL,INITIAL~2",
        "NEW",
    ]
    .map(String::from)
    .into();
    for id in [&ltdvs[1].id, &canceled.id] {
        specs.extend([
            format!("{id}"),
            format!("{id}..HEAD"),
            format!("INITIAL..{id}"),
            format!("HEAD,{id}"),
            format!("{id}..NEW"),
        ]);
    }
    let mut mismatches = Vec::new();
    for len in 1..=3 {
        let at = AtTime::from(ltdvs[len - 1].triggered_on);
        for before in [false, true] {
            let visible: Vec<usize> = (0..len - usize::from(before)).collect();
            let execution = before.then_some(&ltdvs[len - 1].execution_id);
            for spec in &specs {
                let versions = parse_versions(spec)?;
                let got = match VersionResolver::builder()
                    .function_id(&FunctionId::default())
                    .table_id(&table_id)
                    .versions(&versions)
                    .triggered_on(&at)
                    .before_execution(execution)
                    .build()?
                    .resolve(&mut conn)
                    .await
                {
                    Ok(found) => Some(positions(&found, &ltdvs)),
                    Err(err) => {
                        assert!(
                            matches!(
                                err.domain_err::<VersionResolverError>(),
                                VersionResolverError::FixedTableDataVersionsNotFound(_)
                            ),
                            "{spec}: {err}"
                        );
                        None
                    }
                };
                let want = expected_slots(&versions, &visible, &ltdvs);
                if got != want {
                    mismatches.push(format!(
                        "len {len} before {before} {spec:?}: want {want:?}, got {got:?}"
                    ));
                }
            }
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    Ok(())
}
