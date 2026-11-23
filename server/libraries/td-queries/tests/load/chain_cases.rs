//
// Copyright 2026 Tabsdata Inc.
//

//! Chain-family load cases (`LogicalRuns` / `PhysicalRuns` / `Executions` / `Dependencies`)
//! over one seeded [`chain_dataset`] graph. Queries targeting
//! in-flight/blocked rows legitimately return empty on a graph `Done` but for
//! its subscribers — the measured cost is the scan under the readiness
//! predicate.

use std::time::Instant;

use td_database::pool::TdPool;
use td_error::TdError;
use td_objects::dxo::crudl::ListParams;
use td_objects::types::basic::AtTime;
use td_queries::Queries;

use crate::harness::{record, seed};

// Chain-table queries scale on the function-run count, so `seeded` reports
// that axis rather than the producer-LTDV axis the shared `seed` returns.

#[td_test::test(db)]
async fn load_lfr_to_execute(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db.logical_runs().to_execute(&h.at, 50).await?;
    record("lfr::to_execute", profile, t, rows.len(), seeded);
    Ok(())
}

#[td_test::test(db)]
async fn load_lfr_to_commit(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db.logical_runs().to_commit(&h.execs).await?;
    record("lfr::to_commit", profile, t, rows.len(), seeded);
    assert!(!rows.is_empty(), "all-Done transactions are committable");
    Ok(())
}

#[td_test::test(db)]
async fn load_lfr_awaiting_commit(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db.logical_runs().awaiting_commit().await?;
    record("lfr::awaiting_commit", profile, t, rows.len(), seeded);
    Ok(())
}

#[td_test::test(db)]
async fn load_lfr_done_beside_canceled(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db.logical_runs().done_beside_canceled().await?;
    record("lfr::done_beside_canceled", profile, t, rows.len(), seeded);
    Ok(())
}

#[td_test::test(db)]
async fn load_lfr_previous_for_function_at(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let row = db
        .logical_runs()
        .previous_for_function_at(&h.consumer_function_id, &AtTime::from(h.before_time))
        .await?;
    record(
        "lfr::previous_for_function_at",
        profile,
        t,
        row.is_some() as usize,
        seeded,
    );
    assert!(row.is_some(), "consumer function has a prior run");
    let t = Instant::now();
    let rows = db
        .logical_runs()
        .previous_for_functions_at(
            std::slice::from_ref(&h.consumer_function_id),
            &AtTime::from(h.before_time),
        )
        .await?;
    record(
        "lfr::previous_for_functions_at",
        profile,
        t,
        rows.len(),
        seeded,
    );
    assert_eq!(rows.len(), 1);
    Ok(())
}

#[td_test::test(db)]
async fn load_lfr_for_dispatch(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db.logical_runs().for_dispatch(&h.fr_ids).await?;
    record("lfr::for_dispatch", profile, t, rows.len(), seeded);
    assert!(!rows.is_empty(), "seeded FR ids enrich to rows");
    Ok(())
}

#[td_test::test(db)]
async fn load_lfr_blocking_producers(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db
        .logical_runs()
        .blocking_producers(&h.producer_lfrs)
        .await?;
    record("lfr::blocking_producers", profile, t, rows.len(), seeded);
    let t = Instant::now();
    let rows = db
        .logical_runs()
        .awaited_transactions(&h.producer_lfrs)
        .await?;
    record("lfr::awaited_transactions", profile, t, rows.len(), seeded);
    let t = Instant::now();
    let rows = db.logical_runs().of_deleted_functions().await?;
    record("lfr::of_deleted_functions", profile, t, rows.len(), seeded);
    let t = Instant::now();
    let rows = db.projects().draining().await?;
    record("projects::draining", profile, t, rows.len(), seeded);
    Ok(())
}

#[td_test::test(db)]
async fn load_lfr_downstream_one_hop(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db
        .logical_runs()
        .downstream_one_hop(&h.producer_lfrs, &[])
        .await?;
    record("lfr::downstream_one_hop", profile, t, rows.len(), seeded);
    assert!(!rows.is_empty(), "producers have downstream consumers");
    Ok(())
}

#[td_test::test(db)]
async fn load_lfr_transaction_steps(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db
        .logical_runs()
        .transactions_read_by(&h.transaction_ids)
        .await?;
    record("lfr::transactions_read_by", profile, t, rows.len(), seeded);
    assert!(
        !rows.is_empty(),
        "consumers read their producers' transactions"
    );
    let t = Instant::now();
    let rows = db.logical_runs().stuck_runs(&h.transaction_ids).await?;
    record("lfr::stuck_runs", profile, t, rows.len(), seeded);
    assert!(!rows.is_empty(), "a held run keeps its transaction");
    let t = Instant::now();
    let rows = db.logical_runs().waiting_subscribers().await?;
    record("lfr::waiting_subscribers", profile, t, rows.len(), seeded);
    assert!(
        !rows.is_empty(),
        "subscribers wait on uncommitted transactions"
    );
    Ok(())
}

#[td_test::test(db)]
async fn load_lfr_effective_output_base_paths(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let fvids = [h.producer_function_version_id.clone()];
    let t = Instant::now();
    let map = db
        .logical_runs()
        .effective_output_base_paths(&fvids)
        .await?;
    record(
        "lfr::effective_output_base_paths",
        profile,
        t,
        map.len(),
        seeded,
    );
    Ok(())
}

#[td_test::test(db)]
async fn load_lfr_with_bundle_base_path(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let fvids = [h.producer_function_version_id.clone()];
    let t = Instant::now();
    let rows = db.logical_runs().with_bundle_base_path(&fvids).await?;
    record("lfr::with_bundle_base_path", profile, t, rows.len(), seeded);
    Ok(())
}

#[td_test::test(db)]
async fn load_pfr_to_dispatch(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db.physical_runs().to_dispatch(50).await?;
    record("pfr::to_dispatch", profile, t, rows.len(), seeded);
    Ok(())
}

#[td_test::test(db)]
async fn load_pfr_dispatched_before(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db.physical_runs().dispatched_before(&AtTime::now()).await?;
    record("pfr::dispatched_before", profile, t, rows.len(), seeded);
    Ok(())
}

#[td_test::test(db)]
async fn load_executions_list_by_table_data_version(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let params = ListParams::default();
    let t = Instant::now();
    let rows = db
        .executions()
        .list_by_table_data_version(&h.ltdv_ids[0], params)
        .await?
        .data;
    record(
        "executions::list_by_table_data_version",
        profile,
        t,
        rows.len(),
        seeded,
    );
    Ok(())
}

#[td_test::test(db)]
async fn load_executions_list_by_function_version(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let params = ListParams::default();
    let t = Instant::now();
    let rows = db
        .executions()
        .list_by_function_version(&h.producer_function_version_id, params)
        .await?
        .data;
    record(
        "executions::list_by_function_version",
        profile,
        t,
        rows.len(),
        seeded,
    );
    assert!(!rows.is_empty(), "producer fv has an execution");
    Ok(())
}

#[td_test::test(db)]
async fn load_dependencies_active_for_function_at(db: TdPool) -> Result<(), TdError> {
    let (h, profile, _) = seed(&db).await?;
    let seeded = h.fr_ids.len();
    let t = Instant::now();
    let rows = db
        .dependencies()
        .active_for_function_at(&h.consumer_function_id, &h.at)
        .await?;
    record(
        "dependencies::active_for_function_at",
        profile,
        t,
        rows.len(),
        seeded,
    );
    assert!(!rows.is_empty(), "consumer has an active dependency");
    Ok(())
}
