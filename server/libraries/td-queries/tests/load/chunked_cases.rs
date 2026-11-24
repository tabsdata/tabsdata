//
// Copyright 2026 Tabsdata Inc.
//

//! The wordless grain's chunked operations and the SCD2 close, over the chain
//! dataset. The closes run on a table the dataset seeded, so a per-case
//! database keeps them from disturbing the other reads.

use std::time::Instant;

use td_database::pool::TdPool;
use td_error::TdError;
use td_objects::dxo::logical::{
    LogicalFunctionRunDB, LogicalFunctionRunInputInsertDB, LogicalFunctionRunRecoveriesUpdateDB,
};
use td_objects::dxo::table::TableDB;
use td_objects::types::basic::RecoveryCount;
use td_queries::Queries;
use td_queries::test_utils::topology_write;

use crate::default_write_cases::build_lfri;
use crate::harness::{record, seed};

#[td_test::test(db)]
async fn load_chunked_fetch_all(db: TdPool) -> Result<(), TdError> {
    let (h, profile, seeded) = seed(&db).await?;
    let t = Instant::now();
    let rows = db
        .chunked()
        .fetch_all::<LogicalFunctionRunDB>(&h.execs, ())
        .await?;
    record("chunked::fetch_all", profile, t, rows.len(), seeded);
    assert!(!rows.is_empty());
    Ok(())
}

#[td_test::test(db)]
async fn load_chunked_insert(db: TdPool) -> Result<(), TdError> {
    let (h, profile, seeded) = seed(&db).await?;
    let rows: Vec<LogicalFunctionRunInputInsertDB> =
        (0..8).map(|_| build_lfri(&h)).collect::<Result<_, _>>()?;
    let scoped = db.scoped(h.project_id);
    let t = Instant::now();
    let r = (&scoped).chunked().insert(&rows).await?;
    record(
        "chunked::insert",
        profile,
        t,
        r.rows_affected() as usize,
        seeded,
    );
    Ok(())
}

#[td_test::test(db)]
async fn load_chunked_update(db: TdPool) -> Result<(), TdError> {
    let (h, profile, seeded) = seed(&db).await?;
    let update = LogicalFunctionRunRecoveriesUpdateDB {
        recoveries: RecoveryCount::try_from(1)?,
    };
    let t = Instant::now();
    let r = db.chunked().update(&update, &h.producer_lfrs).await?;
    record(
        "chunked::update",
        profile,
        t,
        r.rows_affected() as usize,
        seeded,
    );
    Ok(())
}

#[td_test::test(db)]
async fn load_chunked_close(db: TdPool) -> Result<(), TdError> {
    let (h, profile, seeded) = seed(&db).await?;
    let (mut conn, version) = topology_write(&db, &h.project_id).await?;
    let ids = [h.table_id];
    let t = Instant::now();
    let r = conn
        .scd2()
        .chunked()
        .close::<TableDB>(&ids, (), version)
        .await?;
    record(
        "chunked::close",
        profile,
        t,
        r.rows_affected() as usize,
        seeded,
    );
    assert_eq!(r.rows_affected(), 1);
    Ok(())
}

#[td_test::test(db)]
async fn load_default_close(db: TdPool) -> Result<(), TdError> {
    let (h, profile, seeded) = seed(&db).await?;
    let (mut conn, version) = topology_write(&db, &h.project_id).await?;
    let t = Instant::now();
    let r = conn.scd2().close::<TableDB>(&h.table_id, version).await?;
    record(
        "default::close",
        profile,
        t,
        r.rows_affected() as usize,
        seeded,
    );
    assert_eq!(r.rows_affected(), 1);
    Ok(())
}
