//
// Copyright 2026 Tabsdata Inc.
//

//! The logical and physical run status doors over the chain dataset: the row update
//! plus the metrics facts and the parents' roll-up each one carries.

use std::time::Instant;

use td_common::execution_status::WorkerCallbackStatus;
use td_database::access::Grant;
use td_database::pool::TdPool;
use td_error::TdError;
use td_objects::dxo::worker::WorkerExecutionUpdate;
use td_objects::types::basic::{AtTime, LogicalFunctionRunStatus};
use td_queries::Queries;
use td_queries::test_utils::begin_locked;

use crate::harness::{record, seed};

#[td_test::test(db)]
async fn load_lfr_apply(db: TdPool) -> Result<(), TdError> {
    let (h, profile, seeded) = seed(&db).await?;
    let mut trx = begin_locked(&db, h.project_id).await?;
    let conn = trx.get(Grant::asserted("load case"));
    let t = Instant::now();
    conn.logical_runs()
        .apply(
            &LogicalFunctionRunStatus::COMMIT,
            &[(h.producer_lfrs[0].clone(), LogicalFunctionRunStatus::Done)],
        )
        .await?;
    record("lfr::apply", profile, t, 1, seeded);
    trx.commit().await?;
    Ok(())
}

#[td_test::test(db)]
async fn load_pfr_reported(db: TdPool) -> Result<(), TdError> {
    let (h, profile, seeded) = seed(&db).await?;
    let physical_run = h.running_attempt(&db).await?;
    let update = WorkerExecutionUpdate {
        started_on: Some(AtTime::now().into()),
        ended_on: Some(AtTime::now().into()),
        status: WorkerCallbackStatus::Done,
    };
    let mut trx = begin_locked(&db, h.project_id).await?;
    let conn = trx.get(Grant::asserted("load case"));
    let t = Instant::now();
    if conn
        .physical_runs()
        .reported(&physical_run, &update)
        .await?
    {
        conn.physical_runs()
            .ended(std::slice::from_ref(&physical_run.id))
            .await?;
    }
    record("pfr::reported", profile, t, 1, seeded);
    trx.commit().await?;
    Ok(())
}
