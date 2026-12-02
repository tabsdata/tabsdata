//
// Copyright 2026 Tabsdata Inc.
//

use crate::dispatcher::test_wiring::dispatch_services;
use crate::test_flow::new_batch::{
    assert_batches_drain_backlog, assert_batches_from_initial, assert_head_read_does_not_consume,
    assert_switch_from_batch,
};
use td_database::pool::TdPool;
use td_error::TdError;

#[td_test::test(db)]
async fn test_new_batches_drain_a_backlog(db: TdPool) -> Result<(), TdError> {
    assert_batches_drain_backlog(&db, dispatch_services).await
}

#[td_test::test(db)]
async fn test_new_batches_from_initial(db: TdPool) -> Result<(), TdError> {
    assert_batches_from_initial(&db, dispatch_services).await
}

#[td_test::test(db)]
async fn test_new_batch_ignores_a_head_read(db: TdPool) -> Result<(), TdError> {
    assert_head_read_does_not_consume(&db, dispatch_services).await
}

#[td_test::test(db)]
async fn test_new_after_a_batch_reads_the_rest(db: TdPool) -> Result<(), TdError> {
    assert_switch_from_batch(&db, dispatch_services).await
}
