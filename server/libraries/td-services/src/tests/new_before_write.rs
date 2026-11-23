//
// Copyright 2026 Tabsdata Inc.
//

use crate::dispatcher::test_wiring::dispatch_services;
use crate::test_flow::matrix::{Placement, assert_matrix};
use td_database::pool::TdPool;
use td_error::TdError;

#[td_test::test(db)]
async fn test_matrix_written_outside_the_plan(db: TdPool) -> Result<(), TdError> {
    assert_matrix(&db, dispatch_services, Placement::Outside).await
}

#[td_test::test(db)]
async fn test_matrix_after_the_root_write(db: TdPool) -> Result<(), TdError> {
    assert_matrix(&db, dispatch_services, Placement::AfterRoot).await
}

#[td_test::test(db)]
async fn test_matrix_beside_the_writer(db: TdPool) -> Result<(), TdError> {
    assert_matrix(&db, dispatch_services, Placement::Beside).await
}

#[td_test::test(db)]
async fn test_matrix_of_its_own_output(db: TdPool) -> Result<(), TdError> {
    assert_matrix(&db, dispatch_services, Placement::Own).await
}

#[td_test::test(db)]
async fn test_matrix_of_the_roots_own_output(db: TdPool) -> Result<(), TdError> {
    assert_matrix(&db, dispatch_services, Placement::OwnRoot).await
}
