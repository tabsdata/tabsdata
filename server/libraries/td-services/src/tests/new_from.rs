//
// Copyright 2026 Tabsdata Inc.
//

use crate::dispatcher::test_wiring::dispatch_services;
use crate::test_flow::new_from::{assert_first_run_from, assert_switch_to_from};
use td_database::pool::TdPool;
use td_error::TdError;

#[td_test::test(db)]
async fn test_new_from_on_the_first_run(db: TdPool) -> Result<(), TdError> {
    assert_first_run_from(&db, dispatch_services).await
}

#[td_test::test(db)]
async fn test_new_from_skips_versions_a_reader_missed(db: TdPool) -> Result<(), TdError> {
    assert_switch_to_from(&db, dispatch_services).await
}
