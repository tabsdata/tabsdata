//
// Copyright 2026 Tabsdata Inc.
//

use td_database::pool::TdPool;
use td_queries::test_utils::assert_foreign_keys_stay_among_row_locked_tables;

#[td_test::test(db)]
async fn no_foreign_key_leaves_the_row_locked_tables(db: TdPool) {
    assert_foreign_keys_stay_among_row_locked_tables(&db).await;
}
