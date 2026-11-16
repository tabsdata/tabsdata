//
// Copyright 2026 Tabsdata Inc.
//

//! Checks every DAO's unique sets against the indexes the database carries:
//! a single-row read, an `assert_not_exists` and an upsert rely on the set
//! addressing one row, which only a unique index guarantees.

use td_database::pool::TdPool;
use td_queries::test_utils::assert_unique_keys_are_index_backed;

#[td_test::test(db)]
async fn every_dao_unique_key_is_index_backed(db: TdPool) {
    assert_unique_keys_are_index_backed(&db).await;
}
