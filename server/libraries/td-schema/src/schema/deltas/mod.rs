//
// Copyright 2026 Tabsdata Inc.
//

//! Incremental schema deltas for upgrading between versions.
//!
//! Each delta module (e.g., `v1_to_v2`) implements the [`SchemaDelta`] trait
//! on a `Migration` marker type:
//!
//! ```ignore
//! pub struct Migration;
//!
//! impl SchemaDelta for Migration {
//!     const FROM_VERSION: usize = N;
//!     const TO_VERSION: usize = N + 1;
//!     fn up() -> Vec<String> { /* ... */ }
//! }
//! ```
//!
//! Tabsdata 2.0 reset the ladder: `current/` was the v1 baseline of the 2.x
//! line. Each further bump of `current::VERSION` adds one delta here — see
//! the workflow below.
//!
//! ## Adding a new delta
//!
//! 1. Create `vN_to_v{N+1}.rs` with `pub struct Migration;` and
//!    `impl SchemaDelta`.
//! 2. Add `pub(crate) mod vN_to_v{N+1};` to this file.
//! 3. Add a match arm to `get()`:
//!    `{N+1} => vN_to_v{N+1}::Migration::up(),`.
//! 4. Freeze its DDL snapshots under `snapshots/v{N}_to_v{N+1}/` by running
//!    `test_delta_ddl_snapshots` with `TD_SNAPSHOT_UPDATE=1`. Only the newest
//!    delta's snapshot is refreshed: the older ones have shipped.
//!
//! The last statement in every delta **must** update `db_version` using the
//! helper: `update_db_version(Self::TO_VERSION)`.
//!
//! The whole ladder runs as one transaction, so a delta must emit only
//! transaction-safe SQL — no `CREATE INDEX CONCURRENTLY`, no `VACUUM`.
//!
//! See the project README for a full guide and example.

#[cfg(feature = "td-test")]
use crate::schema::sql::mint::MINT_ID;
use crate::schema::version::SchemaDelta;

pub(crate) mod rollup;
pub(crate) mod rollup_v13;
pub(crate) mod v10_to_v11;
pub(crate) mod v11_to_v12;
pub(crate) mod v12_to_v13;
pub(crate) mod v13_to_v14;
pub(crate) mod v14_to_v15;
pub(crate) mod v15_to_v16;
pub(crate) mod v16_to_v17;
pub(crate) mod v17_to_v18;
pub(crate) mod v18_to_v19;
pub(crate) mod v19_to_v20;
pub(crate) mod v1_to_v2;
pub(crate) mod v20_to_v21;
pub(crate) mod v21_to_v22;
pub(crate) mod v22_to_v23;
pub(crate) mod v23_to_v24;
pub(crate) mod v24_to_v25;
pub(crate) mod v25_to_v26;
pub(crate) mod v26_to_v27;
pub(crate) mod v27_to_v28;
pub(crate) mod v28_to_v29;
pub(crate) mod v29_to_v30;
pub(crate) mod v2_to_v3;
pub(crate) mod v30_to_v31;
pub(crate) mod v3_to_v4;
pub(crate) mod v4_to_v5;
pub(crate) mod v5_to_v6;
pub(crate) mod v6_to_v7;
pub(crate) mod v7_to_v8;
pub(crate) mod v8_to_v9;
pub(crate) mod v9_to_v10;

/// The v10 derivation of `metrics_facts` from the base rows. Exposed so the
/// DAO gate can hold the live fact writers to the same rows the rung derives.
#[cfg(feature = "td-test")]
pub fn metrics_facts_backfill() -> String {
    v9_to_v10::keyed_backfill_statement()
}

/// The deltas' `td_mint_id`, for testing it against the application's `Id`.
#[cfg(feature = "td-test")]
pub fn mint_id_function() -> String {
    MINT_ID.to_string()
}

#[cfg(feature = "td-test")]
pub fn status_rollup_backfill() -> Vec<String> {
    let mut rolled_up = v12_to_v13::status_rollup_backfill();
    rolled_up.push(v23_to_v24::execution_status_backfill());
    rolled_up
}

/// The rung upgrading from version `target_version - 1` to `target_version`.
///
/// # Panics
///
/// Panics if no delta exists for the given target version.
pub fn get(target_version: usize) -> Vec<String> {
    match target_version {
        2 => v1_to_v2::Migration::up(),
        3 => v2_to_v3::Migration::up(),
        4 => v3_to_v4::Migration::up(),
        5 => v4_to_v5::Migration::up(),
        6 => v5_to_v6::Migration::up(),
        7 => v6_to_v7::Migration::up(),
        8 => v7_to_v8::Migration::up(),
        9 => v8_to_v9::Migration::up(),
        10 => v9_to_v10::Migration::up(),
        11 => v10_to_v11::Migration::up(),
        12 => v11_to_v12::Migration::up(),
        13 => v12_to_v13::Migration::up(),
        14 => v13_to_v14::Migration::up(),
        15 => v14_to_v15::Migration::up(),
        16 => v15_to_v16::Migration::up(),
        17 => v16_to_v17::Migration::up(),
        18 => v17_to_v18::Migration::up(),
        19 => v18_to_v19::Migration::up(),
        20 => v19_to_v20::Migration::up(),
        21 => v20_to_v21::Migration::up(),
        22 => v21_to_v22::Migration::up(),
        23 => v22_to_v23::Migration::up(),
        24 => v23_to_v24::Migration::up(),
        25 => v24_to_v25::Migration::up(),
        26 => v25_to_v26::Migration::up(),
        27 => v26_to_v27::Migration::up(),
        28 => v27_to_v28::Migration::up(),
        29 => v28_to_v29::Migration::up(),
        30 => v29_to_v30::Migration::up(),
        31 => v30_to_v31::Migration::up(),
        _ => panic!("No delta migration for version {target_version}"),
    }
}
