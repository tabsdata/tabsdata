//
// Copyright 2026 Tabsdata Inc.
//

//! The install of every previous schema version, frozen as the SQL it ran.
//!
//! `vN.sql` is `current/snapshots/postgres.sql` as it stood while `current/`
//! was version N: what a database installed at that version holds. Archives
//! only seed the migration tests, `archive(N) + deltas ≡ current`, so they
//! are built for tests alone.
//!
//! ## Archiving a version
//!
//! When bumping `current::VERSION` from N to N+1, before editing `current/`:
//!
//! 1. Copy `current/snapshots/postgres.sql` to `archive/vN.sql`.
//! 2. Append `include_str!("vN.sql")` to [`ARCHIVES`]: its length is tied to
//!    `current::VERSION`, so the bump does not compile until you do.
//!
//! An archive is never edited afterwards. See the project README for the
//! full bump.

use crate::schema::current;
use crate::snapshot::{Frozen, statements};

const ARCHIVED: usize = current::VERSION - 1;

/// Every version below the current one, in ascending order.
const ARCHIVES: [&str; ARCHIVED] = [
    include_str!("v1.sql"),
    include_str!("v2.sql"),
    include_str!("v3.sql"),
    include_str!("v4.sql"),
    include_str!("v5.sql"),
    include_str!("v6.sql"),
    include_str!("v7.sql"),
    include_str!("v8.sql"),
    include_str!("v9.sql"),
    include_str!("v10.sql"),
    include_str!("v11.sql"),
    include_str!("v12.sql"),
    include_str!("v13.sql"),
    include_str!("v14.sql"),
    include_str!("v15.sql"),
    include_str!("v16.sql"),
    include_str!("v17.sql"),
    include_str!("v18.sql"),
    include_str!("v19.sql"),
    include_str!("v20.sql"),
    include_str!("v21.sql"),
    include_str!("v22.sql"),
    include_str!("v23.sql"),
    include_str!("v24.sql"),
    include_str!("v25.sql"),
    include_str!("v26.sql"),
    include_str!("v27.sql"),
    include_str!("v28.sql"),
    include_str!("v29.sql"),
    include_str!("v30.sql"),
];

/// The install of an archived version, in the order it ran its statements.
///
/// # Panics
///
/// Panics outside `1..current::VERSION`, which has no archive by construction.
pub fn at(version: usize) -> Frozen {
    Frozen {
        version,
        install: statements(ARCHIVES[version - 1]),
    }
}
