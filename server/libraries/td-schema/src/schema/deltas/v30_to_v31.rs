//
// Copyright 2026 Tabsdata Inc.
//

//! Status transitions on `logical_function_runs`, `physical_function_runs`,
//! and `workers` are enforced by the single-source-of-truth machines in
//! `td-objects::machine` and the `td-queries` status doors, so the three
//! redundant database transition triggers are dropped. Triggers are derived
//! objects rebuilt from `current/` after the ladder, so this rung carries the
//! version bump alone.

use crate::schema::render::update_db_version;
use crate::schema::version::SchemaDelta;

pub struct Migration;

impl SchemaDelta for Migration {
    const FROM_VERSION: usize = 30;
    const TO_VERSION: usize = 31;

    fn up() -> Vec<String> {
        vec![update_db_version(Self::TO_VERSION)]
    }
}
