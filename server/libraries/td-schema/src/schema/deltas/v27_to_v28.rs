//
// Copyright 2026 Tabsdata Inc.
//

//! A run's table data versions are unique by name as well as by table: a
//! run writes each output table of its function once, and those tables have
//! distinct names. The unique index is a derived object, rebuilt from
//! `current/` after the ladder, so the rung carries the version bump alone.

use crate::schema::render::update_db_version;
use crate::schema::version::SchemaDelta;

pub struct Migration;

impl SchemaDelta for Migration {
    const FROM_VERSION: usize = 27;
    const TO_VERSION: usize = 28;

    fn up() -> Vec<String> {
        vec![update_db_version(Self::TO_VERSION)]
    }
}
