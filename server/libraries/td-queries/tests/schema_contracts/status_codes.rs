//
// Copyright 2026 Tabsdata Inc.
//

//! td-schema spells statuses as raw codes, being below td-objects; each code
//! set it keeps must equal the enum's.

use std::collections::BTreeSet;
use std::fmt::Display;
use td_objects::types::basic::{LogicalFunctionRunStatus, PhysicalFunctionRunStatus};
use td_schema::schema::current::{ATTEMPTS_IN_FLIGHT, RUN_DISCARDED, RUN_TERMINALS};

fn codes<S: Display>(statuses: &[S]) -> BTreeSet<String> {
    statuses.iter().map(ToString::to_string).collect()
}

#[test]
fn run_terminals_match_the_enum() {
    assert_eq!(
        codes(RUN_TERMINALS),
        codes(LogicalFunctionRunStatus::TERMINAL)
    );
}

#[test]
fn run_discarded_match_the_enum() {
    assert_eq!(
        codes(RUN_DISCARDED),
        codes(LogicalFunctionRunStatus::DISCARDED)
    );
}

#[test]
fn attempts_in_flight_match_the_enum() {
    assert_eq!(
        codes(ATTEMPTS_IN_FLIGHT),
        codes(PhysicalFunctionRunStatus::IN_FLIGHT)
    );
}
