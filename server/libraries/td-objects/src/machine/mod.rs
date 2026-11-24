//
// Copyright 2026 Tabsdata Inc.
//

//! The status machines of runs, attempts and workers: each is a list of named
//! events, the single source of truth for the status changes it admits.
//! Production writes go through the `td-queries` status doors, which enforce
//! each event at runtime and key every write on the status read.

mod attempt;
mod run;
mod worker;

/// One cause of a status change: a row in any of `from` moves to `to`. A
/// machine is its list of events; the changes it admits are theirs, and a
/// writer applies an event to rows it read in one of `from`, keyed on the
/// status it read, so a row another unit moved first is not written.
#[derive(Debug, PartialEq)]
pub struct Event<S: 'static> {
    pub name: &'static str,
    pub from: &'static [S],
    pub to: S,
}

impl<S: Copy + Eq> Event<S> {
    pub fn admits(&self, status: &S) -> bool {
        self.from.contains(status)
    }

    /// Whether a row in `status` may be written by this event: one it
    /// admits, or one already where it leads, which is written again.
    pub fn accepts(&self, status: &S) -> bool {
        *status == self.to || self.admits(status)
    }
}

#[cfg(feature = "test-utils")]
pub(crate) fn pairs_of<S: Copy + Eq>(events: &[&Event<S>]) -> Vec<(S, S)> {
    let mut pairs = Vec::new();
    for event in events {
        for from in event.from {
            if *from != event.to && !pairs.contains(&(*from, event.to)) {
                pairs.push((*from, event.to));
            }
        }
    }
    pairs
}
