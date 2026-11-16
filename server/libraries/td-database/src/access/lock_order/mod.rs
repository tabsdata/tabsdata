//
// Copyright 2026 Tabsdata Inc.
//

//! The one order every unit takes row locks in: tables by rank (a table's
//! depth under the tables its foreign keys reference, read from the schema
//! once per pool), then by name; rows within a statement by primary key,
//! which the query layer renders. Two units that follow it cannot deadlock
//! on row locks.
//!
//! The order is checked only in a build with the `debug-lock` feature, which
//! every test build has: there a unit that breaks it fails on its own,
//! single-threaded, in any test that runs it. Without the feature nothing
//! is read, kept or checked.

#[cfg(any(test, feature = "debug-lock"))]
mod checked;
#[cfg(not(any(test, feature = "debug-lock")))]
mod unchecked;

#[cfg(any(test, feature = "debug-lock"))]
pub use checked::{LockOrder, LockRanks, SharedLockRanks};
#[cfg(not(any(test, feature = "debug-lock")))]
pub use unchecked::{LockOrder, SharedLockRanks};

/// What a statement does to the rows it locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Locks {
    /// A locking read or an update.
    Rows,
    /// An insert, which key-share locks the parent rows its foreign keys
    /// reference.
    Insert,
    /// A delete, which also deletes, and so locks, the rows of every table
    /// whose foreign key to it cascades.
    Delete,
}
