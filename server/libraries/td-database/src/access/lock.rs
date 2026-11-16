//
// Copyright 2026 Tabsdata Inc.
//

//! What a write unit locks before it begins, and what holding it lets the
//! unit decide from. A unit decides only from what it holds.
//!
//! A project's lock ([`ProjectLock`]) is a coarse-grained lock over the
//! project's run state and every versioned relation: taken before `BEGIN`,
//! exclusively, by the units that decide over those rows, so every statement
//! of the unit reads what the one before it committed.
//! It is the rows' only writer while it holds, so the lock, not the
//! database, keeps still what it reads. That makes the lock part of the
//! unit's correctness, not of its speed: a locked unit must hold its project
//! exclusively wherever the server runs.
//!
//! Every other relation is guarded by row locks ([`RowLocks`]): a write
//! unit, holding a project or not, decides on such rows only once it locks
//! them with `for_update()`; locks wait for each other and the rows are
//! seen as they are once the wait ends. Whatever else it reads of them it
//! does not hold, and nothing it writes rests on that.
//!
//! Every write unit is `READ COMMITTED`, so the database never refuses one
//! for what another changed (no serialization failure): what a unit decides
//! from is kept still by what it holds. Decisions on absence or on a set
//! are left to constraints: a unique index, a foreign key, or a parent row
//! held, which makes its children's inserts wait. Units take row locks in
//! one order (parent tables first, rows by primary key), so they cannot
//! deadlock.
//!
//! What a unit holds is part of its connection's type, `RW<L>`; work that
//! needs the project's lock asks for it with [`Holds`].
//!
//! Who keeps the locks is a [`Locker`]: [`InProcessLocker`] queues the
//! units of one server process, fairly and holding no connection while they
//! wait. Each unit then holds its project in the database too, as its first
//! statement, which is what a unit of another process waits on.

use crate::access::failure::timed_out_sql;
use crate::access::sealed::Sealed;
use crate::access::telemetry::Unit;
use crate::access::{DbPool, GatedConnection, InProject, RW, ServiceDbError, WriteMode};
use crate::connection::PgConnectionExt;
use crate::domain::{DbDomain, ScopedBy};
use crate::pool::ServingPool;
use futures_util::future::BoxFuture;
use sqlx::PgConnection;
use std::panic::Location;
use std::time::Duration;
use td_error::TdError;

pub use crate::access::in_process::InProcessLocker;

/// What a write unit holds: nothing ([`Unlocked`]) or its project
/// exclusively ([`ProjectLock`]).
pub trait LockKind: Sealed + Send + Sync + 'static {
    const LOCKS: bool;
}

pub struct Unlocked;
pub struct ProjectLock;

impl Sealed for Unlocked {}

impl LockKind for Unlocked {
    const LOCKS: bool = false;
}

impl Sealed for ProjectLock {}

impl LockKind for ProjectLock {
    const LOCKS: bool = true;
}

/// What keeps a relation's rows still while a unit decides from them: the
/// lock of the project they belong to ([`ProjectLock`]), or a lock on each
/// row, taken by the unit that decides on it ([`RowLocks`]). Every DAO
/// names one.
pub trait Guard: Sealed + Send + Sync + 'static {
    /// Whether writes lock rows that units take one by one, so a statement
    /// writing several of them must take them in primary-key order.
    const ROW_LOCKED: bool;
}

/// Each row is decided on alone, by the unit that locks it.
pub struct RowLocks;

impl Sealed for RowLocks {}

impl Guard for ProjectLock {
    const ROW_LOCKED: bool = false;
}

impl Guard for RowLocks {
    const ROW_LOCKED: bool = true;
}

/// Work that must run under `K`'s lock asks its connection for it.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not hold the lock `{K}` needs",
    note = "open the unit with `lock_project()` before `begin`"
)]
pub trait Holds<K: LockKind>: WriteMode {}

/// The locks a unit holds until it ends; dropping it releases them.
#[derive(Default)]
pub struct LockGuard(Option<Box<dyn Send + Sync>>);

impl LockGuard {
    pub fn new(guard: impl Send + Sync + 'static) -> Self {
        Self(Some(Box::new(guard)))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_none()
    }
}

/// A project's lock in one component. Built only from the domain a unit opens
/// on and the project its scope is bound to, so a unit locks the project it
/// is scoped to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProjectLockKey(String);

impl ProjectLockKey {
    pub(crate) fn of<D: DbDomain>(project: &str) -> Self {
        Self::in_component(D::SCHEMA_KEY, project)
    }

    pub(crate) fn in_component(component: &str, project: &str) -> Self {
        Self(format!("project_lock:{component}:{project}"))
    }

    /// Holds the project in the database until `conn`'s transaction ends, as
    /// its first statement: the unit already holds it in this process, so
    /// this waits only for a unit of another process, which the in-process
    /// lock cannot see.
    pub(crate) async fn hold_in(&self, conn: &mut PgConnection) -> Result<(), ServiceDbError> {
        conn.advisory_xact_lock_text(&self.0)
            .await
            .map_err(|error| {
                if timed_out_sql(&error) {
                    ServiceDbError::LockBusy
                } else {
                    ServiceDbError::begin_failed(error)
                }
            })?;
        Ok(())
    }
}

/// Keeps the project locks of a component's units. Waits queue fairly, hold
/// no connection, and give up after `within`, holding nothing.
pub trait Locker: Send + Sync + 'static {
    fn take<'a>(
        &'a self,
        key: &'a ProjectLockKey,
        within: Duration,
    ) -> BoxFuture<'a, Option<LockGuard>>;
}

impl<D: ScopedBy<InProject>, P: ServingPool> DbPool<InProject, P, D> {
    /// The project's lock, exclusively: the unit runs alone among the
    /// project's locked units, reads what the one before it committed, and
    /// its instant follows that one's. For every unit that writes the
    /// project's rows. The lock, not the database, keeps still what it
    /// decides from, so it must be the project's only writer of the rows it
    /// decides on.
    #[track_caller]
    pub fn lock_project(&self) -> Locking<'_, D, P> {
        Locking {
            db: self,
            unit: Location::caller(),
        }
    }
}

/// A project-exclusive unit to open once it holds its lock, from
/// [`DbPool::lock_project`].
#[must_use = "nothing is locked until the unit begins"]
pub struct Locking<'a, D: ScopedBy<InProject>, P: ServingPool> {
    db: &'a DbPool<InProject, P, D>,
    unit: &'static Location<'static>,
}

impl<D: ScopedBy<InProject>, P: ServingPool> Locking<'_, D, P> {
    /// [`begin`](DbPool::begin), holding the lock from before it begins
    /// until it ends.
    pub async fn begin(self) -> Result<GatedConnection<RW<ProjectLock>, InProject, D>, TdError> {
        self.db.open(Unit::At(self.unit)).await
    }
}
