//
// Copyright 2026 Tabsdata Inc.
//

//! The executor/DAO pairings a signature takes: `Serves` for any query,
//! `Writes` and `WritesTo` for a write. The DAO side of each pairing is a marker `#[dao]` emits
//! (`ReachableFrom`, `WritableFrom`).
//!
//! The whole surface hangs off [`Queries`](crate::Queries),
//! blanket-implemented for every [`QueryExecutor`], so a caller imports
//! exactly one trait. A handle's methods take an executor that [`Serves`] a relation
//! they read, so a handle on the wrong domain, or a policed relation read
//! with no project, does not compile.

use sqlx::PgPool;
use ta_objects::Dao;
use ta_objects::InsertableFrom;
use ta_objects::ReachableFrom;
use ta_objects::WritableFrom;
#[cfg(feature = "td-test")]
use td_database::access::ProjectKey;
use td_database::access::{DbScope, WriteMode};
use td_database::domain::Domained;
use td_database::pool::TdPool;
#[cfg(feature = "td-test")]
use td_database::pool::scoped::Scoped;
use td_database::sea_query::executor::SeaExecutor;

/// An executor a statement may consume: a borrow of a unit of work, or a
/// pool. [`Queries`](crate::Queries) hangs off these alone, so a method
/// called on a connection its caller owns borrows it.
pub trait QueryExecutor: SeaExecutor {}

impl<E: SeaExecutor> QueryExecutor for &mut E {}

impl QueryExecutor for &TdPool {}

impl QueryExecutor for &PgPool {}

#[cfg(feature = "td-test")]
impl<P: ProjectKey> QueryExecutor for &Scoped<&TdPool, P> {}

/// The executor/DAO pairing, as one bound: this executor opens on `D`'s
/// database domain, and its RLS scope can see `D`'s rows. Naming it once
/// means the next rule about which executors may touch which relations
/// lands in one place rather than in every signature. The scope's reach is
/// a bound on the executor itself, so a borrow of an executor serves
/// whatever it does.
pub trait Serves<D: Dao>: SeaExecutor + Domained<Domain = D::Db, Scope: Reaches<D>> {}

impl<E, D> Serves<D> for E
where
    D: Dao,
    E: SeaExecutor + Domained<Domain = D::Db, Scope: Reaches<D>>,
{
}

/// A scope whose units see `D`'s rows: [`ReachableFrom`] from the scope's
/// side.
pub trait Reaches<D: Dao> {}

impl<S: DbScope, D: Dao + ReachableFrom<S>> Reaches<D> for S {}

/// An executor whose unit of work can be committed. Every write requires
/// it, so a read-only connection has no write to reach; the row locks of
/// `for_update()` take it too, which Postgres refuses in a read-only
/// transaction.
pub trait Writes: SeaExecutor + Domained<Mode: WriteMode> {}

impl<E: SeaExecutor + Domained<Mode: WriteMode>> Writes for E {}

/// The executor/DAO pairing for a write: this executor [`Serves`] `D`, can
/// commit, and its unit holds what writing `D` needs. Run state needs the project's lock
/// ([`WritableFrom`]); the rest needs only a write mode.
pub trait WritesTo<D: Dao>: Writes + Serves<D> + Domained<Mode: Permits<D>> {}

impl<E, D> WritesTo<D> for E
where
    D: Dao,
    E: Writes + Serves<D> + Domained<Mode: Permits<D>>,
{
}

/// A mode whose units may write `D`: [`WritableFrom`] from the mode's side.
pub trait Permits<D: Dao> {}

impl<M: WriteMode, D: Dao + WritableFrom<M>> Permits<D> for M {}

/// The executor/DAO pairing for an insert: [`WritesTo`], from a scope that
/// may create `D`'s rows — a project's only from inside it.
pub trait Inserts<D: Dao>: WritesTo<D> + Domained<Scope: Admits<D>> {}

impl<E, D> Inserts<D> for E
where
    D: Dao,
    E: WritesTo<D> + Domained<Scope: Admits<D>>,
{
}

/// A scope whose units may create `D`'s rows: [`InsertableFrom`] from the
/// scope's side.
pub trait Admits<D: Dao> {}

impl<S: DbScope, D: Dao + InsertableFrom<S>> Admits<D> for S {}
