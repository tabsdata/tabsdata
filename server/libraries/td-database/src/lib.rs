//
// Copyright 2025 Tabsdata Inc.
//

//! Tabsdata database layer:
//!
//! * [`config`] — what a deployment writes: the `database:` components map,
//!   where each component says where it lives, and the `database_server:`
//!   section, the privileged logins that administer them.
//! * [`server`] — runs the managed PostgreSQL server behind `database_server:`.
//! * [`components`] — provisions, upgrades and checks the registry schema
//!   components under `database:`, and opens the application's serving pools.
//! * [`pool`] / [`domain`] / [`connection`] — the serving runtime.
//! * [`access`] — what service bodies hold: scoped, grant-gated connections.

pub mod access;
pub mod components;
pub mod config;
pub mod connection;
pub mod domain;
pub mod error;
mod generated_sql;
pub mod pool;
pub mod sea_query;
pub mod server;

#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
