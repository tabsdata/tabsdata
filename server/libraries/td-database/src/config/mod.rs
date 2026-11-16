//
// Copyright 2026 Tabsdata Inc.
//

//! Database connection configuration.
//!
//! * [`PostgresConfig`] is the connect-options surface, held under each
//!   entry's `postgres:` key.
//! * [`PoolsConfig`] holds the per-mode sqlx pool settings, under the `pool:` key.
//! * [`ComponentConfig`] is one named connection; [`DatabaseComponents`] (the
//!   `database:` section) is a plain map of them, one per registry component.
//! * [`ServerConfig`] is one `database_server:` entry: the privileged login
//!   that administers a component, read only by `td_dbmanager`;
//!   [`DatabaseServers`] (the section) is one entry shared by every
//!   component, or one per component.
//! * `ComponentTarget` and `ServerTarget` are the resolved targets
//!   [`crate::pool::connect`] opens pools on.
//!
//! Declarative types only: connecting lives in [`crate::pool::connect`],
//! running the managed server in [`crate::server`], and resolving components
//! against the registry in [`crate::components`].

mod logging;
pub(crate) mod schema;

pub(crate) mod postgres;

mod component;
mod pool;
mod server;
mod target;

pub use postgres::{PgSslModeConfig, PostgresConfig};
pub use schema::Schema;

pub use component::{ComponentConfig, DatabaseComponents, EMBEDDED_CREDENTIAL};
pub(crate) use logging::StatementLogConfig;
pub use pool::{PoolConfig, PoolsConfig};
pub use server::{DatabaseServers, ServerConfig, ServerPoolConfig};
pub(crate) use target::{ComponentTarget, ServerTarget};
pub use target::{PostgresConnect, RlsRoles};
