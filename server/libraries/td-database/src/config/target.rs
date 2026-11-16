//
// Copyright 2026 Tabsdata Inc.
//

//! What [`crate::pool::connect`] opens pools on, resolved from
//! [`ComponentConfig`](super::ComponentConfig) and
//! [`ServerConfig`](super::ServerConfig). Never deserialized: the
//! credentials here are resolved, not written by a deployment.

use super::PostgresConfig;
use super::Schema;
use super::pool::{PoolConfig, PoolsConfig};

#[derive(Debug, Clone)]
pub struct PostgresConnect {
    pub options: PostgresConfig,
    pub username: String,
    pub password: String,
}

#[derive(Debug, Clone)]
pub struct ComponentTarget {
    pub conn: PostgresConnect,
    /// Pinned as every connection's `search_path`: no `public` default.
    pub schema: Schema,
    pub roles: RlsRoles,
    pub pool: PoolsConfig,
}

#[derive(Debug, Clone)]
pub struct ServerTarget {
    pub conn: PostgresConnect,
    /// `None` is a single connection.
    pub pool: Option<PoolConfig>,
}

/// Provisioning and serving must resolve the same pair, or `SET ROLE` targets
/// a role that was never created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RlsRoles {
    /// The session role of every serving connection.
    pub in_project: String,
    /// Member of [`ACROSS_PROJECTS_ROLE`](td_schema::ACROSS_PROJECTS_ROLE),
    /// which the tenant role must never be.
    pub across_projects: String,
}
