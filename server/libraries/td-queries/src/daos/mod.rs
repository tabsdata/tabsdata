//
// Copyright 2026 Tabsdata Inc.
//

//! DAO-specific query handles, one module per entity cluster, each opened by
//! its own [`Queries`](crate::Queries) method.

pub mod connection_catalog;
pub mod dependency;
pub mod execution;
pub mod function_runs;
pub mod metrics;
pub mod projects;
pub mod session;
pub(crate) mod status_rollup;
pub mod table_data_versions;
pub mod tags;
pub mod topology;
pub mod workers;
