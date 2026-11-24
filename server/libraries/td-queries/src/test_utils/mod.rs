//
// Copyright 2025 Tabsdata Inc.
//

// All seed methods exposed through the `Seed<E>` handle, reached via
// `SeedEntry::seed` on any `QueryExecutor`.
pub use consistency::{assert_consistent, inconsistencies};
pub use force::{force_scd2_transition, force_transition};
pub use lock_order::assert_foreign_keys_stay_among_row_locked_tables;
pub use locked::begin_locked;
pub use metrics_facts::derive_metrics_facts;
pub use seed::{Seed, SeedEntry, Seeds, SeedsGlobals};
pub use seed_run::{SeededRun, seed_project_viewer, seed_run};
pub use status_rollup::derive_status_rollup;
pub use topology::{commit_topology_write, seed_instant, topology_write, topology_write_at};
pub use unique_keys::assert_unique_keys_are_index_backed;

mod consistency;
mod force;
mod lock_order;
mod locked;
mod metrics_facts;
pub mod probes;
mod seed;
mod seed_collection;
mod seed_execution;
mod seed_function;
mod seed_group;
mod seed_logical_function_run;
mod seed_logical_input;
mod seed_permission;
mod seed_physical_function_run;
mod seed_physical_table_data_version;
mod seed_project;
mod seed_role;
mod seed_run;
mod seed_system_tables;
mod seed_transaction;
mod seed_user;
mod seed_user_role;
mod seed_worker;
mod status_rollup;
mod topology;
mod unique_keys;
