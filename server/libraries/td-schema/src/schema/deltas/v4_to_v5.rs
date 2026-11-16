//
// Copyright 2026 Tabsdata Inc.
//

//! v4 → v5: every id column becomes `text COLLATE "C"`. Ids are fixed-width,
//! zero-padded and ASCII, so byte order is their chronological order and the
//! only thing the database default collation added was a locale comparison
//! on every index probe and sort over them.
//!
//! PostgreSQL refuses to alter a column an RLS policy reads, so the two
//! policies of each project-scoped table come off before the `ALTER` and go
//! back after it. The alter rebuilds the column's indexes and rewrites no rows.

use crate::schema::deltas::v3_to_v4::POLICED_TABLES;
use crate::schema::render::update_db_version;
use crate::schema::version::SchemaDelta;

/// Frozen at v4: every id column of every table.
const ID_COLUMNS: &[(&str, &[&str])] = &[
    ("users", &["id", "created_by_id", "modified_by_id"]),
    ("groups", &["id", "project_id", "created_by_id", "modified_by_id"]),
    ("projects", &["id", "created_by_id", "modified_by_id"]),
    ("connections", &["id", "project_id", "created_by_id", "modified_by_id"]),
    ("collections", &["id", "project_id", "created_by_id", "modified_by_id", "group_id", "connection_id"]),
    ("roles", &["id", "created_by_id", "modified_by_id", "project_id"]),
    ("users_roles", &["id", "user_id", "role_id", "added_by_id"]),
    ("sessions", &["access_token_id", "refresh_token_id", "user_id"]),
    ("permissions", &["id", "role_id", "entity_id", "granted_by_id"]),
    ("bundles", &["id", "project_id", "collection_id", "created_by_id"]),
    (
        "functions",
        &[
            "id",
            "project_id",
            "collection_id",
            "function_id",
            "stage_id",
            "bundle_id",
            "defined_by_id",
        ],
    ),
    (
        "function_patches",
        &[
            "id",
            "project_id",
            "parent_function_version_id",
            "function_id",
            "collection_id",
            "bundle_id",
            "defined_by_id",
        ],
    ),
    (
        "tables",
        &[
            "id",
            "project_id",
            "collection_id",
            "table_id",
            "function_id",
            "function_version_id",
            "defined_by_id",
        ],
    ),
    (
        "dependencies",
        &[
            "id",
            "project_id",
            "collection_id",
            "dependency_id",
            "function_id",
            "table_collection_id",
            "table_function_id",
            "table_id",
            "defined_by_id",
        ],
    ),
    (
        "triggers",
        &[
            "id",
            "project_id",
            "collection_id",
            "trigger_id",
            "function_id",
            "trigger_by_collection_id",
            "trigger_by_function_id",
            "trigger_by_table_id",
            "defined_by_id",
        ],
    ),
    (
        "executions",
        &[
            "id",
            "project_id",
            "collection_id",
            "function_version_id",
            "triggered_by_id",
            "function_id",
        ],
    ),
    ("transactions", &["id", "project_id", "collection_id", "execution_id", "triggered_by_id", "group_id"]),
    (
        "logical_function_runs",
        &[
            "id",
            "project_id",
            "collection_id",
            "execution_id",
            "transaction_id",
            "function_id",
            "function_version_id",
            "triggered_by_id",
            "group_id",
        ],
    ),
    (
        "logical_table_data_versions",
        &[
            "id",
            "project_id",
            "collection_id",
            "execution_id",
            "transaction_id",
            "table_id",
            "producer_logical_function_run_id",
            "triggered_by_id",
            "group_id",
        ],
    ),
    (
        "physical_function_runs",
        &[
            "id",
            "project_id",
            "collection_id",
            "function_version_id",
            "function_version_patch_id",
            "execution_id",
            "transaction_id",
            "triggered_by_id",
            "function_id",
            "logical_function_run_id",
        ],
    ),
    (
        "physical_table_data_versions",
        &[
            "id",
            "project_id",
            "collection_id",
            "table_id",
            "table_version_id",
            "function_version_id",
            "function_version_patch_id",
            "execution_id",
            "transaction_id",
            "physical_function_run_id",
            "with_data_table_data_version_id",
            "logical_table_data_version_id",
        ],
    ),
    (
        "table_partitions",
        &[
            "id",
            "project_id",
            "collection_id",
            "table_id",
            "table_version_id",
            "function_version_id",
            "table_data_version_id",
        ],
    ),
    (
        "workers",
        &[
            "id",
            "project_id",
            "collection_id",
            "execution_id",
            "transaction_id",
            "function_version_id",
            "physical_function_run_id",
        ],
    ),
    (
        "logical_function_run_inputs",
        &[
            "id",
            "project_id",
            "collection_id",
            "execution_id",
            "transaction_id",
            "logical_function_run_id",
            "requirement_logical_table_data_version_id",
        ],
    ),
];

const ID_COLLATION: &str = "COLLATE \"C\"";
const TENANT_PREDICATE: &str = "project_id = current_setting('app.project_id', true)";
const ACROSS_PROJECTS_ROLE: &str = "td_across_projects";

pub struct Migration;

impl SchemaDelta for Migration {
    const FROM_VERSION: usize = 4;
    const TO_VERSION: usize = 5;

    fn up() -> Vec<String> {
        let mut out = Vec::new();
        for table in POLICED_TABLES {
            out.push(format!("DROP POLICY project_isolation ON {table}"));
            out.push(format!("DROP POLICY across_projects ON {table}"));
        }
        for (table, columns) in ID_COLUMNS {
            let alters: Vec<String> = columns.iter().map(|c| format!(r#"ALTER COLUMN "{c}" TYPE text {ID_COLLATION}"#)).collect();
            out.push(format!(r#"ALTER TABLE "{table}" {}"#, alters.join(", ")));
        }
        for table in POLICED_TABLES {
            out.push(format!("CREATE POLICY project_isolation ON {table} USING ({TENANT_PREDICATE}) WITH CHECK ({TENANT_PREDICATE})"));
            out.push(format!("CREATE POLICY across_projects ON {table} TO {ACROSS_PROJECTS_ROLE} USING (true) WITH CHECK (true)"));
        }
        out.push(update_db_version(Self::TO_VERSION));
        out
    }
}
