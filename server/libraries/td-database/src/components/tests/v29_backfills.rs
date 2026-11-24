//
// Copyright 2026 Tabsdata Inc.
//

use crate::components::ApiserverComponent;
use crate::test_utils::domain::PostgresDomain;
use crate::test_utils::postgres::pool;

use super::{execute, scalars};
use td_schema::schema::archive;

const SEED: &[&str] = &[
    "INSERT INTO projects (id, project_id, name, description, base_path, valid_from, \
       valid_to, defined_by_id) \
     VALUES ('pv0', 'p0', 'p0', '', '/p', '2026-01-01 06:00:00+00', 'infinity', 'u0')",
    "INSERT INTO groups (id, project_id, group_id, name, description, system, kind, \
       valid_from, valid_to, defined_by_id) \
     VALUES ('gv0', 'p0', 'g0', 'g0', '', false, 'R', '2026-01-01 06:00:00+00', 'infinity', \
       'u0')",
    "INSERT INTO collections (id, project_id, collection_id, name, description, group_id, \
       collection_type, valid_from, valid_to, defined_by_id) \
     VALUES ('cv0', 'p0', 'c0', 'c0', '', 'g0', 'R', '2026-01-01 06:00:00+00', 'infinity', \
       'u0')",
    "INSERT INTO project_topologies (id, project_id, valid_from, valid_to) \
     VALUES ('tv0', 'p0', '2026-01-01 06:00:00+00', 'infinity')",
];

const RUNS: &[(u32, &str, &str)] = &[(1, "S", "F"), (2, "S", "S"), (3, "S", "C"), (4, "T", "F")];

fn function(version: u32, decorator: &str) -> String {
    format!(
        "INSERT INTO functions (id, project_id, collection_id, name, description, decorator, \
           runtime_values, function_id, stage_id, stage_base_path, storage_version, bundle_id, \
           snippet, valid_from, defined_by_id, status, enabled, valid_to, function_type) \
         VALUES ({version}, 'p0', 'c0', 'f{version}', '', '{decorator}', '', 'f{version}', \
           's{version}', '/s', 'V1', 'b0', '', '2026-01-01 08:00:00+00', 'u0', 'A', true, \
           'infinity', 'R')"
    )
}

fn run(version: u32, status: &str) -> [String; 2] {
    [
        format!(
            "INSERT INTO logical_function_runs (id, project_id, collection_id, execution_id, \
               transaction_id, function_id, function_version_id, trigger, triggered_on, \
               triggered_by_id, status, group_id) \
             VALUES (3{version}, 'p0', 'c0', 10, 20, 'f{version}', {version}, 'M', \
               '2026-01-01 10:00:00+00', 'u0', '{status}', 'g0')"
        ),
        format!(
            "INSERT INTO logical_function_run_inputs (id, project_id, collection_id, \
               execution_id, transaction_id, logical_function_run_id, requirement_version_pos) \
             VALUES ('i{version}', 'p0', 'c0', 10, 20, 3{version}, 0)"
        ),
    ]
}

#[td_test::domain("apiserver_postgres_internals")]
#[tokio::test]
async fn v28_to_v29_gates_the_inputs_of_subscriber_runs_on_commit_postgres(
    domain_apiserver_postgres_internals: PostgresDomain,
) {
    let db = pool(&domain_apiserver_postgres_internals).await;
    db.owner
        .install_frozen(&archive::at(28))
        .await
        .expect("installing archive v28");
    let mut seed: Vec<String> = SEED.iter().map(|s| s.to_string()).collect();
    seed.extend(
        RUNS.iter()
            .map(|(version, decorator, _)| function(*version, decorator)),
    );
    seed.push(
        "INSERT INTO executions (id, project_id, collection_id, function_version_id, \
           function_id, triggered_on, triggered_by_id, topology_version_id) \
         VALUES (10, 'p0', 'c0', 1, 'f1', '2026-01-01 10:00:00+00', 'u0', 'tv0')"
            .to_string(),
    );
    seed.push(
        "INSERT INTO transactions (id, project_id, collection_id, execution_id, \
           transaction_by, transaction_key, triggered_on, triggered_by_id, group_id) \
         VALUES (20, 'p0', 'c0', 10, 'F', 'k', '2026-01-01 10:00:00+00', 'u0', 'g0')"
            .to_string(),
    );
    seed.extend(
        RUNS.iter()
            .flat_map(|(version, _, status)| run(*version, status)),
    );
    for stmt in seed {
        execute(&db.serving, stmt).await;
    }

    db.owner
        .upgrade(&ApiserverComponent)
        .await
        .expect("upgrading v28 -> current");

    let gates = scalars(
        &db.serving,
        "SELECT id || '=' || gate FROM logical_function_run_inputs ORDER BY id",
    )
    .await;
    assert_eq!(gates, ["i1=FC", "i2=FC", "i3=FC", "i4=FD"]);
}
