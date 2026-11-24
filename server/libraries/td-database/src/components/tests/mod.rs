//
// Copyright 2026 Tabsdata Inc.
//

//! Integration tests for applying and checking the apiserver schema through the
//! real [`ApiserverComponent`](crate::components::ApiserverComponent) +
//! [`TestDb`](crate::test_utils::TestDb), grouped by concern:
//!
//! * [`delta_data`] — deltas that migrate data, over real rows.
//! * [`seeded`] — the bootstrap-seeded data (users, roles, permissions).
//! * [`structure`] — the live schema's table/view/index inventory + version
//!   and edition gates.
//! * [`scd2`] — the SCD2 close-out trigger's runtime behavior (postgres
//!   only).
//! * [`rls`] — td-database's row-level-security machinery once the schema is
//!   applied (postgres only).
//! * [`provisioning`] — [`ServerAdmin::provision`](crate::components::ServerAdmin)
//!   as a non-superuser `CREATEROLE` admin (postgres only).
//! * [`create_preconditions`] — `create` refusing an already-provisioned
//!   database (postgres only).
//! * [`extensions`] — listing, adding and removing the optional extensions
//!   (postgres only).
//! * [`scoped_pools`] — every management pool is closed after its phase.
//! * [`two_databases`] — two components, each in its own database.
//! * [`legacy_roles`] — retiring the roles earlier releases shared.
//!
//! This module holds the shared query helpers; the submodules reach them via
//! `super::`.

mod create_preconditions;
mod delta_data;
mod extensions;
mod legacy_roles;
mod migration;
mod provisioning;
mod rls;
mod scd2;
mod scoped_pools;
mod seeded;
mod shared_schema;
mod structure;
mod topology_tables;
mod trigger_repair;
mod two_databases;
mod v13_backfills;
mod v14_backfills;
mod v15_repairs;
mod v16_backfills;
mod v17_backfills;
mod v17_repairs;
mod v19_backfills;
mod v20_instance_id;
mod v29_backfills;
use crate::generated_sql::generated;
use crate::pool::TdPool;
use crate::test_utils::TestDb;

/// Run a catalog query returning a single text column. Straight on the pool:
/// a transaction dropped without being ended keeps its locks until the pool
/// closes, which is after the teardown that waits for them.
async fn scalars(db: &TdPool, sql: impl Into<String>) -> Vec<String> {
    sqlx::query_scalar(generated(sql.into()))
        .fetch_all(db.as_ref())
        .await
        .unwrap()
}

/// Fetch one text column, binding `args` as `$1`, `$2`, … .
async fn fetch_text(db: &TdPool, sql: impl Into<String>, args: &[&str]) -> String {
    let mut query = sqlx::query_scalar(generated(sql.into()));
    for arg in args {
        query = query.bind(*arg);
    }
    query.fetch_one(db.as_ref()).await.unwrap()
}

/// `SELECT count(*)` off `table`.
async fn count_rows(db: &TdPool, table: &str) -> i64 {
    sqlx::query_scalar(generated(format!("SELECT count(*) FROM {table}")))
        .fetch_one(db.as_ref())
        .await
        .unwrap()
}

/// A logical id as the schema stores it in text form: the padded
/// `<KEY><YYYYMMDD>-<COUNTER>` an archived version wrote.
fn logical(key: &str, counter: usize) -> String {
    format!("{key}20260101-{counter:010}")
}

/// The same id as the current schema holds it: the `<YYYYMMDD><COUNTER>` `i64`.
fn at_rest(counter: usize) -> String {
    format!("20260101{counter:010}")
}

/// Run a statement for its effect, committing it.
async fn execute(db: &TdPool, sql: impl Into<String>) {
    let mut conn = db.begin().await.unwrap();
    sqlx::query(generated(sql.into()))
        .execute(&mut *conn)
        .await
        .unwrap();
    conn.commit().await.unwrap();
}

/// Lists this schema's user-defined tables.
async fn schema_table_names(db: &TdPool) -> Vec<String> {
    let sql = "SELECT table_name FROM information_schema.tables \
         WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' \
         ORDER BY table_name";
    let mut names = scalars(db, sql).await;
    names.sort();
    names
}

async fn schema_view_names(db: &TdPool) -> Vec<String> {
    let sql = "SELECT table_name FROM information_schema.views \
         WHERE table_schema = current_schema() ORDER BY table_name";
    let mut names = scalars(db, sql).await;
    names.sort();
    names
}

/// User-defined indexes only, filtering out the constraint-backing ones.
async fn schema_index_names(db: &TdPool) -> Vec<String> {
    let sql = "SELECT indexname FROM pg_indexes \
         WHERE schemaname = current_schema() \
           AND indexname NOT LIKE '%_pkey' \
           AND indexname NOT LIKE '%_key' \
         ORDER BY indexname";
    let mut names = scalars(db, sql).await;
    names.sort();
    names
}

async fn schema_db_version(db: &TestDb) -> String {
    fetch_text(
        &db.serving,
        "SELECT value FROM tabsdata_system WHERE name = $1",
        &["db_version"],
    )
    .await
}

/// The schema a component is mounted on decouples from its registry key:
/// with no `schema:` on its entry it is `<database>_<key>`, and an explicit
/// `schema:` mounts the same content on any schema.
#[test]
fn component_schema_override_resolves() {
    use crate::config::ComponentConfig;

    let schema = |yaml: &str| {
        serde_yaml::from_str::<ComponentConfig>(yaml)
            .unwrap()
            .schema("apiserver")
            .unwrap()
    };

    let yaml = "
postgres:
  host: localhost
  port: 7432
  database: tenant_a
";
    assert_eq!(schema(yaml).as_str(), "tenant_a_apiserver");

    let yaml = "
postgres:
  host: localhost
  port: 7432
  database: tenant_a
schema: tenant_a_main
";
    assert_eq!(schema(yaml).as_str(), "tenant_a_main");
}

/// Credential semantics of the serving config: explicit values pass through,
/// `${embedded}` on the username is rejected, an absent password is a
/// resolution error (the resolved config requires credentials), and
/// `${embedded}` on the password reads the persisted owner file (hard error
/// when it cannot resolve).
#[cfg(feature = "embedded-postgres")]
#[test]
fn serving_config_credential_semantics() {
    use crate::components::{Registry, ResolvedComponents};
    use crate::config::{ComponentTarget, DatabaseComponents};
    use crate::error::DbError;

    let serving_config = |database: DatabaseComponents| {
        ResolvedComponents::resolve(&Registry::new(&[], &[]), &database)?
            .get("apiserver")?
            .target()
    };
    let parse = |extra: &str| -> DatabaseComponents {
        serde_yaml::from_str(&format!(
            "
apiserver:
  postgres:
    host: localhost
    port: 7432
    database: postgres
{extra}"
        ))
        .unwrap()
    };
    let postgres_connect =
        |config: &ComponentTarget| (config.conn.username.clone(), config.conn.password.clone());

    let config = serving_config(parse("    password: owner_secret")).unwrap();
    let (username, password) = postgres_connect(&config);
    assert_eq!(username, "postgres_apiserver");
    assert_eq!(password, "owner_secret");

    assert!(matches!(
        serving_config(parse("")),
        Err(DbError::MissingCredentials)
    ));

    assert!(matches!(
        serving_config(parse("    username: ${embedded}\n    password: x")),
        Err(DbError::EmbeddedUsernameNotAllowed)
    ));

    let base = std::env::temp_dir().join(format!("td-embedded-cred-{}", std::process::id()));
    let data_dir = base.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::write(
        base.join(".td_embedded_owner_password.postgres_apiserver"),
        "from_file",
    )
    .unwrap();
    unsafe { std::env::set_var("TD_DATABASE_DIR", &data_dir) };
    let config = serving_config(parse("    password: ${embedded}")).unwrap();
    let (_, password) = postgres_connect(&config);
    assert_eq!(password, "from_file");

    unsafe { std::env::remove_var("TD_DATABASE_DIR") };
    unsafe { std::env::remove_var("TD_URI_REPOSITORY") };
    assert!(matches!(
        serving_config(parse("    password: ${embedded}")),
        Err(DbError::MissingDatabaseDir)
    ));

    std::fs::remove_dir_all(&base).ok();
}
