//
// Copyright 2026 Tabsdata Inc.
//

//! The RLS roles earlier releases named after the database, which every
//! component on it shared: an upgrade takes back what each owner granted
//! them and drops the ones nothing else uses.

use crate::components::{
    APISERVER_COMPONENT_KEY, Component, Registry, ResolvedComponents, SchemaComponent, SchemaSource,
};
use crate::config::{
    ComponentConfig, DatabaseComponents, DatabaseServers, PostgresConfig, PostgresConnect, Schema,
    ServerConfig, ServerPoolConfig,
};
use crate::generated_sql::generated;
use crate::pool::options::pg_connect_options;
use crate::test_utils::domain;
use crate::test_utils::domain::PostgresDomain;
use crate::test_utils::test_pool_config;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use td_schema::ACROSS_PROJECTS_ROLE;

const LEDGER_COMPONENT_KEY: &str = "ledger";

struct LedgerSource;

impl SchemaSource for LedgerSource {
    fn current_version(&self) -> usize {
        1
    }

    fn tables(&self) -> Vec<String> {
        vec!["CREATE TABLE IF NOT EXISTS ledger_kv (k TEXT PRIMARY KEY)".to_string()]
    }
}

struct LedgerComponent;

impl SchemaComponent for LedgerComponent {
    fn key(&self) -> &'static str {
        LEDGER_COMPONENT_KEY
    }

    fn schema_source(&self) -> &'static dyn SchemaSource {
        &LedgerSource
    }
}

static LEDGER: LedgerComponent = LedgerComponent;
static COMPONENTS: [Component; 1] = [Component {
    schema: &LEDGER,
    seeders: &[],
}];

fn located(admin: &PostgresConnect, database: &str) -> PostgresConfig {
    PostgresConfig {
        database: Some(database.to_owned()),
        ..admin.options.clone()
    }
}

fn component(admin: &PostgresConnect, database: &str, schema: &Schema) -> ComponentConfig {
    ComponentConfig {
        postgres: PostgresConfig {
            password: Some("owner_pw".to_owned()),
            ..located(admin, database)
        },
        schema: Some(schema.clone()),
        in_project_role: None,
        across_projects_role: None,
        pool: test_pool_config(),
    }
}

async fn connect(admin: &PostgresConnect, database: &str) -> PgPool {
    let mut conn = admin.clone();
    conn.options = located(admin, database);
    PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pg_connect_options(&conn))
        .await
        .unwrap()
}

async fn run(pool: &PgPool, statements: &[String]) {
    for statement in statements {
        sqlx::raw_sql(generated(statement.clone()))
            .execute(pool)
            .await
            .unwrap();
    }
}

async fn role_exists(pool: &PgPool, role: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = $1)")
        .bind(role)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn reaches(pool: &PgPool, role: &str, schema: &Schema) -> bool {
    sqlx::query_scalar("SELECT has_schema_privilege($1, $2, 'USAGE')")
        .bind(role)
        .bind(schema.as_str())
        .fetch_one(pool)
        .await
        .unwrap()
}

/// What an earlier release left: the shared roles, each owner a member of
/// both, each schema granted to both.
fn legacy_grants(schema: &Schema, legacy: &[String; 2]) -> Vec<String> {
    let mut stmts = Vec::new();
    for role in legacy {
        stmts.push(format!("GRANT \"{role}\" TO \"{schema}\""));
        stmts.push(format!("GRANT USAGE ON SCHEMA \"{schema}\" TO \"{role}\""));
        stmts.push(format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA \"{schema}\" TO \"{role}\""
        ));
        stmts.push(format!(
            "ALTER DEFAULT PRIVILEGES FOR ROLE \"{schema}\" IN SCHEMA \"{schema}\" \
             GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO \"{role}\""
        ));
    }
    stmts
}

#[td_test::domain("apiserver_postgres_internals")]
#[tokio::test]
async fn test_upgrade_retires_the_roles_components_shared(
    domain_apiserver_postgres_internals: PostgresDomain,
) {
    let admin = domain::admin_base(&domain_apiserver_postgres_internals);
    let uid = td_common::id::id();
    let database = format!("tdt_{uid}");
    let (apiserver_schema, ledger_schema, foreign_schema) = (
        Schema::new(format!("a_{uid}")),
        Schema::new(format!("l_{uid}")),
        Schema::new(format!("f_{uid}")),
    );
    let legacy = [
        format!("{database}_in_project"),
        format!("{database}_across_projects"),
    ];
    let main = connect(&admin, admin.options.database.as_deref().unwrap()).await;
    run(&main, &[format!("CREATE DATABASE \"{database}\"")]).await;
    let su = connect(&admin, &database).await;

    let components = ResolvedComponents::resolve(
        &Registry::new(&[], &COMPONENTS),
        &DatabaseComponents::from([
            (
                APISERVER_COMPONENT_KEY.to_owned(),
                component(&admin, &database, &apiserver_schema),
            ),
            (
                LEDGER_COMPONENT_KEY.to_owned(),
                component(&admin, &database, &ledger_schema),
            ),
        ]),
    )
    .unwrap()
    .administered_by(&DatabaseServers::Shared(Box::new(ServerConfig {
        postgres: PostgresConfig {
            username: Some(admin.username.clone()),
            password: Some(admin.password.clone()),
            ..located(&admin, &database)
        },
        pool: ServerPoolConfig::default(),
    })))
    .unwrap();
    for resolved in components.components().iter() {
        assert_eq!(resolved.legacy_roles, legacy);
    }
    components
        .with_admins(async |admins| admins.provision().await)
        .await
        .unwrap();
    components.components().upgrade().await.unwrap();

    let mut earlier = vec![
        format!("CREATE ROLE \"{}\" NOBYPASSRLS", legacy[0]),
        format!("CREATE ROLE \"{}\" NOBYPASSRLS", legacy[1]),
        format!("GRANT \"{ACROSS_PROJECTS_ROLE}\" TO \"{}\"", legacy[1]),
        format!("CREATE SCHEMA \"{foreign_schema}\""),
        format!(
            "GRANT USAGE ON SCHEMA \"{foreign_schema}\" TO \"{}\"",
            legacy[0]
        ),
    ];
    earlier.extend(legacy_grants(&apiserver_schema, &legacy));
    earlier.extend(legacy_grants(&ledger_schema, &legacy));
    run(&su, &earlier).await;
    for schema in [&apiserver_schema, &ledger_schema] {
        assert!(reaches(&su, &legacy[0], schema).await);
    }

    components
        .with_admins(async |admins| admins.retire_legacy_roles().await)
        .await
        .unwrap();

    assert!(
        role_exists(&su, &legacy[0]).await,
        "a role another schema still grants to is kept"
    );
    assert!(!role_exists(&su, &legacy[1]).await);
    for schema in [&apiserver_schema, &ledger_schema] {
        assert!(!reaches(&su, &legacy[0], schema).await, "{schema}");
    }
    for resolved in components.components().iter() {
        assert!(reaches(&su, &resolved.roles.in_project, &resolved.schema).await);
        assert!(!reaches(&su, &resolved.roles.in_project, &foreign_schema).await);
    }
    components.components().check().await.unwrap();

    components
        .with_admins(async |admins| admins.drop_components().await)
        .await
        .unwrap();
    run(
        &su,
        &[
            format!("DROP SCHEMA \"{foreign_schema}\""),
            format!("DROP ROLE \"{}\"", legacy[0]),
        ],
    )
    .await;
    su.close().await;
    run(&main, &[format!("DROP DATABASE \"{database}\"")]).await;
}
