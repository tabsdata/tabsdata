//
// Copyright 2026 Tabsdata Inc.
//

//! Two components, each in its own database with its own server entry:
//! nothing of one lands in the other's database.

use crate::components::{
    APISERVER_COMPONENT_KEY, Component, Registry, ResolvedComponents, SchemaComponent,
    SchemaSource, ServerAdmin,
};
use crate::config::{
    ComponentConfig, DatabaseComponents, DatabaseServers, PostgresConfig, PostgresConnect, Schema,
    ServerConfig, ServerPoolConfig, ServerTarget,
};
use crate::domain::{Apiserver, DbDomain, DomainPools};
use crate::generated_sql::generated;
use crate::pool::options::pg_connect_options;
use crate::pool::{PoolKind, TdPool};
use crate::test_utils::domain;
use crate::test_utils::domain::PostgresDomain;
use crate::test_utils::test_pool_config;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::collections::BTreeMap;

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

#[derive(Debug, Clone, Copy)]
struct Ledger;

impl DbDomain for Ledger {
    const SCHEMA_KEY: &'static str = LEDGER_COMPONENT_KEY;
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

fn component(admin: &PostgresConnect, database: &str, schema: &str) -> ComponentConfig {
    ComponentConfig {
        postgres: PostgresConfig {
            password: Some("owner_pw".to_owned()),
            ..located(admin, database)
        },
        schema: Some(Schema::new(schema)),
        in_project_role: Some(format!("ip_{schema}")),
        across_projects_role: Some(format!("ap_{schema}")),
        pool: test_pool_config(),
    }
}

fn server(admin: &PostgresConnect, database: &str) -> ServerConfig {
    ServerConfig {
        postgres: PostgresConfig {
            username: Some(admin.username.clone()),
            password: Some(admin.password.clone()),
            ..located(admin, database)
        },
        pool: ServerPoolConfig::default(),
    }
}

async fn admin_of(admin: &PostgresConnect, database: &str) -> ServerAdmin {
    let mut conn = admin.clone();
    conn.options = located(admin, database);
    ServerAdmin::connect(&ServerTarget { conn, pool: None })
        .await
        .unwrap()
}

async fn run(pool: &PgPool, statement: String) {
    sqlx::raw_sql(generated(statement))
        .execute(pool)
        .await
        .unwrap();
}

async fn database_of(serving: &TdPool) -> String {
    sqlx::query_scalar("SELECT current_database()")
        .fetch_one(serving.as_ref())
        .await
        .unwrap()
}

#[td_test::domain("apiserver_postgres_internals")]
#[tokio::test]
async fn test_each_component_is_managed_and_served_in_its_own_database(
    domain_apiserver_postgres_internals: PostgresDomain,
) {
    let admin = domain::admin_base(&domain_apiserver_postgres_internals);
    let main = admin.options.database.clone().unwrap();
    let uid = td_common::id::id();
    let other = format!("tdt_{uid}");
    let (apiserver_schema, ledger_schema) = (
        Schema::new(format!("a_{uid}")),
        Schema::new(format!("l_{uid}")),
    );
    let su = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pg_connect_options(&admin))
        .await
        .unwrap();
    run(&su, format!("CREATE DATABASE \"{other}\"")).await;

    let database = DatabaseComponents::from([
        (
            APISERVER_COMPONENT_KEY.to_owned(),
            component(&admin, &main, &apiserver_schema),
        ),
        (
            LEDGER_COMPONENT_KEY.to_owned(),
            component(&admin, &other, &ledger_schema),
        ),
    ]);
    let servers = DatabaseServers::PerComponent(BTreeMap::from([
        (APISERVER_COMPONENT_KEY.to_owned(), server(&admin, &main)),
        (LEDGER_COMPONENT_KEY.to_owned(), server(&admin, &other)),
    ]));
    let components = ResolvedComponents::resolve(&Registry::new(&[], &COMPONENTS), &database)
        .unwrap()
        .administered_by(&servers)
        .unwrap();

    components
        .with_admins(async |admins| admins.provision().await)
        .await
        .unwrap();
    let resolved = components.components();
    resolved.upgrade().await.unwrap();
    resolved.seed().await.unwrap();
    resolved.check().await.unwrap();
    resolved.ping().await.unwrap();
    for status in resolved.status().await.unwrap() {
        assert!(status.current, "{} is not current", status.key);
    }

    let (in_main, in_other) = (
        admin_of(&admin, &main).await,
        admin_of(&admin, &other).await,
    );
    assert!(in_main.schema_exists(&apiserver_schema).await.unwrap());
    assert!(!in_main.schema_exists(&ledger_schema).await.unwrap());
    assert!(in_other.schema_exists(&ledger_schema).await.unwrap());
    assert!(!in_other.schema_exists(&apiserver_schema).await.unwrap());

    let pools = DomainPools::connect(resolved).await.unwrap();
    pools.check(resolved).await.unwrap();
    let apiserver = pools.get::<Apiserver>(PoolKind::Regular).unwrap();
    let ledger = pools.get::<Ledger>(PoolKind::Regular).unwrap();
    assert_eq!(database_of(apiserver).await, main);
    assert_eq!(database_of(ledger).await, other);
    pools.shutdown().await;

    components
        .with_admins(async |admins| admins.drop_components().await)
        .await
        .unwrap();
    assert!(!in_main.schema_exists(&apiserver_schema).await.unwrap());
    assert!(!in_other.schema_exists(&ledger_schema).await.unwrap());
    in_main.close().await;
    in_other.close().await;
    run(&su, format!("DROP DATABASE \"{other}\"")).await;
}
