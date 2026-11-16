//
// Copyright 2026 Tabsdata Inc.
//

//! Every test isolates on its own uniquely named schema of a tdd-provisioned
//! domain's database. The schema is owned by the superuser and the RLS roles
//! are shared, so a test touches no cluster-global catalog and tests
//! provision in parallel.
//!
//! Test builds make the cross-project role the session role of a serving
//! pool, so RLS confines nothing by default: use `db.scoped(p)` or a service
//! to enforce it for a query.

use crate::components::{SchemaComponent, SchemaOwner};
use crate::config::{ComponentTarget, PostgresConnect, RlsRoles, Schema, ServerTarget};
use crate::pool::TdPool;
#[cfg(test)]
use crate::test_utils::TestDb;
#[cfg(test)]
use crate::test_utils::domain;
use crate::test_utils::test_pool_config;
use crate::test_utils::{MultiTestDb, TestDbCleanup};

/// Unique across tests, processes and runs, so a crashed test's leftover never
/// collides.
fn unique_schema(index: usize) -> String {
    format!("tdt_{}_{index}", td_common::id::id())
}

/// Shared by every test schema: a test's schema is unique, its roles need not
/// be.
pub(crate) fn test_rls_roles() -> RlsRoles {
    RlsRoles {
        in_project: "tdt_in_project".to_string(),
        across_projects: "tdt_across_projects".to_string(),
    }
}

/// The superuser owns the schema, so it is also the login of the owner and
/// serving pools.
pub(crate) fn schema_target(admin: &PostgresConnect, schema: &str) -> ComponentTarget {
    ComponentTarget {
        conn: admin.clone(),
        schema: Schema::new(schema),
        roles: test_rls_roles(),
        pool: test_pool_config(),
    }
}

fn server_target(admin: &PostgresConnect) -> ServerTarget {
    ServerTarget {
        conn: admin.clone(),
        pool: test_pool_config().admin,
    }
}

async fn provision_schema(
    admin_connect: &PostgresConnect,
    index: usize,
) -> (String, ComponentTarget, SchemaOwner) {
    let schema = unique_schema(index);
    let config = schema_target(admin_connect, &schema);
    let owner = SchemaOwner::connect(&config).await.expect("owner pool");
    owner
        .ensure_own_rls_roles()
        .await
        .expect("create RLS roles");
    owner.create_own_schema().await.expect("create test schema");
    owner
        .grant_rls_roles_schema_usage()
        .await
        .expect("grant RLS roles schema usage");
    (schema, config, owner)
}

/// Left un-upgraded: td-database's own tests apply the schema themselves.
#[cfg(test)]
pub(crate) async fn pool(internals: &domain::PostgresDomain) -> TestDb {
    let admin_connect = domain::admin_base(internals);
    let (schema, config, owner) = provision_schema(&admin_connect, 0).await;
    let serving = TdPool::connect(&config).await.expect("postgres test pool");

    TestDb {
        serving,
        owner,
        schema: Schema::new(&schema),
        cleanup: TestDbCleanup::PostgresSchemas {
            admin: Box::new(server_target(&admin_connect)),
            schemas: vec![schema],
        },
    }
}

/// One upgraded schema and serving pool per component, in request order, on
/// the server `admin_connect` names.
pub async fn pools(
    admin_connect: PostgresConnect,
    components: &[&'static dyn SchemaComponent],
) -> MultiTestDb {
    let mut serving = Vec::with_capacity(components.len());
    let mut schemas = Vec::with_capacity(components.len());
    for (index, component) in components.iter().enumerate() {
        let (schema, config, owner) = provision_schema(&admin_connect, index).await;
        owner.upgrade(*component).await.expect("upgrade component");
        owner
            .grant_rls_roles_maintain()
            .await
            .expect("grant app role MAINTAIN");
        owner.close().await;

        serving.push(
            TdPool::connect(&config)
                .await
                .expect("postgres serving pool"),
        );
        schemas.push(schema);
    }

    MultiTestDb {
        serving,
        cleanup: TestDbCleanup::PostgresSchemas {
            admin: Box::new(server_target(&admin_connect)),
            schemas,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components::{ApiserverComponent, SchemaSource};
    use crate::generated_sql::generated;
    use crate::test_utils::domain::PostgresDomain;

    struct DummySource;
    impl SchemaSource for DummySource {
        fn current_version(&self) -> usize {
            1
        }
        fn tables(&self) -> Vec<String> {
            vec!["CREATE TABLE IF NOT EXISTS dummy_kv (k TEXT PRIMARY KEY)".to_string()]
        }
    }

    struct DummyComponent;
    impl SchemaComponent for DummyComponent {
        fn key(&self) -> &'static str {
            "dummy"
        }
        fn schema_source(&self) -> &'static dyn SchemaSource {
            &DummySource
        }
    }

    async fn count(pool: &TdPool, sql: impl Into<String>) -> i64 {
        sqlx::query_scalar(generated(sql.into()))
            .fetch_one(pool.as_ref())
            .await
            .unwrap()
    }

    #[td_test::domain("apiserver_postgres_internals")]
    #[tokio::test]
    async fn pools_provisions_each_component_on_its_own_schema(
        domain_apiserver_postgres_internals: PostgresDomain,
    ) {
        let db = pools(
            domain::admin_base(&domain_apiserver_postgres_internals),
            &[&ApiserverComponent, &DummyComponent],
        )
        .await;
        assert_eq!(db.serving.len(), 2);

        let admins = count(
            &db.serving[0],
            "SELECT count(*) FROM users WHERE name = 'admin'",
        )
        .await;
        assert_eq!(admins, 1, "apiserver schema provisioned + seeded");

        let rows = count(&db.serving[1], "SELECT count(*) FROM dummy_kv").await;
        assert_eq!(rows, 0, "dummy schema provisioned with its table");

        let MultiTestDb { serving, cleanup } = db;
        drop(serving);
        cleanup.run().await;
    }
}
