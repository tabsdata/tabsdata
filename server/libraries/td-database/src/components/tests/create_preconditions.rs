//
// Copyright 2026 Tabsdata Inc.
//

//! Provisioning refuses a database whose objects are already there: its DDL
//! is idempotent, so this is all that stands between a stray `db create` and
//! a live database.

use crate::components::{APISERVER_COMPONENT_KEY, Registry, ResolvedComponents, ServerAdmin};
use crate::config::{
    ComponentConfig, DatabaseComponents, DatabaseServers, PostgresConfig, RlsRoles, Schema,
    ServerConfig, ServerPoolConfig, ServerTarget,
};
use crate::error::DbError;
use crate::test_utils::domain;
use crate::test_utils::domain::PostgresDomain;
use crate::test_utils::test_pool_config;

pub(super) fn roles(uid: &impl std::fmt::Display) -> RlsRoles {
    RlsRoles {
        in_project: format!("ip_{uid}"),
        across_projects: format!("ap_{uid}"),
    }
}

pub(super) fn server(internals: &PostgresDomain) -> (DatabaseServers, ServerTarget) {
    let conn = domain::admin_base(internals);
    let section = DatabaseServers::Shared(Box::new(ServerConfig {
        postgres: PostgresConfig {
            username: Some(conn.username.clone()),
            password: Some(conn.password.clone()),
            ..conn.options.clone()
        },
        pool: ServerPoolConfig::default(),
    }));
    (section, ServerTarget { conn, pool: None })
}

pub(super) fn database(
    internals: &PostgresDomain,
    schema: &str,
    roles: &RlsRoles,
) -> DatabaseComponents {
    DatabaseComponents::from([(
        APISERVER_COMPONENT_KEY.to_owned(),
        ComponentConfig {
            postgres: PostgresConfig {
                password: Some("owner_pw".to_owned()),
                ..domain::admin_base(internals).options
            },
            schema: Some(Schema::new(schema)),
            in_project_role: Some(roles.in_project.clone()),
            across_projects_role: Some(roles.across_projects.clone()),
            pool: test_pool_config(),
        },
    )])
}

#[td_test::domain("apiserver_postgres_internals")]
#[tokio::test]
async fn test_provision_refuses_an_already_provisioned_component(
    domain_apiserver_postgres_internals: PostgresDomain,
) {
    let uid = td_common::id::id();
    let schema = Schema::new(format!("own_{uid}"));
    let roles = roles(&uid);
    let database = database(&domain_apiserver_postgres_internals, &schema, &roles);
    let (section, target) = server(&domain_apiserver_postgres_internals);
    let admin = ServerAdmin::connect(&target).await.unwrap();

    let components = ResolvedComponents::resolve(&Registry::new(&[], &[]), &database)
        .unwrap()
        .administered_by(&section)
        .unwrap();
    components
        .with_admins(async |admins| admins.provision().await)
        .await
        .unwrap();
    assert!(admin.schema_exists(&schema).await.unwrap());
    assert!(admin.role_exists(&schema).await.unwrap());

    let error = components
        .with_admins(async |admins| admins.provision().await)
        .await
        .unwrap_err();
    let DbError::CreatePreconditionFailed(present) = &error else {
        panic!("expected CreatePreconditionFailed, got {error:?}");
    };
    assert!(
        present.contains(APISERVER_COMPONENT_KEY) && present.contains(schema.as_str()),
        "the error must name the colliding component and its schema: {present}"
    );

    admin.drop_schema(&schema).await.unwrap();
    admin.drop_rls_role(&roles.in_project).await.unwrap();
    admin.drop_rls_role(&roles.across_projects).await.unwrap();
    admin.close().await;
}
