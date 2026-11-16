//
// Copyright 2026 Tabsdata Inc.
//

//! Each scoped pool of a component is closed once its body returns, whether
//! it succeeded or failed.

use super::create_preconditions::{database, roles, server};
use crate::components::{AdministeredComponent, Registry, ResolvedComponent, ResolvedComponents};
use crate::error::DbError;
use crate::test_utils::domain::PostgresDomain;
use sqlx::PgPool;

fn failed<T>() -> Result<T, DbError> {
    Err(DbError::MissingCredentials)
}

async fn admin_pool(administered: AdministeredComponent<'_>, fail: bool) -> PgPool {
    let mut seen = None;
    let outcome = administered
        .with_admin(async |admin| {
            seen = Some(admin.pool.clone());
            if fail { failed() } else { Ok(()) }
        })
        .await;
    assert_eq!(outcome.is_err(), fail);
    seen.unwrap()
}

async fn owner_pool(resolved: &ResolvedComponent, fail: bool) -> PgPool {
    let mut seen = None;
    let outcome = resolved
        .with_owner(async |owner| {
            seen = Some(owner.pool.clone());
            if fail { failed() } else { Ok(()) }
        })
        .await;
    assert_eq!(outcome.is_err(), fail);
    seen.unwrap()
}

async fn serving_pool(resolved: &ResolvedComponent, fail: bool) -> PgPool {
    let mut seen = None;
    let outcome = resolved
        .with_serving(async |serving| {
            seen = Some(serving.pool.clone());
            if fail { failed() } else { Ok(()) }
        })
        .await;
    assert_eq!(outcome.is_err(), fail);
    seen.unwrap()
}

#[td_test::domain("apiserver_postgres_internals")]
#[tokio::test]
async fn test_every_scoped_pool_is_closed_after_its_body(
    domain_apiserver_postgres_internals: PostgresDomain,
) {
    let uid = td_common::id::id();
    let schema = format!("own_{uid}");
    let roles = roles(&uid);
    let (section, _) = server(&domain_apiserver_postgres_internals);
    let components = ResolvedComponents::resolve(
        &Registry::new(&[], &[]),
        &database(&domain_apiserver_postgres_internals, &schema, &roles),
    )
    .unwrap()
    .administered_by(&section)
    .unwrap();
    components
        .with_admins(async |admins| admins.provision().await)
        .await
        .unwrap();
    components.components().upgrade().await.unwrap();
    let administered = components.iter().next().unwrap();
    let resolved = administered.resolved;

    for fail in [false, true] {
        assert!(admin_pool(administered, fail).await.is_closed());
        assert!(owner_pool(resolved, fail).await.is_closed());
        assert!(serving_pool(resolved, fail).await.is_closed());
    }

    components
        .with_admins(async |admins| admins.drop_components().await)
        .await
        .unwrap();
}
