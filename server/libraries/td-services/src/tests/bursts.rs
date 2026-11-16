//
// Copyright 2026 Tabsdata Inc.
//

//! Bursts of units at once, as many tests or clients send them: every one
//! goes through, none answered as busy or failed as a server bug. Each burst
//! runs on a pool as wide as a server's, so its units meet in the database
//! rather than queue for a connection.

use crate::Services;
use crate::auth::purge_expired_sessions::purge;
use chrono::TimeDelta;
use futures_util::future::{BoxFuture, join_all};
use std::str::FromStr;
use td_common::datetime::Timestamp;
use td_common::jwt::decode_token;
use td_database::access::{DbPool, Global};
use td_database::pool::TdPool;
use td_error::TdError;
use td_objects::dxo::auth::{Login, PasswordChange, SessionDB};
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::project::{ProjectCreate, ProjectParam};
use td_objects::dxo::role::{RoleDB, RoleParam};
use td_objects::dxo::user::{UserCreate, UserDB, UserParam};
use td_objects::dxo::user_role::UserRoleCreate;
use td_objects::types::basic::{
    AccessTokenId, AtTime, BasePath, Description, FullName, NewPassword, OldPassword, Password,
    ProjectIdName, ProjectName, RefreshToken, RoleIdName, RoleName, UserEnabled, UserId,
    UserIdName, UserName,
};
use td_queries::Queries;
use td_queries::test_utils::{SeedEntry, assert_consistent};
use tokio::sync::{Semaphore, SemaphorePermit};

const USERS: usize = 10;

const CONNECTIONS: u32 = 40;

/// One burst at a time in this process, so the bursts' connections stay
/// within the test server's.
static ONE_BURST: Semaphore = Semaphore::const_new(1);

fn admin() -> RequestContext {
    RequestContext::with(AccessTokenId::default(), UserId::admin())
}

/// `kinds` names each outcome's request, in order, so a refusal says which
/// kind of request was refused.
fn assert_all_ok<'a>(kinds: impl IntoIterator<Item = &'a str>, outcomes: &[Result<(), TdError>]) {
    let refused: Vec<String> = kinds
        .into_iter()
        .zip(outcomes)
        .filter_map(|(kind, outcome)| outcome.as_ref().err().map(|e| format!("{kind}: {e:?}")))
        .collect();
    assert!(refused.is_empty(), "refused: {refused:#?}");
}

async fn burst(db: TdPool) -> (SemaphorePermit<'static>, TdPool, Services) {
    let permit = ONE_BURST
        .acquire()
        .await
        .expect("the burst gate is never closed");
    let db = db.widened(CONNECTIONS);
    let services = Services::with_defaults(db.clone());
    (permit, db, services)
}

fn new_user(name: &str) -> Result<UserCreate, TdError> {
    Ok(UserCreate {
        name: UserName::try_from(name)?,
        full_name: FullName::try_from("New")?,
        email: None,
        password: Password::try_from("password")?,
        enabled: UserEnabled::TRUE,
    })
}

fn password_change(name: &str) -> Result<PasswordChange, TdError> {
    Ok(PasswordChange {
        name: UserName::try_from(name)?,
        old_password: OldPassword::try_from("password")?,
        new_password: NewPassword::try_from("changed-password")?,
    })
}

async fn user(db: &TdPool, name: &str) -> Result<UserId, TdError> {
    Ok(db
        .seed()
        .user(&UserName::try_from(name)?, &UserEnabled::TRUE)
        .await?
        .id)
}

fn login(name: &str) -> Result<Login, TdError> {
    Ok(Login {
        name: UserName::try_from(name)?,
        password: Password::try_from("password")?,
    })
}

#[td_test::test(db)]
async fn test_many_logins_of_one_user_at_once_answer_none_busy(db: TdPool) -> Result<(), TdError> {
    let (_burst, db, services) = burst(db).await;
    user(&db, "u_hot").await?;
    let outcomes = join_all((0..USERS * 3).map(|_| {
        let services = services.clone();
        async move { services.login(login("u_hot")?).await.map(|_| ()) }
    }))
    .await;
    assert_all_ok(std::iter::repeat("login"), &outcomes);
    assert_consistent(&db, false).await;
    Ok(())
}

#[td_test::test(db)]
async fn test_membership_creates_at_once_answer_none_busy(db: TdPool) -> Result<(), TdError> {
    let (_burst, db, services) = burst(db).await;
    for i in 0..CONNECTIONS {
        user(&db, &format!("u_joining_{i}")).await?;
    }
    db.seed()
        .role(RoleName::try_from("r_burst")?, Description::try_from("d")?)
        .await?;
    let outcomes = join_all((0..CONNECTIONS).map(|i| {
        let services = services.clone();
        async move {
            services
                .create_user_role(admin().create(
                    RoleParam {
                        role: RoleIdName::from_str("r_burst")?,
                    },
                    UserRoleCreate {
                        user: UserName::try_from(format!("u_joining_{i}"))?,
                    },
                ))
                .await
                .map(|_| ())
        }
    }))
    .await;
    assert_all_ok(std::iter::repeat("membership create"), &outcomes);
    assert_consistent(&db, false).await;
    Ok(())
}

/// A project is deleted while the users holding its roles are deleted: the
/// deletes share the memberships, which each locks in primary-key order, so
/// none deadlocks and none conflicts: every delete goes through.
#[td_test::test(db)]
async fn test_user_deletes_racing_a_project_delete_go_through(db: TdPool) -> Result<(), TdError> {
    let (_burst, db, services) = burst(db).await;
    let p = services
        .clone()
        .create_project(admin().create(
            (),
            ProjectCreate {
                name: ProjectName::try_from("p_burst")?,
                description: "d".try_into()?,
                base_path: BasePath::default(),
                secrets: Vec::new(),
            },
        ))
        .await?
        .data;
    let roles: Vec<RoleDB> = db.fetch_all(Some(p.project_id)).await?;
    for i in 0..USERS {
        let id = user(&db, &format!("u_member_{i}")).await?;
        for role in &roles {
            db.seed().user_role(&id, &role.id).await?;
        }
    }

    let mut units: Vec<BoxFuture<'_, Result<(), TdError>>> = Vec::new();
    {
        let services = services.clone();
        units.push(Box::pin(async move {
            services
                .delete_project(admin().delete(ProjectParam {
                    project: ProjectIdName::from_str("p_burst")?,
                }))
                .await
                .map(|_| ())
        }));
    }
    for i in 0..USERS {
        let services = services.clone();
        units.push(Box::pin(async move {
            services
                .delete_user(admin().delete(UserParam {
                    user: UserIdName::from_str(&format!("u_member_{i}"))?,
                }))
                .await
                .map(|_| ())
        }));
    }
    let outcomes = join_all(units).await;
    assert_all_ok(
        std::iter::once("project delete").chain(std::iter::repeat("user delete")),
        &outcomes,
    );
    assert_consistent(&db, false).await;
    Ok(())
}

/// A logged-in session per user, as the request context and refresh token a
/// refresh of it takes.
async fn sessions(
    db: &TdPool,
    services: &Services,
    prefix: &str,
    count: usize,
) -> Result<Vec<(RequestContext, RefreshToken)>, TdError> {
    let mut sessions = Vec::new();
    for i in 0..count {
        let name = format!("{prefix}_{i}");
        let id = user(db, &name).await?;
        let token = services.clone().login(login(&name)?).await?;
        let session =
            AccessTokenId::from(decode_token(&services.jwt_config, &token.access_token)?.jti);
        sessions.push((
            RequestContext::with(session, id),
            token.refresh_token.clone(),
        ));
    }
    Ok(sessions)
}

/// Each unit takes a user through its whole life, all at once: created,
/// password changed, logged in, refreshed and deleted. None is refused, and
/// no user or session of theirs is left.
#[td_test::test(db)]
async fn test_user_lifecycles_at_once_answer_none_busy(db: TdPool) -> Result<(), TdError> {
    let (_burst, db, services) = burst(db).await;
    let outcomes = join_all((0..CONNECTIONS).map(|i| {
        let services = services.clone();
        let db = db.clone();
        async move {
            let name = format!("u_life_{i}");
            let user_name = UserName::try_from(name.as_str())?;
            services
                .clone()
                .create_user(admin().create((), new_user(&name)?))
                .await?;
            services
                .clone()
                .password_change(password_change(&name)?)
                .await?;
            let token = services
                .clone()
                .login(Login {
                    name: user_name.clone(),
                    password: Password::try_from("changed-password")?,
                })
                .await?;
            let session =
                AccessTokenId::from(decode_token(&services.jwt_config, &token.access_token)?.jti);
            let id: UserId = db.fetch_one::<UserDB>(&user_name).await?.id;
            services
                .clone()
                .refresh(RequestContext::with(session, id).update((), token.refresh_token.clone()))
                .await?;
            services
                .delete_user(admin().delete(UserParam {
                    user: UserIdName::from_str(&name)?,
                }))
                .await
                .map(|_| ())
        }
    }))
    .await;
    assert_all_ok(std::iter::repeat("user lifecycle"), &outcomes);
    let left: Vec<SessionDB> = db.fetch_all(()).await?;
    assert!(left.is_empty(), "{} sessions left", left.len());
    let users: Vec<UserDB> = db.fetch_all(()).await?;
    let left: Vec<_> = users
        .iter()
        .filter(|u| u.name.starts_with("u_life_"))
        .collect();
    assert!(left.is_empty(), "{} users left", left.len());
    assert_consistent(&db, false).await;
    Ok(())
}

/// Purges of expired sessions racing logouts and refreshes of live ones:
/// a purge passes over what a request holds, so every purge and every
/// request goes through, and a last purge leaves no expired session.
#[td_test::test(db)]
async fn test_purges_racing_logouts_and_refreshes_all_go_through(
    db: TdPool,
) -> Result<(), TdError> {
    let (_burst, db, services) = burst(db).await;
    let pool = DbPool::<Global>::new(services.pools.clone(), Global);
    let requests = CONNECTIONS as usize - USERS;
    let live = sessions(&db, &services, "u_live", requests).await?;
    let expired = AtTime::from(Timestamp::from(**AtTime::now() - TimeDelta::hours(2)));
    for i in 0..CONNECTIONS {
        let user = db
            .seed()
            .user(
                &UserName::try_from(format!("u_expired_{i}"))?,
                &UserEnabled::TRUE,
            )
            .await?;
        db.insert(&SessionDB::new(
            user.id,
            user.session_epoch,
            expired,
            expired,
        ))
        .await?;
    }

    let mut kinds = Vec::new();
    let mut units: Vec<BoxFuture<'_, Result<(), TdError>>> = Vec::new();
    for _ in 0..USERS {
        let pool = &pool;
        kinds.push("purge");
        units.push(Box::pin(async move { purge(pool).await.map(|_| ()) }));
    }
    for (i, (ctx, refresh)) in live.into_iter().enumerate() {
        let services = services.clone();
        if i % 2 == 0 {
            kinds.push("logout");
            units.push(Box::pin(
                async move { services.logout(ctx).await.map(|_| ()) },
            ));
        } else {
            kinds.push("refresh");
            units.push(Box::pin(async move {
                services.refresh(ctx.update((), refresh)).await.map(|_| ())
            }));
        }
    }
    let outcomes = join_all(units).await;
    assert_all_ok(kinds, &outcomes);

    purge(&pool).await?;
    let now = AtTime::now();
    let sessions: Vec<SessionDB> = db.fetch_all(()).await?;
    let left = sessions.iter().filter(|s| *s.expires_on < now).count();
    assert_eq!(left, 0, "expired sessions left");
    assert_consistent(&db, false).await;
    Ok(())
}
