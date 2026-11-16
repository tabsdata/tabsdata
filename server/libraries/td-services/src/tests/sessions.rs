//
// Copyright 2026 Tabsdata Inc.
//

//! A user's sessions stop being valid the moment an admin takes their access
//! away.

use crate::Services;
use crate::auth::set_session_expiration::session_expiration;
use crate::tests::fixtures::{assert_blocking, global_gate};
use crate::user::delete_user_rows::delete_user_rows;
use std::str::FromStr;
use td_authz::session_provider::active_session;
use td_common::jwt::decode_token;
use td_database::access::{GatedConnection, Grant, RW};
use td_database::pool::TdPool;
use td_error::{ApiError, TdError};
use td_objects::dxo::auth::{Login, PasswordChange, SessionDB};
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::user::{UserDB, UserParam, UserUpdate, UserUpdateDB};
use td_objects::types::basic::{
    AccessTokenId, AtTime, NewPassword, OldPassword, Password, PasswordHash, UserEnabled, UserId,
    UserIdName, UserName,
};
use td_queries::Queries;
use td_queries::test_utils::{SeedEntry, assert_consistent};
use td_security::password::create_password_hash;

fn admin() -> RequestContext {
    RequestContext::with(AccessTokenId::default(), UserId::admin())
}

async fn logged_in_user(
    db: &TdPool,
    services: &Services,
    name: &str,
) -> Result<AccessTokenId, TdError> {
    db.seed()
        .user(&UserName::try_from(name)?, &UserEnabled::TRUE)
        .await?;
    let token = services
        .clone()
        .login(Login {
            name: UserName::try_from(name)?,
            password: Password::try_from("password")?,
        })
        .await?;
    Ok(AccessTokenId::from(
        decode_token(&services.jwt_config, &token.access_token)?.jti,
    ))
}

fn param(name: &str) -> Result<UserParam, TdError> {
    Ok(UserParam {
        user: UserIdName::from_str(name)?,
    })
}

async fn assert_session_ended(
    db: &TdPool,
    session: AccessTokenId,
    why: &str,
) -> Result<(), TdError> {
    let served = active_session(db, &session).await?;
    assert!(served.is_none(), "{why} must end the user's sessions");
    assert_consistent(db, false).await;
    Ok(())
}

/// Disabling a user takes their access away; the sessions they
/// already hold must end with it.
#[td_test::test(db)]
async fn test_disabling_a_user_ends_their_sessions(db: TdPool) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    let session = logged_in_user(&db, &services, "u_disabled").await?;
    let update = UserUpdate {
        full_name: None,
        email: None,
        password: None,
        enabled: Some(UserEnabled::FALSE),
    };
    services
        .clone()
        .update_user(admin().update(param("u_disabled")?, update))
        .await?;
    assert_session_ended(&db, session, "disabling a user").await
}

/// An admin resetting a user's password.
#[td_test::test(db)]
async fn test_an_admin_password_reset_ends_the_users_sessions(db: TdPool) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    let session = logged_in_user(&db, &services, "u_reset").await?;
    let update = UserUpdate {
        full_name: None,
        email: None,
        password: Some(Password::try_from("reset-by-admin")?),
        enabled: None,
    };
    services
        .clone()
        .update_user(admin().update(param("u_reset")?, update))
        .await?;
    assert_session_ended(&db, session, "an admin password reset").await
}

/// Deleting a user.
#[td_test::test(db)]
async fn test_deleting_a_user_ends_their_sessions(db: TdPool) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    let session = logged_in_user(&db, &services, "u_deleted").await?;
    services
        .clone()
        .delete_user(admin().delete(param("u_deleted")?))
        .await?;
    assert_session_ended(&db, session, "deleting a user").await
}

fn password_change(name: &str) -> Result<PasswordChange, TdError> {
    Ok(PasswordChange {
        name: UserName::try_from(name)?,
        old_password: OldPassword::try_from("password")?,
        new_password: NewPassword::try_from("changed-password")?,
    })
}

/// A login's or refresh's new session for `user`, inserted on `gate` and left
/// uncommitted.
async fn new_session_held_open(
    gate: &mut GatedConnection<RW>,
    services: &Services,
    user: &UserDB,
) -> Result<AccessTokenId, TdError> {
    let session = SessionDB::new(
        user.id,
        user.session_epoch,
        AtTime::default(),
        session_expiration(&services.jwt_config)?,
    );
    gate.get(Grant::asserted("new session held open"))
        .insert(&session)
        .await?;
    Ok(session.access_token_id)
}

#[td_test::test(db)]
async fn test_a_password_change_ends_a_session_logged_in_concurrently(
    db: TdPool,
) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    logged_in_user(&db, &services, "u_logging_in").await?;

    let mut gate = global_gate(&db).await?;
    let user: UserDB = gate
        .get(Grant::asserted("login held open"))
        .fetch_one(&UserName::try_from("u_logging_in")?)
        .await?;
    let logged_in = new_session_held_open(&mut gate, &services, &user).await?;

    services
        .clone()
        .password_change(password_change("u_logging_in")?)
        .await?;
    gate.commit().await?;

    assert_session_ended(&db, logged_in, "a password change").await
}

/// U refreshes a session while U's password change is in flight (held here,
/// uncommitted). The refresh does not wait on it, and the session it opens
/// carries the epoch the change moves on, so it is born ended.
#[td_test::test(db)]
async fn test_a_refresh_racing_a_password_change_is_born_ended(db: TdPool) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    db.seed()
        .user(&UserName::try_from("u_refreshing")?, &UserEnabled::TRUE)
        .await?;
    let user: UserDB = db.fetch_one(&UserName::try_from("u_refreshing")?).await?;
    let token = services
        .clone()
        .login(Login {
            name: UserName::try_from("u_refreshing")?,
            password: Password::try_from("password")?,
        })
        .await?;
    let session = AccessTokenId::from(decode_token(&services.jwt_config, &token.access_token)?.jti);

    let mut gate = global_gate(&db).await?;
    let changed = UserUpdateDB {
        full_name: None,
        email: None,
        modified_on: AtTime::default().into(),
        modified_by_id: user.id.into(),
        password_hash: Some(PasswordHash::try_from(create_password_hash(
            &services.password_settings,
            "changed-password",
        ))?),
        password_set_on: None,
        password_must_change: None,
        enabled: None,
    };
    gate.get(Grant::asserted("password change held open"))
        .update(&changed, user.id)
        .await?;

    let refreshed = services
        .clone()
        .refresh(RequestContext::with(session, user.id).update((), token.refresh_token.clone()))
        .await?;
    gate.commit().await?;

    let renewed =
        AccessTokenId::from(decode_token(&services.jwt_config, &refreshed.access_token)?.jti);
    assert_session_ended(&db, renewed, "a password change racing the refresh").await
}

/// U logs in (the session is inserted here and left uncommitted) while an
/// admin deletes U. The delete waits for the login, then takes its session
/// along: no session outlives its user.
#[td_test::test(db)]
async fn test_a_user_delete_takes_a_session_logged_in_concurrently(
    db: TdPool,
) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    db.seed()
        .user(&UserName::try_from("u_gone")?, &UserEnabled::TRUE)
        .await?;
    let user: UserDB = db.fetch_one(&UserName::try_from("u_gone")?).await?;

    let mut gate = global_gate(&db).await?;
    new_session_held_open(&mut gate, &services, &user).await?;

    let deleting = tokio::spawn({
        let services = services.clone();
        let request = admin().delete(param("u_gone")?);
        async move { services.delete_user(request).await }
    });
    assert_blocking(&mut gate, "the user delete").await;
    gate.commit().await?;
    deleting.await.expect("delete task")?;

    let left: Option<UserDB> = db.fetch_optional(&user.id).await?;
    assert!(left.is_none(), "the user is deleted");
    let sessions: Vec<SessionDB> = db.fetch_all(&user.id).await?;
    assert!(sessions.is_empty(), "no session outlives its user");
    assert_consistent(&db, false).await;
    Ok(())
}

/// An admin deletes U (held here, uncommitted) while U logs in. The login is
/// refused as a failed login, not as a server error, and leaves no session.
#[td_test::test(db)]
async fn test_a_login_racing_its_users_delete_is_refused(db: TdPool) -> Result<(), TdError> {
    let services = Services::with_defaults(db.clone());
    db.seed()
        .user(&UserName::try_from("u_going")?, &UserEnabled::TRUE)
        .await?;
    let user: UserDB = db.fetch_one(&UserName::try_from("u_going")?).await?;

    let mut gate = global_gate(&db).await?;
    let conn = gate.get(Grant::asserted("user delete held open"));
    let _: UserDB = conn.for_update().fetch_one(&user.id).await?;
    delete_user_rows(conn, &user.id).await?;

    let logging_in = tokio::spawn({
        let services = services.clone();
        let login = Login {
            name: UserName::try_from("u_going")?,
            password: Password::try_from("password")?,
        };
        async move { services.login(login).await }
    });
    assert_blocking(&mut gate, "the login").await;
    gate.commit().await?;

    let refused = logging_in
        .await
        .expect("login task")
        .expect_err("a deleted user cannot log in");
    assert!(
        !matches!(
            refused.api_error(),
            ApiError::Unavailable | ApiError::InternalError
        ),
        "{refused:?}"
    );
    let sessions: Vec<SessionDB> = db.fetch_all(&user.id).await?;
    assert!(sessions.is_empty(), "the login left no session");
    assert_consistent(&db, false).await;
    Ok(())
}
