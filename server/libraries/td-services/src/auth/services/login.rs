//
// Copyright 2025 Tabsdata Inc.
//

use crate::auth::AuthError;
use crate::auth::assert_current_password::assert_current_password;
use crate::auth::assert_user_enabled::assert_user_enabled;
use crate::auth::create_access_token::create_access_token;
use crate::auth::off_thread::off_thread;
use crate::auth::purge_expired_sessions::purge_expired_sessions;
use crate::auth::set_session_expiration::session_expiration;
use std::sync::OnceLock;
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_common::jwt::JwtConfig;
use td_database::access::{DbPool, Global, Grant};
use td_error::TdError;
use td_objects::dxo::auth::{Login, SessionDB, TokenResponse};
use td_objects::dxo::user::UserDB;
use td_objects::errors::SqlError;
use td_objects::types::basic::{AtTime, PasswordHash};
use td_queries::Queries;
use td_security::config::PasswordHashingConfig;
use td_security::password::create_password_hash;
use tracing::info;

#[service_factory]
async fn login(
    jwt_config: Ctx<JwtConfig>,
    password_settings: Ctx<PasswordHashingConfig>,
    db: DbPool<Global>,
    request: Login,
) -> Result<TokenResponse, TdError> {
    let grant = Grant::asserted("login credential verification");
    // request time (we don't have a request context in this service)
    let at = AtTime::default();

    // The password is checked outside any transaction, and against a stand-in
    // hash when the user does not exist, so the check costs the same either
    // way and holds no pooled connection.
    let found: Option<UserDB> = {
        let mut conn = db.read().await?;
        conn.get(grant).fetch_optional(&request.name).await?
    };
    let checked_hash = found
        .as_ref()
        .map(|user| user.password_hash.clone())
        .unwrap_or_else(|| unknown_user_hash(&password_settings));
    let password = request.password.clone();
    let verified = off_thread(move || assert_current_password(&checked_hash, &password)).await;
    // unknown user and wrong password both surface as AuthenticationFailed so
    // neither can be distinguished; enabled/password-change errors below keep
    // their own codes so a valid login can act on them
    let user = assert_login_user(found)?;
    verified.map_err(|_| TdError::from(AuthError::AuthenticationFailed))?;
    assert_user_enabled(&user)?;
    assert_no_password_change_required(&user)?;

    // The session carries the epoch of the row the password was checked
    // against: a password change or disable since then has moved the user's
    // epoch on, and the session is born ended.
    let session = SessionDB::new(
        user.id,
        user.session_epoch,
        at,
        session_expiration(&jwt_config)?,
    );
    let token = create_access_token(
        &jwt_config,
        &session.access_token_id,
        &session.refresh_token_id,
        &session.expires_on,
    )?;
    let mut gated_trx = db.begin().await?;
    gated_trx
        .get(grant)
        .insert(&session)
        .await
        .map_err(user_gone_is_unauthenticated)?;
    gated_trx.commit().await?;
    info!(
        user_id = %session.user_id,
        access_token_id = %session.access_token_id,
        "auth.login: success"
    );
    purge_expired_sessions(&db).await;
    Ok(token)
}

/// A hash of no one's password, checked against when the user does not
/// exist; hashed once, with the configured cost.
fn unknown_user_hash(config: &PasswordHashingConfig) -> PasswordHash {
    static HASH: OnceLock<PasswordHash> = OnceLock::new();
    HASH.get_or_init(|| {
        PasswordHash::try_from(create_password_hash(config, "no such user"))
            .expect("a PHC string is a valid password hash")
    })
    .clone()
}

/// A user deleted after its password was checked leaves the session nothing
/// to reference: the login fails as one for an unknown user.
fn user_gone_is_unauthenticated(error: SqlError) -> TdError {
    match error {
        SqlError::ForeignKeyViolation(..) => AuthError::AuthenticationFailed.into(),
        other => other.into(),
    }
}

pub fn assert_login_user(user: Option<UserDB>) -> Result<UserDB, TdError> {
    user.ok_or_else(|| AuthError::AuthenticationFailed.into())
}

pub fn assert_no_password_change_required(user: &UserDB) -> Result<(), TdError> {
    if *user.password_must_change {
        Err(AuthError::UserMustChangePassword)?
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Services;
    use crate::auth::AuthError;
    use crate::auth::services::tests::assert_session;
    use td_common::jwt::decode_token;
    use td_database::pool::TdPool;
    use td_error::assert_service_error;
    use td_objects::types::basic::{Password, SessionEpoch, UserEnabled, UserId, UserName};
    use td_queries::test_utils::SeedEntry;

    #[td_test::test(db)]
    async fn test_login_ok(db: TdPool) -> Result<(), td_error::TdError> {
        let context = Services::with_defaults(db.clone());
        let auth_services = context.clone();
        let service = auth_services.clone();

        let request = Login {
            name: UserName::try_from("admin")?,
            password: Password::try_from("tabsdata")?,
        };
        let res = service.login(request).await;
        assert!(res.is_ok());
        let token_response = res?;
        let access_token = &token_response.access_token;
        let access_token_id = decode_token(&context.jwt_config, access_token)?.jti;

        assert_session(&db, &Some(access_token_id.into())).await;

        assert_eq!(
            *token_response.expires_in,
            context.jwt_config.access_token_expiration
        );
        assert!(!token_response.refresh_token.is_empty());
        Ok(())
    }

    #[td_test::test(db)]
    async fn test_login_wrong_user_unauthz(db: TdPool) -> Result<(), td_error::TdError> {
        let auth_services = Services::with_defaults(db.clone());
        let service = auth_services.clone();

        let request = Login {
            name: UserName::try_from("invalid")?,
            password: Password::try_from("tabsdata")?,
        };

        assert_service_error(service.login(request).await, |err| match err {
            AuthError::AuthenticationFailed => {}
            other => panic!("Expected 'AuthenticationFailed', got {other:?}"),
        });

        assert_session(&db, &None).await;
        Ok(())
    }

    #[td_test::test(db)]
    async fn test_login_wrong_password_unauthz(db: TdPool) -> Result<(), td_error::TdError> {
        let auth_services = Services::with_defaults(db.clone());
        let service = auth_services.clone();

        let request = Login {
            name: UserName::try_from("admin")?,
            password: Password::try_from("invalidpassword")?,
        };

        assert_service_error(service.login(request).await, |err| match err {
            AuthError::AuthenticationFailed => {}
            other => panic!("Expected 'AuthenticationFailed', got {other:?}"),
        });
        Ok(())
    }

    fn hash_cost(hash: &PasswordHash) -> &str {
        let salt_at = hash.as_str().rmatch_indices('$').nth(1).unwrap().0;
        &hash.as_str()[..salt_at]
    }

    #[td_test::test(db)]
    async fn test_login_unknown_user_hash_costs_as_much_as_a_real_one(
        db: TdPool,
    ) -> Result<(), td_error::TdError> {
        let services = Services::with_defaults(db.clone());
        db.seed()
            .user(&UserName::try_from("u_known")?, &UserEnabled::TRUE)
            .await?;
        let user: UserDB = db.fetch_one(&UserName::try_from("u_known")?).await?;

        let stand_in = unknown_user_hash(&services.password_settings);
        assert_eq!(hash_cost(&stand_in), hash_cost(&user.password_hash));
        Ok(())
    }

    #[td_test::test(db)]
    async fn test_login_session_of_a_deleted_user_is_unauthenticated(
        db: TdPool,
    ) -> Result<(), td_error::TdError> {
        let services = Services::with_defaults(db.clone());
        let session = SessionDB::new(
            UserId::default(),
            SessionEpoch::default(),
            AtTime::default(),
            session_expiration(&services.jwt_config)?,
        );
        let inserted = db
            .insert(&session)
            .await
            .map_err(user_gone_is_unauthenticated);
        assert_service_error(inserted, |err| match err {
            AuthError::AuthenticationFailed => {}
            other => panic!("Expected 'AuthenticationFailed', got {other:?}"),
        });
        Ok(())
    }
}
