//
// Copyright 2025 Tabsdata Inc.
//

use crate::auth::AuthError;
use crate::auth::assert_current_password::assert_current_password;
use crate::auth::assert_user_enabled::assert_user_enabled;
use crate::auth::off_thread::off_thread;
use crate::auth::purge_expired_sessions::purge_expired_sessions;
use argon2::PasswordHasher;
use std::ops::Deref;
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_database::access::{DbPool, Global, Grant};
use td_error::TdError;
use td_objects::and;
use td_objects::dxo::auth::PasswordChange;
use td_objects::dxo::user::{UserDB, UserUpdateDB};
use td_objects::types::basic::{AtTime, PasswordChangeTime, PasswordHash, PasswordMustChange};
use td_queries::Queries;
use td_security::config::PasswordHashingConfig;

#[service_factory]
async fn password_change(
    password_hashing_config: Ctx<PasswordHashingConfig>,
    db: DbPool<Global>,
    request: PasswordChange,
) -> Result<(), TdError> {
    let grant = Grant::asserted("password-change credential verification");
    let at = AtTime::default();

    // Unknown user and wrong current password both surface as
    // AuthenticationFailed so neither can be distinguished.
    let user: UserDB = {
        let mut conn = db.read().await?;
        conn.get(grant)
            .fetch_optional(&request.name)
            .await?
            .ok_or_else(|| TdError::from(AuthError::AuthenticationFailed))?
    };
    let current = user.password_hash.clone();
    let config = password_hashing_config.clone();
    let PasswordChange {
        old_password,
        new_password,
        ..
    } = request;
    let hash = off_thread(move || {
        assert_current_password(&current, &old_password)
            .map_err(|_| TdError::from(AuthError::AuthenticationFailed))?;
        create_password_hash(&config, &new_password)
    })
    .await?;
    assert_user_enabled(&user)?;

    let updated = UserUpdateDB {
        full_name: None,
        email: None,
        modified_on: at.into(),
        modified_by_id: user.id.into(),
        password_hash: Some(hash),
        password_set_on: Some(PasswordChangeTime::try_from(&at)?),
        password_must_change: Some(PasswordMustChange::FALSE),
        enabled: None,
    };
    // Only over the hash the old password was checked against: a change
    // that landed since then leaves nothing to update.
    let mut gated_trx = db.begin().await?;
    let changed = gated_trx
        .get(grant)
        .update::<UserUpdateDB>(&updated, and!(&user.id, &user.password_hash))
        .await?
        .rows_affected();
    if changed == 0 {
        Err(AuthError::AuthenticationFailed)?;
    }
    gated_trx.commit().await?;
    purge_expired_sessions(&db).await;
    Ok(())
}

pub fn create_password_hash<P: Deref<Target = String>>(
    password_hashing_config: &PasswordHashingConfig,
    password: &P,
) -> Result<PasswordHash, TdError> {
    let hash = password_hashing_config
        .password_hasher()
        .hash_password(password.as_bytes())
        .unwrap()
        .to_string();

    PasswordHash::try_from(hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Services;
    use crate::auth::AuthError;
    use td_authz::session_provider::active_session;
    use td_common::jwt::decode_token;
    use td_database::pool::TdPool;
    use td_error::assert_service_error;
    use td_objects::dxo::auth::SessionDB;
    use td_objects::dxo::auth::{Login, PasswordChange};
    use td_objects::types::basic::AccessTokenId;
    use td_objects::types::basic::Password;
    use td_objects::types::basic::UserName;
    use td_objects::types::basic::{NewPassword, OldPassword};
    use td_queries::Queries;

    #[td_test::test(db)]
    async fn test_password_change_ok(db: TdPool) -> Result<(), TdError> {
        let context = Services::with_defaults(db.clone());
        let auth_services = context.clone();

        // doing a login before password change to verify it will be invalidated
        let service = auth_services.clone();

        let request = Login {
            name: UserName::try_from("admin")?,
            password: Password::try_from("tabsdata")?,
        };
        let res = service.login(request).await;
        assert!(res.is_ok());
        let token_response = res?;
        let access_token = &token_response.access_token;
        let access_token_id =
            AccessTokenId::from(decode_token(&context.jwt_config, access_token)?.jti);

        let service = auth_services.clone();

        let request = PasswordChange {
            name: UserName::try_from("admin")?,
            old_password: OldPassword::try_from("tabsdata")?,
            new_password: NewPassword::try_from("tabsdata1")?,
        };
        let res = service.password_change(request).await;
        assert!(res.is_ok());

        let session = db.fetch_optional::<SessionDB>(access_token_id).await?;
        assert!(session.is_some(), "Session not found");
        let served = active_session(&db, &access_token_id).await?;
        assert!(served.is_none(), "the password change must end the session");

        Ok(())
    }

    #[td_test::test(db)]
    async fn test_password_change_wrong_user_unauthz(db: TdPool) -> Result<(), td_error::TdError> {
        let auth_services = Services::with_defaults(db.clone());
        let service = auth_services.clone();

        let request = PasswordChange {
            name: UserName::try_from("invalid")?,
            old_password: OldPassword::try_from("tabsdata")?,
            new_password: NewPassword::try_from("tabsdata1")?,
        };
        assert_service_error(service.password_change(request).await, |err| match err {
            AuthError::AuthenticationFailed => {}
            other => panic!("Expected 'AuthenticationFailed', got {other:?}"),
        });
        Ok(())
    }

    #[td_test::test(db)]
    async fn test_password_change_wrong_old_password_unauthz(
        db: TdPool,
    ) -> Result<(), td_error::TdError> {
        let auth_services = Services::with_defaults(db.clone());
        let service = auth_services.clone();

        let request = PasswordChange {
            name: UserName::try_from("admin")?,
            old_password: OldPassword::try_from("invalidpassword")?,
            new_password: NewPassword::try_from("tabsdata1")?,
        };
        assert_service_error(service.password_change(request).await, |err| match err {
            AuthError::AuthenticationFailed => {}
            other => panic!("Expected 'AuthenticationFailed', got {other:?}"),
        });
        Ok(())
    }
}
