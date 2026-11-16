//
// Copyright 2025 Tabsdata Inc.
//

use crate::auth::AuthError;
use crate::auth::create_access_token::create_access_token;
use crate::auth::purge_expired_sessions::purge_expired_sessions;
use crate::auth::set_session_expiration::session_expiration;
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_authz::AuthzContext;
use td_common::jwt::JwtConfig;
use td_common::jwt::decode_token;
use td_database::access::{DbPool, Global};
use td_error::TdError;
use td_objects::and;
use td_objects::dxo::auth::{SessionRotateDB, TokenResponse};
use td_objects::dxo::crudl::UpdateRequest;
use td_objects::types::basic::RefreshToken;
use td_objects::types::basic::RefreshTokenId;
use td_queries::Queries;
use tracing::info;

#[service_factory]
async fn refresh(
    authz: Ctx<AuthzContext>,
    jwt_config: Ctx<JwtConfig>,
    db: DbPool<Global>,
    request: UpdateRequest<RefreshToken>,
) -> Result<TokenResponse, TdError> {
    let (ctx, _, refresh_token) = request.into_parts();
    let refresh_token_id = decode_refresh_token(&jwt_config, &refresh_token)?;
    let rotated = SessionRotateDB::new(session_expiration(&jwt_config)?);
    let token = create_access_token(
        &jwt_config,
        &rotated.access_token_id,
        &rotated.refresh_token_id,
        &rotated.expires_on,
    )?;
    let mut gated_trx = db.begin().await?;
    let swapped = gated_trx
        .get(authz.none())
        .update(&rotated, and!(&ctx.access_token_id, &refresh_token_id))
        .await?
        .rows_affected();
    if swapped == 0 {
        Err(AuthError::InvalidRefreshToken)?;
    }
    gated_trx.commit().await?;
    info!(
        user_id = %ctx.user_id,
        access_token_id = %rotated.access_token_id,
        "auth.refresh: session rotated"
    );
    purge_expired_sessions(&db).await;
    Ok(token)
}

pub fn decode_refresh_token(
    jwt_config: &JwtConfig,
    refresh_token: &RefreshToken,
) -> Result<RefreshTokenId, TdError> {
    let token = refresh_token.as_str();
    let token = decode_token(jwt_config, token)
        .map_err(|_| TdError::from(AuthError::InvalidRefreshToken))?;
    let refresh_token_id: RefreshTokenId = token.jti.into();
    Ok(refresh_token_id)
}

#[cfg(test)]
mod tests {
    use crate::Services;
    use crate::auth::services::tests::assert_session;
    use td_common::jwt::decode_token;
    use td_database::pool::TdPool;
    use td_error::TdError;
    use td_objects::dxo::auth::{Login, SessionDB};
    use td_objects::dxo::crudl::RequestContext;
    use td_objects::types::basic::UserId;
    use td_objects::types::basic::{AccessTokenId, Password, UserName};
    use td_queries::Queries;

    #[td_test::test(db)]
    async fn test_refresh_ok(db: TdPool) -> Result<(), TdError> {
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
        let original_access_token_id =
            AccessTokenId::from(decode_token(&context.jwt_config, access_token)?.jti);
        let refresh_token = &token_response.refresh_token;

        let service = auth_services.clone();

        let request = RequestContext::with(original_access_token_id, UserId::admin())
            .update((), refresh_token.clone());
        let res = service.refresh(request).await;
        assert!(res.is_ok());
        let token_response = res?;
        let access_token = &token_response.access_token;
        let access_token_id =
            AccessTokenId::from(decode_token(&context.jwt_config, access_token)?.jti);
        assert_session(&db, &Some(access_token_id)).await;

        let old = db
            .fetch_optional::<SessionDB>(original_access_token_id)
            .await?;
        assert!(old.is_none(), "the old access token names no session");
        let sessions = db.fetch_all::<SessionDB>(()).await?;
        assert_eq!(sessions.len(), 1, "a refresh keeps the login's one row");

        Ok(())
    }

    #[td_test::test(db)]
    async fn test_refresh_rejects_reused_token(db: TdPool) -> Result<(), TdError> {
        let context = Services::with_defaults(db.clone());
        let auth_services = context.clone();

        let request = Login {
            name: UserName::try_from("admin")?,
            password: Password::try_from("tabsdata")?,
        };
        let token_response = auth_services.login(request).await?.data;
        let original_access_token_id = AccessTokenId::from(
            decode_token(&context.jwt_config, &token_response.access_token)?.jti,
        );
        let refresh_token = token_response.refresh_token;

        let request = RequestContext::with(original_access_token_id, UserId::admin())
            .update((), refresh_token.clone());
        auth_services.refresh(request).await?;

        let request = RequestContext::with(original_access_token_id, UserId::admin())
            .update((), refresh_token);
        let reused = auth_services.refresh(request).await;
        assert!(
            reused.is_err(),
            "a redeemed refresh token must not be reusable"
        );

        Ok(())
    }
}
