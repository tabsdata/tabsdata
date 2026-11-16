//
// Copyright 2025 Tabsdata Inc.
//

use crate::auth::purge_expired_sessions::purge_expired_sessions;
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_authz::AuthzContext;
use td_database::access::{DbPool, Global};
use td_error::TdError;
use td_objects::dxo::auth::SessionDB;
use td_objects::dxo::crudl::RequestContext;
use td_queries::Queries;

#[service_factory]
async fn logout(
    authz: Ctx<AuthzContext>,
    db: DbPool<Global>,
    ctx: RequestContext,
) -> Result<(), TdError> {
    let mut gated_trx = db.begin().await?;
    let conn = gated_trx.get(authz.none());

    conn.delete::<SessionDB>(ctx.access_token_id).await?;

    gated_trx.commit().await?;
    purge_expired_sessions(&db).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::Services;
    use td_common::jwt::decode_token;
    use td_database::pool::TdPool;
    use td_error::TdError;
    use td_objects::dxo::auth::{Login, SessionDB};
    use td_objects::dxo::crudl::RequestContext;
    use td_objects::types::basic::AccessTokenId;
    use td_objects::types::basic::{Password, UserId, UserName};
    use td_queries::Queries;

    #[td_test::test(db)]
    async fn test_logout_ok(db: TdPool) -> Result<(), TdError> {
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
        let access_token_id =
            AccessTokenId::from(decode_token(&context.jwt_config, access_token)?.jti);

        let service = auth_services.clone();

        let ctx = RequestContext::with(access_token_id, UserId::admin());
        let res = service.logout(ctx).await;
        assert!(res.is_ok());

        let session = db.fetch_optional::<SessionDB>(access_token_id).await?;
        assert!(session.is_none(), "a logout removes the session");
        Ok(())
    }
}
