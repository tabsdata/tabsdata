//
// Copyright 2024 Tabsdata Inc.
//

use crate::user::UserError;
use crate::user::delete_user_rows::delete_user_rows;
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_authz::AuthzContext;
use td_authz::rbac::{ManageAccess, System, SystemEntity};
use td_database::access::{DbPool, Global};
use td_error::TdError;
use td_objects::dxo::crudl::DeleteRequest;
use td_objects::dxo::user::{UserDB, UserParam};
use td_objects::types::basic::UserId;
use td_queries::Queries;

#[service_factory]
async fn delete_user(
    authz: Ctx<AuthzContext>,
    db: DbPool<Global>,
    request: DeleteRequest<UserParam>,
) -> Result<(), TdError> {
    let (ctx, param) = request.into_parts();
    let mut trx = db.begin().await?;
    let grant = authz
        .require::<System, ManageAccess>(&mut trx, &ctx, &SystemEntity)
        .await?;
    let conn = trx.get(grant);

    let user: UserDB = conn.for_update().fetch_one(&param.user).await?;
    delete_user_validate(&user, &ctx.user_id)?;

    delete_user_rows(conn, &user.id).await?;
    trx.commit().await?;
    Ok(())
}

pub fn delete_user_validate(user_db: &UserDB, user_id: &UserId) -> Result<(), TdError> {
    if *user_db.system {
        Err(UserError::SystemUserProtected)?
    }
    if user_db.id == *user_id {
        Err(UserError::NotAllowedToDeleteThemselves)?
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::Services;
    use std::str::FromStr;
    use td_database::pool::TdPool;
    use td_objects::dxo::crudl::RequestContext;
    use td_objects::dxo::ui_data::UserUiDataDB;
    use td_objects::dxo::user::{UserDB, UserParam};
    use td_objects::dxo::user_role::UserRoleDB;
    use td_objects::types::basic::{
        AccessTokenId, AtTime, UiDataDocument, UiDataEtag, UserEnabled, UserId, UserIdName,
        UserName, UserUiDataId,
    };
    use td_queries::Queries;
    use td_queries::test_utils::SeedEntry;

    #[td_test::test(db)]
    async fn test_delete_user(db: TdPool) {
        let user = db
            .seed()
            .user(&UserName::try_from("u0").unwrap(), &UserEnabled::TRUE)
            .await
            .unwrap();
        db.insert(&UserUiDataDB {
            id: UserUiDataId::default(),
            user_id: user.id,
            etag: UiDataEtag::mint(),
            modified_on: AtTime::default().into(),
            data: UiDataDocument::try_from("{}").unwrap(),
        })
        .await
        .unwrap();

        let service = Services::with_defaults(db.clone());

        let request =
            RequestContext::with(AccessTokenId::default(), UserId::admin()).delete(UserParam {
                user: UserIdName::from_str("u0").unwrap(),
            });
        let response = service.delete_user(request).await;
        assert!(response.is_ok());

        let res: Option<UserDB> = db
            .fetch_optional::<UserDB>(&UserName::try_from("u0").unwrap())
            .await
            .unwrap();
        assert!(res.is_none());

        let res: Option<UserRoleDB> = db.fetch_first::<UserRoleDB>(&user.id).await.unwrap();
        assert!(res.is_none());

        let res = db.fetch_optional::<UserUiDataDB>(&user.id).await.unwrap();
        assert!(res.is_none());
    }
}
