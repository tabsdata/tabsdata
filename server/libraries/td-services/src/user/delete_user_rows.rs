//
// Copyright 2026 Tabsdata Inc.
//

use td_database::access::{DbScope, WriteMode};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::TdError;
use td_objects::dxo::auth::SessionDB;
use td_objects::dxo::service_token::ServiceTokenDB;
use td_objects::dxo::ui_data::UserUiDataDB;
use td_objects::dxo::user::UserDB;
use td_objects::dxo::user_role::UserRoleDB;
use td_objects::types::basic::UserId;
use td_queries::Queries;

pub async fn delete_user_rows<S: DbScope, M: WriteMode>(
    conn: &mut DomainConnection<Apiserver, S, M>,
    user_id: &UserId,
) -> Result<(), TdError> {
    conn.delete::<ServiceTokenDB>(*user_id).await?;
    conn.delete::<SessionDB>(*user_id).await?;
    conn.delete::<UserUiDataDB>(*user_id).await?;
    conn.delete::<UserRoleDB>(*user_id).await?;
    conn.delete::<UserDB>(*user_id).await?;
    Ok(())
}
