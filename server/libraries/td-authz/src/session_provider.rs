//
// Copyright 2025 Tabsdata Inc.
//

use td_error::{TdError, td_error};
use td_objects::dxo::auth::SessionDBWithNames;
use td_objects::types::basic::AccessTokenId;
use td_queries::{Queries, Serves};

pub type Session = SessionDBWithNames;

#[td_error]
pub enum SessionError {
    #[error("Session not found: {0}")]
    NotFound(AccessTokenId) = 4000,
}

/// The session `access_token_id` names, unless its user's password change or
/// disable has since ended it.
pub async fn active_session(
    mut conn: impl Serves<Session>,
    access_token_id: &AccessTokenId,
) -> Result<Option<Session>, TdError> {
    Ok(conn.fetch_optional(access_token_id).await?)
}
