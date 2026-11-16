//
// Copyright 2025 Tabsdata Inc.
//

use crate::types::basic::{
    AccessToken, AccessTokenExpiration, AccessTokenId, AtTime, Created, Expires, GrantType,
    NewPassword, OldPassword, Password, RefreshToken, RefreshTokenId, SessionEpoch, SessionId,
    TokenType, UserId, UserName,
};

#[ta_objects::Dto]
pub struct Login {
    pub name: UserName,
    pub password: Password,
}

#[ta_objects::Dto]
pub struct RefreshRequest {
    pub grant_type: GrantType,
    pub refresh_token: RefreshToken,
}

#[ta_objects::Dto]
pub struct TokenResponse {
    pub access_token: AccessToken,
    pub refresh_token: RefreshToken,
    pub token_type: TokenType,
    pub expires_in: AccessTokenExpiration,
}

#[ta_objects::Dto]
pub struct PasswordChange {
    pub name: UserName,
    pub old_password: OldPassword,
    pub new_password: NewPassword,
}

#[ta_objects::Dao]
#[dao(
    table = "sessions",
    ops(select, insert, delete),
    unique(AccessTokenId),
    unique(RefreshTokenId)
)]
pub struct SessionDB {
    #[dao(pk)]
    pub id: SessionId,
    pub access_token_id: AccessTokenId,
    pub refresh_token_id: RefreshTokenId,
    pub user_id: UserId,
    pub created_on: Created<AtTime>,
    pub expires_on: Expires<AtTime>,
    pub user_epoch: SessionEpoch,
}

impl SessionDB {
    /// A fresh session with new token ids, valid while its user's
    /// session epoch is still `user_epoch`.
    pub fn new(user_id: UserId, user_epoch: SessionEpoch, at: AtTime, expires_on: AtTime) -> Self {
        Self {
            id: SessionId::default(),
            access_token_id: AccessTokenId::default(),
            refresh_token_id: RefreshTokenId::default(),
            user_id,
            created_on: at.into(),
            expires_on: expires_on.into(),
            user_epoch,
        }
    }
}

#[ta_objects::Dao]
#[dao(view = "sessions__with_names", unique(AccessTokenId))]
pub struct SessionDBWithNames {
    #[dao(flatten)]
    pub base: SessionDB,
    pub user_name: UserName,
}

/// What a refresh rewrites: the session keeps its row and gets new token
/// ids and a new expiry.
#[ta_objects::Dao]
#[dao(table = "sessions", ops(update(SessionDB)))]
pub struct SessionRotateDB {
    pub access_token_id: AccessTokenId,
    pub refresh_token_id: RefreshTokenId,
    pub expires_on: Expires<AtTime>,
}

impl SessionRotateDB {
    pub fn new(expires_on: AtTime) -> Self {
        Self {
            access_token_id: AccessTokenId::default(),
            refresh_token_id: RefreshTokenId::default(),
            expires_on: expires_on.into(),
        }
    }
}

// Auth requests operate on global identity tables (users/sessions), not
// project-scoped data; their services declare `scope = Global`.
