//
// Copyright 2025 Tabsdata Inc.
//

use td_common::jwt::{JwtConfig, TokenClaims, encode_token};
use td_error::TdError;
use td_objects::dxo::auth::TokenResponse;
use td_objects::types::basic::{AccessTokenId, AtTime, Expires, RefreshTokenId};

pub fn create_access_token(
    jwt_settings: &JwtConfig,
    access_token_id: &AccessTokenId,
    refresh_token_id: &RefreshTokenId,
    expires_on: &Expires<AtTime>,
) -> Result<TokenResponse, TdError> {
    const BEARER: &str = "Bearer";

    let id = **access_token_id;
    let access_exp = expires_on.timestamp();
    let access_token = TokenClaims::new(id, access_exp);
    let id = **refresh_token_id;
    // `expires_on` is the access-token expiry (now + access_token_expiration); the
    // refresh token lives `refresh_token_expiration` from that same `now`.
    let refresh_token = TokenClaims::new(
        id,
        access_exp + jwt_settings.refresh_token_expiration - jwt_settings.access_token_expiration,
    );

    let token = TokenResponse {
        access_token: encode_token(jwt_settings, &access_token)?.try_into()?,
        refresh_token: encode_token(jwt_settings, &refresh_token)?.try_into()?,
        token_type: BEARER.try_into()?,
        expires_in: jwt_settings.access_token_expiration.try_into()?,
    };
    Ok(token)
}
