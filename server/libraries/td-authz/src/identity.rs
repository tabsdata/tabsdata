//
// Copyright 2026 Tabsdata Inc.
//

//! Service identities seeded at boot: a fixed system user, a fixed role
//! holding exactly its grants, and the assignment, authenticated only by a
//! seeded system service token (never by password).
//!
//! [`seed`](ServiceIdentity::seed) reconciles an identity on every boot: it
//! creates what is missing, revokes any grant its role no longer holds, and
//! leaves its system token as configured.
//!
//! - `connection_explorer` reads connections for the explorer pod: no grant;
//!   only the explorer's routes, which assert the caller is it, accept its
//!   token.

use crate::system_token::seed_system_token;
use td_common::id::Id;
use td_common::time::UniqueUtc;
use td_database::access::{DbPool, DbScope, Global, Grant, WriteMode};
use td_database::domain::{Apiserver, DomainConnection};
use td_error::TdError;
use td_objects::and;
use td_objects::dxo::crudl::RequestContext;
use td_objects::dxo::permission::PermissionDB;
use td_objects::dxo::role::RoleDB;
use td_objects::dxo::user::UserDB;
use td_objects::dxo::user_role::UserRoleDB;
use td_objects::types::basic::{
    AccessTokenId, AtTime, Description, EntityId, Fixed, FullName, PasswordChangeTime,
    PasswordHash, PasswordMustChange, PermissionEntityType, PermissionId, PermissionType, RoleId,
    RoleKind, RoleName, ServiceToken, SessionEpoch, TokenComment, UserEnabled, UserId, UserName,
    UserRoleId, UserSystem,
};
use td_queries::Queries;
use td_security::config::PasswordHashingConfig;
use td_security::password::create_password_hash;

/// A seeded service principal. Its ids are fixed, and each edition keeps
/// its own first byte clear of the `0x00` of `td_security::DEFAULT_IDS`:
/// `0xA0` here, `0xA1` in the enterprise edition.
pub struct ServiceIdentity {
    pub user_name: &'static str,
    pub full_name: &'static str,
    pub role_name: &'static str,
    pub role_description: &'static str,
    pub user_id: [u8; 16],
    pub role_id: [u8; 16],
    /// `(entity type, permission)`, each on `__all__`.
    pub grants: &'static [(&'static str, &'static str)],
    pub token_comment: &'static str,
}

pub const EXPLORER: ServiceIdentity = ServiceIdentity {
    user_name: "connection_explorer",
    full_name: "Connection explorer",
    role_name: "connection_explorer",
    role_description: "Connection explorer service identity",
    user_id: [0xA0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01],
    role_id: [0xA0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02],
    grants: &[],
    token_comment: "Connection explorer",
};

impl ServiceIdentity {
    pub fn user_id(&self) -> UserId {
        UserId::from(Id::_new(self.user_id))
    }

    pub fn role_id(&self) -> RoleId {
        RoleId::from(Id::_new(self.role_id))
    }

    /// The identity in a unit, then its system token (none when `token` is
    /// unset) in another.
    pub async fn seed(
        &self,
        pools: &DbPool<Global>,
        pw_cfg: &PasswordHashingConfig,
        token: Option<&ServiceToken>,
    ) -> Result<(), TdError> {
        let mut trx = pools.begin().await?;
        self.ensure(trx.get(Grant::asserted("authz bootstrap")), pw_cfg)
            .await?;
        trx.commit().await?;
        let comment = TokenComment::try_from(self.token_comment)?;
        let mut trx = pools.begin().await?;
        seed_system_token(
            trx.get(Grant::asserted("authz bootstrap")),
            &self.user_id(),
            token,
            &comment,
        )
        .await?;
        trx.commit().await?;
        Ok(())
    }

    /// Ensure the user, the role holding exactly its grants, and the
    /// assignment. Idempotent. The role is held first, which holds its
    /// permission set; then the user, the permissions and the assignment,
    /// the order every unit locks them in.
    pub async fn ensure<S: DbScope, M: WriteMode>(
        &self,
        conn: &mut DomainConnection<Apiserver, S, M>,
        pw_cfg: &PasswordHashingConfig,
    ) -> Result<(), TdError> {
        let ctx = RequestContext::with(AccessTokenId::default(), UserId::system());
        let user = self.user_id();
        let role = self.role_id();
        let now: AtTime = UniqueUtc::now_millis().into();

        if conn.fetch_optional::<RoleDB>(&role).await?.is_none() {
            conn.insert(&RoleDB {
                id: role,
                name: RoleName::try_from(self.role_name)?,
                description: Description::try_from(self.role_description)?,
                created_on: ctx.time.into(),
                created_by_id: ctx.user_id.into(),
                modified_on: ctx.time.into(),
                modified_by_id: ctx.user_id.into(),
                kind: RoleKind::Default,
                project_id: None,
                fixed: Fixed::TRUE,
            })
            .await?;
        }

        let _: RoleDB = conn.for_update().fetch_one(&role).await?;
        if conn.fetch_optional::<UserDB>(&user).await?.is_none() {
            conn.insert(&UserDB {
                id: user,
                name: UserName::try_from(self.user_name)?,
                full_name: FullName::try_from(self.full_name)?,
                email: None,
                created_on: ctx.time.into(),
                created_by_id: ctx.user_id.into(),
                modified_on: ctx.time.into(),
                modified_by_id: ctx.user_id.into(),
                password_hash: PasswordHash::try_from(create_password_hash(
                    pw_cfg,
                    &td_common::random::password(),
                ))?,
                password_set_on: PasswordChangeTime::try_from(&now)?,
                password_must_change: PasswordMustChange::FALSE,
                enabled: UserEnabled::TRUE,
                system: UserSystem::TRUE,
                session_epoch: SessionEpoch::default(),
            })
            .await?;
        }

        let _: UserDB = conn.for_update().fetch_one(&user).await?;

        let wanted = self.grants;
        let held: Vec<PermissionDB> = conn.for_update().fetch_all(&role).await?;
        let on_all = |p: &PermissionDB| p.entity_id == EntityId::all_entities();
        for stale in held.iter().filter(|p| {
            !on_all(p) || !wanted.contains(&(p.entity_type.as_str(), p.permission_type.as_str()))
        }) {
            conn.delete::<PermissionDB>(stale.id).await?;
        }
        for &(entity, permission) in wanted {
            let granted = held.iter().any(|p| {
                on_all(p)
                    && p.entity_type.as_str() == entity
                    && p.permission_type.as_str() == permission
            });
            if !granted {
                conn.insert(&PermissionDB {
                    id: PermissionId::default(),
                    role_id: role,
                    permission_type: PermissionType::try_from(permission)?,
                    entity_type: PermissionEntityType::try_from(entity)?,
                    entity_id: EntityId::all_entities(),
                    granted_by_id: ctx.user_id,
                    granted_on: ctx.time,
                    fixed: Fixed::TRUE,
                })
                .await?;
            }
        }

        let assigned = conn
            .fetch_optional::<UserRoleDB>(and!(&user, &role))
            .await?
            .is_some();
        if !assigned {
            conn.insert(&UserRoleDB {
                id: UserRoleId::default(),
                user_id: user,
                role_id: role,
                added_on: ctx.time,
                added_by_id: ctx.user_id.into(),
                fixed: Fixed::TRUE,
            })
            .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{EXPLORER, ServiceIdentity};
    use crate::security::representability::check_representability;
    use td_database::access::{DbPool, Global, RO, RW};
    use td_database::domain::{Apiserver, DomainConnection, DomainPools};
    use td_database::pool::TdPool;
    use td_objects::and;
    use td_objects::dxo::permission::PermissionDB;
    use td_objects::dxo::service_token::ServiceTokenDB;
    use td_objects::dxo::user::UserDB;
    use td_objects::types::basic::{
        AtTime, EntityId, Fixed, PermissionEntityType, PermissionId, PermissionType, RoleId,
        ServiceToken, TokenScope, TokenSystem, UserId,
    };
    use td_queries::Queries;
    use td_security::config::PasswordHashingConfig;
    use td_security::{DEFAULT_IDS, token};

    const GRANTED: ServiceIdentity = ServiceIdentity {
        user_name: "granted_identity",
        full_name: "Granted identity",
        role_name: "granted_identity",
        role_description: "An identity holding one grant",
        user_id: [0xA0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0x01],
        role_id: [0xA0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0x02],
        grants: &[("system", "create_projects")],
        token_comment: "Granted identity",
    };

    fn pools(db: &TdPool) -> DbPool<Global> {
        DbPool::new(DomainPools::of_apiserver(db.clone()), Global)
    }

    async fn system_tokens(db: &TdPool) -> Vec<ServiceTokenDB> {
        let mut conn =
            DomainConnection::<Apiserver, Global, RO>::asserted(db.begin().await.unwrap());
        conn.fetch_all(and!(&EXPLORER.user_id(), &TokenSystem::TRUE))
            .await
            .unwrap()
    }

    fn grants(permissions: &[PermissionDB]) -> Vec<(String, String)> {
        let mut out: Vec<_> = permissions
            .iter()
            .map(|p| {
                (
                    p.entity_type.as_str().to_string(),
                    p.permission_type.as_str().to_string(),
                )
            })
            .collect();
        out.sort();
        out
    }

    fn stray_grant(role_id: RoleId) -> PermissionDB {
        PermissionDB {
            id: PermissionId::default(),
            role_id,
            permission_type: PermissionType::try_from("develop_project").unwrap(),
            entity_type: PermissionEntityType::try_from("project").unwrap(),
            entity_id: EntityId::all_entities(),
            granted_by_id: UserId::system(),
            granted_on: AtTime::default(),
            fixed: Fixed::TRUE,
        }
    }

    #[test]
    fn the_ids_are_clear_of_the_default_ones() {
        for id in [EXPLORER.user_id, EXPLORER.role_id] {
            assert!(DEFAULT_IDS.iter().all(|default| default[0] != id[0]));
        }
    }

    #[td_test::test(db)]
    async fn boot_seeds_the_explorer_with_its_token_and_drops_it_when_unset(db: TdPool) {
        let configured = ServiceToken::try_from(token::generate()).unwrap();
        let pw_cfg = PasswordHashingConfig::default();
        for _ in 0..2 {
            EXPLORER
                .seed(&pools(&db), &pw_cfg, Some(&configured))
                .await
                .unwrap();
        }
        let held = system_tokens(&db).await;
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].digest.as_str(), token::digest(&configured));
        assert_eq!(held[0].scope, TokenScope::Identity);

        let mut conn =
            DomainConnection::<Apiserver, Global, RO>::asserted(db.begin().await.unwrap());
        let user: UserDB = conn.fetch_one(&EXPLORER.user_id()).await.unwrap();
        assert_eq!(user.name.as_str(), "connection_explorer");
        assert!(
            check_representability(&mut conn).await.unwrap().is_empty(),
            "its role leaves the configuration representable in simple mode"
        );
        drop(conn);

        EXPLORER.seed(&pools(&db), &pw_cfg, None).await.unwrap();
        assert!(system_tokens(&db).await.is_empty());
    }

    #[td_test::test(db)]
    async fn a_seed_keeps_the_grants_the_role_holds_and_revokes_the_rest(db: TdPool) {
        let pw_cfg = PasswordHashingConfig::default();
        for identity in [&EXPLORER, &GRANTED] {
            identity.seed(&pools(&db), &pw_cfg, None).await.unwrap();
            let mut conn =
                DomainConnection::<Apiserver, Global, RW>::asserted(db.begin().await.unwrap());
            conn.insert(&stray_grant(identity.role_id())).await.unwrap();
            conn.commit().await.unwrap();

            identity.seed(&pools(&db), &pw_cfg, None).await.unwrap();

            let mut conn =
                DomainConnection::<Apiserver, Global, RO>::asserted(db.begin().await.unwrap());
            let held = conn
                .fetch_all::<PermissionDB>(&identity.role_id())
                .await
                .unwrap();
            let wanted: Vec<_> = identity
                .grants
                .iter()
                .map(|(entity, permission)| (entity.to_string(), permission.to_string()))
                .collect();
            assert_eq!(grants(&held), wanted, "{}", identity.user_name);
        }
    }
}
