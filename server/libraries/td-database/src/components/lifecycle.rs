//
// Copyright 2026 Tabsdata Inc.
//

//! The management phases, one method each. A phase runs component by
//! component, each on the least privileged pool it can: its server's admin to
//! provision, ensure and retire roles, inspect and drop ([`ComponentAdmins`],
//! one pool per component for the whole command); its schema's owner to
//! upgrade; a serving pool for the rest ([`ResolvedComponents`]).

use crate::components::plan::ComponentUpgrade;
use crate::components::resolved::{AdministeredComponents, ResolvedComponent, ResolvedComponents};
use crate::components::server_admin::ServerAdmin;
use crate::config::{RlsRoles, Schema};
use crate::domain::DomainPools;
use crate::error::DbError;
use crate::pool::state::db_version;
use crate::pool::{ComponentPools, TdPool};
use sqlx::Connection;
use std::collections::BTreeMap;
use tracing::{debug, info, warn};

/// The owner role is named after the schema.
#[derive(Debug, Clone)]
pub struct ComponentObjects {
    pub key: &'static str,
    pub schema: Schema,
    pub schema_present: bool,
    pub owner_present: bool,
    pub roles: RlsRoles,
    pub roles_present: bool,
}

pub struct ComponentStatus {
    pub key: &'static str,
    pub schema: Schema,
    pub db_version: Option<usize>,
    pub current: bool,
}

impl ResolvedComponents {
    pub async fn upgrade(&self) -> Result<Vec<ComponentUpgrade>, DbError> {
        let mut upgraded = Vec::new();
        for resolved in self.iter() {
            let component = resolved.component;
            info!(
                component = component.key(),
                schema = %resolved.schema,
                version = component.schema_source().current_version(),
                "Upgrading component"
            );
            let action = resolved
                .with_owner(async |owner| owner.upgrade(component).await)
                .await?;
            if action.is_none() {
                warn!(
                    component = component.key(),
                    schema = %resolved.schema,
                    "Component reported no schema version transition"
                );
            }
            upgraded.push(ComponentUpgrade {
                key: component.key(),
                schema: resolved.schema.clone(),
                action,
            });
        }
        Ok(upgraded)
    }

    /// After [`Self::upgrade`], on create and on upgrade alike: each seed is
    /// an idempotent full sync. A component's own seed runs before the
    /// seeders contributed to it.
    pub async fn seed(&self) -> Result<(), DbError> {
        for resolved in self.iter() {
            resolved
                .with_serving(async |serving| self.seed_component(resolved, serving).await)
                .await?;
            info!(component = resolved.key(), schema = %resolved.schema, "Baseline seeded");
        }
        Ok(())
    }

    async fn seed_component(
        &self,
        resolved: &ResolvedComponent,
        serving: &TdPool,
    ) -> Result<(), DbError> {
        let key = resolved.key();
        resolved.component.seed(serving).await?;
        for seeder in self.registry().seeders(key) {
            debug!(
                component = key,
                seeder = seeder.name,
                "Seeding baseline content"
            );
            (seeder.seed)(seeding_pools(key, serving))
                .await
                .map_err(|cause| DbError::BaselineSeedFailed(key, seeder.name, cause))?;
        }
        Ok(())
    }

    pub async fn check(&self) -> Result<(), DbError> {
        for resolved in self.iter() {
            resolved
                .with_serving(async |serving| resolved.check(serving).await)
                .await?;
        }
        Ok(())
    }

    pub async fn status(&self) -> Result<Vec<ComponentStatus>, DbError> {
        let mut out = Vec::new();
        for resolved in self.iter() {
            let db_version = resolved
                .with_serving(async |serving| db_version(serving).await)
                .await?;
            out.push(ComponentStatus {
                key: resolved.key(),
                schema: resolved.schema.clone(),
                current: db_version == Some(resolved.component.schema_source().current_version()),
                db_version,
            });
        }
        Ok(out)
    }

    pub async fn ping(&self) -> Result<(), DbError> {
        for resolved in self.iter() {
            resolved
                .with_serving(async |serving| Ok(serving.begin().await?.ping().await?))
                .await?;
        }
        Ok(())
    }
}

/// Every component with its server's admin pool, open for one command.
pub struct ComponentAdmins<'a> {
    admins: Vec<(&'a ResolvedComponent, ServerAdmin)>,
}

impl AdministeredComponents {
    /// The pools are closed whatever `op` returns.
    pub async fn with_admins<T>(
        &self,
        op: impl AsyncFnOnce(&ComponentAdmins<'_>) -> Result<T, DbError>,
    ) -> Result<T, DbError> {
        let mut session = ComponentAdmins { admins: Vec::new() };
        let mut connected = Ok(());
        for administered in self.iter() {
            match administered.admin().await {
                Ok(admin) => session.admins.push((administered.resolved, admin)),
                Err(error) => {
                    connected = Err(error);
                    break;
                }
            }
        }
        let result = match connected {
            Ok(()) => op(&session).await,
            Err(error) => Err(error),
        };
        for (_, admin) in &session.admins {
            admin.close().await;
        }
        result
    }
}

impl ComponentAdmins<'_> {
    pub async fn inspect(&self) -> Result<Vec<ComponentObjects>, DbError> {
        let mut found = Vec::new();
        for (resolved, admin) in &self.admins {
            let (schema_present, owner_present, roles_present) =
                admin.present(&resolved.schema, &resolved.roles).await?;
            found.push(ComponentObjects {
                key: resolved.key(),
                schema: resolved.schema.clone(),
                schema_present,
                owner_present,
                roles: resolved.roles.clone(),
                roles_present,
            });
        }
        Ok(found)
    }

    /// Refuses, before changing any server, when a schema or its owner
    /// already exists: the DDL is idempotent, so a `create` over a live
    /// database would otherwise adopt its schemas. RLS roles a failed drop
    /// left behind are only reported. Returns the state it found.
    pub async fn provision(&self) -> Result<Vec<ComponentObjects>, DbError> {
        let before = self.inspect().await?;
        let present = held(&before, true);
        if !present.is_empty() {
            return Err(DbError::CreatePreconditionFailed(present.join(", ")));
        }
        for objects in before.iter().filter(|objects| objects.roles_present) {
            warn!(
                component = objects.key,
                in_project = %objects.roles.in_project,
                across_projects = %objects.roles.across_projects,
                "RLS roles already exist; provisioning reuses them"
            );
        }
        for (resolved, admin) in &self.admins {
            let password = resolved.owner_password()?;
            info!(
                component = resolved.key(),
                schema = %resolved.schema,
                version = resolved.component.schema_source().current_version(),
                "Provisioning component"
            );
            admin
                .provision(&resolved.schema, &password, &resolved.roles)
                .await?;
        }
        Ok(before)
    }

    /// Before [`ResolvedComponents::upgrade`], which runs as the owner and
    /// cannot create the roles a new schema version depends on. Refuses,
    /// before changing any server, when a schema or its owner is missing.
    /// Returns the state it found.
    pub async fn ensure_roles(&self) -> Result<Vec<ComponentObjects>, DbError> {
        let before = self.inspect().await?;
        let absent = held(&before, false);
        if !absent.is_empty() {
            return Err(DbError::UpgradePreconditionFailed(absent.join(", ")));
        }
        for (resolved, admin) in &self.admins {
            admin
                .ensure_rls_roles(&resolved.schema, &resolved.roles)
                .await?;
            info!(
                component = resolved.key(),
                owner = %resolved.schema,
                in_project = %resolved.roles.in_project,
                across_projects = %resolved.roles.across_projects,
                "RLS roles ensured"
            );
        }
        Ok(before)
    }

    /// After [`ResolvedComponents::upgrade`] granted each schema to its own
    /// roles: every owner first takes back what it granted the roles earlier
    /// releases shared, so a role another component or deployment still uses
    /// is the only kind left standing when they are dropped.
    pub async fn retire_legacy_roles(&self) -> Result<(), DbError> {
        let retiring = || {
            self.admins
                .iter()
                .filter(|(resolved, _)| !resolved.legacy_roles.is_empty())
        };
        for (resolved, _) in retiring() {
            resolved
                .with_owner(async |owner| {
                    owner.revoke_schema_privileges(&resolved.legacy_roles).await
                })
                .await?;
        }
        for (resolved, admin) in retiring() {
            admin
                .retire_roles(&resolved.schema, &resolved.legacy_roles)
                .await?;
            info!(
                component = resolved.key(),
                roles = ?resolved.legacy_roles,
                "Legacy RLS roles retired"
            );
        }
        Ok(())
    }

    /// Every schema first, then the roles: dropping a schema drops the
    /// privileges its objects granted them. The `across_projects` marker
    /// stays, since every deployment's policies name it.
    pub async fn drop_components(&self) -> Result<(), DbError> {
        for (resolved, admin) in &self.admins {
            admin.drop_schema(&resolved.schema).await?;
            info!(component = resolved.key(), schema = %resolved.schema, "Component dropped");
        }
        for (resolved, admin) in &self.admins {
            admin.drop_rls_role(&resolved.roles.in_project).await?;
            admin.drop_rls_role(&resolved.roles.across_projects).await?;
            admin
                .retire_roles(&resolved.schema, &resolved.legacy_roles)
                .await?;
        }
        Ok(())
    }
}

fn held(found: &[ComponentObjects], present: bool) -> Vec<String> {
    found
        .iter()
        .flat_map(|objects| {
            let mut held = Vec::new();
            if objects.schema_present == present {
                held.push(format!(
                    "component '{}' schema '{}'",
                    objects.key, objects.schema
                ));
            }
            if objects.owner_present == present {
                held.push(format!(
                    "component '{}' owner role '{}'",
                    objects.key, objects.schema
                ));
            }
            held
        })
        .collect()
}

fn seeding_pools(key: &'static str, serving: &TdPool) -> DomainPools {
    DomainPools::from_map(BTreeMap::from([(
        key,
        ComponentPools {
            regular: serving.clone(),
            system: None,
        },
    )]))
}
