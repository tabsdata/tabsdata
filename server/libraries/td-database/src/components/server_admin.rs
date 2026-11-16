//
// Copyright 2026 Tabsdata Inc.
//

//! [`ServerAdmin`] — the privileged pool on one `database_server:` entry.

use crate::components::sql::{
    OWNER_PASSWORD_GUC, create_owner_role_sql, create_schema_sql, drop_rls_role_sql,
    drop_unused_role_sql, execute_batch_tx, execute_batch_tx_with_secrets,
    grant_rls_role_membership_sql, revoke_membership_sql, rls_roles_sql,
};
use crate::config::{RlsRoles, Schema, ServerTarget};
use crate::error::DbError;
use crate::sea_query::builder::SeaQueryExt;
use crate::sea_query::catalog::{catalog_has, role_exists};
#[cfg(test)]
use sea_query::Expr;
use sea_query::{ExprTrait, Query};
use sqlx::PgPool;
use tracing::{debug, info, instrument};

/// The owner reaches the `across_projects` policy through its membership in
/// the across role, which [`rls_roles_sql`] puts in the marker.
fn rls_role_statements(owner: &Schema, roles: &RlsRoles) -> Vec<String> {
    let mut stmts = Vec::from(rls_roles_sql(roles));
    stmts.push(grant_rls_role_membership_sql(owner, &roles.in_project));
    stmts.push(grant_rls_role_membership_sql(owner, &roles.across_projects));
    stmts
}

/// It has no home schema: its DDL is schema-qualified.
#[derive(Debug, Clone)]
pub struct ServerAdmin {
    pub(super) pool: PgPool,
}

impl ServerAdmin {
    #[instrument(
        name = "db.server_admin.connect",
        skip_all,
        level = "debug",
        err(Debug)
    )]
    pub async fn connect(target: &ServerTarget) -> Result<Self, DbError> {
        let pool = target.connect().await.map_err(auth_hint)?;
        debug!("Connected to server admin pool: {pool:#?}");
        Ok(Self { pool })
    }

    /// The owner role is named after its schema. Table grants wait for the
    /// upgrade, once the tables exist.
    pub(crate) async fn provision(
        &self,
        schema: &Schema,
        password: &str,
        roles: &RlsRoles,
    ) -> Result<(), DbError> {
        let mut stmts = vec![
            create_owner_role_sql(schema),
            create_schema_sql(schema, schema),
        ];
        stmts.extend(rls_role_statements(schema, roles));
        execute_batch_tx_with_secrets(&self.pool, &[(OWNER_PASSWORD_GUC, password)], &stmts)
            .await?;
        info!(
            %schema,
            in_project = roles.in_project,
            across_projects = roles.across_projects,
            "Provisioned schema, owner and RLS roles"
        );
        Ok(())
    }

    /// Runs before the owner opens its ladder, because the owner cannot
    /// `CREATE ROLE` a role a new schema version introduces. Outside the
    /// upgrade transaction: holding a `pg_authid` lock for a whole upgrade
    /// would block every concurrent provision of the same role.
    pub(crate) async fn ensure_rls_roles(
        &self,
        owner: &Schema,
        roles: &RlsRoles,
    ) -> Result<(), DbError> {
        execute_batch_tx(&self.pool, &rls_role_statements(owner, roles)).await?;
        debug!(
            %owner,
            in_project = roles.in_project,
            across_projects = roles.across_projects,
            "Ensured RLS roles and owner memberships"
        );
        Ok(())
    }

    pub(crate) async fn drop_schema(&self, schema: &Schema) -> Result<(), DbError> {
        let stmts = vec![
            format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"),
            format!("DROP ROLE IF EXISTS \"{schema}\""),
        ];
        execute_batch_tx(&self.pool, &stmts).await?;
        debug!(%schema, "Dropped schema and owner");
        Ok(())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) async fn drop_schema_cascade(&self, schema: &str) -> Result<(), DbError> {
        execute_batch_tx(
            &self.pool,
            &[format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE")],
        )
        .await
    }

    /// After its schema is gone, so nothing of the component still needs it.
    /// Never the `across_projects` marker, which every deployment's policies
    /// name.
    pub async fn drop_rls_role(&self, role: &str) -> Result<(), DbError> {
        execute_batch_tx(&self.pool, &[drop_rls_role_sql(role)]).await?;
        debug!(role, "Dropped RLS role");
        Ok(())
    }

    /// Once every owner took back its privileges from `roles`: the owner
    /// leaves them, and each is dropped unless another deployment still
    /// grants it something.
    pub(crate) async fn retire_roles(
        &self,
        owner: &Schema,
        roles: &[String],
    ) -> Result<(), DbError> {
        let stmts: Vec<String> = roles
            .iter()
            .flat_map(|role| {
                [
                    revoke_membership_sql(role, owner),
                    drop_unused_role_sql(role),
                ]
            })
            .collect();
        execute_batch_tx(&self.pool, &stmts).await?;
        debug!(%owner, ?roles, "Retired legacy RLS roles");
        Ok(())
    }

    /// Whether the schema, its owner and either RLS role exist.
    pub(crate) async fn present(
        &self,
        schema: &Schema,
        roles: &RlsRoles,
    ) -> Result<(bool, bool, bool), DbError> {
        Query::select()
            .expr(catalog_has("pg_namespace", "nspname", schema))
            .expr(role_exists(schema))
            .expr(role_exists(&roles.in_project).or(role_exists(&roles.across_projects)))
            .build_query_as()
            .fetch_one(&self.pool)
            .await
            .map_err(DbError::SqlError)
    }

    #[cfg(test)]
    pub(crate) async fn schema_exists(&self, schema: &Schema) -> Result<bool, DbError> {
        self.exists(catalog_has("pg_namespace", "nspname", schema))
            .await
    }

    #[cfg(test)]
    pub(crate) async fn role_exists(&self, role: &str) -> Result<bool, DbError> {
        self.exists(role_exists(role)).await
    }

    #[cfg(test)]
    async fn exists(&self, object: Expr) -> Result<bool, DbError> {
        Query::select()
            .expr(object)
            .build_query_scalar()
            .fetch_one(&self.pool)
            .await
            .map_err(DbError::SqlError)
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }
}

/// `28P01` on a managed server usually means its data directory still holds
/// the credentials it was initialized with, from before a secret rotation.
fn auth_hint(error: DbError) -> DbError {
    match &error {
        DbError::FailedToConnectToDatabase(sqlx::Error::Database(db))
            if db.code().as_deref() == Some("28P01") =>
        {
            DbError::ServerAuthenticationFailed(db.to_string())
        }
        _ => error,
    }
}
