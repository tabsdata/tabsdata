//
// Copyright 2026 Tabsdata Inc.
//

//! [`SchemaOwner`] — the pool on one component's schema, as its owner.

use crate::components::sql::{execute_batch_tx, revoke_schema_privileges_sql};
#[cfg(any(test, feature = "test-utils"))]
use crate::components::sql::{
    grant_across_projects_self_membership_sql, grant_rls_role_maintain_sql,
    grant_rls_role_self_membership_sql, rls_roles_sql,
};
use crate::config::{ComponentTarget, RlsRoles, Schema};
use crate::error::DbError;
use crate::sea_query::builder::SeaQueryExt;
use crate::sea_query::catalog::{current_user, has_role, only_if, role_exists};
use sea_query::{Expr, ExprTrait, Func, Query};
use sqlx::PgPool;
use td_schema::ACROSS_PROJECTS_ROLE;
use tracing::{debug, instrument};

/// Its DDL rights reach its own schema only.
#[derive(Debug, Clone)]
pub struct SchemaOwner {
    pub(super) pool: PgPool,
    pub(crate) schema: Schema,
    pub(crate) roles: RlsRoles,
}

impl SchemaOwner {
    #[instrument(
        name = "db.schema_owner.connect",
        skip_all,
        level = "debug",
        err(Debug)
    )]
    pub async fn connect(target: &ComponentTarget) -> Result<Self, DbError> {
        let pool = target.connect_owner().await?;
        debug!("Connected to schema owner pool: {pool:#?}");
        Ok(Self {
            pool,
            schema: target.schema.clone(),
            roles: target.roles.clone(),
        })
    }

    /// PostgreSQL 15 or newer: without `security_invoker` views a view
    /// evaluates as its owner and bypasses project isolation.
    pub(crate) async fn check_upgrader_permissions(&self) -> Result<(), DbError> {
        let schema = &self.schema;
        let can_create: Option<bool> = Query::select()
            .expr(Func::cust("has_schema_privilege").args([
                current_user(),
                Expr::val(schema.to_string()),
                Expr::val("CREATE"),
            ]))
            .build_query_scalar()
            .fetch_optional(&self.pool)
            .await
            .map_err(DbError::SqlError)?;
        if !matches!(can_create, Some(true)) {
            return Err(DbError::UpgraderLacksPermissions(format!(
                "CREATE on schema {schema}"
            )));
        }
        debug!("db.pool.check: upgrader permissions OK");
        Ok(())
    }

    /// Checked although `db upgrade` ensures them first: a non-superuser
    /// admin holds no `ADMIN` on a marker somebody else created, so that
    /// grant may be missing — and without it cross-project reads return
    /// nothing and a data delta rewrites no rows. The error carries the
    /// statements a DBA has to run.
    pub(crate) async fn check_across_projects_memberships(&self) -> Result<(), DbError> {
        let (tenant, across) = (&self.roles.in_project, &self.roles.across_projects);
        let (marker, has_tenant, has_across) = (
            role_exists(ACROSS_PROJECTS_ROLE),
            role_exists(tenant),
            role_exists(across),
        );
        let found: Option<(bool, bool, bool, bool, bool)> = Query::select()
            .expr(has_tenant)
            .expr(has_across.clone())
            .expr(marker.clone())
            .expr(only_if(
                marker.clone().and(has_across),
                has_role(Expr::val(across.to_string()), ACROSS_PROJECTS_ROLE, "USAGE"),
            ))
            .expr(only_if(
                marker,
                has_role(current_user(), ACROSS_PROJECTS_ROLE, "USAGE"),
            ))
            .build_query_as()
            .fetch_optional(&self.pool)
            .await
            .map_err(DbError::SqlError)?;
        let (has_tenant, has_across, has_marker, across_member, self_member) =
            found.unwrap_or_default();
        let missing = [
            (has_tenant, format!("CREATE ROLE \"{tenant}\" NOBYPASSRLS;")),
            (has_across, format!("CREATE ROLE \"{across}\" NOBYPASSRLS;")),
            (
                has_marker,
                format!("CREATE ROLE \"{ACROSS_PROJECTS_ROLE}\" NOBYPASSRLS NOLOGIN;"),
            ),
            (
                across_member,
                format!("GRANT \"{ACROSS_PROJECTS_ROLE}\" TO \"{across}\";"),
            ),
            (
                self_member,
                format!("GRANT \"{ACROSS_PROJECTS_ROLE}\" TO CURRENT_USER;"),
            ),
        ]
        .into_iter()
        .filter_map(|(held, statement)| (!held).then_some(statement))
        .collect::<Vec<_>>()
        .join(" ");
        if missing.is_empty() {
            debug!("db.pool.check: across-projects memberships OK");
            Ok(())
        } else {
            Err(DbError::MissingAcrossProjectsMembership(missing))
        }
    }

    /// The test factories connect as a superuser that owns the schema
    /// itself, so the memberships go to the connected role.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn ensure_own_rls_roles(&self) -> Result<(), DbError> {
        let roles = &self.roles;
        let mut stmts = Vec::from(rls_roles_sql(roles));
        stmts.push(grant_across_projects_self_membership_sql());
        stmts.push(grant_rls_role_self_membership_sql(&roles.in_project));
        stmts.push(grant_rls_role_self_membership_sql(&roles.across_projects));
        execute_batch_tx(&self.pool, &stmts).await
    }

    /// No cluster-global `CREATE ROLE`, so tests provision in parallel.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) async fn create_own_schema(&self) -> Result<(), DbError> {
        execute_batch_tx(
            &self.pool,
            &[format!("CREATE SCHEMA IF NOT EXISTS \"{}\"", self.schema)],
        )
        .await
    }

    /// Before any serving pool connects: a role whose `search_path` names a
    /// schema it cannot use resolves to no schema at all.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) async fn grant_rls_roles_schema_usage(&self) -> Result<(), DbError> {
        let (schema, roles) = (&self.schema, &self.roles);
        execute_batch_tx(
            &self.pool,
            &[
                format!(
                    "GRANT USAGE ON SCHEMA \"{schema}\" TO \"{}\"",
                    roles.in_project
                ),
                format!(
                    "GRANT USAGE ON SCHEMA \"{schema}\" TO \"{}\"",
                    roles.across_projects
                ),
            ],
        )
        .await
    }

    /// So the RLS roles' `ANALYZE` takes effect on tables they do not own.
    /// After [`Self::upgrade`], once the tables exist.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) async fn grant_rls_roles_maintain(&self) -> Result<(), DbError> {
        execute_batch_tx(
            &self.pool,
            &[
                grant_rls_role_maintain_sql(&self.schema, &self.roles.in_project),
                grant_rls_role_maintain_sql(&self.schema, &self.roles.across_projects),
            ],
        )
        .await
    }

    /// Before [`ServerAdmin::retire_roles`](crate::components::ServerAdmin::retire_roles):
    /// only the owner can revoke what it granted.
    pub(crate) async fn revoke_schema_privileges(&self, roles: &[String]) -> Result<(), DbError> {
        let stmts: Vec<String> = roles
            .iter()
            .map(|role| revoke_schema_privileges_sql(&self.schema, role))
            .collect();
        execute_batch_tx(&self.pool, &stmts).await
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }
}
