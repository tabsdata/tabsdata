//
// Copyright 2026 Tabsdata Inc.
//

//! [`TdPool`] — the serving application pool handed to the running server.

use crate::access::lock_order::SharedLockRanks;
use crate::config::ComponentTarget;
use crate::connection::{IN_PROJECT_ROLE_GUC, PgConnectionExt};
use crate::error::DbError;
use crate::pool::PoolKind;
use crate::sea_query::builder::SeaQueryExt;
use crate::sea_query::catalog::{current_setting, current_user, has_role};
use sea_query::{Alias, Expr, ExprTrait, Query};
use sqlx::PgPool;
use sqlx::{Error, Postgres, Transaction};
use std::time::Duration;
use td_schema::ACROSS_PROJECTS_ROLE;
use tracing::{debug, info, instrument};

/// Its connections run as the tenant RLS role, so every request is enforced
/// by row-level security. It carries no privileged connection.
#[derive(Debug, Clone)]
pub struct TdPool {
    pub(crate) pool: PgPool,
    /// Also bounds how long a unit waits on its project's lock.
    pub(crate) acquire_timeout: Duration,
    /// Where its schema's tables come in the row-lock order, read by the
    /// first unit that locks a row.
    pub(crate) lock_ranks: SharedLockRanks,
}

impl AsRef<PgPool> for TdPool {
    fn as_ref(&self) -> &PgPool {
        &self.pool
    }
}

impl TdPool {
    pub(crate) async fn connect(target: &ComponentTarget) -> Result<Self, DbError> {
        target.probe_roles().await?;
        Self::connect_kind(target, PoolKind::Regular).await
    }

    /// Unprobed: opened after [`Self::connect`] on the same target.
    #[instrument(name = "db.pool.connect", skip(target), level = "info", err(Debug))]
    pub(crate) async fn connect_kind(
        target: &ComponentTarget,
        kind: PoolKind,
    ) -> Result<Self, DbError> {
        info!(%kind, "db.pool.connect: opening serving pool");
        let (pool, acquire_timeout) = target.connect_serving(kind).await?;
        debug!("Connected to database pool: {pool:#?}");
        Ok(Self {
            pool,
            acquire_timeout,
            lock_ranks: SharedLockRanks::default(),
        })
    }

    /// This pool's connections, up to `max_connections` of them: a test pool
    /// holds two, too few for a test's units to meet as a server's do.
    #[cfg(feature = "td-test")]
    pub fn widened(&self, max_connections: u32) -> Self {
        Self {
            pool: self
                .pool
                .options()
                .clone()
                .max_connections(max_connections)
                .connect_lazy_with((*self.pool.connect_options()).clone()),
            acquire_timeout: self.acquire_timeout,
            lock_ranks: self.lock_ranks.clone(),
        }
    }

    pub fn acquire_timeout(&self) -> Duration {
        self.acquire_timeout
    }

    /// Verify the **serving** pool's connections are correctly scoped for RLS:
    /// the role `after_connect` switched them to does **not** bypass
    /// row-level security (no SUPERUSER / BYPASSRLS), and the tenant role does
    /// not hold the `across_projects` membership — which would make that
    /// policy apply to tenant reads and collapse isolation.
    /// Project isolation rests entirely on RLS — `FORCE ROW LEVEL SECURITY` only
    /// reaches a non-superuser table owner — so a serving role that bypassed it
    /// would let every project read and write every other project's rows,
    /// silently. The query runs on the serving pool, so `current_user` is the
    /// after_connect role. Fail closed at startup
    /// ([`DbError::ConnectedRoleBypassesRls`]). PostgreSQL only (no RLS elsewhere).
    pub(crate) async fn check_rls_posture(&self) -> Result<(), DbError> {
        let bypasses: Option<bool> = Query::select()
            .expr(Expr::col(Alias::new("rolsuper")).or(Expr::col(Alias::new("rolbypassrls"))))
            .from(Alias::new("pg_roles"))
            .and_where(Expr::col(Alias::new("rolname")).eq(current_user()))
            .build_query_scalar()
            .fetch_optional(&self.pool)
            .await
            .map_err(DbError::SqlError)?;
        if matches!(bypasses, Some(true)) {
            return Err(DbError::ConnectedRoleBypassesRls);
        }
        let tenant_bypasses: Option<bool> = Query::select()
            .expr(has_role(
                current_setting(IN_PROJECT_ROLE_GUC),
                ACROSS_PROJECTS_ROLE,
                "USAGE",
            ))
            .build_query_scalar()
            .fetch_optional(&self.pool)
            .await
            .map_err(DbError::SqlError)?;
        if matches!(tenant_bypasses, Some(true)) {
            return Err(DbError::TenantRoleSpansProjects);
        }
        debug!("db.pool.check: serving RLS posture OK");
        Ok(())
    }

    /// Run `stmts` as one committed transaction on the serving pool — used by a
    /// component's [`seed`](crate::components::SchemaComponent::seed) to apply
    /// its idempotent baseline-content sync.
    pub async fn execute_batch(&self, stmts: &[String]) -> Result<(), DbError> {
        let mut conn = self.begin().await.map_err(DbError::SqlError)?;
        conn.execute_batch(stmts).await.map_err(DbError::SqlError)?;
        conn.commit().await.map_err(DbError::SqlError)?;
        Ok(())
    }

    pub async fn begin(&self) -> Result<Transaction<'static, Postgres>, Error> {
        let pool = self.pool.clone();
        uncancellable(async move { pool.begin().await }).await
    }

    /// A snapshot per statement, whatever the server's default level: a row
    /// lock waits for its holder and then reads the row as it was left.
    pub async fn begin_read_committed(&self) -> Result<Transaction<'static, Postgres>, Error> {
        let pool = self.pool.clone();
        uncancellable(async move {
            pool.begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
                .await
        })
        .await
    }

    /// `READ ONLY`, which the RLS `SET LOCAL` needs to scope to and in which a
    /// stray write fails loudly; `REPEATABLE READ`, so all its statements read
    /// one snapshot and a commit cannot land between two of them. A read-only
    /// transaction never fails to serialize there.
    pub async fn begin_ro(&self) -> Result<Transaction<'static, Postgres>, Error> {
        let pool = self.pool.clone();
        uncancellable(async move {
            pool.begin_with("BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ")
                .await
        })
        .await
    }

    /// Close the sqlx pool, waiting for connections to drain. The serving pool
    /// owns no server lifecycle, so this is the serving-side of a graceful
    /// shutdown; the embedded server is stopped out of band (`td_dbmanager stop`).
    pub async fn shutdown(&self) {
        self.pool.close().await;
    }
}

/// Runs a transaction's opening to completion even when its caller is dropped
/// (an HTTP handler whose client went away): sqlx 0.9.0 raises the transaction
/// depth only once `BEGIN` has answered, so a drop in between queues no
/// rollback and the pool hands the next caller a connection still inside the
/// orphaned transaction. A completed but unclaimed transaction is dropped with
/// the task, which queues its rollback.
///
/// TODO: remove once the workspace's sqlx carries
/// <https://github.com/launchbadge/sqlx/pull/4394> (merged 2026-09-09 as
/// `f1e94ec`, unreleased as of 0.9.0); tracked by
/// <https://github.com/launchbadge/sqlx/issues/2805> and the release request
/// <https://github.com/launchbadge/sqlx/issues/4495>. Removing it must keep
/// `pg_begin_cancelled_in_flight_leaves_no_transaction` passing.
async fn uncancellable<T: Send + 'static>(
    opening: impl Future<Output = Result<T, Error>> + Send + 'static,
) -> Result<T, Error> {
    tokio::spawn(opening)
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))?
}
