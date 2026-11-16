//
// Copyright 2026 Tabsdata Inc.
//

//! Opens pools on resolved targets: a component's serving and owner pools on
//! a [`ComponentTarget`], the privileged pool on a [`ServerTarget`]. A
//! connect never boots a server and never creates a role: `td_dbmanager`
//! does both beforehand.

use crate::config::{ComponentTarget, PoolConfig, PostgresConnect, RlsRoles, ServerTarget};
use crate::connection::{ACROSS_PROJECTS_ROLE_GUC, IN_PROJECT_ROLE_GUC};
use crate::error::DbError;
use crate::pool::PoolKind;
use crate::pool::options::pg_connect_options;
use sqlx::pool::PoolOptions;
use sqlx::{ConnectOptions, Connection, PgPool, Postgres};
use std::time::Duration;
#[cfg(feature = "td-test")]
use td_schema::LEGACY_BYPASS_RLS_GUC;
use tracing::debug;

/// The longest a serving statement runs, its lock waits included.
const SERVING_STATEMENT_TIMEOUT: &str = "60s";
/// The longest a serving transaction sits idle between statements.
const SERVING_IDLE_IN_TRANSACTION_TIMEOUT: &str = "60s";

#[derive(Clone, Copy)]
enum Session<'a> {
    /// The raw privileged role, no home schema.
    Server,
    /// The raw owner role on its schema, with its DDL rights.
    Owner(&'a ComponentTarget),
    /// The owner login switched to the tenant RLS role on its schema.
    Serving(&'a ComponentTarget),
}

impl<'a> Session<'a> {
    fn component(self) -> Option<&'a ComponentTarget> {
        match self {
            Session::Server => None,
            Session::Owner(target) | Session::Serving(target) => Some(target),
        }
    }

    fn serves(self) -> bool {
        matches!(self, Session::Serving(_))
    }
}

impl ComponentTarget {
    /// The pool with its block's acquire timeout, which also bounds how long
    /// a unit from the pool waits on its project's lock. Assumes
    /// [`Self::probe_roles`] passed.
    pub(crate) async fn connect_serving(
        &self,
        kind: PoolKind,
    ) -> Result<(PgPool, Duration), DbError> {
        let pool = self.serving_pool_config(kind)?;
        let opened = open(&self.conn, pool, Session::Serving(self)).await?;
        Ok((opened, pool.acquire_timeout))
    }

    /// A serving pool has no default size: an absent block is a config error.
    fn serving_pool_config(&self, kind: PoolKind) -> Result<&PoolConfig, DbError> {
        self.pool
            .get(kind)
            .as_ref()
            .ok_or_else(|| DbError::MissingPoolConfig(kind.as_str(), self.schema.to_string()))
    }

    /// A pool cannot report an RLS role it may not switch to: a failing
    /// `after_connect` is retried until the acquire deadline and surfaces as
    /// `PoolTimedOut`. So the switch to each role is proven first, on one
    /// throwaway connection bounded by the regular pool's acquire timeout.
    /// `22023` (no such role — GUC validation, not `42704`) and `42501` (not
    /// a member) both mean neither `db create` nor `db upgrade` has run.
    pub(crate) async fn probe_roles(&self) -> Result<(), DbError> {
        let timeout = self.serving_pool_config(PoolKind::Regular)?.acquire_timeout;
        let conn_options = pg_connect_options(&self.conn);
        let roles = [&self.roles.in_project, &self.roles.across_projects];
        let probed = tokio::time::timeout(timeout, async {
            let mut conn = conn_options.connect().await.map_err(|e| (None, e))?;
            let mut switched = Ok(());
            for role in roles {
                if let Err(e) = sqlx::query("SELECT set_config('role', $1, false)")
                    .bind(role)
                    .execute(&mut conn)
                    .await
                {
                    switched = Err((Some(role), e));
                    break;
                }
            }
            let _ = conn.close().await;
            switched
        })
        .await
        .unwrap_or(Err((None, sqlx::Error::PoolTimedOut)));
        match probed {
            Ok(()) => Ok(()),
            Err((Some(role), e))
                if matches!(
                    e.as_database_error().and_then(|db| db.code()).as_deref(),
                    Some("22023" | "42501")
                ) =>
            {
                Err(DbError::AppRoleNotSwitchable(
                    role.to_owned(),
                    self.schema.to_string(),
                    e,
                ))
            }
            Err((_, e)) => Err(DbError::FailedToConnectToDatabase(e)),
        }
    }

    /// Sets no project scope: an unscoped write into a project-scoped table
    /// fails closed.
    pub(crate) async fn connect_owner(&self) -> Result<PgPool, DbError> {
        let pool = admin_pool_config(self.pool.admin.as_ref());
        open(&self.conn, &pool, Session::Owner(self)).await
    }
}

impl ServerTarget {
    pub(crate) async fn connect(&self) -> Result<PgPool, DbError> {
        let pool = admin_pool_config(self.pool.as_ref());
        open(&self.conn, &pool, Session::Server).await
    }
}

fn admin_pool_config(admin: Option<&PoolConfig>) -> PoolConfig {
    admin.cloned().unwrap_or_else(|| PoolConfig {
        min_connections: 1,
        max_connections: 1,
        ..PoolConfig::default()
    })
}

fn pool_options(pool: &PoolConfig) -> PoolOptions<Postgres> {
    PoolOptions::new()
        .max_connections(pool.max_connections)
        .min_connections(pool.min_connections)
        .acquire_timeout(pool.acquire_timeout)
        .max_lifetime(pool.max_lifetime)
        .idle_timeout(pool.idle_timeout)
        .test_before_acquire(pool.test_before_acquire)
        .acquire_time_level(pool.acquire_time_level)
        .acquire_slow_level(pool.acquire_slow_level)
        .acquire_slow_threshold(pool.acquire_slow_threshold)
}

/// Every connection of a component's pools: its schema as `search_path`, and
/// the role names its per-transaction scope switch reads.
macro_rules! home_session {
    () => {
        "SELECT set_config('search_path', $1, false), \
         set_config($2, $3, false), set_config($4, $5, false)"
    };
}

/// A serving connection also switches to its session role, so requests run
/// under row-level security. No session is pinned read-only: serving pools
/// carry writes, and a read is read-only by its own `BEGIN`.
macro_rules! serving_session {
    () => {
        concat!(
            home_session!(),
            ", set_config('role', $6, false), \
             set_config('statement_timeout', $7, false), \
             set_config('idle_in_transaction_session_timeout', $8, false)"
        )
    };
}

const HOME_SESSION: &str = home_session!();

#[cfg(not(feature = "td-test"))]
const SERVING_SESSION: &str = serving_session!();

/// Test builds admit the pre-v4 policy of the archived schemas the ladder
/// tests install.
#[cfg(feature = "td-test")]
const SERVING_SESSION: &str = concat!(serving_session!(), ", set_config($9, 'on', false)");

impl RlsRoles {
    /// The tenant role. Test builds start across projects, so an unscoped
    /// read spans them.
    fn session_role(&self) -> &str {
        #[cfg(not(feature = "td-test"))]
        return &self.in_project;
        #[cfg(feature = "td-test")]
        return &self.across_projects;
    }
}

/// The serving session authenticates as the schema owner; the owner session
/// keeps its DDL rights. An upgrade transaction scopes itself across projects
/// through the role names, so the owner session sets them too.
async fn open(
    conn: &PostgresConnect,
    pool: &PoolConfig,
    session: Session<'_>,
) -> Result<PgPool, DbError> {
    let conn_options = pg_connect_options(conn);
    let serves = session.serves();
    // The connect options carry the password: log the target only.
    debug!(
        serving = serves,
        host = conn_options.get_host(),
        port = conn_options.get_port(),
        database = conn_options.get_database().unwrap_or_default(),
        "Connecting postgres pool (user/password redacted)"
    );
    let home = session.component().map(|target| {
        (
            format!("\"{}\"", target.schema.replace('"', "\"\"")),
            target.roles.clone(),
        )
    });
    let statement = if serves {
        SERVING_SESSION
    } else {
        HOME_SESSION
    };
    let pool_options = pool_options(pool).after_connect(move |conn, _meta| {
        let home = home.clone();
        Box::pin(async move {
            let Some((search_path, roles)) = home else {
                return Ok(());
            };
            let session_role = roles.session_role().to_owned();
            let query = sqlx::query(statement)
                .bind(search_path)
                .bind(IN_PROJECT_ROLE_GUC)
                .bind(roles.in_project)
                .bind(ACROSS_PROJECTS_ROLE_GUC)
                .bind(roles.across_projects);
            let query = if serves {
                let query = query
                    .bind(session_role)
                    .bind(SERVING_STATEMENT_TIMEOUT)
                    .bind(SERVING_IDLE_IN_TRANSACTION_TIMEOUT);
                #[cfg(feature = "td-test")]
                let query = query.bind(LEGACY_BYPASS_RLS_GUC);
                query
            } else {
                query
            };
            query.execute(&mut *conn).await?;
            Ok(())
        })
    });
    debug!("Database(serving:{serves}). Pool options: {pool_options:#?}");
    Ok(pool_options.connect_with(conn_options).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{PoolsConfig, PostgresConfig, Schema};
    use crate::connection::PgConnectionExt;
    use crate::pool::TdPool;
    use crate::test_utils::domain::PostgresDomain;
    use crate::test_utils::{domain, postgres};
    use std::time::Duration;
    use tracing::log::LevelFilter;

    fn target(pool: PoolsConfig) -> ComponentTarget {
        ComponentTarget {
            conn: PostgresConnect {
                options: PostgresConfig::default(),
                username: "user".to_string(),
                password: "pass".to_string(),
            },
            schema: Schema::new("public"),
            roles: RlsRoles {
                in_project: "in_project".to_string(),
                across_projects: "across_projects".to_string(),
            },
            pool,
        }
    }

    /// The read path's only guard, now that the regular pool carries writes
    /// too: `begin_ro` rejects them per transaction.
    #[td_test::domain("apiserver_postgres_internals")]
    #[tokio::test]
    async fn pg_begin_ro_rejects_writes(domain_apiserver_postgres_internals: PostgresDomain) {
        let test_db = postgres::pool(&domain_apiserver_postgres_internals).await;
        let config = postgres::schema_target(
            &domain::admin_base(&domain_apiserver_postgres_internals),
            test_db.schema(),
        );
        let pool = TdPool::connect(&config).await.unwrap();
        let mut conn = pool.begin_ro().await.unwrap();
        let err = conn
            .execute_batch(&["CREATE TABLE ro_trx_guard (x INT)".to_string()])
            .await
            .expect_err("write must fail on a read connection");
        assert_eq!(
            err.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("25006")
        );
    }

    /// A request dropped while its `BEGIN` is in flight must not hand the
    /// next one its connection inside that transaction.
    #[td_test::domain("apiserver_postgres_internals")]
    #[tokio::test]
    async fn pg_begin_cancelled_in_flight_leaves_no_transaction(
        domain_apiserver_postgres_internals: PostgresDomain,
    ) {
        let test_db = postgres::pool(&domain_apiserver_postgres_internals).await;
        let mut config = postgres::schema_target(
            &domain::admin_base(&domain_apiserver_postgres_internals),
            test_db.schema(),
        );
        config.pool.regular = Some(PoolConfig {
            min_connections: 0,
            max_connections: 1,
            acquire_timeout: Duration::from_secs(10),
            ..PoolConfig::default()
        });
        let pool = TdPool::connect(&config).await.unwrap();
        pool.begin_ro().await.unwrap().rollback().await.unwrap();
        for micros in (0..2000).step_by(10) {
            let _ = tokio::time::timeout(Duration::from_micros(micros), pool.begin_ro()).await;

            let mut conn = pool.begin_read_committed().await.unwrap();
            let read_only: String = sqlx::query_scalar("SHOW transaction_read_only")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            assert_eq!(read_only, "off", "dropped after {micros}µs");
            conn.rollback().await.unwrap();
        }
    }

    #[test]
    fn pool_options_full_mapping() {
        let pool = PoolConfig {
            min_connections: 3,
            max_connections: 17,
            acquire_timeout: Duration::from_secs(11),
            max_lifetime: Some(Duration::from_secs(1200)),
            idle_timeout: None,
            test_before_acquire: false,
            acquire_time_level: LevelFilter::Debug,
            acquire_slow_level: LevelFilter::Error,
            acquire_slow_threshold: Duration::from_secs(7),
        };
        let options = pool_options(&pool);
        assert_eq!(options.get_min_connections(), 3);
        assert_eq!(options.get_max_connections(), 17);
        assert_eq!(options.get_acquire_timeout(), Duration::from_secs(11));
        assert_eq!(options.get_max_lifetime(), Some(Duration::from_secs(1200)));
        assert_eq!(options.get_idle_timeout(), None);
        assert!(!options.get_test_before_acquire());
        assert_eq!(options.get_acquire_slow_threshold(), Duration::from_secs(7));
    }

    /// Each serving pool reads its own explicit block; nothing is inherited
    /// and an absent block is a configuration error.
    #[test]
    fn each_serving_pool_reads_its_own_block() {
        let block = |max_connections| PoolConfig {
            min_connections: 1,
            max_connections,
            ..PoolConfig::default()
        };
        let config = target(PoolsConfig {
            regular: Some(block(50)),
            system: Some(block(10)),
            admin: None,
        });
        let max = |kind| config.serving_pool_config(kind).unwrap().max_connections;
        assert_eq!(max(PoolKind::Regular), 50);
        assert_eq!(max(PoolKind::System), 10);

        let error = target(PoolsConfig::default())
            .serving_pool_config(PoolKind::Regular)
            .unwrap_err();
        assert!(
            matches!(error, DbError::MissingPoolConfig(..)),
            "expected MissingPoolConfig, got: {error:?}"
        );
    }

    /// A serving connect whose app role cannot be switched to (missing role —
    /// provisioning never ran) surfaces as [`DbError::AppRoleNotSwitchable`],
    /// not as an opaque pool timeout.
    #[td_test::domain("apiserver_postgres_internals")]
    #[tokio::test]
    async fn serving_connect_surfaces_unswitchable_app_role(
        domain_apiserver_postgres_internals: PostgresDomain,
    ) {
        let config = ComponentTarget {
            conn: domain::admin_base(&domain_apiserver_postgres_internals),
            schema: Schema::new("public"),
            roles: RlsRoles {
                in_project: format!("td_no_role_{}", td_common::id::id()),
                across_projects: format!("td_no_role_{}", td_common::id::id()),
            },
            pool: PoolsConfig {
                regular: Some(PoolConfig {
                    min_connections: 1,
                    max_connections: 2,
                    acquire_timeout: Duration::from_secs(3),
                    ..PoolConfig::default()
                }),
                ..Default::default()
            },
        };
        let error = config.probe_roles().await.unwrap_err();
        assert!(
            matches!(error, DbError::AppRoleNotSwitchable(..)),
            "expected AppRoleNotSwitchable, got: {error:?}"
        );
    }

    /// The admin connection defaults to a single raw-role connection when the
    /// entry carries no `admin` block, and honors one when it does.
    #[test]
    fn admin_block_defaults_and_overrides() {
        let admin = admin_pool_config(None);
        assert_eq!(admin.min_connections, 1);
        assert_eq!(admin.max_connections, 1);

        let admin = admin_pool_config(Some(&PoolConfig {
            min_connections: 1,
            max_connections: 2,
            acquire_timeout: Duration::from_secs(9),
            ..PoolConfig::default()
        }));
        assert_eq!(admin.max_connections, 2);
        assert_eq!(admin.acquire_timeout, Duration::from_secs(9));
    }
}
