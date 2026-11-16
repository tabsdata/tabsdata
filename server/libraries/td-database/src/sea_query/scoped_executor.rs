//
// Copyright 2026 Tabsdata Inc.
//

//! The test-only project-scoped executor: `db.scoped(p)` runs **each**
//! statement in its own transaction (begin → `SET LOCAL app.project_id` → run →
//! commit). Production never needs it — serving requests acquire an
//! already-scoped connection from their `DbPool` handle.
//!
//! For a multi-statement scope, scope one connection with
//! [`InProject`](crate::access::InProject); a plain `db.begin()` otherwise runs
//! as the connection's session role, which in test builds is the
//! cross-project one.

use crate::access::ProjectKey;
use crate::connection::{IN_PROJECT_ROLE_GUC, scope};
use crate::pool::TdPool;
use crate::pool::scoped::Scoped;
use crate::sea_query::executor::{RunOp, SeaExecutor};
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use sea_query_sqlx::SqlxValues;
use sqlx::Error;

impl TdPool {
    pub fn scoped<P: ProjectKey>(&self, project: P) -> Scoped<&TdPool, P> {
        Scoped {
            project,
            inner: self,
        }
    }
}

impl<P: ProjectKey> SeaExecutor for &'_ Scoped<&'_ TdPool, P> {
    fn run<'e, T: Send + 'e>(
        &'e mut self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>> {
        (*self).run_once(sql, values, op)
    }

    /// Committing on success is uniform across reads and writes: a transaction
    /// that only ran `SELECT`s leaves the same state either way.
    fn run_once<'e, T: Send + 'e>(
        self,
        sql: String,
        values: SqlxValues,
        op: RunOp<T>,
    ) -> BoxFuture<'e, Result<T, Error>>
    where
        Self: 'e,
    {
        let pool = self.inner;
        let project = self.project.to_string();
        async move {
            let mut trx = pool.begin().await?;
            scope(&mut trx, IN_PROJECT_ROLE_GUC, Some(&project)).await?;
            match op(sql, values, &mut trx).await {
                Ok(value) => {
                    trx.commit().await?;
                    Ok(value)
                }
                Err(err) => {
                    // The statement's error wins over any rollback failure.
                    let _ = trx.rollback().await;
                    Err(err)
                }
            }
        }
        .boxed()
    }
}
