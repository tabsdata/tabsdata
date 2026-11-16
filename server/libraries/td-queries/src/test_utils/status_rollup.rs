//
// Copyright 2026 Tabsdata Inc.
//

//! The rungs' own roll-up of each execution and transaction, the oracle
//! the live door must match.

use ta_objects::errors::SqlError;
use td_database::access::{AcrossProjects, Attempt, DbPool, Grant};
use td_database::connection::PgConnectionExt;
use td_database::domain::DomainPools;
use td_database::pool::TdPool;
use td_error::TdError;
use td_schema::schema::deltas::status_rollup_backfill;

pub async fn derive_status_rollup(db: &TdPool) -> Result<(), TdError> {
    let mut unit =
        DbPool::<AcrossProjects>::new(DomainPools::of_apiserver(db.clone()), AcrossProjects)
            .begin(Attempt::unretried())
            .await?;
    unit.get(Grant::asserted("test oracle"))
        .execute_batch(&status_rollup_backfill())
        .await
        .map_err(|e| SqlError::AnySqlxError("status_rollup".to_string(), e))?;
    unit.commit().await
}
