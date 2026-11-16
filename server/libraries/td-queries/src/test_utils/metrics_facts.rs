//
// Copyright 2026 Tabsdata Inc.
//

//! The v10 rung's own derivation of `metrics_facts`, the oracle the live
//! writers must match.

use ta_objects::errors::SqlError;
use td_database::access::{AcrossProjects, Attempt, DbPool, Grant};
use td_database::connection::PgConnectionExt;
use td_database::domain::DomainPools;
use td_database::pool::TdPool;
use td_error::TdError;
use td_schema::schema::deltas::metrics_facts_backfill;

pub async fn derive_metrics_facts(db: &TdPool) -> Result<(), TdError> {
    let mut unit =
        DbPool::<AcrossProjects>::new(DomainPools::of_apiserver(db.clone()), AcrossProjects)
            .begin(Attempt::unretried())
            .await?;
    unit.get(Grant::asserted("test oracle"))
        .execute_batch(&[
            "DELETE FROM metrics_facts".to_string(),
            metrics_facts_backfill(),
        ])
        .await
        .map_err(|e| SqlError::AnySqlxError("metrics_facts".to_string(), e))?;
    unit.commit().await
}
