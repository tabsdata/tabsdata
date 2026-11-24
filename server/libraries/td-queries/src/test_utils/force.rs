//
// Copyright 2026 Tabsdata Inc.
//

use crate::{Queries, WritesTo};
use sqlx::postgres::PgQueryResult;
use ta_objects::errors::SqlError;
use ta_objects::sql_condition::SqlCondition;
use ta_objects::{PkDao, Scd2Dao, TransitionDao, UnversionedDao};

pub async fn force_transition<E, D>(
    executor: E,
    transition: &D,
    conditions: &[impl SqlCondition<D::FilterBy>],
) -> Result<PgQueryResult, SqlError>
where
    E: Queries + WritesTo<D>,
    D: TransitionDao,
    D::FilterBy: UnversionedDao + PkDao,
{
    executor.chunked().transition(transition, conditions).await
}

pub async fn force_scd2_transition<E, D>(
    executor: E,
    transition: &D,
    conditions: &[impl SqlCondition<D::FilterBy>],
) -> Result<PgQueryResult, SqlError>
where
    E: Queries + WritesTo<D>,
    D: TransitionDao,
    D::FilterBy: Scd2Dao,
{
    executor
        .scd2()
        .chunked()
        .transition(transition, conditions)
        .await
}
