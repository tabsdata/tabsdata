//
// Copyright 2026 Tabsdata Inc.
//

//! The row-lock door: unversioned rows of a base table, `FOR UPDATE` until
//! the transaction ends.

use crate::Serves;
use crate::generic::grain::{Unversioned, select_in};
use crate::generic::locking::LockingExt;
use crate::generic::reader::rows;
use sea_query::{IntoTableRef, LockType, Order, SelectStatement};
use ta_objects::errors::SqlError;
use ta_objects::sql_condition::SqlCondition;
use ta_objects::{AddressesOneRow, PkDao, SelectDao, TableDao, UnversionedDao, single_row};

fn locked<D: SelectDao + UnversionedDao + TableDao>(
    condition: impl SqlCondition<D>,
) -> SelectStatement {
    let mut query = select_in::<D, Unversioned>(&Unversioned, condition);
    query.lock_with_tables(LockType::Update, [D::TABLE.into_table_ref()]);
    query
}

pub(crate) fn locked_in_pk_order<D: SelectDao + UnversionedDao + TableDao + PkDao>(
    condition: impl SqlCondition<D>,
) -> SelectStatement {
    let mut query = locked::<D>(condition);
    query.order_by(D::PK, Order::Asc);
    query
}

async fn locked_rows<D: SelectDao, E: Serves<D>>(
    mut executor: E,
    query: SelectStatement,
) -> Result<Vec<D>, SqlError> {
    executor.locking().rows::<D>().await?;
    rows::<D>(query, executor).await
}

/// [`for_update`](crate::Queries::for_update): reads that lock what they
/// return. Rows of one statement are locked in primary-key order.
pub struct ForUpdate<E> {
    pub(crate) executor: E,
}

impl<E> ForUpdate<E> {
    pub async fn fetch_one<D: SelectDao + UnversionedDao + TableDao>(
        self,
        condition: impl AddressesOneRow<D, E::Scope>,
    ) -> Result<D, SqlError>
    where
        E: Serves<D>,
    {
        self.fetch_optional(condition)
            .await?
            .ok_or_else(SqlError::not_found::<D>)
    }

    pub async fn fetch_optional<D: SelectDao + UnversionedDao + TableDao>(
        self,
        condition: impl AddressesOneRow<D, E::Scope>,
    ) -> Result<Option<D>, SqlError>
    where
        E: Serves<D>,
    {
        let mut query = locked::<D>(condition);
        query.limit(2);
        single_row::<D>(locked_rows(self.executor, query).await?)
    }

    pub async fn fetch_all<D: SelectDao + UnversionedDao + TableDao + PkDao>(
        self,
        condition: impl SqlCondition<D>,
    ) -> Result<Vec<D>, SqlError>
    where
        E: Serves<D>,
    {
        locked_rows(self.executor, locked_in_pk_order::<D>(condition)).await
    }
}
