//
// Copyright 2026 Tabsdata Inc.
//

use td_database::access::{DbPool, Global, Grant};
use td_error::TdError;
use td_objects::dxo::project::ProjectDB;
use td_queries::Queries;

pub async fn active_projects(database: &DbPool<Global>) -> Result<Vec<ProjectDB>, TdError> {
    let mut gated_transaction = database.read().await?;
    let connection = gated_transaction.get(Grant::asserted("tdmanager active projects"));
    let projects: Vec<ProjectDB> = connection.scd2().fetch_all(()).await?;
    Ok(projects)
}
