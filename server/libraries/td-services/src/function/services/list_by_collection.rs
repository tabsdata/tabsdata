//
// Copyright 2025 Tabsdata Inc.
//

use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_authz::AuthzContext;
use td_authz::rbac::{Project, ViewProject};
use td_database::access::{GatedConnection, InProject, RO};
use td_error::TdError;
use td_objects::dxo::collection::CollectionDB;
use td_objects::dxo::collection::CollectionParam;
use td_objects::dxo::crudl::{ListRequest, ListResponse, WithinProject};
use td_objects::dxo::function::Function;
use td_queries::Queries;

#[service_factory]
async fn function_list_by_collection(
    authz: Ctx<AuthzContext>,
    gated_conn: &mut GatedConnection<RO, InProject>,
    request: WithinProject<ListRequest<CollectionParam>>,
) -> Result<ListResponse<Function>, TdError> {
    let (project, request) = request.into_parts();
    let (ctx, param, list_params) = request.into_parts();
    let grant = authz
        .require::<Project, ViewProject>(gated_conn, &ctx, &project)
        .await?;
    let conn = gated_conn.get(grant);

    let collection_id_name = param.collection;
    let collection: CollectionDB = conn.scd2().fetch_one(&collection_id_name).await?;

    conn.scd2()
        .list(&collection.collection_id, list_params)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Services;
    use std::str::FromStr;
    use td_database::pool::TdPool;
    use td_database::pool::scoped::ScopedExt as _;
    use td_error::TdError;
    use td_objects::dxo::crudl::{ListParams, RequestContext};
    use td_objects::dxo::function::FunctionRegister;
    use td_objects::types::basic::CollectionIdName;
    use td_objects::types::basic::{AccessTokenId, CollectionName, FunctionName, UserId};
    use td_queries::test_utils::SeedEntry;

    #[td_test::test(db)]
    async fn test_list_current_functions_by_collection(db: TdPool) -> Result<(), TdError> {
        let p = db.seed().test_project().await?;
        let collection = db
            .scoped(p.project_id)
            .seed()
            .collection(&CollectionName::try_from("collection")?, &UserId::admin())
            .await?;

        let create = FunctionRegister::transformer("function_1", &[]);
        let _ = db
            .scoped(p.project_id)
            .seed()
            .function(&collection, &create)
            .await?;

        let create = FunctionRegister::transformer("function_2", &[]);
        let _ = db
            .scoped(p.project_id)
            .seed()
            .function(&collection, &create)
            .await?;

        let request = RequestContext::with(AccessTokenId::default(), UserId::admin())
            .list(
                CollectionParam {
                    collection: CollectionIdName::from_str(&format!(
                        "~{}",
                        collection.collection_id
                    ))?,
                },
                ListParams::default(),
            )
            .in_project(p.project_id);

        let service = Services::with_defaults(db.clone());
        let response = service.function_list_by_collection(request).await;
        let response = response?.data;
        let data = response.data;

        assert_eq!(data.len(), 2);
        assert_eq!(data[0].name, FunctionName::try_from("function_1")?);
        assert_eq!(data[1].name, FunctionName::try_from("function_2")?);
        Ok(())
    }
}
