//
// Copyright 2026 Tabsdata Inc.
//

//! The connection catalog: listing spans every project the caller views
//! (narrow with the `project` filter); entities, checks, refreshes and
//! samples need `develop_project`. The definition itself stays behind
//! `/collections/{collection}/connection`.

use axum::Extension;
use axum::extract::{Path, State};
use axum_extra::extract::Query;
use ta_apiserver::project::Project;
use ta_apiserver::status::error_status::ErrorStatus;
use ta_apiserver::status::extractors::Json;
use ta_apiserver::status::ok_status::{GetStatus, ListStatus};
use td_apiforge::apiserver_path;
use td_database::pool::scoped::ScopedExt;
use td_objects::dxo::collection::CollectionParam;
use td_objects::dxo::connection_catalog::{
    CatalogWaitParams, ConnectionCatalogRead, ConnectionCheck, ConnectionSample, ConnectionSummary,
    EntityListParams, EntityRead, SampleSubmit,
};
use td_objects::dxo::crudl::{ListParams, RequestContext};
use td_services::Services;

const CONNECTIONS_TAG: &str = "Connections";

#[apiserver_path(
    version(v1),
    auth(session, service_token),
    method(get),
    path = "/connections",
    tag(CONNECTIONS_TAG),
    doc = "Lists the connections of every project the caller can view"
)]
pub async fn list_connections(
    State(state): State<Services>,
    Extension(context): Extension<RequestContext>,
    Query(list_params): Query<ListParams>,
) -> Result<ListStatus<ConnectionSummary>, ErrorStatus> {
    let request = context.list((), list_params);
    let response = state.list_connections(request).await?;
    Ok(ListStatus::OK(response))
}

#[apiserver_path(
    version(v1),
    scope(project),
    auth(session, service_token),
    method(get),
    path = "/projects/{project}/collections/{collection}/connection/catalog",
    tag(CONNECTIONS_TAG),
    doc = "Reads the catalog of a collection's connection: check and metadata status and fingerprint; `wait` (seconds, at most 55) holds the answer until a schema re-read asked for is stored"
)]
pub async fn read_connection_catalog(
    State(state): State<Services>,
    Extension(context): Extension<RequestContext>,
    Project(project_id): Project,
    Path(collection): Path<CollectionParam>,
    Query(wait): Query<CatalogWaitParams>,
) -> Result<GetStatus<ConnectionCatalogRead>, ErrorStatus> {
    let request = context.read((collection, wait)).in_project(project_id);
    let response = state.read_connection_catalog(request).await?;
    Ok(GetStatus::OK(response))
}

#[apiserver_path(
    version(v1),
    scope(project),
    auth(session, service_token),
    method(get),
    path = "/projects/{project}/collections/{collection}/connection/entities",
    tag(CONNECTIONS_TAG),
    doc = "Lists the entities the last schema read found; `fields=true` adds each entity's document"
)]
pub async fn list_connection_entities(
    State(state): State<Services>,
    Extension(context): Extension<RequestContext>,
    Project(project_id): Project,
    Path(collection): Path<CollectionParam>,
    Query(list_params): Query<ListParams>,
    Query(entity_params): Query<EntityListParams>,
) -> Result<ListStatus<EntityRead>, ErrorStatus> {
    let request = context
        .list((collection, entity_params), list_params)
        .in_project(project_id);
    let response = state.list_connection_entities(request).await?;
    Ok(ListStatus::OK(response))
}

#[apiserver_path(
    version(v1),
    scope(project),
    auth(session, service_token),
    method(post),
    path = "/projects/{project}/collections/{collection}/connection/check",
    tag(CONNECTIONS_TAG),
    doc = "Checks that the connection can be reached, now, and answers the check's outcome"
)]
pub async fn check_connection(
    State(state): State<Services>,
    Extension(context): Extension<RequestContext>,
    Project(project_id): Project,
    Path(collection): Path<CollectionParam>,
) -> Result<GetStatus<ConnectionCheck>, ErrorStatus> {
    let request = context.create(collection, ()).in_project(project_id);
    let response = state.check_connection(request).await?;
    Ok(GetStatus::OK(response))
}

#[apiserver_path(
    version(v1),
    scope(project),
    auth(session, service_token),
    method(post),
    path = "/projects/{project}/collections/{collection}/connection/refresh",
    tag(CONNECTIONS_TAG),
    doc = "Asks for the connection's schema to be read again and answers the catalog; `wait` (seconds, at most 55) holds the answer until the read is stored"
)]
pub async fn refresh_connection(
    State(state): State<Services>,
    Extension(context): Extension<RequestContext>,
    Project(project_id): Project,
    Path(collection): Path<CollectionParam>,
    Query(wait): Query<CatalogWaitParams>,
) -> Result<GetStatus<ConnectionCatalogRead>, ErrorStatus> {
    let request = context.create(collection, wait).in_project(project_id);
    let response = state.refresh_connection(request).await?;
    Ok(GetStatus::OK(response))
}

#[apiserver_path(
    version(v1),
    scope(project),
    auth(session, service_token),
    method(post),
    path = "/projects/{project}/collections/{collection}/connection/sample",
    tag(CONNECTIONS_TAG),
    doc = "Samples up to `limit` rows of one `entity`, or of 1 to 10 `entities`, of the catalog, and returns them; nothing is stored"
)]
pub async fn sample_connection(
    State(state): State<Services>,
    Extension(context): Extension<RequestContext>,
    Project(project_id): Project,
    Path(collection): Path<CollectionParam>,
    Json(request): Json<SampleSubmit>,
) -> Result<GetStatus<ConnectionSample>, ErrorStatus> {
    let request = context.create(collection, request).in_project(project_id);
    let response = state.sample_connection(request).await?;
    Ok(GetStatus::OK(response))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layers::project_resolver::project_resolver_layer;
    use crate::own_routes;
    use axum::Router;
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use axum::middleware::from_fn_with_state;
    use http::method::Method;
    use serde_json::{Value, json};
    use std::sync::Arc;
    use ta_apiserver::router::RouterStates;
    use ta_services::service::Ctx;
    use td_authz::identity::EXPLORER;
    use td_bridge::BridgeProviderHandle;
    use td_bridge::test::TestBridgeProvider;
    use td_database::pool::TdPool;
    use td_objects::dxo::collection::CollectionCreate;
    use td_objects::dxo::connection::KeyValue;
    use td_objects::dxo::connection_catalog::{
        ConnectionIdParam, MetadataClaimParams, MetadataOutcome,
    };
    use td_objects::types::addresses::NonEmptyAuthorities;
    use td_objects::types::basic::{
        AccessTokenId, CollectionName, Description, GroupIdName, ProjectId, ServiceToken,
        TokenScope, UserEnabled, UserId, UserName,
    };
    use td_queries::test_utils::{SeedEntry, seed_project_viewer};
    use td_services::connection_catalog::{ConnectionCatalog, Explorer};
    use tokio::net::TcpListener;
    use tower::ServiceExt;

    const FLAT: &[&str] = &["list_connections"];
    const PROJECT: &[&str] = &[
        "read_connection_catalog",
        "list_connection_entities",
        "check_connection",
        "refresh_connection",
        "sample_connection",
    ];

    struct Fixture {
        db: TdPool,
        services: Services,
        project: ProjectId,
    }

    impl Fixture {
        async fn new(db: TdPool, explorer: Option<Explorer>) -> Self {
            let project = db.seed().test_project().await.unwrap().project_id;
            let mut services = Services::with_defaults(db.clone());
            services.bridge = Ctx::new(BridgeProviderHandle::new(Arc::new(
                TestBridgeProvider::default(),
            )));
            services.connection_catalog = Ctx::new(ConnectionCatalog {
                explorer,
                ..ConnectionCatalog::default()
            });
            services
                .create_collection(
                    admin()
                        .create(
                            (),
                            CollectionCreate {
                                name: CollectionName::try_from("crm").unwrap(),
                                description: Description::try_from("d").unwrap(),
                                group: GroupIdName::source(),
                                base_path: None,
                                connection: Some(json!({
                                    "kind": "connectionDef", "apiVersion": "1.0", "name": "crm",
                                    "type": "mysqlSrcConn",
                                    "conn_configs": {"host": "h", "env:password": "PASSWORD"},
                                })),
                                secrets: Some(vec![KeyValue {
                                    key: "PASSWORD".to_string(),
                                    value: Some("hunter2".to_string()),
                                }]),
                            },
                        )
                        .in_project(project),
                )
                .await
                .unwrap();
            Self {
                db,
                services,
                project,
            }
        }

        /// The explorer reads `crm`'s schema and finds one table.
        async fn explore_one_table(&self) {
            let explorer = RequestContext::service_token(
                AccessTokenId::default(),
                EXPLORER.user_id(),
                TokenScope::Identity,
            );
            let due = self
                .services
                .next_due_metadata(explorer.read(()))
                .await
                .unwrap()
                .data
                .unwrap();
            let outcome = json!({"status": "succeeded", "result": {
                "schema_hash": "h", "truncated": false,
                "entities": [{"fqn": "crm.public.t00000", "entity_kind": "table",
                              "field_names": "id", "field_count": 1,
                              "doc": {"name": "crm.public.t00000"}}]}});
            self.services
                .store_metadata(explorer.update(
                    (
                        ConnectionIdParam {
                            connection: due.connection_id,
                        },
                        MetadataClaimParams { claim: due.claim },
                    ),
                    MetadataOutcome(outcome.to_string()),
                ))
                .await
                .unwrap();
        }

        fn flat(&self) -> Router {
            let states = RouterStates::default().with(self.services.clone());
            let router: Router = own_routes().named_router(FLAT, &states).into();
            router.layer(Extension(admin()))
        }

        fn public(&self) -> Router {
            self.public_as(admin())
        }

        fn public_as(&self, context: RequestContext) -> Router {
            let states = RouterStates::default().with(self.services.clone());
            let router: Router = own_routes().named_router(PROJECT, &states).into();
            router
                .layer(from_fn_with_state(
                    self.services.clone(),
                    project_resolver_layer,
                ))
                .layer(Extension(context))
        }
    }

    fn admin() -> RequestContext {
        RequestContext::with(AccessTokenId::default(), UserId::admin())
    }

    fn at(template: &str) -> String {
        template
            .replace("{project}", "test")
            .replace("{collection}", "crm")
    }

    async fn call(
        router: Router,
        method: Method,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder().method(method).uri(uri);
        let body = match body {
            Some(body) => {
                request = request.header("content-type", "application/json");
                Body::from(serde_json::to_vec(&body).unwrap())
            }
            None => Body::empty(),
        };
        let response = router.oneshot(request.body(body).unwrap()).await.unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// A fake explorer: every check is ok, every sample reads two rows of
    /// `crm.public.t00000`.
    async fn fake_explorer() -> Explorer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string().parse().unwrap();
        let app = Router::new()
            .route(
                "/check",
                axum::routing::post(|| async {
                    axum::Json(json!({"status": "succeeded", "result": {"ok": true}}))
                }),
            )
            .route(
                "/sample",
                axum::routing::post(|| async {
                    axum::Json(json!({"status": "succeeded",
                                      "result": {"samples": [{"entity": "crm.public.t00000",
                                                 "columns": ["id"], "rows": [[1], [2]],
                                                 "truncated": false}]}}))
                }),
            );
        tokio::spawn(async move { axum::serve(listener, app).await });
        Explorer::new(
            NonEmptyAuthorities::from_vec(vec![address]).unwrap(),
            ServiceToken::try_from("token").unwrap(),
        )
        .unwrap()
    }

    #[td_test::test(db)]
    async fn the_public_routes_answer_with_their_status_codes(db: TdPool) {
        let fixture = Fixture::new(db, Some(fake_explorer().await)).await;
        let public = || fixture.public();

        let (status, body) = call(fixture.flat(), Method::GET, LIST_CONNECTIONS_PATH, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["data"]["len"], 1);

        let (status, body) = call(public(), Method::POST, &at(CHECK_CONNECTION_PATH), None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"]["check_status"], "ok");

        let refresh = format!("{}?wait=0", at(REFRESH_CONNECTION_PATH));
        let (status, body) = call(public(), Method::POST, &refresh, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"]["refreshing"], true);
        fixture.explore_one_table().await;

        let catalog = format!("{}?wait=0", at(READ_CONNECTION_CATALOG_PATH));
        let (status, body) = call(public(), Method::GET, &catalog, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["data"]["metadata_status"], "ok");
        let entities = format!("{}?fields=true", at(LIST_CONNECTION_ENTITIES_PATH));
        let (status, body) = call(public(), Method::GET, &entities, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["data"]["len"], 1);

        let sample = at(SAMPLE_CONNECTION_PATH);
        let (status, rows) = call(
            public(),
            Method::POST,
            &sample,
            Some(json!({"entity": "crm.public.t00000", "limit": 2})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{rows}");
        assert_eq!(rows["data"]["rows"], json!([[1], [2]]));
        let (status, _) = call(
            public(),
            Method::POST,
            &sample,
            Some(json!({"entity": "crm.public.gone"})),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "the entity is not in the catalog"
        );
        let (status, _) = call(
            public(),
            Method::POST,
            &sample,
            Some(json!({"entity": "crm.public.t00000", "limit": 101})),
        )
        .await;
        assert!(status.is_client_error(), "{status}");
    }

    #[td_test::test(db)]
    async fn without_an_explorer_checks_and_refreshes_are_unavailable(db: TdPool) {
        let fixture = Fixture::new(db, None).await;
        for template in [CHECK_CONNECTION_PATH, REFRESH_CONNECTION_PATH] {
            let (status, answer) = call(fixture.public(), Method::POST, &at(template), None).await;
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "{template}: {answer}"
            );
            assert!(
                answer.to_string().contains("explorer_unavailable"),
                "{answer}"
            );
        }
        let (status, body) = call(
            fixture.public(),
            Method::GET,
            &at(READ_CONNECTION_CATALOG_PATH),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["data"]["check_status"], "unknown");
        assert_eq!(body["data"]["refreshing"], false);
    }

    #[td_test::test(db)]
    async fn a_hidden_project_answers_as_a_missing_one(db: TdPool) {
        let fixture = Fixture::new(db, None).await;
        let viewer = seed_project_viewer(&fixture.db, fixture.project)
            .await
            .unwrap()
            .id;
        let stranger = fixture
            .db
            .seed()
            .user(&UserName::try_from("stranger").unwrap(), &UserEnabled::TRUE)
            .await
            .unwrap()
            .id;
        let as_user =
            |user| fixture.public_as(RequestContext::with(AccessTokenId::default(), user));
        let path = |template: &str, project: &str, collection: &str| {
            template
                .replace("{project}", project)
                .replace("{collection}", collection)
        };

        for (method, template) in [
            (Method::GET, READ_CONNECTION_CATALOG_PATH),
            (Method::POST, CHECK_CONNECTION_PATH),
            (Method::POST, REFRESH_CONNECTION_PATH),
        ] {
            let missing = call(
                as_user(stranger),
                method.clone(),
                &path(template, "nope", "crm"),
                None,
            )
            .await;
            assert_eq!(missing.0, StatusCode::NOT_FOUND);
            for collection in ["crm", "ghost"] {
                let hidden = call(
                    as_user(stranger),
                    method.clone(),
                    &path(template, "test", collection),
                    None,
                )
                .await;
                assert_eq!(hidden, missing, "{method} {template} on {collection}");
            }
        }
        let missing = call(
            fixture.public(),
            Method::GET,
            &path(READ_CONNECTION_CATALOG_PATH, "nope", "crm"),
            None,
        )
        .await;
        let hidden = call(
            as_user(stranger),
            Method::GET,
            &path(READ_CONNECTION_CATALOG_PATH, "test", "crm"),
            None,
        )
        .await;
        assert_eq!(hidden, missing, "as an admin asking for a missing project");
        assert!(!hidden.1.to_string().contains(&fixture.project.to_string()));

        let (status, _) = call(
            as_user(viewer),
            Method::GET,
            &at(READ_CONNECTION_CATALOG_PATH),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        for template in [CHECK_CONNECTION_PATH, REFRESH_CONNECTION_PATH] {
            let (status, _) = call(as_user(viewer), Method::POST, &at(template), None).await;
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "{template}: a viewer knows the project exists"
            );
        }
    }
}
