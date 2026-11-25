//
// Copyright 2026 Tabsdata Inc.
//

//! The connection explorer's schema reads, on the internal listener and for
//! its identity alone: it asks for the next catalog due a re-read, and posts
//! back the outcome it read. An outcome carries the entities, so its body is
//! read up to `MAX_METADATA_ANSWER_BYTES` instead of axum's 2 MiB default,
//! and only once the caller is known to be the explorer.

use axum::Extension;
use axum::body::Body;
use axum::extract::{Path, State};
use axum_extra::extract::Query;
use futures::StreamExt;
use ta_apiserver::status::error_status::ErrorStatus;
use ta_apiserver::status::ok_status::{GetStatus, NoContent, UpdateStatus};
use td_apiforge::apiserver_path;
use td_error::{ApiError, TdError, api_error};
use td_objects::dxo::connection_catalog::{
    ConnectionIdParam, MetadataClaimParams, MetadataDue, MetadataOutcome,
};
use td_objects::dxo::crudl::RequestContext;
use td_services::Services;
use td_services::connection_catalog::{MAX_METADATA_ANSWER_BYTES, require_explorer};

const EXPLORER_TAG: &str = "Connection explorer";

#[apiserver_path(
    internal,
    version(v1),
    auth(service_token),
    method(post),
    path = "/internal/connection-catalogs/next-due",
    tag(EXPLORER_TAG),
    doc = "Claims the catalog most due a schema re-read and answers its connection with its \
           secrets, or null when none is due. Restricted to the connection explorer identity"
)]
pub async fn next_due_metadata(
    State(state): State<Services>,
    Extension(context): Extension<RequestContext>,
) -> Result<GetStatus<Option<MetadataDue>>, ErrorStatus> {
    let response = state.next_due_metadata(context.read(())).await?;
    Ok(GetStatus::OK(response))
}

#[apiserver_path(
    internal,
    version(v1),
    auth(service_token),
    method(put),
    path = "/internal/connection-catalogs/{connection}/metadata",
    tag(EXPLORER_TAG),
    doc = "Stores the outcome of the schema read claimed as `claim`. Restricted to the \
           connection explorer identity"
)]
pub async fn store_metadata(
    State(state): State<Services>,
    Extension(context): Extension<RequestContext>,
    Path(connection): Path<ConnectionIdParam>,
    Query(claim): Query<MetadataClaimParams>,
    body: Body,
) -> Result<UpdateStatus<NoContent>, ErrorStatus> {
    let _ = require_explorer(&context)?;
    let outcome = bounded_text(body, MAX_METADATA_ANSWER_BYTES).await?;
    let response = state
        .store_metadata(context.update((connection, claim), outcome))
        .await?;
    Ok(UpdateStatus::OK(response))
}

async fn bounded_text(body: Body, limit: usize) -> Result<MetadataOutcome, TdError> {
    let mut stream = body.into_data_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk
            .map_err(|e| api_error!(ApiError::InputError, "cannot read the request body: {e}"))?;
        if bytes.len() + chunk.len() > limit {
            return Err(api_error!(
                ApiError::Any(413),
                "the schema read outcome is over {limit} bytes"
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes)
        .map(MetadataOutcome)
        .map_err(|e| api_error!(ApiError::InputError, "the outcome is not UTF-8: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::apiserver::BASE_URL;
    use crate::layers::authorization::{AuthorizationState, authorization_layer};
    use crate::own_routes;
    use axum::Router;
    use axum::body::to_bytes;
    use axum::http::{Request, StatusCode};
    use axum::middleware::from_fn_with_state;
    use http::Method;
    use serde_json::{Value, json};
    use std::sync::Arc;
    use ta_apiserver::router::RouterStates;
    use ta_services::service::Ctx;
    use td_authz::identity::EXPLORER;
    use td_bridge::BridgeProviderHandle;
    use td_bridge::test::TestBridgeProvider;
    use td_database::access::{DbPool, Global};
    use td_database::pool::TdPool;
    use td_database::pool::scoped::ScopedExt;
    use td_objects::dxo::collection::CollectionCreate;
    use td_objects::dxo::connection::KeyValue;
    use td_objects::dxo::service_token::{TokenCreate, TokenSlotParam};
    use td_objects::types::basic::{
        AccessTokenId, CollectionName, ConnectionId, Description, ExpiresInDays, GroupIdName,
        ServiceToken, TokenSlot, UserId,
    };
    use td_queries::test_utils::SeedEntry;
    use td_security::config::PasswordHashingConfig;
    use td_security::token;
    use tower::ServiceExt;

    struct Fixture {
        router: Router,
        explorer: String,
        admin: String,
    }

    impl Fixture {
        async fn new(db: TdPool) -> Self {
            let project = db.seed().test_project().await.unwrap().project_id;
            let mut services = Services::with_defaults(db.clone());
            services.bridge = Ctx::new(BridgeProviderHandle::new(Arc::new(
                TestBridgeProvider::default(),
            )));
            let explorer = ServiceToken::try_from(token::generate()).unwrap();
            EXPLORER
                .seed(
                    &DbPool::new(services.pools.clone(), Global),
                    &PasswordHashingConfig::default(),
                    Some(&explorer),
                )
                .await
                .unwrap();
            let admin = RequestContext::with(AccessTokenId::default(), UserId::admin());
            services
                .create_collection(
                    admin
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
            let minted = services
                .create_service_token(admin.create(
                    TokenSlotParam {
                        slot: TokenSlot::try_from(1).unwrap(),
                    },
                    TokenCreate {
                        expires_in_days: ExpiresInDays::NEVER,
                        comment: None,
                    },
                ))
                .await
                .unwrap()
                .data;

            let states = RouterStates::default().with(services.clone());
            let routes = Arc::new(own_routes());
            let inner: Router = routes
                .named_router(&["next_due_metadata", "store_metadata"], &states)
                .into();
            let inner = inner.layer(from_fn_with_state(
                AuthorizationState::new(&services, routes),
                authorization_layer,
            ));
            Self {
                router: Router::new().nest(BASE_URL, inner),
                explorer: explorer.to_string(),
                admin: minted.token.to_string(),
            }
        }

        async fn call(
            &self,
            method: Method,
            path: &str,
            bearer: &str,
            body: Body,
        ) -> (StatusCode, Value) {
            let request = Request::builder()
                .method(method)
                .uri(format!("{BASE_URL}{path}"))
                .header(http::header::AUTHORIZATION, format!("Bearer {bearer}"))
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(body)
                .unwrap();
            let response = self.router.clone().oneshot(request).await.unwrap();
            let status = response.status();
            let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            (
                status,
                serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            )
        }

        async fn next_due(&self, bearer: &str) -> (StatusCode, Value) {
            self.call(Method::POST, NEXT_DUE_METADATA_PATH, bearer, Body::empty())
                .await
        }

        async fn store(
            &self,
            bearer: &str,
            connection: &str,
            claim: &str,
            body: Body,
        ) -> (StatusCode, Value) {
            let path = format!(
                "{}?claim={claim}",
                STORE_METADATA_PATH.replace("{connection}", connection)
            );
            self.call(Method::PUT, &path, bearer, body).await
        }
    }

    fn one_table() -> Body {
        Body::from(
            json!({"status": "succeeded", "result": {
                "schema_hash": "h", "truncated": false,
                "entities": [{"fqn": "crm.public.t", "entity_kind": "table",
                              "field_names": "id", "field_count": 1, "doc": {}}]}})
            .to_string(),
        )
    }

    #[td_test::test(db)]
    async fn the_explorer_claims_and_stores_through_its_token(db: TdPool) {
        let fixture = Fixture::new(db).await;
        let explorer = fixture.explorer.as_str();

        let (status, body) = fixture.next_due(explorer).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let due = &body["data"];
        assert_eq!(due["connection"]["type"], "mysqlSrcConn");
        assert_eq!(due["secrets"][0]["value"], "hunter2");
        assert_eq!(due["known_schema_hash"], Value::Null);
        assert!(due["claim"].is_i64(), "{due}");
        let connection = due["connection_id"].as_str().unwrap().to_owned();
        let claim = due["claim"].to_string();

        let (status, body) = fixture.next_due(explorer).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["data"], Value::Null, "nothing else is due");

        let (status, body) = fixture
            .store(explorer, &connection, &claim, one_table())
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (status, _) = fixture.store(explorer, &connection, "1", one_table()).await;
        assert_eq!(status, StatusCode::CONFLICT, "not claimed");
        let ghost = ConnectionId::default().to_string();
        let (status, _) = fixture.store(explorer, &ghost, &claim, one_table()).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = fixture
            .store(
                explorer,
                &connection,
                &claim,
                Body::from(vec![b' '; MAX_METADATA_ANSWER_BYTES + 1]),
            )
            .await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[td_test::test(db)]
    async fn only_the_explorers_token_reaches_the_routes(db: TdPool) {
        let fixture = Fixture::new(db).await;
        let (status, _) = fixture.next_due(&fixture.admin).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let ghost = ConnectionId::default().to_string();
        let (status, _) = fixture
            .store(
                &fixture.admin,
                &ghost,
                "1",
                Body::from(vec![b' '; MAX_METADATA_ANSWER_BYTES + 1]),
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "before the body is read");
        let unknown = format!("{}{}", token::PREFIX, "0".repeat(64));
        let (status, _) = fixture.next_due(&unknown).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
}
