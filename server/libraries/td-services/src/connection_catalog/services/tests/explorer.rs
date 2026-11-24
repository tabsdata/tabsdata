//
// Copyright 2026 Tabsdata Inc.
//

use crate::connection_catalog::Explorer;
use axum::Router;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use http::uri::Authority;
use std::sync::{Arc, Mutex};
use td_objects::types::addresses::NonEmptyAuthorities;
use td_objects::types::basic::ServiceToken;
use tokio::net::TcpListener;

pub(super) const TOKEN: &str = "explorer-test-token";
const PATHS: [&str; 2] = ["check", "sample"];

/// How the fake explorer answers a call.
#[derive(Clone)]
pub(super) enum Reply {
    Outcome(serde_json::Value),
    Status(StatusCode),
    Busy(u64),
    Never,
}

/// The calls the fake explorer took: the authorization header and the body.
#[derive(Clone, Default)]
pub(super) struct Calls(Arc<Mutex<Vec<(String, serde_json::Value)>>>);

impl Calls {
    pub(super) fn taken(&self) -> Vec<(String, serde_json::Value)> {
        self.0.lock().unwrap().clone()
    }
}

/// A fake explorer on a port of its own, answering every call with `reply`.
pub(super) async fn fake_explorer(reply: Reply) -> (Authority, Calls) {
    let routes: Vec<_> = PATHS.iter().map(|path| (*path, reply.clone())).collect();
    fake_explorer_on(&routes).await
}

/// A fake explorer answering each path with its reply; any other path is
/// not found.
pub(super) async fn fake_explorer_on(routes: &[(&'static str, Reply)]) -> (Authority, Calls) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address: Authority = listener.local_addr().unwrap().to_string().parse().unwrap();
    let calls = Calls::default();
    let mut app = Router::new();
    for (path, reply) in routes {
        let (reply, taken) = (reply.clone(), calls.clone());
        app = app.route(
            &format!("/{path}"),
            post(move |headers: HeaderMap, body: String| {
                let (reply, taken) = (reply.clone(), taken.clone());
                async move {
                    let bearer = headers
                        .get(header::AUTHORIZATION)
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_owned();
                    taken
                        .0
                        .lock()
                        .unwrap()
                        .push((bearer, serde_json::from_str(&body).unwrap()));
                    answer(reply).await
                }
            }),
        );
    }
    tokio::spawn(async move { axum::serve(listener, app).await });
    (address, calls)
}

async fn answer(reply: Reply) -> Response {
    match reply {
        Reply::Outcome(outcome) => axum::Json(outcome).into_response(),
        Reply::Status(status) => status.into_response(),
        Reply::Busy(seconds) => (
            StatusCode::TOO_MANY_REQUESTS,
            [(header::RETRY_AFTER, seconds.to_string())],
        )
            .into_response(),
        Reply::Never => std::future::pending().await,
    }
}

pub(super) fn explorer_at(address: Authority) -> Explorer {
    explorer_on(vec![address])
}

pub(super) fn explorer_on(addresses: Vec<Authority>) -> Explorer {
    Explorer::new(
        NonEmptyAuthorities::from_vec(addresses).unwrap(),
        ServiceToken::try_from(TOKEN).unwrap(),
    )
    .unwrap()
}

/// A metadata outcome finding `entities` under the fingerprint `hash`.
pub(super) fn found(hash: &str, entities: Vec<serde_json::Value>) -> serde_json::Value {
    serde_json::json!({"status": "succeeded", "result": {
        "schema_hash": hash, "truncated": false,
        "entities": entities}})
}
