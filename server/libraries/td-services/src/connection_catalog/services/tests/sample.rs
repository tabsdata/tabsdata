//
// Copyright 2026 Tabsdata Inc.
//

use super::explorer::{Reply, TOKEN, explorer_at, explorer_on, fake_explorer};
use super::*;
use crate::connection_catalog::explorer::CALL_GRACE;
use crate::connection_catalog::{CallLimiter, MAX_SAMPLE_BYTES, SAMPLE_TIMEOUT};
use axum::http::StatusCode;
use http::uri::Authority;
use td_objects::dxo::connection_catalog::{ConnectionSample, SampleSubmit};
use td_objects::types::basic::EntityFqn;
use tokio::net::TcpListener;

const SECRET: &str = "hunter2";

/// A project whose `crm` source holds `crm.public.invoices` and
/// `crm.public.orders`, sampled through `explorer`.
pub(super) async fn sampling(
    db: &TdPool,
    explorer: Option<Explorer>,
    config: CatalogConfig,
) -> (Services, ProjectId) {
    let (base, project) = project_with_source(db, config).await;
    seed(
        &base,
        db,
        project,
        HASH_A,
        vec![
            entity("crm.public.invoices", "id amount"),
            entity("crm.public.orders", "id total"),
        ],
    )
    .await;
    (exploring(&base, explorer), project)
}

pub(super) fn sample_of(fqn: &str, limit: i32) -> SampleSubmit {
    SampleSubmit {
        entity: Some(EntityFqn::try_from(fqn).unwrap()),
        entities: None,
        limit: Some(rows(limit)),
    }
}

pub(super) async fn sample(
    services: &Services,
    ctx: RequestContext,
    project: ProjectId,
    submit: SampleSubmit,
) -> Result<ConnectionSample, TdError> {
    services
        .sample_connection(
            ctx.create(collection_param("crm"), submit)
                .in_project(project),
        )
        .await
        .map(|response| response.data)
}

fn succeeded(samples: Vec<serde_json::Value>) -> Reply {
    Reply::Outcome(serde_json::json!({"status": "succeeded", "result": {"samples": samples}}))
}

fn invoices() -> serde_json::Value {
    serde_json::json!({"entity": "crm.public.invoices", "columns": ["id"],
                       "rows": [[1], [2]], "truncated": false})
}

#[td_test::test(db)]
async fn a_sample_calls_the_explorer_and_returns_its_rows(db: TdPool) {
    let (address, calls) = fake_explorer(succeeded(vec![invoices()])).await;
    let (services, project) =
        sampling(&db, Some(explorer_at(address)), CatalogConfig::default()).await;
    let audit = AuditLog::capture();

    let rows = sample(
        &services,
        admin(),
        project,
        sample_of("crm.public.invoices", 5),
    )
    .await
    .unwrap();
    assert_eq!(rows.0, invoices());

    let taken = calls.taken();
    assert_eq!(taken.len(), 1);
    let (bearer, call) = &taken[0];
    assert_eq!(bearer, &format!("Bearer {TOKEN}"));
    assert_eq!(call["connection"]["type"], "mysqlSrcConn");
    assert_eq!(
        call["secrets"],
        serde_json::json!([{"key": "CREDENTIALS_PASSWORD", "value": SECRET}])
    );
    assert_eq!(call["entities"].as_array().unwrap().len(), 1);
    assert_eq!(call["entities"][0]["name"], "crm.public.invoices");
    assert_eq!(call["limit"], 5);
    assert_eq!(call["timeout_seconds"], SAMPLE_TIMEOUT.as_secs());
    assert_eq!(call["grace_seconds"], CALL_GRACE.as_secs());
    assert_eq!(call["max_bytes"], MAX_SAMPLE_BYTES);

    let served = audit.events("connection_sample_served");
    assert_eq!(served.len(), 1, "one event per sample served");
    assert_eq!(served[0]["user_id"], UserId::admin().to_string());
    assert_eq!(served[0]["entities"], "crm.public.invoices");
    assert_eq!(served[0]["rows"], "2");
    assert!(!format!("{served:?}").contains(SECRET));
}

#[td_test::test(db)]
async fn several_entities_are_sent_sorted_once_each(db: TdPool) {
    let orders = serde_json::json!({
        "entity": "crm.public.orders", "error": "boom", "code": "entity_failed"
    });
    let (address, calls) = fake_explorer(succeeded(vec![invoices(), orders.clone()])).await;
    let (services, project) =
        sampling(&db, Some(explorer_at(address)), CatalogConfig::default()).await;
    let fqns = |names: &[&str]| {
        names
            .iter()
            .map(|name| EntityFqn::try_from(*name).unwrap())
            .collect::<Vec<_>>()
    };
    let batch = |entities: Vec<EntityFqn>| SampleSubmit {
        entity: None,
        entities: Some(entities),
        limit: Some(rows(5)),
    };

    for refused in [
        batch(Vec::new()),
        batch(fqns(&["crm.public.invoices"; 11])),
        SampleSubmit {
            entity: Some(EntityFqn::try_from("crm.public.orders").unwrap()),
            ..batch(fqns(&["crm.public.invoices"]))
        },
        SampleSubmit {
            entity: None,
            entities: None,
            limit: None,
        },
    ] {
        assert_eq!(
            sample(&services, admin(), project, refused)
                .await
                .unwrap_err()
                .api_error(),
            ApiError::InputError
        );
    }
    let missing = sample(
        &services,
        admin(),
        project,
        batch(fqns(&["crm.public.invoices", "crm.public.gone"])),
    )
    .await
    .unwrap_err();
    assert_eq!(missing.api_error(), ApiError::NotFound);
    assert!(
        missing.to_string().contains("entity_not_in_catalog"),
        "{missing}"
    );
    assert!(calls.taken().is_empty(), "a refused sample calls nothing");

    let rows = sample(
        &services,
        admin(),
        project,
        batch(fqns(&[
            "crm.public.orders",
            "crm.public.invoices",
            "crm.public.orders",
        ])),
    )
    .await
    .unwrap();
    assert_eq!(rows.0, serde_json::json!({"samples": [invoices(), orders]}));
    let names: Vec<_> = calls.taken()[0].1["entities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|doc| doc["name"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(names, ["crm.public.invoices", "crm.public.orders"]);
}

#[td_test::test(db)]
async fn a_failed_outcome_is_the_samples_error(db: TdPool) {
    let (address, _) = fake_explorer(Reply::Outcome(serde_json::json!({
        "status": "failed", "error": {"code": "sample_failed", "message": "password refused"}
    })))
    .await;
    let (services, project) =
        sampling(&db, Some(explorer_at(address)), CatalogConfig::default()).await;
    let audit = AuditLog::capture();
    let error = sample(
        &services,
        admin(),
        project,
        sample_of("crm.public.invoices", 5),
    )
    .await
    .unwrap_err();
    assert_eq!(error.api_error(), ApiError::InputError);
    assert_eq!(error.user_message(), "sample_failed: password refused");
    assert!(audit.events("connection_sample_served").is_empty());
}

#[td_test::test(db)]
async fn an_explorer_fault_answers_unavailable(db: TdPool) {
    let (base, project) = sampling(&db, None, CatalogConfig::default()).await;
    for code in ["worker_died", "invalid_call"] {
        let (address, _) = fake_explorer(Reply::Outcome(serde_json::json!({
            "status": "failed", "error": {"code": code, "message": "the worker exited"}
        })))
        .await;
        let services = exploring(&base, Some(explorer_at(address)));
        let error = sample(
            &services,
            admin(),
            project,
            sample_of("crm.public.invoices", 5),
        )
        .await
        .unwrap_err();
        assert_eq!(error.api_error(), ApiError::Unavailable, "{code}: {error}");
        assert_eq!(
            error.user_message(),
            format!("explorer_unreachable: {code}: the worker exited")
        );
    }
}

/// One named `entity` that the explorer could not read is the sample's
/// error, never a 200; with `entities` each keeps its own error.
#[td_test::test(db)]
async fn a_single_entitys_error_is_the_samples_error(db: TdPool) {
    let (base, project) = sampling(&db, None, CatalogConfig::default()).await;
    for (error, code, class, text) in [
        (
            "not sampled: out of time",
            "out_of_time",
            ApiError::Unavailable,
            "sample_timeout",
        ),
        (
            "table is locked",
            "entity_failed",
            ApiError::InputError,
            "sample_failed: crm.public.invoices: table is locked",
        ),
    ] {
        let failed =
            serde_json::json!({"entity": "crm.public.invoices", "error": error, "code": code});
        let (address, _) = fake_explorer(succeeded(vec![failed.clone()])).await;
        let services = exploring(&base, Some(explorer_at(address)));
        let audit = AuditLog::capture();
        let refused = sample(
            &services,
            admin(),
            project,
            sample_of("crm.public.invoices", 5),
        )
        .await
        .unwrap_err();
        assert_eq!(refused.api_error(), class, "{refused}");
        assert!(refused.to_string().contains(text), "{refused}");
        assert!(audit.events("connection_sample_served").is_empty());

        let batch = SampleSubmit {
            entity: None,
            entities: Some(vec![EntityFqn::try_from("crm.public.invoices").unwrap()]),
            limit: Some(rows(5)),
        };
        let answered = sample(&services, admin(), project, batch).await.unwrap();
        assert_eq!(answered.0, serde_json::json!({"samples": [failed]}));
    }
}

#[td_test::test(db)]
async fn a_busy_explorer_answers_unavailable_with_its_wait(db: TdPool) {
    let (address, _) = fake_explorer(Reply::Busy(7)).await;
    let (services, project) =
        sampling(&db, Some(explorer_at(address)), CatalogConfig::default()).await;
    let error = sample(
        &services,
        admin(),
        project,
        sample_of("crm.public.invoices", 5),
    )
    .await
    .unwrap_err();
    assert_eq!(error.api_error(), ApiError::Unavailable);
    assert_eq!(error.retry_after(), Some(Duration::from_secs(7)));
    assert!(error.to_string().contains("explorer_busy"), "{error}");
}

#[td_test::test(db)]
async fn an_unreachable_or_failing_explorer_answers_unavailable(db: TdPool) {
    let closed = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener
            .local_addr()
            .unwrap()
            .to_string()
            .parse::<Authority>()
            .unwrap()
    };
    let (services, project) =
        sampling(&db, Some(explorer_at(closed)), CatalogConfig::default()).await;
    let error = sample(
        &services,
        admin(),
        project,
        sample_of("crm.public.invoices", 5),
    )
    .await
    .unwrap_err();
    assert_eq!(error.api_error(), ApiError::Unavailable);
    assert!(
        error.to_string().contains("explorer_unreachable"),
        "{error}"
    );
    assert!(!error.to_string().contains(SECRET));

    for (status, text) in [
        (StatusCode::SERVICE_UNAVAILABLE, "explorer_unreachable"),
        (
            StatusCode::UNAUTHORIZED,
            "explorer_misconfigured: the connection explorer refused the call (401)",
        ),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            "explorer_misconfigured: the connection explorer refused the call (422)",
        ),
    ] {
        let (address, _) = fake_explorer(Reply::Status(status)).await;
        let services = exploring(&services, Some(explorer_at(address)));
        let error = sample(
            &services,
            admin(),
            project,
            sample_of("crm.public.invoices", 5),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.api_error(),
            ApiError::Unavailable,
            "{status}: {error}"
        );
        assert!(error.user_message().contains(text), "{status}: {error}");
    }
}

#[td_test::test(db)]
async fn a_refused_address_hands_the_call_to_the_next(db: TdPool) {
    let closed = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener
            .local_addr()
            .unwrap()
            .to_string()
            .parse::<Authority>()
            .unwrap()
    };
    let (open, calls) = fake_explorer(succeeded(vec![invoices()])).await;
    let explorer = explorer_on(vec![closed, open]);
    let (services, project) = sampling(&db, Some(explorer), CatalogConfig::default()).await;
    sample(
        &services,
        admin(),
        project,
        sample_of("crm.public.invoices", 5),
    )
    .await
    .unwrap();
    assert_eq!(calls.taken().len(), 1);
}

#[td_test::test(db)]
async fn an_explorer_past_the_call_timeout_answers_unavailable(db: TdPool) {
    let (address, calls) = fake_explorer(Reply::Never).await;
    let explorer = explorer_at(address).with_timeout(Duration::from_millis(200));
    let (services, project) = sampling(&db, Some(explorer), CatalogConfig::default()).await;
    let error = sample(
        &services,
        admin(),
        project,
        sample_of("crm.public.invoices", 5),
    )
    .await
    .unwrap_err();
    assert_eq!(error.api_error(), ApiError::Unavailable);
    assert!(error.to_string().contains("sample_timeout"), "{error}");
    assert_eq!(calls.taken().len(), 1, "a timed-out call is not retried");
}

#[td_test::test(db)]
async fn without_an_explorer_a_sample_is_unavailable(db: TdPool) {
    let (services, project) = sampling(&db, None, CatalogConfig::default()).await;
    let error = sample(
        &services,
        admin(),
        project,
        sample_of("crm.public.invoices", 5),
    )
    .await
    .unwrap_err();
    assert_eq!(error.api_error(), ApiError::Unavailable);
    assert!(
        error.to_string().contains("explorer_unavailable"),
        "{error}"
    );
}

#[td_test::test(db)]
async fn only_a_developer_samples_and_within_the_rate(db: TdPool) {
    let (address, calls) = fake_explorer(succeeded(vec![invoices()])).await;
    let (services, project) = sampling(
        &db,
        Some(explorer_at(address.clone())),
        CatalogConfig::default(),
    )
    .await;
    let viewer = seed_project_viewer(&db, project).await.unwrap().id;
    let error = sample(
        &services,
        as_user(viewer),
        project,
        sample_of("crm.public.invoices", 5),
    )
    .await
    .unwrap_err();
    assert_eq!(error.api_error(), ApiError::Forbidden);
    assert!(calls.taken().is_empty());

    let dev = seed_dev_user(&db, project).await;
    let limited = Services {
        connection_catalog: Ctx::new(ConnectionCatalog {
            explorer: Some(explorer_at(address)),
            limiter: CallLimiter::new(1),
            ..ConnectionCatalog::default()
        }),
        ..services.clone()
    };
    sample(
        &limited,
        delegated(dev),
        project,
        sample_of("crm.public.invoices", 5),
    )
    .await
    .unwrap();
    let error = sample(
        &limited,
        delegated(dev),
        project,
        sample_of("crm.public.invoices", 5),
    )
    .await
    .unwrap_err();
    assert_eq!(error.api_error(), ApiError::Any(429));
    assert!(error.retry_after().is_some());
}
