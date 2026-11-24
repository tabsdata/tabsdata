//
// Copyright 2026 Tabsdata Inc.
//

use super::explorer::{Reply, TOKEN, explorer_at, fake_explorer_on};
use super::*;
use crate::connection_catalog::explorer::CALL_GRACE;
use crate::connection_catalog::{CHECK_TIMEOUT, CallLimiter};
use axum::http::StatusCode;
use td_objects::dxo::connection_catalog::ConnectionCheck;
use td_objects::types::basic::{CheckStatus, MetadataStatus};

async fn check(
    services: &Services,
    ctx: RequestContext,
    project: ProjectId,
) -> Result<ConnectionCheck, TdError> {
    services
        .check_connection(ctx.create(collection_param("crm"), ()).in_project(project))
        .await
        .map(|response| response.data)
}

fn checked(result: serde_json::Value) -> Reply {
    Reply::Outcome(serde_json::json!({"status": "succeeded", "result": result}))
}

#[td_test::test(db)]
async fn a_check_calls_the_explorer_and_stamps_the_catalog(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let (address, calls) =
        fake_explorer_on(&[("check", checked(serde_json::json!({"ok": true})))]).await;
    let services = exploring(&base, Some(explorer_at(address)));
    let before = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(before.check_status, CheckStatus::Unknown);
    let revision = text_revision(&db).await;

    let answer = check(&services, admin(), project).await.unwrap();
    assert_eq!(answer.check_status, CheckStatus::Ok);
    assert_eq!(answer.collection.to_string(), "crm");
    assert!(answer.check_error.is_none());

    let taken = calls.taken();
    assert_eq!(taken.len(), 1);
    let (bearer, call) = &taken[0];
    assert_eq!(bearer, &format!("Bearer {TOKEN}"));
    assert_eq!(call["connection"]["type"], "mysqlSrcConn");
    assert_eq!(
        call["secrets"],
        serde_json::json!([{"key": "CREDENTIALS_PASSWORD", "value": "hunter2"}])
    );
    assert_eq!(call["timeout_seconds"], CHECK_TIMEOUT.as_secs());
    assert_eq!(call["grace_seconds"], CALL_GRACE.as_secs());

    let after = catalog(&services, project, "crm", wait(0)).await.unwrap();
    assert_eq!(after.check_status, CheckStatus::Ok);
    assert_eq!(after.checked_on, Some(answer.checked_on));
    assert_eq!(after.metadata_status, MetadataStatus::None);
    assert_eq!(
        text_revision(&db).await,
        revision,
        "a check leaves the texts alone"
    );
}

#[td_test::test(db)]
async fn an_unreachable_connection_is_the_checks_answer_not_an_error(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    for (reply, status, error) in [
        (
            checked(serde_json::json!({"ok": false, "error": "refused"})),
            CheckStatus::Error,
            Some("refused"),
        ),
        (
            Reply::Outcome(serde_json::json!({
                "status": "failed", "error": {"code": "check_failed", "message": "boom"}})),
            CheckStatus::Error,
            Some("boom"),
        ),
        (
            Reply::Outcome(serde_json::json!({
                "status": "timeout", "error": {"code": "timeout", "message": "past 20s"}})),
            CheckStatus::Timeout,
            Some("past 20s"),
        ),
        (
            checked(serde_json::json!({"supported": false})),
            CheckStatus::Unsupported,
            None,
        ),
    ] {
        let (address, _) = fake_explorer_on(&[("check", reply)]).await;
        let services = exploring(&base, Some(explorer_at(address)));
        let answer = check(&services, admin(), project).await.unwrap();
        assert_eq!(answer.check_status, status);
        assert_eq!(
            answer.check_error.as_ref().map(|e| e.as_str()),
            error,
            "{status:?}"
        );
        let read = catalog(&services, project, "crm", wait(0)).await.unwrap();
        assert_eq!(read.check_status, status);
    }
}

#[td_test::test(db)]
async fn a_busy_absent_or_faulty_explorer_answers_unavailable_and_stamps_nothing(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let (address, _) = fake_explorer_on(&[("check", Reply::Busy(7))]).await;
    let services = exploring(&base, Some(explorer_at(address)));
    let busy = check(&services, admin(), project).await.unwrap_err();
    assert_eq!(busy.api_error(), ApiError::Unavailable);
    assert_eq!(busy.retry_after(), Some(Duration::from_secs(7)));
    assert!(busy.to_string().contains("explorer_busy"), "{busy}");

    let absent = check(&base, admin(), project).await.unwrap_err();
    assert_eq!(absent.api_error(), ApiError::Unavailable);
    assert!(
        absent.to_string().contains("explorer_unavailable"),
        "{absent}"
    );

    let (address, _) = fake_explorer_on(&[("check", Reply::Never)]).await;
    let services = exploring(
        &base,
        Some(explorer_at(address).with_timeout(Duration::from_millis(200))),
    );
    let timeout = check(&services, admin(), project).await.unwrap_err();
    assert_eq!(timeout.api_error(), ApiError::Unavailable);
    assert!(timeout.to_string().contains("check_timeout"), "{timeout}");

    for (reply, text) in [
        (
            Reply::Status(StatusCode::UNAUTHORIZED),
            "explorer_misconfigured: the connection explorer refused the call (401)",
        ),
        (
            Reply::Outcome(serde_json::json!({
                "status": "failed", "error": {"code": "worker_died", "message": "exited"}})),
            "explorer_unreachable: worker_died: exited",
        ),
    ] {
        let (address, _) = fake_explorer_on(&[("check", reply)]).await;
        let services = exploring(&base, Some(explorer_at(address)));
        let fault = check(&services, admin(), project).await.unwrap_err();
        assert_eq!(fault.api_error(), ApiError::Unavailable, "{fault}");
        assert_eq!(fault.user_message(), text);
    }

    assert_eq!(
        catalog(&base, project, "crm", wait(0))
            .await
            .unwrap()
            .check_status,
        CheckStatus::Unknown
    );
}

#[td_test::test(db)]
async fn only_a_developer_checks_and_within_the_rate(db: TdPool) {
    let (base, project) = project_with_source(&db, CatalogConfig::default()).await;
    let (address, calls) =
        fake_explorer_on(&[("check", checked(serde_json::json!({"ok": true})))]).await;
    let services = Services {
        connection_catalog: Ctx::new(ConnectionCatalog {
            explorer: Some(explorer_at(address)),
            limiter: CallLimiter::new(1),
            ..ConnectionCatalog::default()
        }),
        ..base.clone()
    };
    let viewer = seed_project_viewer(&db, project).await.unwrap().id;
    assert_eq!(
        check(&services, as_user(viewer), project)
            .await
            .unwrap_err()
            .api_error(),
        ApiError::Forbidden
    );
    assert!(calls.taken().is_empty());

    let dev = seed_dev_user(&db, project).await;
    check(&services, delegated(dev), project).await.unwrap();
    let limited = check(&services, delegated(dev), project).await.unwrap_err();
    assert_eq!(limited.api_error(), ApiError::Any(429));
    assert!(limited.retry_after().is_some());
}
