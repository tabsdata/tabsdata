//
// Copyright 2026 Tabsdata Inc.
//

use crate::connection_catalog::explorer::{CALL_GRACE, ExplorerError, SampleCall};
use crate::connection_catalog::outcome::{
    Ending, Unsuccessful, explorer_fault, external_failure, outcome_ending,
};
use crate::connection_catalog::{
    ConnectionCatalog, MAX_RESULT_BYTES, MAX_SAMPLE_BYTES, MAX_SAMPLE_ENTITIES,
    OUTCOME_ENVELOPE_BYTES, SAMPLE_TIMEOUT, entity_not_in_catalog, explorer_error, rate_limited,
    resolve_catalog,
};
use serde_json::value::RawValue;
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_authz::AuthzContext;
use td_authz::rbac::{DevelopProject, MaintainCatalog, Project};
use td_bridge::BridgeProviderHandle;
use td_database::access::{DbPool, InProject};
use td_error::{ApiError, TdError, api_error};
use td_objects::and;
use td_objects::dxo::collection::CollectionParam;
use td_objects::dxo::connection_catalog::{ConnectionEntityDB, ConnectionSample, SampleSubmit};
use td_objects::dxo::crudl::{CreateRequest, WithinProject};
use td_objects::types::basic::{EntityFqn, OutcomeError};
use td_objects::types::catalog::CatalogConfig;
use td_queries::Queries;
use tracing::info;

/// The rows a catalog maintainer may sample per entity.
pub const MAINTENANCE_SAMPLE_ROWS: i32 = 5;

/// A sample shows what a developer could extract by running a publisher, so
/// it takes `DevelopProject`, is capped and audit-logged. `maintain_catalog`
/// samples at most [`MAINTENANCE_SAMPLE_ROWS`] rows, and only while
/// `catalog.maintenance_samples` is on. The explorer is called with no
/// database connection or lock held.
#[service_factory]
async fn sample_connection(
    authz: Ctx<AuthzContext>,
    catalog: Ctx<ConnectionCatalog>,
    catalog_config: Ctx<CatalogConfig>,
    bridge: Ctx<BridgeProviderHandle>,
    db: DbPool<InProject>,
    request: WithinProject<CreateRequest<SampleSubmit, CollectionParam>>,
) -> Result<ConnectionSample, TdError> {
    let (project, request) = request.into_parts();
    let (ctx, param, submit) = request.into_parts();
    let (fqns, limit) = sample_params(&submit)?;

    let (names, entities) = {
        let mut conn = db.read().await?;
        let grant = authz
            .require::<Project, (DevelopProject, MaintainCatalog)>(&mut conn, &ctx, &project)
            .await?;
        if !authz
            .satisfies::<Project, DevelopProject>(&mut conn, &ctx, &project)
            .await?
        {
            within_maintenance(&catalog_config, limit)?;
        }
        let conn = conn.get(grant);
        let names = resolve_catalog(conn, &param).await?;
        let mut entities = Vec::with_capacity(fqns.len());
        for fqn in &fqns {
            let entity: Option<ConnectionEntityDB> = conn
                .fetch_first(and!(names.connection_id, fqn.clone()))
                .await?;
            let ConnectionEntityDB { base, .. } =
                entity.ok_or_else(|| entity_not_in_catalog(fqn))?;
            entities.push(base.doc.0.0);
        }
        (names, entities)
    };

    let explorer = catalog
        .explorer
        .as_ref()
        .ok_or(ExplorerError::Unconfigured)?;
    catalog.limiter.admit(&ctx.user_id).map_err(rate_limited)?;
    let connection = bridge
        .connection_store()
        .fetch_hydrated(&project, &names.connection_id)
        .await?;
    let answer = explorer
        .sample(
            &SampleCall {
                connection: &connection.connection,
                secrets: &connection.secrets,
                entities: &entities,
                limit,
                timeout_seconds: SAMPLE_TIMEOUT.as_secs(),
                grace_seconds: CALL_GRACE.as_secs(),
                max_bytes: MAX_SAMPLE_BYTES,
            },
            MAX_RESULT_BYTES + OUTCOME_ENVELOPE_BYTES,
        )
        .await
        .map_err(explorer_error)?;
    let result = served(&answer)?;
    let result = if submit.entity.is_some() {
        single(result)?
    } else {
        result
    };

    info!(
        target: "tabsdata::audit",
        event = "connection_sample_served",
        user_id = %ctx.user_id,
        project_id = %project,
        connection_id = %names.connection_id,
        entities = fqns.iter().map(|fqn| fqn.as_str()).collect::<Vec<_>>().join(","),
        limit,
        rows = sample_rows(&result),
    );
    Ok(ConnectionSample(result))
}

/// The entities, sorted and without repeats when several are named, and the
/// rows to read from each.
fn sample_params(submit: &SampleSubmit) -> Result<(Vec<EntityFqn>, i32), TdError> {
    let limit = *submit.limit.unwrap_or_default();
    match (&submit.entity, &submit.entities) {
        (Some(entity), None) => Ok((vec![entity.clone()], limit)),
        (None, Some(entities)) if (1..=MAX_SAMPLE_ENTITIES).contains(&entities.len()) => {
            let mut entities = entities.clone();
            entities.sort();
            entities.dedup();
            Ok((entities, limit))
        }
        (None, Some(entities)) => Err(api_error!(
            ApiError::InputError,
            "a sample takes 1 to {MAX_SAMPLE_ENTITIES} entities, got {}",
            entities.len()
        )),
        _ => Err(api_error!(
            ApiError::InputError,
            "a sample names its entity, or its entities"
        )),
    }
}

fn within_maintenance(config: &CatalogConfig, limit: i32) -> Result<(), TdError> {
    if !config.maintenance_samples {
        return Err(api_error!(
            ApiError::Forbidden,
            "maintain_catalog samples are off: catalog.maintenance_samples is false"
        ));
    }
    if limit > MAINTENANCE_SAMPLE_ROWS {
        return Err(api_error!(
            ApiError::Forbidden,
            "maintain_catalog samples at most {MAINTENANCE_SAMPLE_ROWS} rows, got {limit}"
        ));
    }
    Ok(())
}

/// The rows of the explorer's outcome; a failed or timed-out outcome is the
/// sample's error, the external system's failure a 400 and the explorer's own
/// fault a 503.
fn served(answer: &str) -> Result<serde_json::Value, TdError> {
    let ending = outcome_ending::<Box<RawValue>>(answer)
        .map_err(|e| ExplorerError::Answer(e.to_string()))?;
    match ending {
        Ending::Succeeded(result) => {
            let bytes = result.get().len();
            if bytes > MAX_RESULT_BYTES {
                return Err(ExplorerError::SampleFailed(format!(
                    "outcome_too_large: a sample of {bytes} bytes is over {MAX_RESULT_BYTES}"
                ))
                .into());
            }
            let result = serde_json::from_str(result.get())
                .map_err(|e| ExplorerError::Answer(e.to_string()))?;
            Ok(result)
        }
        Ending::Ended(Unsuccessful::TimedOut, _) => {
            Err(ExplorerError::Timeout("sample", SAMPLE_TIMEOUT.as_secs()).into())
        }
        Ending::Ended(Unsuccessful::Failed, error) if external_failure("sample", &error) => {
            Err(ExplorerError::SampleFailed(error.message).into())
        }
        Ending::Ended(Unsuccessful::Failed, error) => Err(explorer_fault(error).into()),
    }
}

/// The code the explorer gives an entity it had no time left to read.
const OUT_OF_TIME: &str = "out_of_time";

/// The explorer answers `{samples: [...]}` whatever it was sent; a sample
/// that named one `entity` answers that entity's sample alone, and that
/// entity's error is the sample's.
fn single(mut result: serde_json::Value) -> Result<serde_json::Value, TdError> {
    let sample = match result
        .get_mut("samples")
        .and_then(serde_json::Value::as_array_mut)
    {
        Some(samples) if samples.len() == 1 => samples.remove(0),
        _ => return Ok(result),
    };
    let code = sample.get("code").and_then(serde_json::Value::as_str);
    match sample.get("error").and_then(serde_json::Value::as_str) {
        None => Ok(sample),
        Some(_) if code == Some(OUT_OF_TIME) => {
            Err(ExplorerError::Timeout("sample", SAMPLE_TIMEOUT.as_secs()).into())
        }
        Some(error) => {
            let entity = sample
                .get("entity")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            Err(ExplorerError::SampleFailed(format!(
                "{}: {}",
                OutcomeError::bound(entity.to_owned()),
                OutcomeError::bound(error.to_owned())
            ))
            .into())
        }
    }
}

/// The rows a sample holds, one sample or several.
fn sample_rows(result: &serde_json::Value) -> usize {
    let rows = |sample: &serde_json::Value| {
        sample
            .get("rows")
            .and_then(serde_json::Value::as_array)
            .map_or(0, Vec::len)
    };
    match result.get("samples").and_then(serde_json::Value::as_array) {
        Some(samples) => samples.iter().map(rows).sum(),
        None => rows(result),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sample_past_the_bound_fails_unread() {
        let rows = vec![serde_json::json!(["x".repeat(1024)]); 3 * 1024];
        let answer = serde_json::json!({
            "status": "succeeded", "result": {"columns": ["c"], "rows": rows}
        })
        .to_string();
        let error = served(&answer).unwrap_err();
        assert_eq!(error.api_error(), ApiError::InputError);
        assert!(error.to_string().contains("outcome_too_large"), "{error}");
    }

    #[test]
    fn a_failed_or_timed_out_outcome_is_the_samples_error() {
        let failed = served(
            r#"{"status": "failed", "error": {"code": "sample_failed", "message": "password refused"}}"#,
        )
        .unwrap_err();
        assert_eq!(failed.api_error(), ApiError::InputError);
        assert_eq!(failed.user_message(), "sample_failed: password refused");
        for code in ["worker_died", "invalid_call", "check_failed", "auth"] {
            let fault = served(
                &serde_json::json!({"status": "failed", "error": {"code": code, "message": "m"}})
                    .to_string(),
            )
            .unwrap_err();
            assert_eq!(fault.api_error(), ApiError::Unavailable, "{code}");
            assert!(
                fault
                    .to_string()
                    .contains(&format!("explorer_unreachable: {code}: m")),
                "{fault}"
            );
        }
        let timeout =
            served(r#"{"status": "timeout", "error": {"code": "timeout", "message": ""}}"#)
                .unwrap_err();
        assert_eq!(timeout.api_error(), ApiError::Unavailable);
        let garbled = served(r#"{"rows": []}"#).unwrap_err();
        assert_eq!(garbled.api_error(), ApiError::InternalError);
    }

    #[test]
    fn a_single_entity_sample_answers_its_sample_alone() {
        let one = serde_json::json!({"entity": "a", "columns": ["c"], "rows": [[1]]});
        assert_eq!(
            single(serde_json::json!({"samples": [one.clone()]})).unwrap(),
            one
        );
        let unsupported = serde_json::json!({"supported": false});
        assert_eq!(single(unsupported.clone()).unwrap(), unsupported);
    }
}
