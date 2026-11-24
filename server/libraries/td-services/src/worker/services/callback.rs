//
// Copyright 2025 Tabsdata Inc.
//

use crate::worker::retry::record_failure;
use ta_services::factory::service_factory;
use ta_services::service::Ctx;
use td_authz::AuthzContext;
use td_common::execution_status::WorkerCallbackStatus;
use td_database::access::{AcrossProjects, DbPool};
use td_database::pool::SystemPool;
use td_error::TdError;
use td_objects::dxo::callback::CallbackRequest;
use td_objects::dxo::callback::{CallbackOutcome, CallbackResponse};
use td_objects::dxo::crudl::UpdateRequest;
use td_objects::dxo::worker::{WorkerDB, WorkerExecutionUpdate, WorkerParam};
use td_objects::types::basic::{AtTime, WorkerType};
use td_queries::Queries;

#[service_factory]
async fn worker_callback(
    authz: Ctx<AuthzContext>,
    db: DbPool<AcrossProjects, SystemPool>,
    request: UpdateRequest<CallbackRequest, WorkerParam>,
) -> Result<CallbackResponse, TdError> {
    let (_, param, callback) = request.into_parts();
    let update = WorkerExecutionUpdate::from(&callback);

    let worker_id = param.worker;
    let project = {
        let mut conn = db.read().await?;
        let worker: WorkerDB = conn.get(authz.none()).fetch_one(&worker_id).await?;
        worker.project_id
    };
    let db = db.in_project(&project);
    let mut trx = db.lock_project().begin().await?;
    let at = AtTime::from(trx.locked_at());
    let conn = trx.get(authz.none());
    let worker: WorkerDB = conn.fetch_one(&worker_id).await?;

    // A function runner's status follows its attempt's, so it moves only
    // through the execution callback, after the attempt does.
    if worker.worker_type == WorkerType::FunctionRunner {
        return Ok(CallbackResponse {
            outcome: CallbackOutcome::Stale,
        });
    }
    let applied = conn.workers().reported(&worker, &update).await?;
    if applied
        && worker.worker_type == WorkerType::StageTrigger
        && update.status == WorkerCallbackStatus::Failed
    {
        record_failure(conn, &worker, &update, &at).await?;
    }
    trx.commit().await?;
    let outcome = if applied {
        CallbackOutcome::Applied
    } else {
        CallbackOutcome::Stale
    };
    Ok(CallbackResponse { outcome })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Services;
    use td_common::execution_status::WorkerCallbackStatus;
    use td_common::status::ExitStatus;
    use td_database::pool::TdPool;
    use td_error::TdError;
    use td_objects::dxo::crudl::RequestContext;
    use td_objects::dxo::function::FunctionRegister;
    use td_objects::dxo::worker::WorkerDBWithNames;
    use td_objects::types::basic::{
        AccessTokenId, AtTime, CollectionName, Ended, Started, UserId, WorkerStatus, WorkerType,
    };
    use td_queries::Queries;
    use td_queries::test_utils::SeedEntry;

    #[td_test::test(db)]
    async fn test_worker_callback(db: TdPool) -> Result<(), TdError> {
        let p = db.seed().test_project().await?;
        let collection = db
            .scoped(p.project_id)
            .seed()
            .collection(&CollectionName::try_from("collection")?, &UserId::admin())
            .await?;
        let create = FunctionRegister::transformer("joaquin_workout", &[]);
        let function = db
            .scoped(p.project_id)
            .seed()
            .function(&collection, &create)
            .await?;
        let worker = db
            .scoped(p.project_id)
            .seed()
            .worker(
                &collection,
                &function,
                &WorkerType::CronTrigger,
                &WorkerStatus::Requested,
            )
            .await?;

        let started_on = AtTime::now();
        let response: CallbackRequest = CallbackRequest {
            start: Some(started_on),
            end: None,
            status: WorkerCallbackStatus::Running,
            error_message: None,
            exit_status: ExitStatus::Success.code(),
            output: None,
        };

        let request = RequestContext::with(AccessTokenId::default(), UserId::admin()).update(
            WorkerParam {
                worker: worker.id.clone(),
            },
            response,
        );

        let service = Services::with_defaults(db.clone());
        service.worker_callback(request).await?;

        let worker: WorkerDBWithNames = db.fetch_one::<WorkerDBWithNames>(&worker.id).await?;
        assert_eq!(worker.worker_type, WorkerType::CronTrigger);
        assert_eq!(worker.status, WorkerStatus::Running);
        assert_eq!(worker.started_on, Some(Started::from(started_on)));
        assert_eq!(worker.ended_on, None);

        let ended_on = AtTime::now();
        let response: CallbackRequest = CallbackRequest {
            start: Some(AtTime::now()), // it wont get updated anyway
            end: Some(ended_on),
            status: WorkerCallbackStatus::Done,
            error_message: None,
            exit_status: ExitStatus::Success.code(),
            output: None,
        };

        let request = RequestContext::with(AccessTokenId::default(), UserId::admin()).update(
            WorkerParam {
                worker: worker.id.clone(),
            },
            response,
        );

        let service = Services::with_defaults(db.clone());
        service.worker_callback(request).await?;

        let worker: WorkerDBWithNames = db.fetch_one::<WorkerDBWithNames>(&worker.id).await?;
        assert_eq!(worker.worker_type, WorkerType::CronTrigger);
        assert_eq!(worker.status, WorkerStatus::Done);
        assert_eq!(worker.started_on, Some(Started::from(started_on)));
        assert_eq!(worker.ended_on, Some(Ended::from(ended_on)));

        Ok(())
    }

    /// A restarted stage trigger stays Failed until it reports Running, so a
    /// Failed on a Failed worker is a new failure and counts towards its
    /// backoff.
    #[td_test::test(db)]
    async fn test_a_stage_failure_before_running_counts_again(db: TdPool) -> Result<(), TdError> {
        let p = db.seed().test_project().await?;
        let collection = db
            .scoped(p.project_id)
            .seed()
            .collection(&CollectionName::try_from("collection")?, &UserId::admin())
            .await?;
        let create = FunctionRegister::transformer("streamer", &[]);
        let function = db
            .scoped(p.project_id)
            .seed()
            .function(&collection, &create)
            .await?;
        let worker = db
            .scoped(p.project_id)
            .seed()
            .worker(
                &collection,
                &function,
                &WorkerType::StageTrigger,
                &WorkerStatus::Running,
            )
            .await?;

        let service = Services::with_defaults(db.clone());
        let mut outcomes = Vec::new();
        for _ in 0..2 {
            let failed = CallbackRequest {
                start: None,
                end: Some(AtTime::now()),
                status: WorkerCallbackStatus::Failed,
                error_message: None,
                exit_status: ExitStatus::GeneralError.code(),
                output: None,
            };
            let request = RequestContext::with(AccessTokenId::default(), UserId::admin()).update(
                WorkerParam {
                    worker: worker.id.clone(),
                },
                failed,
            );
            outcomes.push(service.worker_callback(request).await?.outcome);
        }

        assert_eq!(
            outcomes,
            [CallbackOutcome::Applied, CallbackOutcome::Applied]
        );
        let worker: WorkerDB = db.fetch_one(&worker.id).await?;
        assert_eq!(worker.status, WorkerStatus::Failed);
        assert_eq!(*worker.failures, 2);
        Ok(())
    }

    /// A function runner's report through the trigger callback moves nothing:
    /// its worker follows its attempt.
    #[td_test::test(db)]
    async fn test_a_function_runner_report_here_moves_nothing(db: TdPool) -> Result<(), TdError> {
        let p = db.seed().test_project().await?;
        let collection = db
            .scoped(p.project_id)
            .seed()
            .collection(&CollectionName::try_from("collection")?, &UserId::admin())
            .await?;
        let create = FunctionRegister::transformer("runner", &[]);
        let function = db
            .scoped(p.project_id)
            .seed()
            .function(&collection, &create)
            .await?;
        let worker = db
            .scoped(p.project_id)
            .seed()
            .worker(
                &collection,
                &function,
                &WorkerType::FunctionRunner,
                &WorkerStatus::Requested,
            )
            .await?;

        let running = CallbackRequest {
            start: Some(AtTime::now()),
            end: None,
            status: WorkerCallbackStatus::Running,
            error_message: None,
            exit_status: ExitStatus::Success.code(),
            output: None,
        };
        let request = RequestContext::with(AccessTokenId::default(), UserId::admin()).update(
            WorkerParam {
                worker: worker.id.clone(),
            },
            running,
        );
        let response = Services::with_defaults(db.clone())
            .worker_callback(request)
            .await?;

        assert_eq!(response.outcome, CallbackOutcome::Stale);
        let worker: WorkerDB = db.fetch_one(&worker.id).await?;
        assert_eq!(worker.status, WorkerStatus::Requested);
        Ok(())
    }
}
