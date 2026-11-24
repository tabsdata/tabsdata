//
// Copyright 2025 Tabsdata Inc.
//

#![cfg_attr(test, allow(linker_messages))]

use crate::apiserver::internal::InternalServer;
use crate::apiserver::{ApiServer, ApiServerCtx};
use crate::bridge::ServerBridgeFactory;
use crate::config::{Config, Params};
use crate::dispatcher::WorkerDispatcher;
use crate::recovery::WorkerRecoverer;
use std::sync::Arc;
use std::time::Duration;
use ta_apiserver::extension::ServerExtension;
use ta_apiserver::router::Routes;
use ta_services::service::Ctx;
use td_authz::identity::EXPLORER;
use td_bridge::{BridgeProviderFactory, BridgeProviderHandle};
use td_common::signal::Signals;
use td_common::status::ExitStatus;
use td_common::task_group::TaskGroup;
use td_database::access::{AcrossProjects, DbPool, Global, Grant};
use td_database::components::{self as dbm, Registry};
use td_database::domain::DomainPools;
use td_database::pool::state::instance_id;
use td_error::TdError;
use td_objects::types::basic::InstanceId;
use td_process::launcher::cli::Cli;
use td_queries::initialize_logical_ids;
use td_services::execution::services::runtime_info::RuntimeContext;
use td_storage::Storage;
use tracing::{error, info};

mod apiserver;
mod authz;
mod bridge;
pub mod config;
mod dispatcher;
mod layers;
mod recovery;
mod router;
pub mod tdmanager;

/// The internal API's route templates, as this server serves them. Exported so
/// the dispatcher that builds callbacks against them — and its tests — read the
/// served routes rather than a second copy.
///
/// The templates are exported as bare `&'static str` rather than as the
/// assembled `InternalRoutes`: td-services dev-depends on this crate (a
/// deliberate, test-only cycle), which puts two builds of td-services in that
/// graph, so one of its types cannot cross back. Plain strings can.
pub use apiserver::BASE_URL as INTERNAL_BASE_URL;
pub use router::internal::{
    DOWNLOAD_STATE_PATH, FUNCTION_RUN_CALLBACK_PATH, FUNCTION_VERSION_EXECUTE_PATH,
    FUNCTION_VERSION_EXECUTION_STATUS_PATH, WORKER_CALLBACK_PATH, WORKER_MESSAGE_PATH,
};

pub const CONFIG_NAME: &str = "apiserver";

/// Within what the pod leaves after its `preStop` pause: a 60s termination
/// grace less the 12s sleep.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

async fn read_instance_id(pools: &DomainPools) -> Result<InstanceId, TdError> {
    let mut unit = DbPool::<Global>::new(pools.clone(), Global).read().await?;
    let id = instance_id(unit.get(Grant::asserted("instance identity at startup"))).await?;
    InstanceId::try_from(id)
}

type Ext = te_apiserver::ApiServerExtension;
type ExtParams = <Ext as ServerExtension>::Params;
type ExtState = <Ext as ServerExtension>::State;

pub fn registry() -> Registry {
    Registry::new(Ext::APISERVER_SEEDERS, Ext::COMPONENTS)
}

#[cfg(test)]
pub(crate) fn own_routes() -> Routes {
    Routes::registered_by(env!("CARGO_PKG_NAME"))
}

pub fn run() {
    Cli::<Config, Params>::exec_async(
        CONFIG_NAME,
        |config, params| async move {
            let signals = Signals::install();
            let routes = Arc::new(Routes::linked());
            let registry = &registry();
            let config = params.resolve(config).map_err(|e| {
                error!("Error resolving API Server configuration: {e:#?}");
                ExitStatus::GeneralError
            })?;

            let components =
                dbm::ResolvedComponents::resolve(registry, &config.database).map_err(|e| {
                    error!("Invalid database configuration: {e:#?}");
                    ExitStatus::GeneralError
                })?;

            // Serving pools only: the server lifecycle and the schema belong
            // to `td_dbmanager`, never to the apiserver.
            let pools = DomainPools::connect(&components).await.map_err(|e| {
                error!("Error connecting to database: {e:#?}");
                ExitStatus::GeneralError
            })?;
            pools.check(&components).await.map_err(|e| {
                error!("Error checking if database is up to date: {e:#?}");
                ExitStatus::GeneralError
            })?;
            info!("Database is up to date, starting apiserver");

            initialize_logical_ids(&DbPool::new(pools.clone(), AcrossProjects))
                .await
                .map_err(|e| {
                    error!("Error initializing logical IDs: {e:#?}");
                    ExitStatus::GeneralError
                })?;

            let instance_id = read_instance_id(&pools).await.map_err(|e| {
                error!("Error reading the instance id: {e:#?}");
                ExitStatus::GeneralError
            })?;
            info!("Instance: {instance_id}");
            let instance_id = Ctx::new(instance_id);

            let mount_defs = config.storage_mounts().map_err(|e| {
                error!("Error creating storage: {e:#?}");
                ExitStatus::GeneralError
            })?;
            let storage = Storage::from(mount_defs).map_err(|e| {
                error!("Error creating storage: {e:#?}");
                ExitStatus::GeneralError
            })?;
            let storage = Ctx::new(storage);

            info!("Orchestrator: {}", config.orchestrator);
            let bridge_provider = ServerBridgeFactory
                .build(config.orchestrator)
                .await
                .map_err(|e| {
                    error!("Error creating bridge provider: {e:#?}");
                    ExitStatus::GeneralError
                })?;
            let bridge = Ctx::new(BridgeProviderHandle::new(bridge_provider));

            let runtime_context =
                RuntimeContext::new(bridge.server_catalog())
                    .await
                    .map_err(|e| {
                        error!("Error creating runtime context: {e:#?}");
                        ExitStatus::GeneralError
                    })?;
            let runtime_context = Ctx::new(runtime_context);

            let global = DbPool::new(pools.clone(), Global);
            Ext::boot(&global, &config.password, &config.extended_config)
                .await
                .map_err(|e| {
                    error!("Error booting the edition: {e:#?}");
                    ExitStatus::GeneralError
                })?;
            EXPLORER
                .seed(
                    &global,
                    &config.password,
                    config.explorer().map(|(_, token)| token),
                )
                .await
                .map_err(|e| {
                    error!("Error seeding the connection explorer identity: {e:#?}");
                    ExitStatus::GeneralError
                })?;
            let authz_registry = authz::enable(&global, config.security_mode.is_simple())
                .await
                .map_err(|e| {
                    error!("Error enabling authorization: {e:#?}");
                    ExitStatus::GeneralError
                })?;

            // The internal listeners bind before `Services` is assembled so
            // the callback endpoint workers are minted against exists from
            // the start — no placeholder, no later swap.
            let (internal_listeners, internal_endpoint) =
                InternalServer::bind(&config).await.map_err(|e| {
                    error!("Error binding the Internal Server: {e:#?}");
                    ExitStatus::GeneralError
                })?;
            info!(
                "Workers will call back on {}",
                internal_endpoint.authority()
            );

            let server_context = ApiServerCtx::new(
                config.clone(),
                pools.clone(),
                storage.clone(),
                runtime_context.clone(),
                instance_id,
                bridge.clone(),
                authz_registry.clone(),
                Arc::new(internal_endpoint),
                routes.clone(),
            )
            .await
            .map_err(|e| {
                error!("Error building API Server context: {e:#?}");
                ExitStatus::GeneralError
            })?;

            let api_server = ApiServer::new(&server_context).await.map_err(|e| {
                error!("Error creating API Server: {e:#?}");
                ExitStatus::GeneralError
            })?;
            let internal_server = InternalServer::new(&server_context, internal_listeners)
                .await
                .map_err(|e| {
                    error!("Error creating Internal Server: {e:#?}");
                    ExitStatus::GeneralError
                })?;

            let worker_dispatch_server = WorkerDispatcher::new(&server_context.services).await;
            let worker_recovery_server = WorkerRecoverer::new(&server_context.services).await;

            let tasks = TaskGroup::new(SHUTDOWN_GRACE)
                .task(api_server)
                .task(internal_server)
                .task(worker_dispatch_server)
                .task(worker_recovery_server);
            let outcome = Ext::tasks(&server_context.extended_services, tasks)
                .run_until(signals.wait())
                .await;

            // Close every serving pool's connections explicitly, rather than at the
            // mercy of Drop ordering during tokio runtime teardown.
            pools.shutdown().await;

            outcome
        },
        None,
        None,
    );
}
