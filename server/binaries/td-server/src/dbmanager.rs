//
// Copyright 2026 Tabsdata Inc.
//

//! Standalone database-administration CLI, two command groups that never mix
//! configs: `server start|serve|stop` reads only the `database_server:`
//! section (its one local server); `db create|upgrade|check|status|drop|ping|
//! extensions` reads the `database:` map, where each component says where it
//! lives, and (`create`/`upgrade`/`drop`/`extensions`) the `database_server:`
//! entry that administers each one.
//!
//! Import rule: the components come from the edition (`te_edition`), and the
//! operations over them go through `te_database` (the edition facade, aliased
//! `dbm`); server lifecycle and config types come from `td_database` directly
//! (edition-agnostic).

#![allow(linker_messages)]

use std::env;
use std::process;
use std::time::Instant;

use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};
use ta_edition::Edition;
use td_common::attach::attach;
use td_common::crypto::install_crypto_provider;
use td_common::signal::Signals;
use td_common::status::ExitStatus;
use td_common::{about, logging};
use td_database::config::{DatabaseComponents, DatabaseServers};
use td_database::error::DbError;
use td_database::server;
use td_process::launcher::cli::Cli;
use td_process::launcher::hooks;
use td_process::pathenv::extend_path;
use te_database as dbm;
use te_database::{AdministeredComponents, ResolvedComponents, UpgradeAction};
use tracing::{debug, error, info};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The two sections this binary consumes; other apiserver config keys in the
/// file are ignored.
#[derive(Clone, Default, Serialize, Deserialize)]
struct DbManagerConfig {
    #[serde(default)]
    database_server: Option<DatabaseServers>,
    #[serde(default)]
    database: DatabaseComponents,
}

impl td_process::launcher::config::Config for DbManagerConfig {}

#[derive(Debug, Clone, Subcommand)]
enum Command {
    /// Run the database server (reads only `database_server:`).
    #[command(subcommand)]
    Server(ServerCommand),
    /// Manage the schema components (reads `database:`; `create`, `upgrade`,
    /// `drop` and `extensions` also need `database_server:`).
    #[command(subcommand)]
    Db(DbCommand),
}

#[derive(Debug, Clone, Copy, Subcommand)]
enum ServerCommand {
    /// Start the database server (no-op without a local `database_server:`).
    Start,
    /// Start the database server and stay in the foreground until a shutdown
    /// signal is received, then stop it (requires a local `database_server:`).
    Serve,
    /// Stop the database server (no-op without a local `database_server:`).
    Stop,
}

#[derive(Debug, Clone, Subcommand)]
enum DbCommand {
    /// Provision and upgrade all configured schemas.
    Create,
    /// Upgrade all configured schemas to the current version.
    Upgrade,
    /// Verify all configured schemas are current.
    Check,
    /// Report each schema's recorded version.
    Status,
    /// Drop all configured schemas and their owner roles (destructive).
    Drop {
        /// Required to run this destructive command.
        #[clap(long)]
        force: bool,
    },
    /// Check that every configured schema is reachable on its serving pool.
    Ping,
    /// List, add or remove the optional extensions Tabsdata uses when the
    /// database server offers them.
    #[command(subcommand)]
    Extensions(ExtensionsCommand),
}

#[derive(Debug, Clone, Subcommand)]
enum ExtensionsCommand {
    /// Show each optional extension: its state, versions and the Tabsdata
    /// objects that depend on it.
    List,
    /// Create the extension the server offers (if the database lacks it) and
    /// build the Tabsdata objects that depend on it.
    Add {
        /// The extension's name.
        name: String,
    },
    /// Drop the Tabsdata objects that depend on the extension, and the
    /// extension itself when Tabsdata created it.
    Remove {
        /// The extension's name.
        name: String,
    },
}

#[derive(Debug, Clone, Args)]
struct DbManagerParams {
    // Optional so the bare `--config default|current` invocations (exclusive
    // flag, handled before the app runs) still parse; run() requires it.
    #[command(subcommand)]
    command: Option<Command>,
}

async fn start(servers: Option<&DatabaseServers>) -> Result<(), DbError> {
    match server::local_server(servers, "start")? {
        Some(local) => server::start(local).await,
        None => Ok(()),
    }
}

async fn stop(servers: Option<&DatabaseServers>) -> Result<(), DbError> {
    match server::local_server(servers, "stop")? {
        Some(local) => server::stop(local).await,
        None => Ok(()),
    }
}

/// `serve` exists to BE the database process: anything less than a bootable
/// local server entry is a misconfiguration, not a no-op.
async fn serve(servers: Option<&DatabaseServers>) -> Result<(), DbError> {
    let signals = Signals::install();
    let handle = server::serve(server::boot_entry(servers)?).await?;
    info!("Database server running; waiting for shutdown signal");
    signals.wait().await;
    info!("Shutdown signal received; stopping database server");
    handle.stop().await
}

async fn create(components: &AdministeredComponents) -> Result<(), DbError> {
    let started = Instant::now();
    let resolved = components.components();
    info!(schemas = ?resolved.schemas(), "Creating database");
    components
        .with_admins(async |admins| {
            let before = admins.provision().await?;
            let upgraded = resolved.upgrade().await?;
            seed_and_report(resolved, admins, &before, &upgraded).await
        })
        .await?;
    info!(
        schemas = ?resolved.schemas(),
        elapsed_ms = started.elapsed().as_millis(),
        "Database created"
    );
    Ok(())
}

/// Seeds are idempotent full syncs: running them again here is what
/// delivers a new release's baseline content to an existing database.
async fn upgrade(components: &AdministeredComponents) -> Result<(), DbError> {
    let started = Instant::now();
    let resolved = components.components();
    info!(schemas = ?resolved.schemas(), "Upgrading database");
    components
        .with_admins(async |admins| {
            let before = admins.ensure_roles().await?;
            let upgraded = resolved.upgrade().await?;
            admins.retire_legacy_roles().await?;
            seed_and_report(resolved, admins, &before, &upgraded).await
        })
        .await?;
    info!(
        elapsed_ms = started.elapsed().as_millis(),
        "Database upgraded"
    );
    Ok(())
}

/// Seeding runs on the serving pools, so only once the schema is upgraded.
async fn seed_and_report(
    resolved: &ResolvedComponents,
    admins: &dbm::ComponentAdmins<'_>,
    before: &[dbm::ComponentObjects],
    upgraded: &[dbm::ComponentUpgrade],
) -> Result<(), DbError> {
    resolved.seed().await?;
    report_objects(before, &admins.inspect().await?);
    report_versions(upgraded);
    Ok(())
}

/// `db extensions …`: act on the optional extensions, then report every one
/// of them, human-readable in the log and as one JSON line on stdout.
async fn extensions(
    components: &AdministeredComponents,
    command: ExtensionsCommand,
) -> Result<(), DbError> {
    let registry = components.components().registry();
    let removed = match &command {
        ExtensionsCommand::List => None,
        ExtensionsCommand::Add { name } => {
            let (component, extension) = dbm::optional_extension(registry, name)?;
            let report = components
                .get(component.key())?
                .with_extension_pools(async |pools| pools.add(extension).await)
                .await?;
            info!(
                extension = extension.name,
                version = report.installed_version.as_deref().unwrap_or_default(),
                objects = report.dependents_summary(),
                "Optional extension added"
            );
            None
        }
        ExtensionsCommand::Remove { name } => {
            let (component, extension) = dbm::optional_extension(registry, name)?;
            let outcome = components
                .get(component.key())?
                .with_extension_pools(async |pools| pools.remove(extension).await)
                .await?;
            info!(
                extension = extension.name,
                dropped_objects = outcome.dropped_objects.len(),
                dropped_extension = outcome.dropped_extension,
                "Optional extension removed"
            );
            Some(outcome)
        }
    };
    let mut reports = Vec::new();
    for administered in components.iter() {
        let extensions = administered.resolved.component.extensions();
        if extensions.is_empty() {
            continue;
        }
        reports.extend(
            administered
                .with_extension_pools(async |pools| pools.list(extensions).await)
                .await?,
        );
    }
    report_extensions(&reports);
    let document = dbm::ExtensionsDocument {
        extensions: reports,
        removed,
    };
    println!(
        "{}{}",
        dbm::EXTENSIONS_REPORT_PREFIX,
        serde_json::json!(document)
    );
    Ok(())
}

fn report_extensions(reports: &[dbm::ExtensionReport]) {
    for report in reports {
        info!(
            extension = report.name,
            purpose = report.purpose,
            state = report.state.as_str(),
            installed = report.installed_version.as_deref().unwrap_or("-"),
            offered = report.offered_version.as_deref().unwrap_or("-"),
            update_available = report.update_available,
            created_by_tabsdata = report.created_by_tabsdata,
            objects = report.dependents_summary(),
            "Optional extension"
        );
        if let Some(sql) = &report.dba_sql {
            info!(
                extension = report.name,
                "A database administrator runs: {sql};"
            );
        }
    }
}

fn report_versions(upgraded: &[dbm::ComponentUpgrade]) {
    for component in upgraded {
        match &component.action {
            Some(UpgradeAction::Install { version }) => info!(
                component = component.key,
                schema = %component.schema,
                version,
                "schema installed"
            ),
            Some(UpgradeAction::Ladder { from, to, .. }) => info!(
                component = component.key,
                schema = %component.schema,
                from,
                to,
                "schema upgraded"
            ),
            Some(UpgradeAction::UpToDate { version }) => info!(
                component = component.key,
                schema = %component.schema,
                version,
                "schema already current"
            ),
            // A newer database never commits; a silent component is warned about at the source.
            Some(UpgradeAction::Newer { .. }) | None => {}
        }
    }
}

fn report_objects(before: &[dbm::ComponentObjects], after: &[dbm::ComponentObjects]) {
    for (was, is) in before.iter().zip(after.iter()) {
        info!(
            component = was.key,
            schema = %is.schema,
            state = state_of(was.schema_present, is.schema_present),
            "schema"
        );
        info!(
            component = was.key,
            owner = %is.schema,
            state = state_of(was.owner_present, is.owner_present),
            "owner role"
        );
        info!(
            component = was.key,
            in_project = %is.roles.in_project,
            across_projects = %is.roles.across_projects,
            state = state_of(was.roles_present, is.roles_present),
            "RLS roles"
        );
    }
}

fn state_of(was_present: bool, is_present: bool) -> &'static str {
    match (was_present, is_present) {
        (true, true) => "pre-existent",
        (false, true) => "created",
        (true, false) => "dropped",
        (false, false) => "missing",
    }
}

async fn check(components: &ResolvedComponents) -> Result<(), DbError> {
    components
        .check()
        .await
        .inspect(|()| info!("Database is up to date"))
}

async fn status(components: &ResolvedComponents) -> Result<(), DbError> {
    for s in components.status().await? {
        info!(
            component = s.key,
            schema = %s.schema,
            db_version = ?s.db_version,
            current = s.current,
            "schema status"
        );
    }
    Ok(())
}

async fn drop_components(components: &AdministeredComponents) -> Result<(), DbError> {
    info!("Dropping database");
    components
        .with_admins(async |admins| admins.drop_components().await)
        .await?;
    info!(schemas = ?components.components().schemas(), "Database dropped");
    Ok(())
}

async fn ping(components: &ResolvedComponents) -> Result<(), DbError> {
    components
        .ping()
        .await
        .inspect(|()| info!("Database is reachable"))
}

/// Only the commands that administer a component read `database_server:`.
async fn db(
    components: ResolvedComponents,
    servers: Option<&DatabaseServers>,
    command: DbCommand,
) -> Result<(), DbError> {
    let administered = || {
        let servers = servers.ok_or(DbError::MissingServerEntry)?;
        components.clone().administered_by(servers)
    };
    match command {
        DbCommand::Create => create(&administered()?).await,
        DbCommand::Upgrade => upgrade(&administered()?).await,
        DbCommand::Check => check(&components).await,
        DbCommand::Status => status(&components).await,
        DbCommand::Drop { .. } => drop_components(&administered()?).await,
        DbCommand::Ping => ping(&components).await,
        DbCommand::Extensions(command) => extensions(&administered()?, command).await,
    }
}

fn run(edition: Edition) {
    let registry = edition.database();
    Cli::<DbManagerConfig, DbManagerParams>::exec_async(
        td_apiserver::CONFIG_NAME,
        |config, params| async move {
            let Some(command) = params.command else {
                error!("No command given; see --help for the command groups");
                return ExitStatus::GeneralError;
            };
            let servers = config.database_server.as_ref();
            // Each group validates only the section it reads.
            let outcome: Result<(), DbError> = match command {
                Command::Server(ServerCommand::Start) => start(servers).await,
                Command::Server(ServerCommand::Serve) => serve(servers).await,
                Command::Server(ServerCommand::Stop) => stop(servers).await,
                Command::Db(command) => {
                    let components = match ResolvedComponents::resolve(&registry, &config.database)
                    {
                        Ok(components) => components,
                        Err(e) => {
                            error!("Invalid database configuration: {e}");
                            debug!("{e:#?}");
                            return ExitStatus::GeneralError;
                        }
                    };
                    if let DbCommand::Drop { force: false } = command {
                        error!("Refusing to drop schemas without --force");
                        return ExitStatus::GeneralError;
                    }
                    db(components, servers, command).await
                }
            };

            match outcome {
                Ok(()) => ExitStatus::Success,
                Err(e) => {
                    error!("db-admin command failed: {e}");
                    debug!("{e:#?}");
                    ExitStatus::GeneralError
                }
            }
        },
        None,
        None,
    );
}

#[attach(signal = "td_dbmanager")]
fn main() {
    extend_path();
    hooks::panic();

    if env::args().any(|arg| arg == "about") {
        about::tdabout(VERSION);
        process::exit(0);
    }

    logging::start();
    install_crypto_provider();
    run(te_edition::edition());
}
