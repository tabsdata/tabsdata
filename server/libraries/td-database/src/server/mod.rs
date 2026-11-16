//
// Copyright 2026 Tabsdata Inc.
//

//! The managed database server behind the `database_server:` section's local
//! entry ([`boot_entry`]). Nothing here runs at connect time: `td_dbmanager`
//! brings the server up out of band.

mod credentials;
mod entry;

#[cfg(feature = "embedded-postgres")]
mod boot;
#[cfg(feature = "embedded-postgres")]
mod knobs;
#[cfg(feature = "embedded-postgres")]
mod secrets;

pub use entry::boot_entry;
pub(crate) use entry::server_target;

pub(crate) use credentials::{EmbeddedPassword, resolve_password};

#[cfg(feature = "embedded-postgres")]
pub(crate) use knobs::{boot_config, database_dir};

#[cfg(feature = "embedded-postgres")]
pub use boot::ServerHandle;
#[cfg(feature = "embedded-postgres")]
pub(crate) use secrets::{load_or_create_owner_password, load_owner_password, load_password};

use crate::config::{DatabaseServers, ServerConfig};
use crate::error::DbError;

/// Without embedded postgres built in there is no server to own.
#[cfg(not(feature = "embedded-postgres"))]
pub struct ServerHandle;

#[cfg(not(feature = "embedded-postgres"))]
impl ServerHandle {
    pub async fn stop(self) -> Result<(), DbError> {
        Ok(())
    }
}

/// Detached, so the server outlives this call. Idempotent.
pub async fn start(server: &ServerConfig) -> Result<(), DbError> {
    #[cfg(feature = "embedded-postgres")]
    {
        boot::start_detached(&boot_config(server)?).await
    }
    #[cfg(not(feature = "embedded-postgres"))]
    {
        let _ = server;
        tracing::info!("embedded postgres not built in; nothing to start");
        Ok(())
    }
}

/// Owned by the calling process: for `td_dbmanager serve`, whose process is
/// the database service, the server must die with it.
pub async fn serve(server: &ServerConfig) -> Result<ServerHandle, DbError> {
    #[cfg(feature = "embedded-postgres")]
    {
        boot::boot_owned(&boot_config(server)?).await
    }
    #[cfg(not(feature = "embedded-postgres"))]
    {
        let _ = server;
        tracing::info!("embedded postgres not built in; nothing to serve");
        Ok(ServerHandle)
    }
}

/// Idempotent.
pub async fn stop(server: &ServerConfig) -> Result<(), DbError> {
    #[cfg(feature = "embedded-postgres")]
    {
        boot::stop_detached(&boot_config(server)?).await
    }
    #[cfg(not(feature = "embedded-postgres"))]
    {
        let _ = server;
        tracing::info!("embedded postgres not built in; nothing to stop");
        Ok(())
    }
}

/// [`boot_entry`], or `None` when the section names nothing local to run.
/// A malformed section is still an error.
pub fn local_server<'a>(
    server: Option<&'a DatabaseServers>,
    action: &str,
) -> Result<Option<&'a ServerConfig>, DbError> {
    match boot_entry(server) {
        Ok(server) => Ok(Some(server)),
        Err(DbError::MissingServerEntry) => {
            tracing::info!("no `database_server:` configured; nothing to {action}");
            Ok(None)
        }
        Err(DbError::NonLocalServerHost(_)) => {
            tracing::info!("`database_server:` is not local; nothing to {action}");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}
