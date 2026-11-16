//
// Copyright 2026 Tabsdata Inc.
//

//! The registry schema components and their management. [`ResolvedComponents`]
//! resolves where each component lives and runs the management phases over
//! them, each on a [`ServerAdmin`], a [`SchemaOwner`] or a serving pool it
//! opens for the phase, and opens the application's long-lived
//! [`DomainPools`](crate::domain::DomainPools). The edition passes its
//! components in, so this module stays edition-agnostic.
//!
//! Logging shape, kept by every phase here: `info!` announces the phase and
//! confirms it, once per component, with the component key and its schema;
//! `debug!` covers the steps inside one; statements are sqlx's business.

mod apiserver;
mod component;
mod derived;
mod extensions;
mod lifecycle;
mod plan;
mod resolved;
mod schema_owner;
mod server_admin;
mod serving;
pub(crate) mod sql;
mod upgrade;

#[cfg(test)]
mod tests;

pub use apiserver::{APISERVER_COMPONENT_KEY, ApiserverComponent};
pub use component::{BaselineSeeder, Component, Registry, SchemaComponent, SchemaSource};
pub use extensions::{
    DependentObject, EXTENSIONS_REPORT_PREFIX, ExtensionPools, ExtensionReport, ExtensionState,
    ExtensionsDocument, OptionalExtension, RemoveOutcome, optional_extension, optional_extensions,
};
pub use lifecycle::{ComponentAdmins, ComponentObjects, ComponentStatus};
pub use plan::{ComponentUpgrade, UpgradeAction};
pub use resolved::{
    AdministeredComponent, AdministeredComponents, ResolvedComponent, ResolvedComponents,
};
pub use schema_owner::SchemaOwner;
pub use server_admin::ServerAdmin;
pub use upgrade::UpgradeTransaction;
