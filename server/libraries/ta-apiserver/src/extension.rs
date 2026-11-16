//
// Copyright 2026 Tabsdata Inc.
//

//! What an edition adds to the server. Each edition's `te-apiserver`
//! implements [`ServerExtension`] once, on the type td-apiserver names; its
//! routes register themselves with `#[apiserver_path]`.

use clap::Args;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fmt::Debug;
use std::future::Future;
use td_common::task_group::TaskGroup;
use td_database::access::{DbPool, Global};
use td_database::components::{BaselineSeeder, Component};
use td_database::domain::DomainPools;
use td_error::TdError;
use td_security::config::PasswordHashingConfig;
use td_services::Services;

pub trait ServerExtension {
    /// Flattened into the apiserver's config file.
    type Config: Clone + Default + Serialize + DeserializeOwned + Send + Sync + 'static;
    /// Flattened into the apiserver's command line.
    type Params: Args + Clone + Debug + Default;
    type State: Clone + Send + Sync + 'static;

    const APISERVER_SEEDERS: &'static [BaselineSeeder];
    /// The schema components the edition adds, provisioned and upgraded
    /// after the apiserver's in this order.
    const COMPONENTS: &'static [Component];

    fn resolve(params: &Self::Params, config: Self::Config) -> Result<Self::Config, TdError>;

    /// Writes the edition needs before authorization comes online.
    fn boot(
        _pools: &DbPool<Global>,
        _password: &PasswordHashingConfig,
        _config: &Self::Config,
    ) -> impl Future<Output = Result<(), TdError>> + Send {
        async { Ok(()) }
    }

    fn state(
        base: &Services,
        pools: &DomainPools,
        config: &Self::Config,
    ) -> impl Future<Output = Result<Self::State, TdError>> + Send;

    fn tasks(_state: &Self::State, tasks: TaskGroup) -> TaskGroup {
        tasks
    }
}
