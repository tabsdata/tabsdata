//
// Copyright 2025 Tabsdata Inc.
//

//! API server edition extension. The open-source edition adds nothing to the
//! apiserver; the enterprise edition swaps this crate for one that does.

pub mod config;

use crate::config::{ExtendedConfig, ExtendedParams};
use ta_apiserver::extension::ServerExtension;
use td_database::components::{BaselineSeeder, Component};
use td_database::domain::DomainPools;
use td_error::TdError;
use td_services::Services;

pub struct ApiServerExtension;

#[derive(Clone, Default)]
pub struct ExtendedServices;

impl ServerExtension for ApiServerExtension {
    type Config = ExtendedConfig;
    type Params = ExtendedParams;
    type State = ExtendedServices;

    const APISERVER_SEEDERS: &'static [BaselineSeeder] = &[];
    const COMPONENTS: &'static [Component] = &[];

    fn resolve(
        _params: &ExtendedParams,
        config: ExtendedConfig,
    ) -> Result<ExtendedConfig, TdError> {
        Ok(config)
    }

    async fn state(
        _base: &Services,
        _pools: &DomainPools,
        _config: &ExtendedConfig,
    ) -> Result<ExtendedServices, TdError> {
        Ok(ExtendedServices)
    }
}
