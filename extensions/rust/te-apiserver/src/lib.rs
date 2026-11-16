//
// Copyright 2025 Tabsdata Inc.
//

//! API server edition extension. The open-source edition adds nothing to the
//! apiserver; the enterprise edition swaps this crate for one that does, and
//! whose routes its `te-edition` hands td_apiserver.

pub mod config;

/// URL prefixes of the paths this edition contributes beyond td-apiserver's
/// own — what its doc completeness and service-token route tests leave to
/// this edition.
/// The open-source edition contributes none.
pub const EDITION_PATH_PREFIXES: &[&str] = &[];

use crate::config::{ExtendedConfig, ExtendedParams};
use ta_apiserver::extension::ServerExtension;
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
