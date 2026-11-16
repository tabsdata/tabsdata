//
// Copyright 2025 Tabsdata Inc.
//

use clap::Args;
use serde::{Deserialize, Serialize};

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct ExtendedConfig {}

#[derive(Debug, Default, Clone, Args)]
pub struct ExtendedParams {}
