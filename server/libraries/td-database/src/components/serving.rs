//
// Copyright 2026 Tabsdata Inc.
//

//! [`DomainPools`] from [`ResolvedComponents`].

use crate::components::resolved::ResolvedComponents;
use crate::config::ComponentTarget;
use crate::domain::DomainPools;
use crate::error::DbError;
use crate::pool::{ComponentPools, PoolKind, TdPool};
use std::collections::BTreeMap;

impl DomainPools {
    /// A failure closes the pools already open.
    pub async fn connect(components: &ResolvedComponents) -> Result<Self, DbError> {
        let mut targets = Vec::new();
        for resolved in components.iter() {
            targets.push((resolved.key(), resolved.target()?));
        }
        let mut pools = BTreeMap::new();
        for (key, target) in &targets {
            match connect_component(target).await {
                Ok(component) => pools.insert(*key, component),
                Err(error) => {
                    Self::from_map(pools).shutdown().await;
                    return Err(error);
                }
            };
        }
        Ok(Self::from_map(pools))
    }

    pub async fn check(&self, components: &ResolvedComponents) -> Result<(), DbError> {
        for resolved in components.iter() {
            let serving = &self.component(resolved.key())?.regular;
            resolved.check(serving).await?;
        }
        Ok(())
    }
}

async fn connect_component(target: &ComponentTarget) -> Result<ComponentPools, DbError> {
    let regular = TdPool::connect(target).await?;
    let system = match target.pool.system {
        Some(_) => match TdPool::connect_kind(target, PoolKind::System).await {
            Ok(system) => Some(system),
            Err(error) => {
                regular.shutdown().await;
                return Err(error);
            }
        },
        None => None,
    };
    Ok(ComponentPools { regular, system })
}
