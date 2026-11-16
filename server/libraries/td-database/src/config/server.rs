//
// Copyright 2026 Tabsdata Inc.
//

//! [`ServerConfig`] — one `database_server:` entry, the privileged login that
//! administers a component — and [`DatabaseServers`], the section: one entry
//! every component shares, or one per component, keyed like `database:`.

use super::pool::PoolConfig;
use super::postgres::PostgresConfig;
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
use std::fmt;

const POSTGRES: &str = "postgres";
const POOL: &str = "pool";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub postgres: PostgresConfig,
    #[serde(default)]
    pub pool: ServerPoolConfig,
}

/// The privileged connection only: serving pools belong to the components.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerPoolConfig {
    pub admin: Option<PoolConfig>,
}

/// A top-level `postgres:` or `pool:` key selects the shared form, so those
/// names cannot be component keys.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum DatabaseServers {
    Shared(Box<ServerConfig>),
    PerComponent(BTreeMap<String, ServerConfig>),
}

impl DatabaseServers {
    pub fn for_component(&self, key: &str) -> Option<&ServerConfig> {
        match self {
            Self::Shared(entry) => Some(entry),
            Self::PerComponent(entries) => entries.get(key),
        }
    }

    pub fn component_keys(&self) -> impl Iterator<Item = &str> {
        let keys = match self {
            Self::Shared(_) => None,
            Self::PerComponent(entries) => Some(entries.keys().map(String::as_str)),
        };
        keys.into_iter().flatten()
    }

    pub fn entries(&self) -> Vec<&ServerConfig> {
        match self {
            Self::Shared(entry) => vec![entry],
            Self::PerComponent(entries) => entries.values().collect(),
        }
    }
}

impl<'de> Deserialize<'de> for DatabaseServers {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(ServerVisitor)
    }
}

struct ServerVisitor;

/// Not `#[serde(untagged)]`: buffering the values would lose the string
/// coercion environment overrides rely on.
impl<'de> Visitor<'de> for ServerVisitor {
    type Value = DatabaseServers;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(
            "a server entry (`postgres:`, `pool:`) or a map of server entries keyed by component",
        )
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut postgres: Option<PostgresConfig> = None;
        let mut pool: Option<ServerPoolConfig> = None;
        let mut components: BTreeMap<String, ServerConfig> = BTreeMap::new();
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                POSTGRES => postgres = Some(map.next_value()?),
                POOL => pool = Some(map.next_value()?),
                _ => {
                    let entry = map.next_value::<ServerConfig>().map_err(|error| {
                        de::Error::custom(format!("database_server.{key}: {error}"))
                    })?;
                    components.insert(key, entry);
                }
            }
        }
        let shared = postgres.is_some() || pool.is_some();
        if shared && !components.is_empty() {
            let keys: Vec<&str> = components.keys().map(String::as_str).collect();
            return Err(de::Error::custom(format!(
                "database_server mixes a shared entry (`postgres:`, `pool:`) with per-component \
                 entries ({}); use one form",
                keys.join(", ")
            )));
        }
        if !components.is_empty() {
            return Ok(DatabaseServers::PerComponent(components));
        }
        Ok(DatabaseServers::Shared(Box::new(ServerConfig {
            postgres: postgres.ok_or_else(|| de::Error::missing_field(POSTGRES))?,
            pool: pool.unwrap_or_default(),
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(yaml: &str) -> Result<DatabaseServers, String> {
        serde_yaml::from_str(yaml).map_err(|error| error.to_string())
    }

    #[test]
    fn shared_form_is_one_entry_for_every_component() {
        let server = parse(
            "
postgres:
  host: db.internal
  database: tabsdata
  username: admin
pool:
  admin:
    min_connections: 1
    max_connections: 2
",
        )
        .unwrap();
        let DatabaseServers::Shared(entry) = &server else {
            panic!("expected the shared form: {server:?}");
        };
        assert_eq!(entry.postgres.host, "db.internal");
        assert_eq!(entry.pool.admin.as_ref().unwrap().max_connections, 2);
        assert_eq!(server.for_component("apiserver"), Some(entry.as_ref()));
        assert_eq!(server.for_component("aiagent"), Some(entry.as_ref()));
        assert_eq!(server.component_keys().count(), 0);
    }

    #[test]
    fn per_component_form_is_keyed_like_database() {
        let server = parse(
            "
apiserver:
  postgres:
    host: db.internal
    database: tabsdata
aiagent:
  postgres:
    host: vector-db.internal
    database: agent
",
        )
        .unwrap();
        assert_eq!(
            server.component_keys().collect::<Vec<_>>(),
            ["aiagent", "apiserver"]
        );
        assert_eq!(
            server.for_component("aiagent").unwrap().postgres.host,
            "vector-db.internal"
        );
        assert_eq!(server.for_component("other"), None);
    }

    #[test]
    fn mixing_both_forms_is_rejected() {
        let error = parse(
            "
postgres:
  host: db.internal
aiagent:
  postgres:
    host: vector-db.internal
",
        )
        .unwrap_err();
        assert!(error.contains("mixes a shared entry"), "{error}");
        assert!(error.contains("aiagent"), "{error}");
    }

    #[test]
    fn a_bad_component_entry_names_its_component() {
        let error = parse(
            "
aiagent:
  postgres:
    host: vector-db.internal
  schema: td_aiagent
",
        )
        .unwrap_err();
        assert!(error.contains("database_server.aiagent"), "{error}");
        assert!(error.contains("unknown field `schema`"), "{error}");
    }

    #[test]
    fn a_server_entry_has_no_serving_pools() {
        let error = parse(
            "
postgres:
  host: db.internal
pool:
  regular:
    min_connections: 1
    max_connections: 2
",
        )
        .unwrap_err();
        assert!(error.contains("unknown field `regular`"), "{error}");
    }

    #[test]
    fn an_entry_without_postgres_is_rejected() {
        for yaml in ["{}", "pool: {}"] {
            let error = parse(yaml).unwrap_err();
            assert!(
                error.contains("missing field `postgres`"),
                "{yaml}: {error}"
            );
        }
    }

    #[test]
    fn both_forms_round_trip() {
        for yaml in [
            "
postgres:
  host: db.internal
  password: secret
",
            "
apiserver:
  postgres:
    host: db.internal
aiagent:
  postgres:
    host: vector-db.internal
",
        ] {
            let server = parse(yaml).unwrap();
            let restored = parse(&serde_yaml::to_string(&server).unwrap()).unwrap();
            assert_eq!(server, restored);
        }
    }
}
