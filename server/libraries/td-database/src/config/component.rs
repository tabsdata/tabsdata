//
// Copyright 2026 Tabsdata Inc.
//

//! [`ComponentConfig`] — one named database connection — and
//! [`DatabaseComponents`], the `database:` section.

use super::Schema;
use super::pool::PoolsConfig;
use super::postgres::PostgresConfig;
use super::target::RlsRoles;
use crate::error::DbError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The `database:` section: the registry components' connections, keyed by
/// component name. No wrapper semantics — just named connections.
pub type DatabaseComponents = BTreeMap<String, ComponentConfig>;

/// Explicit credential placeholder: "use the managed server's generated
/// credentials". An absent field is absent — never a silent fallback to these.
pub const EMBEDDED_CREDENTIAL: &str = "${embedded}";

/// One named database connection: a block of connect options (credentials
/// included) and its own pool. Nothing is inherited between entries.
///
/// ```yaml
/// postgres:
///   host: 127.0.0.1
///   port: 5432
///   database: postgres
///   username: td_apiserver
///   password: ${embedded}
/// ```
///
/// Unknown entry-level keys are rejected, so stale keys from older config
/// shapes fail loudly instead of being silently dropped.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComponentConfig {
    pub postgres: PostgresConfig,
    /// Defaults to `<database>_<key>`.
    #[serde(default)]
    pub schema: Option<Schema>,
    /// Defaults to `<schema>_ip`.
    #[serde(default)]
    pub in_project_role: Option<String>,
    /// Defaults to `<schema>_ap`.
    #[serde(default)]
    pub across_projects_role: Option<String>,
    #[serde(default)]
    pub pool: PoolsConfig,
}

/// PostgreSQL truncates longer identifiers silently (`NAMEDATALEN`), so the
/// created role/schema would not match the configured name.
const POSTGRES_IDENTIFIER_BYTES: usize = 63;

/// Short, so a role name leaves the database name the room the schema name
/// does.
const IN_PROJECT_SUFFIX: &str = "ip";
const ACROSS_PROJECTS_SUFFIX: &str = "ap";

const LEGACY_IN_PROJECT_SUFFIX: &str = "in_project";
const LEGACY_ACROSS_PROJECTS_SUFFIX: &str = "across_projects";

fn checked_identifier(name: String) -> Result<String, DbError> {
    if name.len() > POSTGRES_IDENTIFIER_BYTES {
        return Err(DbError::IdentifierTooLong(name));
    }
    Ok(name)
}

impl ComponentConfig {
    /// Every derived name starts with it: the roles are cluster-global, so
    /// instances sharing a PostgreSQL cluster must not collide.
    pub fn database(&self, key: &str) -> Result<&str, DbError> {
        self.postgres
            .database
            .as_deref()
            .ok_or_else(|| DbError::MissingComponentDatabase(key.to_owned()))
    }

    /// Also the owner role's name.
    pub fn schema(&self, key: &str) -> Result<Schema, DbError> {
        let name = match &self.schema {
            Some(schema) => schema.to_string(),
            None => format!("{}_{key}", self.database(key)?),
        };
        checked_identifier(name).map(Schema::from)
    }

    /// The explicit `username`, else the owner role.
    pub fn username(&self, key: &str) -> Result<String, DbError> {
        match self.postgres.username.as_deref() {
            Some(EMBEDDED_CREDENTIAL) => Err(DbError::EmbeddedUsernameNotAllowed),
            Some(username) => Ok(username.to_owned()),
            None => self.schema(key).map(|schema| schema.to_string()),
        }
    }

    /// Named after the schema, so no two components share a role and none
    /// reaches another's tables.
    pub(crate) fn rls_roles(&self, schema: &Schema) -> Result<RlsRoles, DbError> {
        let role = |explicit: &Option<String>, suffix: &str| {
            checked_identifier(
                explicit
                    .clone()
                    .unwrap_or_else(|| format!("{schema}_{suffix}")),
            )
        };
        Ok(RlsRoles {
            in_project: role(&self.in_project_role, IN_PROJECT_SUFFIX)?,
            across_projects: role(&self.across_projects_role, ACROSS_PROJECTS_SUFFIX)?,
        })
    }

    /// The roles earlier releases derived from the database, which every
    /// component on it shared. An explicit role never changed name.
    pub(crate) fn legacy_rls_roles(&self, key: &str) -> Result<Vec<String>, DbError> {
        let database = self.database(key)?;
        Ok([
            (&self.in_project_role, LEGACY_IN_PROJECT_SUFFIX),
            (&self.across_projects_role, LEGACY_ACROSS_PROJECTS_SUFFIX),
        ]
        .into_iter()
        .filter(|(explicit, _)| explicit.is_none())
        .map(|(_, suffix)| format!("{database}_{suffix}"))
        .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn component_config_shape() {
        let yaml = "
postgres:
  host: localhost
  port: 7432
  database: postgres
  password: owner_secret
schema: td_apiserver
in_project_role: ip_i1
pool:
  regular:
    min_connections: 1
    max_connections: 10
";
        let entry: ComponentConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(entry.postgres.port, 7432);
        assert!(entry.postgres.username.is_none());
        assert_eq!(entry.postgres.password.as_deref(), Some("owner_secret"));
        assert_eq!(entry.schema.as_deref(), Some("td_apiserver"));
        assert_eq!(entry.in_project_role.as_deref(), Some("ip_i1"));
        assert_eq!(entry.pool.regular.as_ref().unwrap().max_connections, 10);
    }

    #[test]
    fn component_config_requires_connect_options() {
        let error = serde_yaml::from_str::<ComponentConfig>("schema: td_apiserver\n")
            .unwrap_err()
            .to_string();
        assert!(error.contains("missing field `postgres`"), "{error}");
    }

    /// Stale keys from the old flat shape (or any typo) fail loudly instead of
    /// being silently dropped.
    #[test]
    fn component_config_rejects_stale_flat_keys() {
        for stale in ["max_connections: 50", "username: td", "url: postgres://x/y"] {
            let yaml = format!(
                "
postgres:
  host: localhost
{stale}
"
            );
            let error = serde_yaml::from_str::<ComponentConfig>(&yaml)
                .unwrap_err()
                .to_string();
            assert!(error.contains("unknown field"), "{stale}: {error}");
        }
    }

    #[test]
    fn component_config_round_trip() {
        let yaml = "
postgres:
  host: db.example.com
  ssl_mode: require
  password: secret
schema: td_apiserver
pool:
  regular:
    min_connections: 1
    max_connections: 7
";
        let entry: ComponentConfig = serde_yaml::from_str(yaml).unwrap();
        let restored: ComponentConfig =
            serde_yaml::from_str(&serde_yaml::to_string(&entry).unwrap()).unwrap();
        assert_eq!(entry, restored);
    }

    #[test]
    fn component_config_derived_names() {
        let entry: ComponentConfig = serde_yaml::from_str(
            "
postgres:
  host: localhost
  database: d_tenant
",
        )
        .unwrap();
        let schema = entry.schema("apiserver").unwrap();
        assert_eq!(schema.as_str(), "d_tenant_apiserver");
        let roles = entry.rls_roles(&schema).unwrap();
        assert_eq!(roles.in_project, "d_tenant_apiserver_ip");
        assert_eq!(roles.across_projects, "d_tenant_apiserver_ap");
        assert_eq!(
            entry.legacy_rls_roles("apiserver").unwrap(),
            ["d_tenant_in_project", "d_tenant_across_projects"]
        );

        let explicit: ComponentConfig = serde_yaml::from_str(
            "
postgres:
  host: localhost
  database: d_tenant
schema: my_schema
in_project_role: my_ip
across_projects_role: my_ap
",
        )
        .unwrap();
        let schema = explicit.schema("apiserver").unwrap();
        assert_eq!(schema.as_str(), "my_schema");
        let roles = explicit.rls_roles(&schema).unwrap();
        assert_eq!(roles.in_project, "my_ip");
        assert_eq!(roles.across_projects, "my_ap");
        assert!(explicit.legacy_rls_roles("apiserver").unwrap().is_empty());

        let no_database: ComponentConfig = serde_yaml::from_str(
            "
postgres:
  host: localhost
",
        )
        .unwrap();
        assert!(matches!(
            no_database.schema("apiserver"),
            Err(DbError::MissingComponentDatabase(key)) if key == "apiserver"
        ));
        assert!(matches!(
            no_database.legacy_rls_roles("apiserver"),
            Err(DbError::MissingComponentDatabase(key)) if key == "apiserver"
        ));

        let long: ComponentConfig = serde_yaml::from_str(&format!(
            "
postgres:
  host: localhost
  database: {}
",
            "d".repeat(54)
        ))
        .unwrap();
        assert!(matches!(
            long.schema("apiserver"),
            Err(DbError::IdentifierTooLong(_))
        ));

        let longest_legacy = "d".repeat(47);
        let entry: ComponentConfig = serde_yaml::from_str(&format!(
            "
postgres:
  host: localhost
  database: {longest_legacy}
"
        ))
        .unwrap();
        let schema = entry.schema("apiserver").unwrap();
        entry.rls_roles(&schema).unwrap();
    }

    /// The placeholder must survive yaml as a plain string.
    #[test]
    fn embedded_placeholder_is_a_plain_string() {
        let yaml = "
postgres:
  password: ${embedded}
";
        let entry: ComponentConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(
            entry.postgres.password.as_deref(),
            Some(EMBEDDED_CREDENTIAL)
        );
    }
}
