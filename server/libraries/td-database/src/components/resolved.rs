//
// Copyright 2026 Tabsdata Inc.
//

//! [`ResolvedComponents`] — each registered component with its `database:`
//! entry resolved once — and [`AdministeredComponents`], the same paired with
//! the `database_server:` entry that administers each. The only place a
//! management pool is opened.

use crate::components::component::{Registry, SchemaComponent};
use crate::components::schema_owner::SchemaOwner;
use crate::components::server_admin::ServerAdmin;
use crate::config::{
    ComponentConfig, ComponentTarget, DatabaseComponents, DatabaseServers, PostgresConnect,
    RlsRoles, Schema, ServerConfig,
};
use crate::error::DbError;
use crate::pool::TdPool;
use crate::pool::state::check_pg_min_version;
use crate::server::{EmbeddedPassword, resolve_password, server_target};
use std::collections::BTreeMap;

#[derive(Clone)]
pub struct ResolvedComponent {
    pub component: &'static dyn SchemaComponent,
    pub entry: ComponentConfig,
    /// Also the owner role's name.
    pub schema: Schema,
    pub roles: RlsRoles,
    /// Only those named differently from [`Self::roles`].
    pub(crate) legacy_roles: Vec<String>,
}

impl ResolvedComponent {
    pub fn key(&self) -> &'static str {
        self.component.key()
    }

    pub(crate) fn target(&self) -> Result<ComponentTarget, DbError> {
        let password = resolve_password(
            self.entry.postgres.password.as_deref(),
            EmbeddedPassword::Owner {
                schema: &self.schema,
            },
        )?
        .ok_or(DbError::MissingCredentials)?;
        Ok(ComponentTarget {
            conn: PostgresConnect {
                options: self.entry.postgres.clone(),
                username: self.entry.username(self.key())?,
                password,
            },
            schema: self.schema.clone(),
            roles: self.roles.clone(),
            pool: self.entry.pool.clone(),
        })
    }

    /// `${embedded}` generates the password on first use.
    pub(crate) fn owner_password(&self) -> Result<String, DbError> {
        resolve_password(
            self.entry.postgres.password.as_deref(),
            EmbeddedPassword::OwnerCreate {
                schema: &self.schema,
            },
        )?
        .ok_or(DbError::MissingCredentials)
    }

    /// What every component's serving pool must hold, then the component's
    /// own gates.
    pub(crate) async fn check(&self, serving: &TdPool) -> Result<(), DbError> {
        check_pg_min_version(serving).await?;
        serving.check_rls_posture().await?;
        self.component.check(serving).await
    }

    /// The pool is closed whatever `op` returns.
    pub async fn with_owner<T>(
        &self,
        op: impl AsyncFnOnce(&SchemaOwner) -> Result<T, DbError>,
    ) -> Result<T, DbError> {
        let owner = SchemaOwner::connect(&self.target()?).await?;
        let result = op(&owner).await;
        owner.close().await;
        result
    }

    /// The pool is closed whatever `op` returns.
    pub async fn with_serving<T>(
        &self,
        op: impl AsyncFnOnce(&TdPool) -> Result<T, DbError>,
    ) -> Result<T, DbError> {
        let serving = TdPool::connect(&self.target()?).await?;
        let result = op(&serving).await;
        serving.shutdown().await;
        result
    }
}

#[derive(Clone)]
pub struct ResolvedComponents {
    registry: Registry,
    components: Vec<ResolvedComponent>,
}

impl ResolvedComponents {
    /// The section names exactly the registered components. No two may share
    /// a schema: provisioning is idempotent, so the second would silently
    /// adopt the first one's tables.
    pub fn resolve(registry: &Registry, database: &DatabaseComponents) -> Result<Self, DbError> {
        for key in database.keys() {
            registry.component(key)?;
        }
        let mut components = Vec::new();
        for component in registry.components() {
            let key = component.key();
            let entry = database
                .get(key)
                .cloned()
                .ok_or_else(|| DbError::MissingComponentEntry(key.to_owned()))?;
            entry.pool.validate()?;
            let schema = entry.schema(key)?;
            let roles = entry.rls_roles(&schema)?;
            let legacy_roles = entry
                .legacy_rls_roles(key)?
                .into_iter()
                .filter(|role| *role != roles.in_project && *role != roles.across_projects)
                .collect();
            components.push(ResolvedComponent {
                component,
                entry,
                schema,
                roles,
                legacy_roles,
            });
        }
        require_distinct_schemas(&components)?;
        Ok(Self {
            registry: registry.clone(),
            components,
        })
    }

    /// A per-component section names exactly the registered components. An
    /// entry must name its component's database, where it provisions the
    /// schema; its address may differ (a pooler in front of the component).
    pub fn administered_by(
        self,
        servers: &DatabaseServers,
    ) -> Result<AdministeredComponents, DbError> {
        if let Some(key) = servers
            .component_keys()
            .find(|key| self.registry.component(key).is_err())
        {
            return Err(DbError::UnknownServerComponent(key.to_owned()));
        }
        let mut administering = Vec::new();
        for resolved in &self.components {
            let key = resolved.key();
            let server = servers
                .for_component(key)
                .ok_or_else(|| DbError::MissingComponentServer(key.to_owned()))?;
            if let Some(admin) = &server.pool.admin {
                admin.validate()?;
            }
            let own = resolved.entry.database(key)?;
            let administered = server.postgres.database.as_deref().unwrap_or_default();
            if own != administered {
                return Err(DbError::ServerDatabaseMismatch(
                    key.to_owned(),
                    own.to_owned(),
                    administered.to_owned(),
                ));
            }
            administering.push(server.clone());
        }
        Ok(AdministeredComponents {
            components: self,
            servers: administering,
        })
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    pub fn iter(&self) -> impl Iterator<Item = &ResolvedComponent> {
        self.components.iter()
    }

    pub fn get(&self, key: &str) -> Result<&ResolvedComponent, DbError> {
        self.iter()
            .find(|resolved| resolved.key() == key)
            .ok_or_else(|| DbError::UnknownSchemaEntry(key.to_owned()))
    }

    pub fn schemas(&self) -> Vec<&str> {
        self.iter()
            .map(|resolved| resolved.schema.as_str())
            .collect()
    }
}

/// Every component with the `database_server:` entry that administers it.
#[derive(Clone)]
pub struct AdministeredComponents {
    components: ResolvedComponents,
    /// One per component, in its order.
    servers: Vec<ServerConfig>,
}

impl AdministeredComponents {
    pub fn components(&self) -> &ResolvedComponents {
        &self.components
    }

    pub fn iter(&self) -> impl Iterator<Item = AdministeredComponent<'_>> {
        self.components
            .iter()
            .zip(&self.servers)
            .map(|(resolved, server)| AdministeredComponent { resolved, server })
    }

    pub fn get(&self, key: &str) -> Result<AdministeredComponent<'_>, DbError> {
        self.iter()
            .find(|administered| administered.resolved.key() == key)
            .ok_or_else(|| DbError::UnknownSchemaEntry(key.to_owned()))
    }
}

#[derive(Clone, Copy)]
pub struct AdministeredComponent<'a> {
    pub resolved: &'a ResolvedComponent,
    server: &'a ServerConfig,
}

impl AdministeredComponent<'_> {
    pub(crate) async fn admin(&self) -> Result<ServerAdmin, DbError> {
        ServerAdmin::connect(&server_target(self.server)?).await
    }

    /// The pool is closed whatever `op` returns.
    pub async fn with_admin<T>(
        &self,
        op: impl AsyncFnOnce(&ServerAdmin) -> Result<T, DbError>,
    ) -> Result<T, DbError> {
        let admin = self.admin().await?;
        let result = op(&admin).await;
        admin.close().await;
        result
    }
}

fn require_distinct_schemas(components: &[ResolvedComponent]) -> Result<(), DbError> {
    let mut owners: BTreeMap<&str, &str> = BTreeMap::new();
    for resolved in components {
        if let Some(owner) = owners.insert(&resolved.schema, resolved.key()) {
            return Err(DbError::DuplicateComponentSchema(
                resolved.schema.to_string(),
                owner.to_owned(),
                resolved.key().to_owned(),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components::ApiserverComponent;
    use crate::components::component::{Component, SchemaSource};
    use async_trait::async_trait;

    struct Catalog;

    #[async_trait]
    impl SchemaComponent for Catalog {
        fn key(&self) -> &'static str {
            "catalog"
        }

        fn schema_source(&self) -> &'static dyn SchemaSource {
            ApiserverComponent.schema_source()
        }
    }

    static CATALOG: Catalog = Catalog;
    static COMPONENTS: [Component; 1] = [Component {
        schema: &CATALOG,
        seeders: &[],
    }];

    fn registry() -> Registry {
        Registry::new(&[], &COMPONENTS)
    }

    fn parse<T: serde::de::DeserializeOwned>(yaml: &str) -> T {
        serde_yaml::from_str(yaml).unwrap()
    }

    const DATABASE: &str = "
apiserver:
  postgres: {host: db.internal, database: tabsdata, password: a}
catalog:
  postgres: {host: catalog-db.internal, port: 6432, database: catalogs, password: b}
";

    fn resolve(database: &str) -> Result<ResolvedComponents, DbError> {
        ResolvedComponents::resolve(&registry(), &parse(database))
    }

    fn server_of(components: &AdministeredComponents, key: &str) -> ServerConfig {
        components.get(key).unwrap().server.clone()
    }

    #[test]
    fn each_component_lives_where_its_own_entry_says() {
        let components = resolve(DATABASE).unwrap();
        let apiserver = components.get("apiserver").unwrap();
        assert_eq!(apiserver.entry.postgres.host, "db.internal");
        assert_eq!(apiserver.schema.as_str(), "tabsdata_apiserver");
        assert_eq!(apiserver.roles.in_project, "tabsdata_apiserver_ip");
        let catalog = components.get("catalog").unwrap();
        assert_eq!(catalog.entry.postgres.host, "catalog-db.internal");
        assert_eq!(catalog.entry.postgres.port, 6432);
        assert_eq!(catalog.schema.as_str(), "catalogs_catalog");
        assert_eq!(catalog.roles.in_project, "catalogs_catalog_ip");
        assert_eq!(
            components.schemas(),
            ["tabsdata_apiserver", "catalogs_catalog"]
        );
    }

    #[test]
    fn a_component_connects_without_a_server_entry() {
        for resolved in resolve(DATABASE).unwrap().iter() {
            resolved.target().unwrap();
        }
    }

    const ONE_DATABASE: &str = "
apiserver:
  postgres: {host: db.internal, database: tabsdata, password: a}
catalog:
  postgres: {host: pooler.internal, database: tabsdata, password: b}
";

    #[test]
    fn components_on_one_database_share_no_role() {
        let components = resolve(ONE_DATABASE).unwrap();
        let (apiserver, catalog) = (
            components.get("apiserver").unwrap(),
            components.get("catalog").unwrap(),
        );
        for role in [&catalog.roles.in_project, &catalog.roles.across_projects] {
            assert_ne!(role, &apiserver.roles.in_project);
            assert_ne!(role, &apiserver.roles.across_projects);
        }
        let legacy = ["tabsdata_in_project", "tabsdata_across_projects"];
        assert_eq!(apiserver.legacy_roles, legacy);
        assert_eq!(catalog.legacy_roles, legacy);
    }

    #[test]
    fn the_shared_server_entry_administers_every_component() {
        let components = resolve(ONE_DATABASE)
            .unwrap()
            .administered_by(&parse(
                "postgres: {host: db.internal, database: tabsdata, username: admin}",
            ))
            .unwrap();
        for key in ["apiserver", "catalog"] {
            let server = server_of(&components, key);
            assert_eq!(server.postgres.host, "db.internal", "{key}");
            assert_eq!(server.postgres.username.as_deref(), Some("admin"), "{key}");
        }
        assert_eq!(
            components
                .components()
                .get("catalog")
                .unwrap()
                .entry
                .postgres
                .host,
            "pooler.internal",
            "a server entry never moves a component"
        );
    }

    #[test]
    fn a_server_entry_administers_its_component_s_database() {
        let error = resolve(DATABASE)
            .unwrap()
            .administered_by(&parse(
                "postgres: {host: db.internal, database: tabsdata, username: admin}",
            ))
            .err()
            .unwrap();
        let DbError::ServerDatabaseMismatch(component, own, administered) = error else {
            panic!("expected a database mismatch, got {error:?}");
        };
        assert_eq!(component, "catalog");
        assert_eq!(own, "catalogs");
        assert_eq!(administered, "tabsdata");
    }

    #[test]
    fn each_component_is_administered_by_its_own_server_entry() {
        let components = resolve(DATABASE)
            .unwrap()
            .administered_by(&parse(
                "
apiserver:
  postgres: {host: db.internal, database: tabsdata, username: admin}
catalog:
  postgres: {host: catalog-db.internal, port: 6432, database: catalogs, username: catalog_admin}
",
            ))
            .unwrap();
        assert_eq!(
            server_of(&components, "apiserver").postgres.host,
            "db.internal"
        );
        let catalog = server_of(&components, "catalog").postgres;
        assert_eq!(catalog.host, "catalog-db.internal");
        assert_eq!(catalog.username.as_deref(), Some("catalog_admin"));
    }

    #[test]
    fn server_entries_must_match_the_components() {
        let administered_by =
            |servers: &str| resolve(DATABASE).unwrap().administered_by(&parse(servers));
        assert!(matches!(
            administered_by("apiserver: {postgres: {host: db.internal, database: tabsdata}}"),
            Err(DbError::MissingComponentServer(key)) if key == "catalog"
        ));
        assert!(matches!(
            administered_by(
                "
apiserver: {postgres: {host: db.internal, database: tabsdata}}
catalog: {postgres: {host: db.internal, database: catalogs}}
catalgo: {postgres: {host: db.internal, database: catalogs}}
",
            ),
            Err(DbError::UnknownServerComponent(key)) if key == "catalgo"
        ));
    }

    #[test]
    fn database_entries_must_match_the_components() {
        assert!(matches!(
            resolve("apiserver: {postgres: {database: tabsdata, password: a}}"),
            Err(DbError::MissingComponentEntry(key)) if key == "catalog"
        ));
        assert!(matches!(
            resolve(&format!("{DATABASE}other: {{postgres: {{}}}}")),
            Err(DbError::UnknownSchemaEntry(key)) if key == "other"
        ));
    }

    #[test]
    fn pool_blocks_are_validated_on_resolve() {
        let error = resolve(&format!(
            "{DATABASE}  pool: {{regular: {{min_connections: 5, max_connections: 2}}}}\n"
        ))
        .err()
        .unwrap();
        assert!(
            matches!(error, DbError::InvalidConnections(2, 5)),
            "{error:?}"
        );
    }

    #[test]
    fn shared_schema_is_rejected_naming_both_components() {
        let error = resolve(
            "
apiserver: {postgres: {database: tabsdata, password: a}, schema: shared}
catalog: {postgres: {database: tabsdata, password: b}, schema: shared}
",
        )
        .err()
        .unwrap();
        let DbError::DuplicateComponentSchema(schema, first, second) = error else {
            panic!("expected a duplicate-schema error, got {error:?}");
        };
        assert_eq!(schema, "shared");
        assert_eq!(first, "apiserver");
        assert_eq!(second, "catalog");
    }
}
