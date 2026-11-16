//
// Copyright 2026 Tabsdata Inc.
//

use indoc::indoc;

use super::*;
use td_database::config::PostgresConfig;

const APISERVER_DATABASE: &str = indoc! {"
    database:
      apiserver:
        postgres:
          host: own.example.com
          database: own
          password: apiserver_secret
"};

const DBMANAGER_DATABASE: &str = indoc! {"
    database_server:
      postgres:
        host: rds.example.com
        port: 5433
        database: tabsdata
        username: admin
        password: admin_secret
"};

fn loaded(files: &[&str]) -> TdManagerConfig {
    files
        .iter()
        .fold(config::Config::builder(), |builder, file| {
            builder.add_source(config::File::from_str(file, config::FileFormat::Yaml))
        })
        .build()
        .expect("the files build a configuration")
        .try_deserialize()
        .expect("the configuration deserializes")
}

fn apiserver(config: &TdManagerConfig) -> PostgresConfig {
    let components = config.components(&Registry::new(&[], &[])).unwrap();
    components.get("apiserver").unwrap().entry.postgres.clone()
}

#[test]
fn a_component_connects_where_its_own_entry_says() {
    let postgres = apiserver(&loaded(&[APISERVER_DATABASE]));
    assert_eq!(postgres.host, "own.example.com");
    assert_eq!(postgres.database.as_deref(), Some("own"));
    assert_eq!(postgres.password.as_deref(), Some("apiserver_secret"));
}

#[test]
fn the_privileged_server_section_is_not_read() {
    let postgres = apiserver(&loaded(&[APISERVER_DATABASE, DBMANAGER_DATABASE]));
    assert_eq!(postgres.host, "own.example.com");
    assert_eq!(postgres.port, 5432);
}
