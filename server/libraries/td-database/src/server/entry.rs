//
// Copyright 2026 Tabsdata Inc.
//

//! Reading the `database_server:` section, which only `td_dbmanager` has: the
//! privileged target of an entry, and the entry the embedded boot runs.

use super::credentials::{EmbeddedPassword, resolve_password};
use crate::config::{
    DatabaseServers, EMBEDDED_CREDENTIAL, PostgresConnect, ServerConfig, ServerTarget,
};
use crate::error::DbError;
use std::net::IpAddr;

/// The superuser the embedded boot always bakes in.
pub const DEFAULT_SUPERUSER: &str = "postgres";

/// The section's one local entry. Entries on the same port are one server,
/// whatever database they name.
pub fn boot_entry(server: Option<&DatabaseServers>) -> Result<&ServerConfig, DbError> {
    let entries = server.ok_or(DbError::MissingServerEntry)?.entries();
    let mut local: Vec<&ServerConfig> = entries.iter().copied().filter(|e| is_local(e)).collect();
    local.sort_by_key(|entry| entry.postgres.port);
    local.dedup_by_key(|entry| entry.postgres.port);
    let entry = match local.as_slice() {
        [] => {
            let host = entries.first().map(|e| e.postgres.host.clone());
            return Err(DbError::NonLocalServerHost(host.unwrap_or_default()));
        }
        [only] => *only,
        many => {
            let ports: Vec<String> = many.iter().map(|e| e.postgres.port.to_string()).collect();
            return Err(DbError::MultipleLocalServers(ports.join(", ")));
        }
    };
    require_boot_superuser(entry)?;
    Ok(entry)
}

/// Loopback or `localhost` only; `localhost` is also the config default.
fn is_local(server: &ServerConfig) -> bool {
    match server.postgres.host.parse::<IpAddr>() {
        Ok(ip) => ip.is_loopback(),
        Err(_) => server.postgres.host.eq_ignore_ascii_case("localhost"),
    }
}

/// `initdb` always bakes `postgres`, so any other explicit name could never
/// log in.
fn require_boot_superuser(server: &ServerConfig) -> Result<(), DbError> {
    if let Some(username) = server.postgres.username.as_deref()
        && username != EMBEDDED_CREDENTIAL
        && username != DEFAULT_SUPERUSER
    {
        return Err(DbError::ServerUsernameNotBootable(username.to_owned()));
    }
    Ok(())
}

/// `${embedded}` resolves to the boot superuser and the password persisted
/// at first boot; absent credentials are an error, never a default.
pub fn server_target(server: &ServerConfig) -> Result<ServerTarget, DbError> {
    let pg = &server.postgres;
    let username = match pg.username.as_deref() {
        Some(EMBEDDED_CREDENTIAL) => DEFAULT_SUPERUSER.to_owned(),
        Some(username) => username.to_owned(),
        None => return Err(DbError::MissingCredentials),
    };
    let password = resolve_password(pg.password.as_deref(), EmbeddedPassword::Superuser)?
        .ok_or(DbError::MissingCredentials)?;
    Ok(ServerTarget {
        conn: PostgresConnect {
            options: pg.clone(),
            username,
            password,
        },
        pool: server.pool.admin.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(yaml: &str) -> ServerConfig {
        serde_yaml::from_str(yaml).unwrap()
    }

    #[test]
    fn server_target_explicit_credentials() {
        let entry = server(
            "
postgres:
  host: db.example.com
  port: 5432
  database: postgres
  username: admin
  password: secret
pool:
  admin:
    min_connections: 1
    max_connections: 2
",
        );
        let config = server_target(&entry).unwrap();
        assert_eq!(config.conn.username, "admin");
        assert_eq!(config.conn.password, "secret");
        assert_eq!(config.pool.as_ref().unwrap().max_connections, 2);
    }

    #[test]
    fn server_target_requires_credentials() {
        let entry = server(
            "
postgres:
  host: localhost
",
        );
        assert!(matches!(
            server_target(&entry),
            Err(DbError::MissingCredentials)
        ));
    }

    #[test]
    fn server_target_embedded_username() {
        let entry = server(
            "
postgres:
  username: ${embedded}
  password: secret
",
        );
        let config = server_target(&entry).unwrap();
        assert_eq!(config.conn.username, DEFAULT_SUPERUSER);
    }

    fn section(yaml: &str) -> DatabaseServers {
        serde_yaml::from_str(yaml).unwrap()
    }

    #[test]
    fn boot_entry_is_the_one_local_server() {
        assert!(matches!(boot_entry(None), Err(DbError::MissingServerEntry)));
        assert!(matches!(
            boot_entry(Some(&section("postgres: {host: db.example.com}"))),
            Err(DbError::NonLocalServerHost(host)) if host == "db.example.com"
        ));

        let split = section(
            "
apiserver:
  postgres: {host: 127.0.0.1, port: 2462, database: postgres}
aiagent:
  postgres: {host: vector-db.internal, database: agent}
",
        );
        assert_eq!(boot_entry(Some(&split)).unwrap().postgres.port, 2462);

        let one_cluster = section(
            "
apiserver:
  postgres: {host: 127.0.0.1, port: 2462, database: tabsdata}
aiagent:
  postgres: {host: 127.0.0.1, port: 2462, database: agent}
",
        );
        assert_eq!(boot_entry(Some(&one_cluster)).unwrap().postgres.port, 2462);

        let two_local = section(
            "
apiserver:
  postgres: {host: 127.0.0.1, port: 2462}
aiagent:
  postgres: {host: 127.0.0.1, port: 2463}
",
        );
        assert!(matches!(
            boot_entry(Some(&two_local)),
            Err(DbError::MultipleLocalServers(_))
        ));
    }

    #[test]
    fn server_locality() {
        for host in ["localhost", "LOCALHOST", "127.0.0.1", "127.0.0.2", "::1"] {
            assert!(is_local(&server(&format!(
                "
postgres:
  host: '{host}'
  port: 7432
"
            ))));
        }
        for host in ["db.example.com", "10.0.0.5", "2001:db8::1"] {
            assert!(!is_local(&server(&format!(
                "
postgres:
  host: '{host}'
"
            ))));
        }
        // The default host is localhost, so an empty block is local.
        assert!(is_local(&server("postgres: {}")));
    }

    #[test]
    fn the_boot_superuser_is_postgres() {
        assert!(matches!(
            require_boot_superuser(&server(
                "
postgres:
  host: localhost
  username: admin
"
            )),
            Err(DbError::ServerUsernameNotBootable(name)) if name == "admin"
        ));
        for username in ["postgres", "${embedded}"] {
            require_boot_superuser(&server(&format!(
                "
postgres:
  host: localhost
  username: {username}
"
            )))
            .unwrap();
        }
    }
}
