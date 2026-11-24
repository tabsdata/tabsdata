//
// Copyright 2026 Tabsdata Inc.
//

//! v29 → v30: connections are explored by calls, not probes.
//! `connection_probes` goes, and with it `connection_catalogs.last_probe_id`;
//! a catalog counts its metadata reads that failed in a row since the last
//! one that did not, and when the last was attempted, to back off from them,
//! and when a re-read was last asked for.

use sea_query::{ColumnDef, Iden, Table};

use crate::schema::render::{render_schema, update_db_version};
use crate::schema::version::SchemaDelta;

/// Frozen at v29 and v30: the column v30 drops and the ones it adds.
#[derive(Iden, Clone, Copy)]
enum ConnectionCatalogs {
    Table,
    LastProbeId,
    MetadataAttemptedOn,
    MetadataFailures,
    MetadataInFlight,
    RefreshRequestedOn,
}

/// Frozen at the shape it had at v29.
#[derive(Iden, Clone, Copy)]
enum ConnectionProbes {
    Table,
}

pub struct Migration;

impl SchemaDelta for Migration {
    const FROM_VERSION: usize = 29;
    const TO_VERSION: usize = 30;

    fn up() -> Vec<String> {
        vec![
            render_schema(Table::drop().table(ConnectionProbes::Table).to_owned()),
            render_schema(
                Table::alter()
                    .table(ConnectionCatalogs::Table)
                    .drop_column(ConnectionCatalogs::LastProbeId)
                    .add_column(ColumnDef::new(ConnectionCatalogs::MetadataAttemptedOn).timestamp_with_time_zone().null())
                    .add_column(ColumnDef::new(ConnectionCatalogs::MetadataFailures).integer().not_null().default(0))
                    .add_column(ColumnDef::new(ConnectionCatalogs::MetadataInFlight).boolean().not_null().default(false))
                    .add_column(ColumnDef::new(ConnectionCatalogs::RefreshRequestedOn).timestamp_with_time_zone().null())
                    .to_owned(),
            ),
            update_db_version(Self::TO_VERSION),
        ]
    }
}
