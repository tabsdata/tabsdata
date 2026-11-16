//
// Copyright 2026 Tabsdata Inc.
//

//! v24 → v25: a user's sessions end when the user's session epoch moves on,
//! which a trigger does whenever the password or the enabled flag changes.
//! A session carries the epoch of the user it was opened for, and is valid
//! only while the two match.

use sea_query::{ColumnDef, Iden, Table};

use crate::schema::render::{render_schema, update_db_version};
use crate::schema::version::SchemaDelta;

/// Frozen at the shape it had at v25.
#[derive(Iden, Clone, Copy)]
enum Users {
    Table,
    SessionEpoch,
}

/// Frozen at the shape it had at v25.
#[derive(Iden, Clone, Copy)]
enum Sessions {
    Table,
    UserEpoch,
}

pub struct Migration;

impl SchemaDelta for Migration {
    const FROM_VERSION: usize = 24;
    const TO_VERSION: usize = 25;

    fn up() -> Vec<String> {
        vec![
            render_schema(
                Table::alter()
                    .table(Users::Table)
                    .add_column(ColumnDef::new(Users::SessionEpoch).big_integer().not_null().default(0))
                    .to_owned(),
            ),
            render_schema(
                Table::alter()
                    .table(Sessions::Table)
                    .add_column(ColumnDef::new(Sessions::UserEpoch).big_integer().not_null().default(0))
                    .to_owned(),
            ),
            update_db_version(Self::TO_VERSION),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::Migration;
    use crate::schema::tests::validate_delta;

    #[test]
    fn test_validate_delta_v24_to_v25() {
        validate_delta::<Migration>();
    }
}
