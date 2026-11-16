//
// Copyright 2026 Tabsdata Inc.
//

//! v25 → v26: an own `id` as the primary key of `sessions`, `user_ui_data`
//! and `connection_catalogs`, minted for every existing row; the key each
//! had stays unique.

use sea_query::{Alias, Expr, Iden, IntoIden, Query, Table};

use crate::schema::render::{render_query, render_schema, update_db_version};
use crate::schema::sql::id_column;
use crate::schema::sql::mint::{DROP_MINT_ID, MINT_ID};
use crate::schema::version::SchemaDelta;

/// Frozen at the shape they had at v26.
#[derive(Iden, Clone, Copy)]
enum Column {
    Id,
}

/// A table keyed by `key` at v25, its new ids minted at `minted_at`.
struct Rekeyed {
    table: &'static str,
    key: &'static str,
    minted_at: &'static str,
}

const REKEYED: [Rekeyed; 3] = [
    Rekeyed {
        table: "sessions",
        key: "access_token_id",
        minted_at: "created_on",
    },
    Rekeyed {
        table: "user_ui_data",
        key: "user_id",
        minted_at: "modified_on",
    },
    Rekeyed {
        table: "connection_catalogs",
        key: "connection_id",
        minted_at: "updated_on",
    },
];

fn rekey(Rekeyed { table, key, minted_at }: &Rekeyed) -> Vec<String> {
    let name = Alias::new(*table).into_iden();
    vec![
        render_schema(Table::alter().table(name.clone()).add_column(id_column(Column::Id).null()).to_owned()),
        render_query(Query::update().table(name.clone()).value(Column::Id, Expr::cust(format!("td_mint_id({minted_at})"))).to_owned()),
        render_schema(Table::alter().table(name.clone()).drop_constraint(Alias::new(format!("{table}_pkey"))).to_owned()),
        format!(r#"ALTER TABLE "{table}" ADD PRIMARY KEY ("id")"#),
        format!(r#"ALTER TABLE "{table}" ADD CONSTRAINT "{table}_{key}_key" UNIQUE ("{key}")"#),
    ]
}

pub struct Migration;

impl SchemaDelta for Migration {
    const FROM_VERSION: usize = 25;
    const TO_VERSION: usize = 26;

    fn up() -> Vec<String> {
        let mut up = vec![MINT_ID.to_string()];
        up.extend(REKEYED.iter().flat_map(rekey));
        up.push(DROP_MINT_ID.to_string());
        up.push(update_db_version(Self::TO_VERSION));
        up
    }
}
