//
// Copyright 2026 Tabsdata Inc.
//

//! v26 → v27: a session is one row for as long as its login lasts. A refresh
//! rewrites its token ids and a logout deletes it, so `status` and
//! `status_change_on` go, and with them every session that had ended. A
//! session now references its user, whose delete takes its sessions along.

use sea_query::{Expr, ExprTrait, ForeignKeyAction, Iden, Query, Table, TableForeignKey};

use crate::schema::render::{render_query, render_schema, update_db_version};
use crate::schema::version::SchemaDelta;

/// Frozen at the shape it had at v26.
#[derive(Iden, Clone, Copy)]
enum Sessions {
    Table,
    UserId,
    Status,
    StatusChangeOn,
}

/// Frozen at the shape it had at v26.
#[derive(Iden, Clone, Copy)]
enum Users {
    Table,
    Id,
}

const ACTIVE: &str = "a";

/// The name Postgres gives the same constraint in a fresh install.
const USER_FOREIGN_KEY: &str = "sessions_user_id_fkey";

pub struct Migration;

impl SchemaDelta for Migration {
    const FROM_VERSION: usize = 26;
    const TO_VERSION: usize = 27;

    fn up() -> Vec<String> {
        vec![
            render_query(Query::delete().from_table(Sessions::Table).and_where(Expr::col(Sessions::Status).ne(ACTIVE)).to_owned()),
            render_query(
                Query::delete()
                    .from_table(Sessions::Table)
                    .and_where(Expr::col(Sessions::UserId).not_in_subquery(Query::select().column(Users::Id).from(Users::Table).to_owned()))
                    .to_owned(),
            ),
            render_schema(
                Table::alter().table(Sessions::Table).drop_column(Sessions::Status).drop_column(Sessions::StatusChangeOn).to_owned(),
            ),
            render_schema(
                Table::alter()
                    .table(Sessions::Table)
                    .add_foreign_key(
                        TableForeignKey::new()
                            .name(USER_FOREIGN_KEY)
                            .from_tbl(Sessions::Table)
                            .from_col(Sessions::UserId)
                            .to_tbl(Users::Table)
                            .to_col(Users::Id)
                            .on_delete(ForeignKeyAction::Cascade)
                            .on_update(ForeignKeyAction::Restrict),
                    )
                    .to_owned(),
            ),
            update_db_version(Self::TO_VERSION),
        ]
    }
}
