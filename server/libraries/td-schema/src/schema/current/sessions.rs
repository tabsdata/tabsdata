//
// Copyright 2026 Tabsdata Inc.
//

use sea_query::{
    Alias, Asterisk, ColumnDef, Expr, ExprTrait, ForeignKey, ForeignKeyAction, Iden, Index, IndexCreateStatement, JoinType, Query, Table,
    TableCreateStatement,
};

use super::users::Users;
use crate::schema::Entity;
use crate::schema::sql::ViewDef;
use crate::schema::sql::id_column;

#[derive(Iden, Clone, Copy)]
#[iden = "sessions__with_names"]
pub struct SessionsWithNames;

#[derive(Iden, Clone, Copy, strum::EnumIter)]
pub enum Sessions {
    Table,
    Id,
    AccessTokenId,
    RefreshTokenId,
    UserId,
    CreatedOn,
    ExpiresOn,
    UserEpoch,
}

pub(super) struct Defs;

impl Entity for Defs {
    fn create_tables(&self) -> Vec<TableCreateStatement> {
        vec![
            Table::create()
                .table(Sessions::Table)
                .col(id_column(Sessions::Id).not_null().primary_key())
                .col(id_column(Sessions::AccessTokenId).not_null().unique_key())
                .col(id_column(Sessions::RefreshTokenId).not_null().unique_key())
                .col(id_column(Sessions::UserId).not_null())
                .col(ColumnDef::new(Sessions::CreatedOn).timestamp_with_time_zone().not_null())
                .col(ColumnDef::new(Sessions::ExpiresOn).timestamp_with_time_zone().not_null())
                .col(ColumnDef::new(Sessions::UserEpoch).big_integer().not_null().default(0))
                .foreign_key(
                    ForeignKey::create()
                        .from(Sessions::Table, Sessions::UserId)
                        .to(Users::Table, Users::Id)
                        .on_delete(ForeignKeyAction::Cascade)
                        .on_update(ForeignKeyAction::Restrict),
                )
                .to_owned(),
        ]
    }

    fn create_indices(&self) -> Vec<IndexCreateStatement> {
        vec![
            // For session purge: DELETE WHERE expires_on < now
            Index::create().name("sessions___expires_on___idx").table(Sessions::Table).col(Sessions::ExpiresOn).to_owned(),
            // For session lookup by user during refresh
            Index::create().name("sessions___user_id___idx").table(Sessions::Table).col(Sessions::UserId).to_owned(),
        ]
    }

    fn create_views(&self) -> Vec<ViewDef> {
        vec![ViewDef::new(
            SessionsWithNames,
            Query::select()
                .expr(Expr::col((Sessions::Table, Asterisk)))
                .expr_as(Expr::col((Users::Table, Users::Name)), Alias::new("user_name"))
                .from(Sessions::Table)
                .join(
                    JoinType::Join,
                    Users::Table,
                    Expr::col((Sessions::Table, Sessions::UserId))
                        .equals((Users::Table, Users::Id))
                        .and(Expr::col((Sessions::Table, Sessions::UserEpoch)).equals((Users::Table, Users::SessionEpoch))),
                )
                .to_owned(),
        )]
    }
}
