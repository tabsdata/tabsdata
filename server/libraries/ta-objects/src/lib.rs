//
// Copyright 2026 Tabsdata Inc.
//

#[cfg(test)]
mod tests;

mod composed_string;
pub mod dao_registry;
mod dxo;
mod entity_tags;
pub mod errors;
mod list_cursor;
mod list_dto;
mod path_params;
mod relation;
mod sea_value;
pub mod serde_utils;
pub mod sql_condition;
mod tagged;
pub mod typed;
pub use typed::SameInner;
mod unique;

pub use {
    composed_string::ComposedString,
    dao_registry::{
        DaoProjection, RegisteredDao, UniqueKey, UniqueKeys, dao_projection, registered_daos,
        scoped_dao_projection,
    },
    dxo::*,
    entity_tags::{NoTags, SomeTags, Taggable},
    list_cursor::ListFilterStr,
    list_dto::{ListDto, ListField, ListRole, ListTags, SortDir},
    path_params::{PathParams, Route},
    relation::{
        DeleteDao, InsertableFrom, ProjectScoped, ReachableFrom, TableDao, WritableFrom,
        relations_match,
    },
    sea_value::{NullableSeaValue, SeaValue},
    tagged::{Tagged, TaggedExt},
    // re-exported so the `Dao` macro's emitted `type Db` default resolves
    td_database::domain::Apiserver,
    typed::{Typed, TypedError, TypedInner},
    unique::{AddressesOneRow, AddressesOneVersion, single_row},
};

// Re-exported so the `#[Dao]` macro can emit `ta_objects::inventory::submit!`
// without consumer crates needing a direct `inventory` dependency.
pub use inventory;

pub use tm_objects::*;
