//
// Copyright 2025 Tabsdata Inc.
//

use ta_objects::{TypedOpenApi, TypedSerde, TypedTag};

use crate::types::basic::{
    CollectionId, CollectionName, FunctionId, FunctionName, GroupId, GroupName, ProjectId,
    ProjectName, RoleId, RoleName, SystemGroupKind, TableId, TableName, UserId, UserName,
};

#[derive(TypedTag, TypedSerde, TypedOpenApi)]
pub enum CollectionIdName {
    #[tag("~")]
    Id(CollectionId),
    #[tag("")]
    Name(CollectionName),
}

#[derive(TypedTag, TypedSerde, TypedOpenApi)]
pub enum ProjectIdName {
    #[tag("~")]
    Id(ProjectId),
    #[tag("")]
    Name(ProjectName),
}

#[derive(TypedTag, TypedSerde, TypedOpenApi)]
pub enum FunctionIdName {
    #[tag("~")]
    Id(FunctionId),
    #[tag("")]
    Name(FunctionName),
}

/// A group by id (`~<id>`), by system kind (`@default`, `@sources`,
/// `@destinations`, which hold however the group is renamed) or by name.
#[derive(TypedTag, TypedSerde, TypedOpenApi)]
pub enum GroupIdName {
    #[tag("~")]
    Id(GroupId),
    #[tag("@")]
    Kind(SystemGroupKind),
    #[tag("")]
    Name(GroupName),
}

impl GroupIdName {
    pub fn default_group() -> Self {
        Self::Kind(SystemGroupKind::Default)
    }

    pub fn source() -> Self {
        Self::Kind(SystemGroupKind::Sources)
    }

    pub fn destination() -> Self {
        Self::Kind(SystemGroupKind::Destinations)
    }
}

#[derive(TypedTag, TypedSerde, TypedOpenApi)]
pub enum RoleIdName {
    #[tag("~")]
    Id(RoleId),
    #[tag("")]
    Name(RoleName),
}

#[derive(TypedTag, TypedSerde, TypedOpenApi)]
pub enum TableIdName {
    #[tag("~")]
    Id(TableId),
    #[tag("")]
    Name(TableName),
}

#[derive(TypedTag, TypedSerde, TypedOpenApi)]
pub enum UserIdName {
    #[tag("~")]
    Id(UserId),
    #[tag("")]
    Name(UserName),
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn group_id_name_parses_system_kinds() {
        for (s, kind) in [
            ("@default", SystemGroupKind::Default),
            ("@sources", SystemGroupKind::Sources),
            ("@destinations", SystemGroupKind::Destinations),
        ] {
            let parsed = GroupIdName::from_str(s).unwrap();
            assert!(matches!(&parsed, GroupIdName::Kind(k) if *k == kind), "{s}");
            assert_eq!(parsed.to_string(), s);
        }
        assert!(matches!(
            GroupIdName::from_str("sources").unwrap(),
            GroupIdName::Name(_)
        ));
        assert_eq!(GroupIdName::source().to_string(), "@sources");
        assert_eq!(GroupIdName::destination().to_string(), "@destinations");
        assert_eq!(GroupIdName::default_group().to_string(), "@default");
    }

    #[test]
    fn group_id_name_rejects_other_kinds() {
        for s in ["@custom", "@source", "@", "@Sources"] {
            assert!(GroupIdName::from_str(s).is_err(), "{s}");
        }
    }

    #[test]
    fn group_id_name_serde_round_trips_kinds() {
        let parsed: GroupIdName = serde_json::from_str("\"@sources\"").unwrap();
        assert!(matches!(
            parsed,
            GroupIdName::Kind(SystemGroupKind::Sources)
        ));
        assert_eq!(serde_json::to_string(&parsed).unwrap(), "\"@sources\"");
        assert!(serde_json::from_str::<GroupIdName>("\"@custom\"").is_err());
    }
}
