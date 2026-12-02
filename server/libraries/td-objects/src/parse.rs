//
// Copyright 2025 Tabsdata Inc.
//

use crate::types::basic::LogicalTableDataVersionId;
use crate::types::table_ref::{NewFrom, TableRef, Version, VersionedTableRef, Versions};
use constcat::concat;
use regex::Regex;
use std::num::NonZeroU32;
use std::sync::LazyLock;
use td_common::logic_id::IdL;
use td_error::{TdError, td_error};

const IDENTIFIER_LEN: &str = "99";
pub const IDENTIFIER_LEN_PATTERN: &str = concat!("{0,", IDENTIFIER_LEN, "}");
pub const IDENTIFIER_PATTERN: &str = concat!("[a-zA-Z][a-zA-Z0-9_]", IDENTIFIER_LEN_PATTERN);
pub const UNDERSCORE_IDENTIFIER_PATTERN: &str =
    concat!("[a-zA-Z_][a-zA-Z0-9_]", IDENTIFIER_LEN_PATTERN);

pub const DATA_LOCATION_REGEX: &str = concat!("^(/|(/", IDENTIFIER_PATTERN, ")*)$");

#[td_error]
enum ParserError {
    #[error("Could not parse '{0}', expected: {1}")]
    CouldNotParse(String, String) = 0,
}

pub fn parser(
    regex: Regex,
    s: impl Into<String>,
    message: impl Into<String>,
) -> Result<String, TdError> {
    let s = s.into();
    if regex.is_match(&s) {
        Ok(s)
    } else {
        Err(ParserError::CouldNotParse(s, message.into()))?
    }
}

const VERSIONS_MARKER_REGEX: &str = "[^/@]+";
const VERSIONED_TABLE_PATTERN: &str = concat!(
    "^((?P<collection>[^/]+)/)?(?P<table>[^@]+)(@(?P<versions>",
    VERSIONS_MARKER_REGEX,
    "))?$"
);

pub fn parse_versioned_table_ref<T, C, E>(
    s: impl Into<String>,
) -> Result<VersionedTableRef<T, C>, TdError>
where
    T: TryFrom<String, Error = E>,
    C: TryFrom<String, Error = TdError>,
    E: Into<TdError>,
{
    static VERSIONED_TABLE_REGEX: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(VERSIONED_TABLE_PATTERN).unwrap());

    let s = s.into();
    let (collection, table, versions) = match VERSIONED_TABLE_REGEX.captures(&s) {
        Some(captures) => {
            let collection = captures.name("collection").map(|m| m.as_str());
            let table = captures.name("table").unwrap().as_str();
            let versions = captures.name("versions").map(|m| m.as_str());
            if let Some(versions) = versions {
                let versions = parse_versions(versions)?;
                (collection, table, versions)
            } else {
                (collection, table, Versions::None)
            }
        }
        None => Err(ParserError::CouldNotParse(
            s.clone(),
            "a table dependency, a [<COLLECTION>/]<TABLE>[@<VERSIONS>] with \
<COLLECTION> and <NAME> being a [_A-Za-z0-9] word of up to 100 characters each \
and <VERSIONS> being a single version, a range of versions or a list of versions"
                .to_string(),
        ))?,
    };
    let collection = collection.map(|c| C::try_from(c.to_string())).transpose()?;
    let table = T::try_from(table.to_string()).map_err(Into::into)?;
    Ok(VersionedTableRef::new(collection, table, versions))
}

const TABLE_PATTERN: &str = "^((?P<collection>[^/]+)/)?(?P<table>[^/]+)$";

pub fn parse_table_ref<T, C, E>(s: impl Into<String>) -> Result<TableRef<T, C>, TdError>
where
    T: TryFrom<String, Error = E>,
    C: TryFrom<String, Error = TdError>,
    E: Into<TdError>,
{
    static TABLE_REGEX: LazyLock<Regex> = LazyLock::new(|| Regex::new(TABLE_PATTERN).unwrap());

    let s = s.into();
    let (collection, table) = match TABLE_REGEX.captures(&s) {
        Some(captures) => {
            let collection = captures.name("collection").map(|m| m.as_str());
            let table = captures.name("table").unwrap().as_str();
            (collection, table)
        }
        None => Err(ParserError::CouldNotParse(
            s.clone(),
            "trigger name, a [<COLLECTION>/]<TABLE> with <COLLECTION> and <NAME> \
being a [_A-Za-z0-9] word of up to 100 characters each"
                .to_string(),
        ))?,
    };
    let collection = collection.map(|c| C::try_from(c.to_string())).transpose()?;
    let table = T::try_from(table.to_string()).map_err(Into::into)?;
    Ok(TableRef::new(collection, table))
}

/// A logical ID `<KEY><YYYYMMDD>-<COUNTER>`, counter padded or unpadded. The key is
/// validated against the ID type by `IdL::parse`, not here.
const LOGICAL_ID_PATTERN: &str = "[A-Za-z]{1,3}[0-9]{8}-[0-9]{1,10}";

const VERSION_PATTERN: &str = concat!(
    "^(",
    "HEAD(?<head_back>\\^{0,10})",
    "|HEAD~(?<head_minus>[0-9]{1,7})",
    "|INITIAL(?<initial_forward>\\^{0,10})",
    "|INITIAL~(?<initial_plus>[0-9]{1,7})",
    "|(?<id>",
    LOGICAL_ID_PATTERN,
    ")",
    ")$"
);

pub fn parse_version(s: impl Into<String>) -> Result<Version, TdError> {
    static VERSION_REGEX: LazyLock<Regex> = LazyLock::new(|| Regex::new(VERSION_PATTERN).unwrap());

    let s = s.into();
    match VERSION_REGEX.captures(&s) {
        None => Err(ParserError::CouldNotParse(
            s.clone(),
            "a single version, HEAD, INITIAL or fixed".to_string(),
        ))?,
        Some(captures) => {
            let version = if let Some(back) = captures.name("head_back") {
                Version::Head(-(back.len() as isize))
            } else if let Some(head_minus) = captures.name("head_minus") {
                let minus: isize = head_minus.as_str().parse().map_err(|_| {
                    ParserError::CouldNotParse(s.clone(), "a version HEAD index".to_string())
                })?;
                Version::Head(-minus)
            } else if let Some(forward) = captures.name("initial_forward") {
                Version::Initial(forward.len() as isize)
            } else if let Some(initial_plus) = captures.name("initial_plus") {
                let plus: isize = initial_plus.as_str().parse().map_err(|_| {
                    ParserError::CouldNotParse(s.clone(), "a version INITIAL index".to_string())
                })?;
                Version::Initial(plus)
            } else {
                let version = captures.name("id").unwrap().as_str();
                let id = LogicalTableDataVersionId::from(IdL::parse(version)?);
                Version::Fixed(id)
            };
            Ok(version)
        }
    }
}

const UNNAMED_VERSION_PATTERN: &str = concat!(
    "(HEAD(\\^{0,10})|HEAD(~[0-9]{1,7})|INITIAL(\\^{0,10})|INITIAL(\\~[0-9]{1,7})|",
    LOGICAL_ID_PATTERN,
    ")"
);
const NEW_VERSION_PATTERN: &str = concat!(
    "((?<new_from>",
    LOGICAL_ID_PATTERN,
    "|INITIAL\\^{0,10}|INITIAL~[0-9]{1,7})\\.\\.)?NEW(:(?<new_batch>[1-9][0-9]{0,6}))?"
);
const VERSIONS_PATTERN: &str = concat!(
    "^((?<new>",
    NEW_VERSION_PATTERN,
    ")|(?<single>",
    UNNAMED_VERSION_PATTERN,
    ")|(?<list>(",
    UNNAMED_VERSION_PATTERN,
    "(,",
    UNNAMED_VERSION_PATTERN,
    ")+))|(?<range>(",
    UNNAMED_VERSION_PATTERN,
    "\\.\\.",
    UNNAMED_VERSION_PATTERN,
    ")))$"
);

pub fn parse_versions(s: impl Into<String>) -> Result<Versions, TdError> {
    static VERSIONS_REGEX: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(VERSIONS_PATTERN).unwrap());

    let s = s.into();

    if s.is_empty() {
        return Ok(Versions::None);
    }

    let captures = VERSIONS_REGEX.captures(&s).ok_or_else(|| {
        ParserError::CouldNotParse(
            s.clone(),
            "<VERSIONS> being a single version, a range of versions or a list of versions"
                .to_string(),
        )
    })?;

    if captures.name("new").is_some() {
        let from = match captures.name("new_from") {
            None => None,
            Some(from) => match parse_version(from.as_str())? {
                Version::Fixed(id) => Some(NewFrom::Fixed(id)),
                Version::Initial(forward) => Some(NewFrom::Initial(forward)),
                Version::Head(_) => Err(ParserError::CouldNotParse(
                    s.clone(),
                    "a NEW start being a fixed version or INITIAL".to_string(),
                ))?,
            },
        };
        let batch = captures
            .name("new_batch")
            .map(|batch| {
                batch.as_str().parse::<NonZeroU32>().map_err(|_| {
                    ParserError::CouldNotParse(s.clone(), "a NEW batch size".to_string())
                })
            })
            .transpose()?;
        Ok(Versions::New { from, batch })
    } else if let Some(version) = captures.name("single") {
        Ok(Versions::Single(parse_version(version.as_str())?))
    } else if let Some(list) = captures.name("list") {
        let parsed_list = list
            .as_str()
            .split(',')
            .map(parse_version)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Versions::List(parsed_list))
    } else if let Some(range) = captures.name("range") {
        let mut parsed_range = range
            .as_str()
            .split("..")
            .map(parse_version)
            .collect::<Result<Vec<_>, _>>()?;
        let to = parsed_range.pop().unwrap();
        let from = parsed_range.pop().unwrap();
        Ok(Versions::Range(from, to))
    } else {
        Err(ParserError::CouldNotParse(
            s.clone(),
            "<VERSIONS> being a single version, a range of versions or a list of versions"
                .to_string(),
        ))?
    }
}

pub const NAME_PATTERN: &str = concat!("^", IDENTIFIER_PATTERN, "$");

pub const UNDERSCORE_NAME_PATTERN: &str = concat!("^", UNDERSCORE_IDENTIFIER_PATTERN, "$");

pub const SECRET_NAME_PATTERN: &str = "^[A-Za-z][A-Za-z0-9]*(_[A-Za-z0-9]+)*$";

pub const UUID_PATTERN: &str = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$";

pub fn parse_email(s: impl Into<String>) -> Result<String, TdError> {
    const EMAIL_PATTERN: &str = "[a-z0-9._%+-]+@[a-z0-9.-]+\\.[a-z]{2,}";

    static REGEX: LazyLock<Regex> = LazyLock::new(|| Regex::new(EMAIL_PATTERN).unwrap());

    parser(
        REGEX.clone(),
        s.into().to_lowercase(),
        "Invalid email address",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::basic::{CollectionName, TableNameDto};
    use crate::types::table_ref::Version;

    /// A `LogicalTableDataVersionId` (key `dv`) in its unpadded REST form.
    const DV: &str = "dv20240101-123";

    fn dv() -> LogicalTableDataVersionId {
        LogicalTableDataVersionId::try_from(DV).unwrap()
    }

    #[test]
    fn test_name_pattern() {
        use crate::types::basic::UserName;
        use ta_objects::Typed;

        assert_eq!(*UserName::try_new("abc").unwrap(), "abc");

        assert!(UserName::try_new("").is_err());
        assert!(UserName::try_new(" a").is_err());
        assert!(UserName::try_new("a ").is_err());
        assert!(UserName::try_new(" a ").is_err());
        assert!(UserName::try_new("a a").is_err());
        assert!(UserName::try_new("0a").is_err());
        assert!(UserName::try_new("@").is_err());
        assert!(UserName::try_new("a".repeat(101)).is_err());

        assert!(UserName::try_new("A_").is_ok());
        assert!(UserName::try_new("A").is_ok());
        assert!(UserName::try_new("A1").is_ok());
        assert!(UserName::try_new("a").is_ok());
        assert!(UserName::try_new("a1").is_ok());
        assert!(UserName::try_new("AZaz09_").is_ok());
        assert!(UserName::try_new("a".repeat(100)).is_ok());
    }

    #[test]
    fn test_name_types() {
        use crate::types::basic::{FunctionName, TableName, UserName};
        use ta_objects::Typed;

        assert!(UserName::try_new("abc").is_ok());
        assert!(UserName::try_new("_abc").is_err());
        assert!(CollectionName::try_new("abc").is_ok());
        assert!(CollectionName::try_new("_abc").is_err());
        assert!(FunctionName::try_new("abc").is_ok());
        assert!(FunctionName::try_new("_abc").is_err());
        assert!(TableName::try_new("abc").is_ok());
        assert!(TableName::try_new("_abc").is_ok());
    }

    #[test]
    fn test_parse_table_ref() {
        assert!(parse_table_ref::<TableNameDto, CollectionName, _>("abc ".to_string()).is_err());
        assert!(parse_table_ref::<TableNameDto, CollectionName, _>(" abc ".to_string()).is_err());
        assert!(parse_table_ref::<TableNameDto, CollectionName, _>("abc/".to_string()).is_err());
        assert!(parse_table_ref::<TableNameDto, CollectionName, _>("/abc".to_string()).is_err());
        assert!(parse_table_ref::<TableNameDto, CollectionName, _>("@/a".to_string()).is_err());

        assert!(parse_table_ref::<TableNameDto, CollectionName, _>("abc".to_string()).is_ok());
        assert!(parse_table_ref::<TableNameDto, CollectionName, _>("xyz/abc".to_string()).is_ok());
    }

    #[test]
    fn test_parse_versioned_table_ref() {
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(" abc".to_string())
                .is_err()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>("abc ".to_string())
                .is_err()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>("abc/abc ".to_string())
                .is_err()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(" abc/abc".to_string())
                .is_err()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>("abc/abc@".to_string())
                .is_err()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>("@abc".to_string())
                .is_err()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(
                "abc/abc@HEAD..HEAD,HEAD".to_string()
            )
            .is_err()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(
                "abc/abc@HEAD..HEAD..HEAD".to_string()
            )
            .is_err()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(
                "abc/abc@HEAD~".to_string()
            )
            .is_err()
        );

        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>("abc".to_string()).is_ok()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>("xyz/abc".to_string())
                .is_ok()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(
                "xyz/abc@HEAD".to_string()
            )
            .is_ok()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(
                "xyz/abc@HEAD^^".to_string()
            )
            .is_ok()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(
                "xyz/abc@HEAD^,HEAD".to_string()
            )
            .is_ok()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(
                "xyz/abc@HEAD^..HEAD".to_string()
            )
            .is_ok()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(
                "xyz/abc@HEAD~1".to_string()
            )
            .is_ok()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(
                "xyz/abc@HEAD~10,HEAD".to_string()
            )
            .is_ok()
        );
        assert!(
            parse_versioned_table_ref::<TableNameDto, CollectionName, _>(
                "xyz/abc@HEAD~10..HEAD".to_string()
            )
            .is_ok()
        );
    }

    #[test]
    fn test_parse_version() {
        let version = parse_version("HEAD").unwrap();
        assert_eq!(version, Version::Head(0));
        let version = parse_version("HEAD^").unwrap();
        assert_eq!(version, Version::Head(-1));
        let version = parse_version("HEAD~1").unwrap();
        assert_eq!(version, Version::Head(-1));
        assert!(parse_version("HEAD~a").is_err());
        let version = parse_version("INITIAL").unwrap();
        assert_eq!(version, Version::Initial(0));
        let version = parse_version("INITIAL^").unwrap();
        assert_eq!(version, Version::Initial(1));
        let version = parse_version("INITIAL~1").unwrap();
        assert_eq!(version, Version::Initial(1));
        assert!(parse_version("INITIAL~a").is_err());
        let version = parse_version(DV).unwrap();
        assert_eq!(version, Version::Fixed(dv()));
        let version = parse_version("DV20240101-0000000123").unwrap();
        assert_eq!(version, Version::Fixed(dv()));
        assert!(parse_version("A".repeat(26)).is_err());
        assert!(parse_version("xx20240101-1").is_err());
    }

    #[test]
    fn test_parse_versions() {
        let versions = parse_versions("HEAD").unwrap();
        assert_eq!(versions, Versions::Single(Version::Head(0)));
        let versions = parse_versions("HEAD^").unwrap();
        assert_eq!(versions, Versions::Single(Version::Head(-1)));
        let versions = parse_versions("HEAD~1").unwrap();
        assert_eq!(versions, Versions::Single(Version::Head(-1)));
        let versions = parse_versions("HEAD~1,HEAD").unwrap();
        assert_eq!(
            versions,
            Versions::List(vec![Version::Head(-1), Version::Head(0)])
        );
        let versions = parse_versions("HEAD~1..HEAD").unwrap();
        assert_eq!(
            versions,
            Versions::Range(Version::Head(-1), Version::Head(0))
        );

        let versions = parse_versions("INITIAL").unwrap();
        assert_eq!(versions, Versions::Single(Version::Initial(0)));
        let versions = parse_versions("INITIAL^").unwrap();
        assert_eq!(versions, Versions::Single(Version::Initial(1)));
        let versions = parse_versions("INITIAL~1").unwrap();
        assert_eq!(versions, Versions::Single(Version::Initial(1)));
        let versions = parse_versions("INITIAL~1,INITIAL").unwrap();
        assert_eq!(
            versions,
            Versions::List(vec![Version::Initial(1), Version::Initial(0)])
        );
        let versions = parse_versions("INITIAL~1..INITIAL").unwrap();
        assert_eq!(
            versions,
            Versions::Range(Version::Initial(1), Version::Initial(0))
        );

        let versions = parse_versions("INITIAL~1,HEAD").unwrap();
        assert_eq!(
            versions,
            Versions::List(vec![Version::Initial(1), Version::Head(0)])
        );
        let versions = parse_versions("INITIAL~1..HEAD").unwrap();
        assert_eq!(
            versions,
            Versions::Range(Version::Initial(1), Version::Head(0))
        );
        let versions = parse_versions("HEAD~1,INITIAL").unwrap();
        assert_eq!(
            versions,
            Versions::List(vec![Version::Head(-1), Version::Initial(0)])
        );
        let versions = parse_versions("HEAD~1..INITIAL").unwrap();
        assert_eq!(
            versions,
            Versions::Range(Version::Head(-1), Version::Initial(0))
        );

        let versions = parse_versions(DV).unwrap();
        assert_eq!(versions, Versions::Single(Version::Fixed(dv())));
        let versions = parse_versions(format!("{DV},HEAD~2")).unwrap();
        assert_eq!(
            versions,
            Versions::List(vec![Version::Fixed(dv()), Version::Head(-2)])
        );
        let versions = parse_versions(format!("HEAD~2,{DV}")).unwrap();
        assert_eq!(
            versions,
            Versions::List(vec![Version::Head(-2), Version::Fixed(dv())])
        );
        let versions = parse_versions(format!("{DV},INITIAL~2")).unwrap();
        assert_eq!(
            versions,
            Versions::List(vec![Version::Fixed(dv()), Version::Initial(2)])
        );
        let versions = parse_versions(format!("INITIAL~2,{DV}")).unwrap();
        assert_eq!(
            versions,
            Versions::List(vec![Version::Initial(2), Version::Fixed(dv())])
        );
        let versions = parse_versions(format!("{DV}..{DV}")).unwrap();
        assert_eq!(
            versions,
            Versions::Range(Version::Fixed(dv()), Version::Fixed(dv()))
        );

        assert!(parse_versions("HEAD~a").is_err());
        assert!(parse_version("A".repeat(26)).is_err());
    }

    #[test]
    fn test_parse_new_versions() {
        let batch = |n| Some(NonZeroU32::new(n).unwrap());
        for (text, from, batch, display) in [
            ("NEW".to_string(), None, None, "NEW".to_string()),
            ("NEW:5".to_string(), None, batch(5), "NEW:5".to_string()),
            (
                format!("{DV}..NEW"),
                Some(NewFrom::Fixed(dv())),
                None,
                format!("{}..NEW", dv()),
            ),
            (
                format!("{DV}..NEW:2"),
                Some(NewFrom::Fixed(dv())),
                batch(2),
                format!("{}..NEW:2", dv()),
            ),
            (
                "INITIAL..NEW".to_string(),
                Some(NewFrom::Initial(0)),
                None,
                "INITIAL..NEW".to_string(),
            ),
            (
                "INITIAL^^..NEW".to_string(),
                Some(NewFrom::Initial(2)),
                None,
                "INITIAL~2..NEW".to_string(),
            ),
            (
                "INITIAL~3..NEW:1".to_string(),
                Some(NewFrom::Initial(3)),
                batch(1),
                "INITIAL~3..NEW:1".to_string(),
            ),
            (
                "NEW:9999999".to_string(),
                None,
                batch(9999999),
                "NEW:9999999".to_string(),
            ),
        ] {
            let versions = parse_versions(&text).unwrap();
            assert_eq!(versions, Versions::New { from, batch }, "{text}");
            assert_eq!(versions.to_string(), display);
            assert_eq!(parse_versions(versions.to_string()).unwrap(), versions);
            assert!(versions.is_multiple());
        }
    }

    #[test]
    fn test_parse_invalid_versions() {
        for versions in [
            "xNEWy".to_string(),
            "NEWS".to_string(),
            "NEW..HEAD".to_string(),
            "HEAD..NEW".to_string(),
            "HEAD~2..NEW".to_string(),
            "HEAD^..NEW".to_string(),
            "NEW,HEAD".to_string(),
            "NEW:0".to_string(),
            "NEW:".to_string(),
            "NEW:01".to_string(),
            "NEW:-1".to_string(),
            "NEW:12345678".to_string(),
            "NEW:2:3".to_string(),
            "NEW:2..HEAD".to_string(),
            "HEAD:2".to_string(),
            "INITIAL~2:2".to_string(),
            "INITIAL~..NEW".to_string(),
            "NEW..NEW".to_string(),
            format!("{DV}~2..NEW"),
            format!("{DV}^..NEW"),
            format!("{DV}..INITIAL..NEW"),
            format!("NEW..{DV}"),
            format!("{DV}..NEW..HEAD"),
            format!("{DV}.NEW"),
            "xx20240101-1..NEW".to_string(),
            "dv20249999-1..NEW".to_string(),
            "HEADxxHEAD".to_string(),
            "INITIALabHEAD".to_string(),
        ] {
            assert!(
                parse_versions(&versions).is_err(),
                "{versions} must not parse"
            );
        }
    }

    #[test]
    fn test_parse_valid_versioned_table_refs() {
        let valid_table_with_id = format!("collection/table@{DV}");
        let valid_tables = vec![
            "table",
            "collection/table",
            "table@HEAD",
            "collection/table@HEAD",
            "table@HEAD",
            "collection/table@HEAD",
            "collection/table@HEAD^",
            "collection/table@HEAD~1",
            "collection/table@HEAD^^^^,HEAD^,HEAD",
            "collection/table@HEAD^^..HEAD",
            "collection/table@INITIAL",
            "table@INITIAL",
            "collection/table@INITIAL",
            "collection/table@INITIAL^",
            "collection/table@INITIAL~1",
            "collection/table@INITIAL^^^^,INITIAL^,INITIAL",
            "collection/table@INITIAL^^..INITIAL",
            "collection/table@HEAD^^^^,INITIAL^,INITIAL",
            "collection/table@INITIAL^^..HEAD",
            "collection/table@INITIAL^^^^,HEAD^,INITIAL",
            "collection/table@INITIAL^^..HEAD",
            "collection/table@NEW",
            "collection/table@NEW:3",
            "collection/table@INITIAL~2..NEW:3",
            valid_table_with_id.as_str(),
        ];
        valid_tables.into_iter().for_each(|table| {
            let parsed =
                parse_versioned_table_ref::<TableNameDto, CollectionName, _>(table).unwrap();
            println!("{} -> {} - {}", table, parsed, parsed.versions);
        });
    }

    #[test]
    fn test_parse_valid_table_refs() {
        let valid_tables = vec!["table", "collection/table"];
        valid_tables.into_iter().for_each(|table| {
            let parsed =
                parse_table_ref::<TableNameDto, CollectionName, _>(table.to_string()).unwrap();
            println!("{table} -> {parsed}");
        });
    }

    #[test]
    fn test_parse_invalid_table_refs() {
        let invalid_table_refs = vec![
            "/table",
            "table/",
            "/table/",
            "collection//",
            "collection//table",
            "collection//table/",
            "collection/table/table/",
            "table@head",
            "table@initial",
            "collection/table@HEAD-1",
            "collection/table@INITIAL-1",
            "collection/table@01234567890123456789012",
            // Valid versioned, invalid refs
            "table@HEAD",
            "collection/table@HEAD",
            "table@HEAD",
            "collection/table@HEAD",
            "collection/table@HEAD^",
            "collection/table@HEAD~1",
            "collection/table@HEAD^^^^,HEAD^,HEAD",
            "collection/table@HEAD^^..HEAD",
            "table@INITIAL",
            "collection/table@INITIAL",
            "table@INITIAL",
            "collection/table@INITIAL",
            "collection/table@INITIAL^",
            "collection/table@INITIAL~1",
            "collection/table@INITIAL^^^^,INITIAL^,INITIAL",
            "collection/table@INITIAL^^..INITIAL",
            "collection/table@NEW^",
            "collection/table@NEW..HEAD^",
        ];
        invalid_table_refs.into_iter().for_each(|table| {
            let parsed = parse_table_ref::<TableNameDto, CollectionName, _>(table);
            assert!(parsed.is_err());
        });
    }
}
