//
// Copyright 2026 Tabsdata Inc.
//

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use strum::AsRefStr;

use crate::base::error::upgrade::UpgradeError;

pub const SPEC_SCHEMA: u32 = 1;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Spec {
    pub schema: u32,
    #[serde(default)]
    pub assets: BTreeMap<String, Group>,
    #[serde(default)]
    pub configs: BTreeMap<String, Group>,
    #[serde(default)]
    pub pods: BTreeMap<String, Group>,
    #[serde(default, skip_serializing_if = "Resolved::is_empty")]
    pub resolved: Resolved,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resolved {
    #[serde(default)]
    pub configs: BTreeMap<String, Group>,
}

impl Resolved {
    pub fn is_empty(&self) -> bool {
        self.configs.is_empty()
    }
}

pub type Group = BTreeMap<String, Action>;

#[derive(Clone, Debug, Deserialize)]
struct Probe {
    #[serde(default)]
    changes: Option<serde_yaml::Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, AsRefStr)]
#[serde(tag = "action", rename_all = "lowercase")]
#[strum(serialize_all = "lowercase")]
pub enum Action {
    Retain(Bare),
    Create(Bare),
    Replace(Bare),
    Delete(Bare),
    Merge(Bare),
    Modify { changes: Vec<Operation> },
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bare {}

impl Action {
    pub fn writes_content(&self) -> bool {
        matches!(self, Self::Create(_) | Self::Replace(_) | Self::Merge(_))
    }

    pub fn changes(&self) -> &[Operation] {
        match self {
            Self::Modify { changes } => changes,
            Self::Retain(_)
            | Self::Create(_)
            | Self::Replace(_)
            | Self::Delete(_)
            | Self::Merge(_) => &[],
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Operation {
    ModifyLeafValueIf(ModifyLeafValueIf),
    ModifyTextIf(ModifyTextIf),
    InsertSiblingIfExisting(InsertSiblingIfExisting),
    InsertChildIfMissing(InsertChildIfMissing),
    NestChildrenIfFlat(NestChildrenIfFlat),
    DeriveItemIfMissing(DeriveItemIfMissing),
    DeriveSiblingIfExisting(DeriveSiblingIfExisting),
    RemoveLeafIf(RemoveLeafIf),
    CopyChildIfMissing(CopyChildIfMissing),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModifyTextIf {
    pub pattern: String,
    pub replacement: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModifyLeafValueIf {
    pub leaf: String,
    #[serde(default)]
    pub from: serde_yaml::Value,
    #[serde(default)]
    pub to: serde_yaml::Value,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Placement {
    Before,
    #[default]
    After,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Scope {
    #[default]
    Addressed,
    Everywhere,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NestChildrenIfFlat {
    pub leaf: String,
    pub under: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InsertChildIfMissing {
    pub leaf: String,
    pub child: String,
    #[serde(default)]
    pub value: serde_yaml::Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InsertSiblingIfExisting {
    pub leaf: String,
    pub sibling: String,
    #[serde(default)]
    pub value: serde_yaml::Value,
    #[serde(default)]
    pub placement: Placement,
    #[serde(default)]
    pub scope: Scope,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeriveItemIfMissing {
    pub leaf: String,
    pub pattern: String,
    pub item: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeriveSiblingIfExisting {
    pub leaf: String,
    pub pattern: String,
    pub sibling: String,
    #[serde(default)]
    pub value: serde_yaml::Value,
    #[serde(default)]
    pub placement: Placement,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveLeafIf {
    pub leaf: String,
}

/// Gives the mapping at `leaf` the child `child`, holding what another file
/// of the same family holds at `from.leaf`. For a value an instance settled
/// when it was created: the template's placeholder for it can no longer be
/// resolved, but the instance still holds its value where `from` says.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopyChildIfMissing {
    pub leaf: String,
    pub child: String,
    pub from: LeafSource,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeafSource {
    pub file: String,
    pub leaf: String,
}

impl Spec {
    pub fn families(&self) -> [(&'static str, &BTreeMap<String, Group>); 3] {
        [
            ("assets", &self.assets),
            ("configs", &self.configs),
            ("pods", &self.pods),
        ]
    }
}

pub fn deserialize_spec(version: &str, yaml: &str) -> Result<Spec, UpgradeError> {
    let spec: Spec = serde_yaml::from_str(yaml).map_err(|error| UpgradeError::SpecParseFailed {
        version: version.to_owned(),
        cause: error.to_string(),
    })?;
    validate(version, &spec, yaml)?;
    Ok(spec)
}

fn validate(version: &str, spec: &Spec, yaml: &str) -> Result<(), UpgradeError> {
    if spec.schema != SPEC_SCHEMA {
        return Err(UpgradeError::SpecSchemaUnsupported {
            version: version.to_owned(),
            found: spec.schema,
            supported: SPEC_SCHEMA,
        });
    }
    let raw: serde_yaml::Value =
        serde_yaml::from_str(yaml).map_err(|error| UpgradeError::SpecParseFailed {
            version: version.to_owned(),
            cause: error.to_string(),
        })?;
    for (family, groups) in spec.families() {
        for (file, group) in groups {
            for (variant, action) in group {
                let carries = raw
                    .get(family)
                    .and_then(|value| value.get(file))
                    .and_then(|value| value.get(variant))
                    .and_then(|value| serde_yaml::from_value::<Probe>(value.clone()).ok())
                    .is_some_and(|probe| probe.changes.is_some());
                if carries && !matches!(action, Action::Modify { .. }) {
                    return Err(UpgradeError::SpecChangesUnexpected {
                        version: version.to_owned(),
                        entry: format!("{family}/{file}/{variant}"),
                    });
                }
            }
        }
    }
    for (file, group) in &spec.resolved.configs {
        for (variant, action) in group {
            if !matches!(action, Action::Modify { .. } | Action::Retain(_)) {
                return Err(UpgradeError::ResolvedActionUnsupported {
                    version: version.to_owned(),
                    entry: format!("resolved/configs/{file}/{variant}"),
                    action: action.as_ref().to_owned(),
                });
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
