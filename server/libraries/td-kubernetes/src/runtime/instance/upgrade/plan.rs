//
// Copyright 2026 Tabsdata Inc.
//

use std::collections::BTreeMap;

use crate::base::constants::{
    Family, KPROFILE_ASSETS_FAMILY, KPROFILE_CONFIGS_FAMILY, KPROFILE_PODS_FAMILY,
    SCHEMA_SOURCE_EXTENSION,
};
use crate::runtime::instance::profile::bundle::{
    Axis, ParsedFileName, parse_filename, pick_winner,
};
use crate::runtime::instance::upgrade::spec::{Action, Bare, Group, Spec};

#[derive(Clone, Debug, PartialEq)]
pub struct Step {
    pub entry: String,
    pub folder: &'static str,
    pub file: String,
    pub variant: String,
    pub action: Action,
}

impl Step {
    /// The step of `file`, another file of this one's family, in the variant
    /// that carries this one's tokens, or in none when `plain`.
    pub fn beside(&self, file: &str, plain: bool) -> Step {
        let own = parse_filename(&self.variant);
        let variant = match file.strip_suffix(own.extensions.as_str()) {
            Some(stem) if !plain && !own.tokens.is_empty() => {
                format!("{stem}_{}{}", own.tokens.join("_"), own.extensions)
            }
            _ => file.to_owned(),
        };
        Step {
            entry: format!("{}/{file}", self.folder),
            folder: self.folder,
            file: file.to_owned(),
            variant,
            action: Action::Retain(Bare {}),
        }
    }
}

pub fn plan(spec: &Spec, axes: &[Axis], preferred: &[&'static str]) -> Vec<Step> {
    let mut configs = spec.configs.clone();
    configs.extend(spec.resolved.configs.clone());
    let families: [(&'static Family, &BTreeMap<String, Group>); 3] = [
        (&KPROFILE_ASSETS_FAMILY, &spec.assets),
        (&KPROFILE_CONFIGS_FAMILY, &configs),
        (&KPROFILE_PODS_FAMILY, &spec.pods),
    ];
    let mut steps = Vec::new();
    for (family, groups) in families {
        for (file, group) in groups {
            if family.folder == KPROFILE_CONFIGS_FAMILY.folder
                && file.ends_with(SCHEMA_SOURCE_EXTENSION)
            {
                continue;
            }
            let names: Vec<&String> = group.keys().collect();
            let candidates: Vec<ParsedFileName> = names
                .iter()
                .map(|variant| parse_filename(variant))
                .collect();
            let Some(winner) = pick_winner(&candidates, axes, preferred) else {
                continue;
            };
            let name = names[winner].clone();
            steps.push(Step {
                entry: format!("{}/{file}", family.folder),
                folder: family.folder,
                file: file.clone(),
                action: group[&name].clone(),
                variant: name,
            });
        }
    }
    steps
}

#[cfg(test)]
mod tests;
