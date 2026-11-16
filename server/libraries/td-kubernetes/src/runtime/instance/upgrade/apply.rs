//
// Copyright 2026 Tabsdata Inc.
//

use std::collections::BTreeMap;
use std::path::Path;

use chrono::Utc;
use regex::Regex;
use tracing::{info, warn};

use crate::base::constants::{FOREIGN_ASSETS, Family, KPROFILE_ASSETS_FAMILY};
use crate::base::error::upgrade::UpgradeError;
use crate::base::naming::{id_from_file, to_kube_resource_name};
use crate::core::system::exit::CommandResult;
use crate::kube::api::entity::configmap::upsert_configmap;
use crate::kube::context::KubeContext;
use crate::runtime::instance::manifest::Manifest;
use crate::runtime::instance::profile::resolve_foreign_path;
use crate::runtime::instance::upgrade::catalog::read_content;
use crate::runtime::instance::upgrade::plan::Step;
use crate::runtime::instance::upgrade::spec::{
    Action, CopyChildIfMissing, DeriveItemIfMissing, DeriveSiblingIfExisting, InsertChildIfMissing,
    InsertSiblingIfExisting, ModifyLeafValueIf, ModifyTextIf, NestChildrenIfFlat, Operation,
    Placement, RemoveLeafIf, Scope,
};
use crate::runtime::instance::upgrade::store::Store;

const EVERY_ITEM: &str = "[*]";

/// The files a step's changes copy from, by name, as the store holds them.
pub(super) type Sources = BTreeMap<String, String>;

pub struct Outcome {
    pub applied: usize,
    pub stamped: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Applied {
    Stamped(bool),
    Dropped,
}

impl Applied {
    pub fn changed(&self) -> bool {
        match self {
            Self::Stamped(touched) => *touched,
            Self::Dropped => true,
        }
    }
}

pub async fn apply_step(
    store: &dyn Store,
    root: &Path,
    version: &str,
    step: &Step,
) -> CommandResult<Applied> {
    match &step.action {
        Action::Retain(_) => Ok(Applied::Stamped(false)),
        Action::Create(_) | Action::Replace(_) => {
            let content = read_content(root, version, step.folder, &step.variant)?;
            store.write(step, content).await?;
            Ok(Applied::Stamped(true))
        }
        Action::Merge(_) => Err(UpgradeError::MergeNotImplemented {
            version: version.to_owned(),
            entry: step.entry.clone(),
        }
        .into()),
        Action::Delete(_) => {
            store.remove(step).await?;
            Ok(Applied::Dropped)
        }
        Action::Modify { changes } => {
            let Some(current) = store.read(step).await? else {
                return Err(UpgradeError::ModifyTargetMissing {
                    version: version.to_owned(),
                    entry: step.entry.clone(),
                    configmap: store.locate(step)?,
                }
                .into());
            };
            let sources = sources_of(store, step, changes).await?;
            let (content, touched) = modify(version, &step.entry, &current, changes, &sources)?;
            store.write(step, content).await?;
            Ok(Applied::Stamped(touched))
        }
    }
}

async fn sources_of(
    store: &dyn Store,
    step: &Step,
    changes: &[Operation],
) -> CommandResult<Sources> {
    let mut sources = Sources::new();
    for change in changes {
        let Operation::CopyChildIfMissing(copy) = change else {
            continue;
        };
        let file = &copy.from.file;
        if sources.contains_key(file) {
            continue;
        }
        let content = match store.read(&step.beside(file, false)).await? {
            Some(content) => Some(content),
            None => store.read(&step.beside(file, true)).await?,
        };
        if let Some(content) = content {
            sources.insert(file.clone(), content);
        }
    }
    Ok(sources)
}

pub async fn apply_foreign_assets(
    context: &KubeContext,
    version: &str,
    manifest: &mut Manifest,
    verbose: bool,
) -> CommandResult<usize> {
    let family = &KPROFILE_ASSETS_FAMILY;
    let mut applied = 0;
    for foreign in FOREIGN_ASSETS {
        let file = foreign.asset();
        let source = resolve_foreign_path(*foreign, verbose)?;
        let content = std::fs::read_to_string(&source).map_err(|error| {
            UpgradeError::ForeignAssetReadFailed {
                path: source.display().to_string(),
                cause: error.to_string(),
            }
        })?;
        let name = to_kube_resource_name(family.scope, id_from_file(file), family.kind, file)?;
        write_configmap(context, &name, file, content, family, version).await?;
        manifest.stamp_entry(
            &format!("{}/{file}", family.folder),
            version,
            Utc::now(),
            true,
        );
        applied += 1;
        info!(
            "  {}/{file} -> applied from {}",
            family.folder,
            source.display()
        );
    }
    Ok(applied)
}

async fn write_configmap(
    context: &KubeContext,
    name: &str,
    file: &str,
    content: String,
    family: &'static Family,
    version: &str,
) -> CommandResult {
    let mut data = BTreeMap::new();
    data.insert(file.to_owned(), content);
    upsert_configmap(
        context,
        name,
        data,
        BTreeMap::new(),
        BTreeMap::new(),
        None,
        Some(family.kind),
        Some(version),
    )
    .await?;
    Ok(())
}

pub(super) fn modify(
    version: &str,
    entry: &str,
    current: &str,
    changes: &[Operation],
    sources: &Sources,
) -> CommandResult<(String, bool)> {
    let mut text = current.to_owned();
    let mut touched = false;
    for change in changes {
        let (rewritten, hit) = change.replace(version, entry, &text, sources)?;
        text = rewritten;
        touched |= hit;
    }
    Ok((text, touched))
}

impl Operation {
    fn replace(
        &self,
        version: &str,
        entry: &str,
        current: &str,
        sources: &Sources,
    ) -> CommandResult<(String, bool)> {
        match self {
            Self::ModifyTextIf(operation) => operation.replace(version, entry, current),
            Self::ModifyLeafValueIf(operation) => operation.replace(version, entry, current),
            Self::InsertSiblingIfExisting(operation) => operation.replace(version, entry, current),
            Self::InsertChildIfMissing(operation) => operation.replace(version, entry, current),
            Self::NestChildrenIfFlat(operation) => operation.replace(version, entry, current),
            Self::DeriveItemIfMissing(operation) => operation.replace(version, entry, current),
            Self::DeriveSiblingIfExisting(operation) => operation.replace(version, entry, current),
            Self::RemoveLeafIf(operation) => operation.replace(version, entry, current),
            Self::CopyChildIfMissing(operation) => {
                operation.replace(version, entry, current, sources)
            }
        }
    }
}

fn parse_document(version: &str, entry: &str, current: &str) -> CommandResult<serde_yaml::Value> {
    Ok(
        serde_yaml::from_str(current).map_err(|error| UpgradeError::ModifyParseFailed {
            version: version.to_owned(),
            entry: entry.to_owned(),
            cause: error.to_string(),
        })?,
    )
}

fn render_document(
    version: &str,
    entry: &str,
    document: &serde_yaml::Value,
) -> CommandResult<String> {
    Ok(
        serde_yaml::to_string(document).map_err(|error| UpgradeError::ModifyRenderFailed {
            version: version.to_owned(),
            entry: entry.to_owned(),
            cause: error.to_string(),
        })?,
    )
}

fn compile_pattern(version: &str, entry: &str, pattern: &str) -> CommandResult<Regex> {
    Ok(
        Regex::new(pattern).map_err(|error| UpgradeError::ModifyPatternInvalid {
            version: version.to_owned(),
            entry: entry.to_owned(),
            pattern: pattern.to_owned(),
            cause: error.to_string(),
        })?,
    )
}

fn locate<'a>(
    document: &'a mut serde_yaml::Value,
    leaf: &str,
) -> Option<&'a mut serde_yaml::Value> {
    let mut cursor = document;
    for segment in split_leaf(leaf) {
        cursor = cursor.get_mut(serde_yaml::Value::from(segment.as_str()))?;
    }
    Some(cursor)
}

fn scalar_text(value: &serde_yaml::Value) -> Option<String> {
    match value {
        serde_yaml::Value::String(text) => Some(text.clone()),
        serde_yaml::Value::Number(number) => Some(number.to_string()),
        serde_yaml::Value::Bool(flag) => Some(flag.to_string()),
        _ => None,
    }
}

fn render_template(template: &str, captures: &regex::Captures) -> String {
    let reference = Regex::new(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}").expect("a valid expression");
    reference
        .replace_all(template, |found: &regex::Captures| {
            captures
                .name(&found[1])
                .map_or_else(|| found[0].to_owned(), |group| group.as_str().to_owned())
        })
        .into_owned()
}

fn render_value(value: &serde_yaml::Value, captures: &regex::Captures) -> serde_yaml::Value {
    match value {
        serde_yaml::Value::String(text) => {
            serde_yaml::Value::String(render_template(text, captures))
        }
        serde_yaml::Value::Sequence(items) => serde_yaml::Value::Sequence(
            items
                .iter()
                .map(|item| render_value(item, captures))
                .collect(),
        ),
        serde_yaml::Value::Mapping(entries) => serde_yaml::Value::Mapping(
            entries
                .iter()
                .map(|(key, item)| (key.clone(), render_value(item, captures)))
                .collect(),
        ),
        other => other.clone(),
    }
}

impl DeriveItemIfMissing {
    fn replace(&self, version: &str, entry: &str, current: &str) -> CommandResult<(String, bool)> {
        let pattern = compile_pattern(version, entry, &self.pattern)?;
        let mut document = parse_document(version, entry, current)?;
        if !self.derive(&pattern, &mut document) {
            info!(
                "Upgrade to '{version}' left '{entry}' alone; no item of '{}' matches '{}' \
                 without its derived item.",
                self.leaf, self.pattern
            );
            return Ok((current.to_owned(), false));
        }
        Ok((render_document(version, entry, &document)?, true))
    }

    fn derive(&self, pattern: &Regex, document: &mut serde_yaml::Value) -> bool {
        let Some(serde_yaml::Value::Sequence(items)) = locate(document, &self.leaf) else {
            return false;
        };
        let derived: Vec<(usize, serde_yaml::Value)> = items
            .iter()
            .enumerate()
            .filter_map(|(position, item)| {
                let text = scalar_text(item)?;
                let captures = pattern.captures(&text)?;
                Some((
                    position,
                    serde_yaml::Value::String(render_template(&self.item, &captures)),
                ))
            })
            .collect();
        let mut inserted = false;
        for (position, item) in derived.into_iter().rev() {
            if items.contains(&item) {
                continue;
            }
            items.insert(position + 1, item);
            inserted = true;
        }
        inserted
    }
}

impl DeriveSiblingIfExisting {
    fn replace(&self, version: &str, entry: &str, current: &str) -> CommandResult<(String, bool)> {
        let pattern = compile_pattern(version, entry, &self.pattern)?;
        let mut document = parse_document(version, entry, current)?;
        if !self.derive(&pattern, &mut document) {
            info!(
                "Upgrade to '{version}' left '{entry}' alone; leaf '{}' is absent, does not \
                 match '{}', or already has sibling '{}'.",
                self.leaf, self.pattern, self.sibling
            );
            return Ok((current.to_owned(), false));
        }
        Ok((render_document(version, entry, &document)?, true))
    }

    fn derive(&self, pattern: &Regex, document: &mut serde_yaml::Value) -> bool {
        let segments = split_leaf(&self.leaf);
        let Some((anchor, parents)) = segments.split_last() else {
            return false;
        };
        let mut cursor = document;
        for segment in parents {
            let Some(next) = cursor.get_mut(serde_yaml::Value::from(segment.as_str())) else {
                return false;
            };
            cursor = next;
        }
        let serde_yaml::Value::Mapping(holder) = cursor else {
            return false;
        };
        let anchor = serde_yaml::Value::from(anchor.as_str());
        let sibling = serde_yaml::Value::from(self.sibling.as_str());
        if holder.contains_key(&sibling) {
            return false;
        }
        let Some(text) = holder.get(&anchor).and_then(scalar_text) else {
            return false;
        };
        let Some(captures) = pattern.captures(&text) else {
            return false;
        };
        let value = render_value(&self.value, &captures);
        let mut rebuilt = serde_yaml::Mapping::with_capacity(holder.len() + 1);
        for (key, item) in holder.iter() {
            if *key == anchor && self.placement == Placement::Before {
                rebuilt.insert(sibling.clone(), value.clone());
            }
            rebuilt.insert(key.clone(), item.clone());
            if *key == anchor && self.placement == Placement::After {
                rebuilt.insert(sibling.clone(), value.clone());
            }
        }
        *holder = rebuilt;
        true
    }
}

impl CopyChildIfMissing {
    fn replace(
        &self,
        version: &str,
        entry: &str,
        current: &str,
        sources: &Sources,
    ) -> CommandResult<(String, bool)> {
        let mut document = parse_document(version, entry, current)?;
        let value = match sources.get(&self.from.file) {
            Some(source) => {
                let mut source = parse_document(version, &self.from.file, source)?;
                locate(&mut source, &self.from.leaf).cloned()
            }
            None => {
                warn!(
                    "Upgrade to '{version}' cannot give '{entry}' its '{}.{}': '{}' was not \
                     found.",
                    self.leaf, self.child, self.from.file
                );
                None
            }
        };
        if !value.is_some_and(|value| self.insert(&mut document, value)) {
            info!(
                "Upgrade to '{version}' left '{entry}' alone; leaf '{}' is not a mapping or \
                 already has child '{}', or '{}' holds no '{}'.",
                self.leaf, self.child, self.from.file, self.from.leaf
            );
            return Ok((current.to_owned(), false));
        }
        Ok((render_document(version, entry, &document)?, true))
    }

    fn insert(&self, document: &mut serde_yaml::Value, value: serde_yaml::Value) -> bool {
        let Some(serde_yaml::Value::Mapping(holder)) = locate(document, &self.leaf) else {
            return false;
        };
        let child = serde_yaml::Value::from(self.child.as_str());
        if holder.contains_key(&child) {
            return false;
        }
        holder.insert(child, value);
        true
    }
}

impl RemoveLeafIf {
    fn replace(&self, version: &str, entry: &str, current: &str) -> CommandResult<(String, bool)> {
        let mut document = parse_document(version, entry, current)?;
        if !self.remove(&mut document) {
            info!(
                "Upgrade to '{version}' left '{entry}' alone; leaf '{}' is absent.",
                self.leaf
            );
            return Ok((current.to_owned(), false));
        }
        Ok((render_document(version, entry, &document)?, true))
    }

    fn remove(&self, document: &mut serde_yaml::Value) -> bool {
        let segments = split_leaf(&self.leaf);
        let Some((last, parents)) = segments.split_last() else {
            return false;
        };
        let mut cursor = document;
        for segment in parents {
            let Some(next) = cursor.get_mut(serde_yaml::Value::from(segment.as_str())) else {
                return false;
            };
            cursor = next;
        }
        let serde_yaml::Value::Mapping(holder) = cursor else {
            return false;
        };
        holder
            .remove(serde_yaml::Value::from(last.as_str()))
            .is_some()
    }
}

impl NestChildrenIfFlat {
    fn replace(&self, version: &str, entry: &str, current: &str) -> CommandResult<(String, bool)> {
        let mut document: serde_yaml::Value =
            serde_yaml::from_str(current).map_err(|error| UpgradeError::ModifyParseFailed {
                version: version.to_owned(),
                entry: entry.to_owned(),
                cause: error.to_string(),
            })?;
        if !self.nest(&mut document) {
            info!(
                "Upgrade to '{version}' left '{entry}' alone; leaf '{}' is absent or no longer \
                 holds a flat block.",
                self.leaf
            );
            return Ok((current.to_owned(), false));
        }
        let rendered =
            serde_yaml::to_string(&document).map_err(|error| UpgradeError::ModifyRenderFailed {
                version: version.to_owned(),
                entry: entry.to_owned(),
                cause: error.to_string(),
            })?;
        Ok((rendered, true))
    }

    fn nest(&self, document: &mut serde_yaml::Value) -> bool {
        let mut cursor = document;
        for segment in split_leaf(&self.leaf) {
            let Some(next) = cursor.get_mut(serde_yaml::Value::from(segment.as_str())) else {
                return false;
            };
            cursor = next;
        }
        let serde_yaml::Value::Mapping(holder) = cursor else {
            return false;
        };
        let flat = holder
            .values()
            .all(|value| !value.is_mapping() && !value.is_sequence());
        if holder.is_empty() || !flat {
            return false;
        }
        let children = std::mem::take(holder);
        holder.insert(
            serde_yaml::Value::from(self.under.as_str()),
            serde_yaml::Value::Mapping(children),
        );
        true
    }
}

impl InsertChildIfMissing {
    fn replace(&self, version: &str, entry: &str, current: &str) -> CommandResult<(String, bool)> {
        let mut document: serde_yaml::Value =
            serde_yaml::from_str(current).map_err(|error| UpgradeError::ModifyParseFailed {
                version: version.to_owned(),
                entry: entry.to_owned(),
                cause: error.to_string(),
            })?;
        if !self.insert(&mut document) {
            info!(
                "Upgrade to '{version}' left '{entry}' alone; leaf '{}' already has child '{}' \
                 or does not hold a mapping.",
                self.leaf, self.child
            );
            return Ok((current.to_owned(), false));
        }
        let rendered =
            serde_yaml::to_string(&document).map_err(|error| UpgradeError::ModifyRenderFailed {
                version: version.to_owned(),
                entry: entry.to_owned(),
                cause: error.to_string(),
            })?;
        Ok((rendered, true))
    }

    fn insert(&self, document: &mut serde_yaml::Value) -> bool {
        self.insert_below(document, &split_leaf(&self.leaf))
    }

    fn insert_below(&self, cursor: &mut serde_yaml::Value, segments: &[String]) -> bool {
        let Some((segment, rest)) = segments.split_first() else {
            return self.insert_child(cursor);
        };
        if cursor.is_null() {
            *cursor = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
        }
        let serde_yaml::Value::Mapping(holder) = cursor else {
            return false;
        };
        match segment.strip_suffix(EVERY_ITEM) {
            Some(name) => {
                let Some(serde_yaml::Value::Sequence(items)) =
                    holder.get_mut(serde_yaml::Value::from(name))
                else {
                    return false;
                };
                let mut inserted = false;
                for item in items {
                    inserted |= self.insert_below(item, rest);
                }
                inserted
            }
            None => {
                let key = serde_yaml::Value::from(segment.as_str());
                let child = holder.entry(key).or_insert(serde_yaml::Value::Null);
                self.insert_below(child, rest)
            }
        }
    }

    fn insert_child(&self, cursor: &mut serde_yaml::Value) -> bool {
        if cursor.is_null() {
            *cursor = serde_yaml::Value::Mapping(serde_yaml::Mapping::new());
        }
        let serde_yaml::Value::Mapping(holder) = cursor else {
            return false;
        };
        let child = serde_yaml::Value::from(self.child.as_str());
        if holder.contains_key(&child) {
            return false;
        }
        holder.insert(child, self.value.clone());
        true
    }
}

impl InsertSiblingIfExisting {
    fn replace(&self, version: &str, entry: &str, current: &str) -> CommandResult<(String, bool)> {
        let mut document: serde_yaml::Value =
            serde_yaml::from_str(current).map_err(|error| UpgradeError::ModifyParseFailed {
                version: version.to_owned(),
                entry: entry.to_owned(),
                cause: error.to_string(),
            })?;
        if !self.insert(&mut document) {
            info!(
                "Upgrade to '{version}' left '{entry}' alone; leaf '{}' is absent or already has \
                 sibling '{}'.",
                self.leaf, self.sibling
            );
            return Ok((current.to_owned(), false));
        }
        let rendered =
            serde_yaml::to_string(&document).map_err(|error| UpgradeError::ModifyRenderFailed {
                version: version.to_owned(),
                entry: entry.to_owned(),
                cause: error.to_string(),
            })?;
        Ok((rendered, true))
    }

    fn insert(&self, document: &mut serde_yaml::Value) -> bool {
        let segments = split_leaf(&self.leaf);
        let Some((anchor, parents)) = segments.split_last() else {
            return false;
        };
        let anchor = serde_yaml::Value::from(anchor.as_str());
        match self.scope {
            Scope::Addressed => {
                let mut cursor = document;
                for segment in parents {
                    let Some(next) = cursor.get_mut(serde_yaml::Value::from(segment.as_str()))
                    else {
                        return false;
                    };
                    cursor = next;
                }
                self.beside(cursor, &anchor)
            }
            Scope::Everywhere => self.beside_everywhere(document, &anchor),
        }
    }

    fn beside_everywhere(&self, node: &mut serde_yaml::Value, anchor: &serde_yaml::Value) -> bool {
        let mut inserted = self.beside(node, anchor);
        match node {
            serde_yaml::Value::Mapping(holder) => {
                for (_, value) in holder.iter_mut() {
                    inserted |= self.beside_everywhere(value, anchor);
                }
            }
            serde_yaml::Value::Sequence(items) => {
                for item in items.iter_mut() {
                    inserted |= self.beside_everywhere(item, anchor);
                }
            }
            _ => {}
        }
        inserted
    }

    fn beside(&self, node: &mut serde_yaml::Value, anchor: &serde_yaml::Value) -> bool {
        let sibling = serde_yaml::Value::from(self.sibling.as_str());
        let serde_yaml::Value::Mapping(holder) = node else {
            return false;
        };
        if !holder.contains_key(anchor) || holder.contains_key(&sibling) {
            return false;
        }
        let mut rebuilt = serde_yaml::Mapping::with_capacity(holder.len() + 1);
        for (key, value) in holder.iter() {
            if key == anchor && self.placement == Placement::Before {
                rebuilt.insert(sibling.clone(), self.value.clone());
            }
            rebuilt.insert(key.clone(), value.clone());
            if key == anchor && self.placement == Placement::After {
                rebuilt.insert(sibling.clone(), self.value.clone());
            }
        }
        *holder = rebuilt;
        true
    }
}

impl ModifyTextIf {
    fn replace(&self, version: &str, entry: &str, current: &str) -> CommandResult<(String, bool)> {
        let expression = format!(
            "{}{}{}",
            boundary("before", self.before.as_deref()),
            self.pattern,
            boundary("after", self.after.as_deref())
        );
        let pattern =
            Regex::new(&expression).map_err(|error| UpgradeError::ModifyPatternInvalid {
                version: version.to_owned(),
                entry: entry.to_owned(),
                pattern: expression.clone(),
                cause: error.to_string(),
            })?;
        if !pattern.is_match(current) {
            info!(
                "Upgrade to '{version}' left '{entry}' alone; the pattern '{expression}' matched \
                 nothing."
            );
            return Ok((current.to_owned(), false));
        }
        let mut replacement = String::new();
        if self.before.is_some() {
            replacement.push_str("${before}");
        }
        replacement.push_str(&self.replacement.replace('$', "$$"));
        if self.after.is_some() {
            replacement.push_str("${after}");
        }
        Ok((
            pattern
                .replace_all(current, replacement.as_str())
                .into_owned(),
            true,
        ))
    }
}

impl ModifyLeafValueIf {
    fn replace(&self, version: &str, entry: &str, current: &str) -> CommandResult<(String, bool)> {
        let mut document: serde_yaml::Value =
            serde_yaml::from_str(current).map_err(|error| UpgradeError::ModifyParseFailed {
                version: version.to_owned(),
                entry: entry.to_owned(),
                cause: error.to_string(),
            })?;
        if !self.assign(&mut document) {
            info!(
                "Upgrade to '{version}' left '{entry}' leaf '{}' alone; it does not hold the \
                 expected value.",
                self.leaf
            );
            return Ok((current.to_owned(), false));
        }
        let rendered =
            serde_yaml::to_string(&document).map_err(|error| UpgradeError::ModifyRenderFailed {
                version: version.to_owned(),
                entry: entry.to_owned(),
                cause: error.to_string(),
            })?;
        Ok((rendered, true))
    }

    fn assign(&self, document: &mut serde_yaml::Value) -> bool {
        let mut cursor = document;
        let segments = split_leaf(&self.leaf);
        let mut walking = segments.iter().peekable();
        while let Some(segment) = walking.next() {
            let key = serde_yaml::Value::from(segment.as_str());
            if walking.peek().is_none() {
                let Some(slot) = cursor.get_mut(&key) else {
                    return false;
                };
                if *slot != self.from {
                    return false;
                }
                *slot = self.to.clone();
                return true;
            }
            let Some(next) = cursor.get_mut(&key) else {
                return false;
            };
            cursor = next;
        }
        false
    }
}

fn boundary(name: &str, expression: Option<&str>) -> String {
    match expression {
        Some(expression) => format!("(?<{name}>{expression})"),
        None => String::new(),
    }
}

fn split_leaf(leaf: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    for character in leaf.chars() {
        match character {
            '"' => quoted = !quoted,
            '.' if !quoted => segments.push(std::mem::take(&mut current)),
            _ => current.push(character),
        }
    }
    segments.push(current);
    segments
}

#[cfg(test)]
mod tests;
