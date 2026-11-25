//
// Copyright 2026 Tabsdata Inc.
//

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::HashMap;

use serde_yaml::{Mapping, Value};

use crate::base::constants::YAML_NULL;
use crate::base::error::gateway::ResolverError;
use crate::runtime::gateway::resolver::kind::{PlaceholderKind, Substitution};
use crate::runtime::gateway::resolver::placeholder::{SystemValues, resolver_for};
use crate::runtime::gateway::resolver::schema::Schema;
use crate::runtime::gateway::resolver::walker::{
    LiteralOrigin, PATH_SEPARATOR, Phase, Placeholder, ResolveContext, SecretEntry,
    contains_placeholder, parse_bare_placeholder, placeholder_occurrences, splice_placeholders,
};

const REDACTED_VALUE: &str = "<hidden>";

#[derive(Debug)]
pub(super) struct ResolveOutcome {
    pub rendered: String,
    pub secrets: Vec<SecretEntry>,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_config_file(
    file: &str,
    template: &str,
    init: &str,
    system: &SystemValues,
    auto: &HashMap<String, String>,
    vault: &RefCell<HashMap<String, String>>,
    literals: &RefCell<HashMap<String, LiteralOrigin>>,
    values: &RefCell<HashMap<String, String>>,
    schema: Option<&Schema>,
) -> Result<ResolveOutcome, ResolverError> {
    let template_value: Value =
        serde_yaml::from_str(template).map_err(|cause| ResolverError::ParseFailed {
            path: file.to_owned(),
            cause: cause.to_string(),
        })?;
    let init_value: Value =
        serde_yaml::from_str(init).map_err(|cause| ResolverError::ParseFailed {
            path: file.to_owned(),
            cause: cause.to_string(),
        })?;

    let mut session = ResolveSession {
        file,
        system,
        auto,
        vault,
        literals,
        secrets: Vec::new(),
        values,
        schema,
    };
    let mut path: Vec<String> = Vec::new();
    let rendered_value = session.resolve_node(&template_value, &init_value, &mut path)?;

    let rendered = if rendered_value.is_null() {
        String::new()
    } else {
        serde_yaml::to_string(&rendered_value).map_err(|cause| ResolverError::ParseFailed {
            path: file.to_owned(),
            cause: cause.to_string(),
        })?
    };
    Ok(ResolveOutcome {
        rendered,
        secrets: session.secrets,
    })
}

struct ResolveSession<'a> {
    file: &'a str,
    system: &'a SystemValues,
    auto: &'a HashMap<String, String>,
    vault: &'a RefCell<HashMap<String, String>>,
    literals: &'a RefCell<HashMap<String, LiteralOrigin>>,
    secrets: Vec<SecretEntry>,
    values: &'a RefCell<HashMap<String, String>>,
    schema: Option<&'a Schema>,
}

impl ResolveSession<'_> {
    fn displayed(&self, path: &[String]) -> String {
        format!("{}:{}", self.file, path.join(PATH_SEPARATOR))
    }

    fn resolve_node(
        &mut self,
        template: &Value,
        init: &Value,
        path: &mut Vec<String>,
    ) -> Result<Value, ResolverError> {
        match template {
            Value::String(template_text) => self.resolve_scalar(template_text, init, path),
            Value::Mapping(template_map) => {
                let Value::Mapping(init_map) = init else {
                    return Err(self.structure_mismatch(path));
                };
                if self.schema.is_some_and(|schema| schema.open_at(path)) {
                    self.resolve_open_mapping(template_map, init_map, path)
                } else {
                    self.resolve_closed_mapping(template_map, init_map, path)
                }
            }
            Value::Sequence(template_items) => {
                let Value::Sequence(init_items) = init else {
                    return Err(self.structure_mismatch(path));
                };
                let schema_reaches = self
                    .schema
                    .is_some_and(|schema| schema.could_match_prefix(path));
                if is_keyed_map_sequence(template_items, schema_reaches) {
                    self.resolve_keyed_sequence(template_items, init_items, path)
                } else {
                    if template_items.len() != init_items.len() {
                        return Err(self.structure_mismatch(path));
                    }
                    let mut rendered = Vec::with_capacity(template_items.len());
                    for (index, (template_item, init_item)) in
                        template_items.iter().zip(init_items).enumerate()
                    {
                        path.push(index.to_string());
                        let rendered_item = self.resolve_node(template_item, init_item, path)?;
                        path.pop();
                        rendered.push(rendered_item);
                    }
                    Ok(Value::Sequence(rendered))
                }
            }
            _ => Ok(init.clone()),
        }
    }

    fn resolve_closed_mapping(
        &mut self,
        template_map: &Mapping,
        init_map: &Mapping,
        path: &mut Vec<String>,
    ) -> Result<Value, ResolverError> {
        // An empty mapping is a slot for keys the user chooses, such as
        // node selectors or service account annotations.
        if template_map.is_empty() {
            return Ok(Value::Mapping(init_map.clone()));
        }
        self.refuse_unknown_keys(template_map, init_map, path)?;
        let mut rendered = Mapping::new();
        let omittable = self.schema.is_some_and(|schema| schema.optional_at(path));
        for (key, template_child) in template_map {
            let segment = scalar_key(key);
            let Some(init_child) = init_map.get(key) else {
                if omittable {
                    continue;
                }
                return Err(self.structure_mismatch_at(path, &segment));
            };
            path.push(segment);
            let rendered_child = self.resolve_node(template_child, init_child, path)?;
            path.pop();
            rendered.insert(key.clone(), rendered_child);
        }
        Ok(Value::Mapping(rendered))
    }

    fn refuse_unknown_keys(
        &self,
        template_map: &Mapping,
        init_map: &Mapping,
        path: &[String],
    ) -> Result<(), ResolverError> {
        let unknown: Vec<String> = init_map
            .keys()
            .filter(|key| !template_map.contains_key(*key))
            .map(|key| format!("'{}'", scalar_key(key)))
            .collect();
        if unknown.is_empty() {
            return Ok(());
        }
        Err(ResolverError::UnknownConfigKeys {
            path: if path.is_empty() {
                self.file.to_owned()
            } else {
                self.displayed(path)
            },
            keys: unknown.join(", "),
        })
    }

    fn resolve_open_mapping(
        &mut self,
        template_map: &Mapping,
        init_map: &Mapping,
        path: &mut Vec<String>,
    ) -> Result<Value, ResolverError> {
        let mut rendered = Mapping::new();
        for (key, init_child) in init_map {
            path.push(scalar_key(key));
            let template_child = match template_map.get(key) {
                Some(template_child) => template_child.clone(),
                None => self.added_template(init_child, path),
            };
            let rendered_child = self.resolve_node(&template_child, init_child, path)?;
            path.pop();
            rendered.insert(key.clone(), rendered_child);
        }
        Ok(Value::Mapping(rendered))
    }

    fn added_template(&self, init: &Value, path: &[String]) -> Value {
        let mut template = init.clone();
        if let Some(schema) = self.schema {
            schema.rewrite_secrets_at(&mut template, path);
        }
        template
    }

    fn resolve_keyed_sequence(
        &mut self,
        template_items: &[Value],
        init_items: &[Value],
        path: &mut Vec<String>,
    ) -> Result<Value, ResolverError> {
        let displayed_path = self.displayed(path);
        let first_template =
            template_items
                .first()
                .ok_or_else(|| ResolverError::SequenceEmptyItem {
                    path: displayed_path.clone(),
                    item_index: 0,
                })?;
        let shape_key =
            first_key(first_template).ok_or_else(|| ResolverError::SequenceEmptyItem {
                path: displayed_path.clone(),
                item_index: 0,
            })?;

        let mut templates_by_identity: HashMap<String, &Value> =
            HashMap::with_capacity(template_items.len());
        for (item_index, template_item) in template_items.iter().enumerate() {
            let identity = item_identity(template_item, &shape_key, &displayed_path, item_index)?;
            templates_by_identity.insert(identity, template_item);
        }

        let mut seen: HashMap<String, usize> = HashMap::with_capacity(init_items.len());
        let mut rendered = Vec::with_capacity(init_items.len());
        for (item_index, init_item) in init_items.iter().enumerate() {
            let identity = item_identity(init_item, &shape_key, &displayed_path, item_index)?;
            if let Some(prior_index) = seen.get(&identity) {
                return Err(ResolverError::SequenceDuplicateFirstValues {
                    path: displayed_path.clone(),
                    value: identity,
                    first_index: *prior_index,
                    second_index: item_index,
                });
            }
            seen.insert(identity.clone(), item_index);

            let template_item = templates_by_identity
                .get(&identity)
                .copied()
                .unwrap_or(first_template);

            path.push(identity);
            let rendered_item = self.resolve_node(template_item, init_item, path)?;
            path.pop();
            rendered.push(rendered_item);
        }
        Ok(Value::Sequence(rendered))
    }

    fn resolve_scalar(
        &mut self,
        template_text: &str,
        init: &Value,
        path: &mut [String],
    ) -> Result<Value, ResolverError> {
        if !contains_placeholder(template_text) {
            return Ok(init.clone());
        }
        match parse_bare_placeholder(template_text) {
            Some(placeholder) => self.resolve_bare(&placeholder, init, path),
            None => self.resolve_embedded(template_text, init, path),
        }
    }

    fn resolve_bare(
        &mut self,
        placeholder: &Placeholder,
        init: &Value,
        path: &[String],
    ) -> Result<Value, ResolverError> {
        let displayed_path = self.displayed(path);
        let resolver = resolver_for(&placeholder.kind, &displayed_path)?;
        let kind = resolver.kind();
        let init_text = scalar_text(init, &displayed_path)?;
        let init_text = init_text.as_deref();

        match kind.behavior() {
            Substitution::Fixed => {
                self.expect_verbatim(placeholder, init_text, &displayed_path)?;
                let rendered = self.fixed_value(placeholder, kind, path, &displayed_path)?;
                self.record_value(placeholder, &displayed_path, &rendered)?;
                Ok(scalar_value(rendered))
            }
            Substitution::Inlined => {
                let context = self.context(placeholder, init_text, path);
                let resolution = resolver.resolve(&context)?;
                self.record_value(placeholder, &displayed_path, &resolution.rendered)?;
                Ok(scalar_value(resolution.rendered))
            }
            Substitution::Retained => {
                let supplied = self.supplied_secret(placeholder, init_text, path)?;
                let context = self.context(placeholder, supplied.as_deref(), path);
                let resolution = resolver.resolve(&context)?;
                if let Some(secret) = resolution.secret {
                    self.record_value_as(placeholder, &displayed_path, &secret.value, true)?;
                    self.secrets.push(secret);
                }
                Ok(Value::String(resolution.rendered))
            }
        }
    }

    fn supplied_secret(
        &mut self,
        placeholder: &Placeholder,
        init_text: Option<&str>,
        path: &[String],
    ) -> Result<Option<String>, ResolverError> {
        match init_text {
            Some(text) if text != placeholder.token() && contains_placeholder(text) => {
                self.resolve_secret_value(text, path).map(Some)
            }
            other => Ok(other.map(str::to_owned)),
        }
    }

    fn resolve_secret_value(
        &mut self,
        text: &str,
        path: &[String],
    ) -> Result<String, ResolverError> {
        let displayed_path = self.displayed(path);
        for placeholder in placeholder_occurrences(text) {
            let kind = resolver_for(&placeholder.kind, &displayed_path)?.kind();
            if kind.behavior() != Substitution::Fixed || kind.phase() != Phase::Creation {
                return Err(ResolverError::SecretValuePlaceholderUnsupported {
                    path: displayed_path,
                    token: placeholder.token(),
                });
            }
        }
        splice_placeholders(text, |_, placeholder| {
            let kind = resolver_for(&placeholder.kind, &displayed_path)?.kind();
            self.fixed_value(placeholder, kind, path, &displayed_path)
        })
    }

    fn resolve_embedded(
        &mut self,
        template_text: &str,
        init: &Value,
        path: &[String],
    ) -> Result<Value, ResolverError> {
        let displayed_path = self.displayed(path);
        for placeholder in placeholder_occurrences(template_text) {
            let resolver = resolver_for(&placeholder.kind, &displayed_path)?;
            if resolver.kind().behavior() != Substitution::Fixed {
                return Err(ResolverError::EmbeddedRetainedPlaceholder {
                    path: displayed_path,
                    token: placeholder.token(),
                });
            }
        }
        let init_text = scalar_text(init, &displayed_path)?;
        let init_text = init_text.as_deref();
        self.expect_verbatim_text(template_text, init_text, &displayed_path)?;

        let rendered = splice_placeholders(template_text, |_, placeholder| {
            let resolver = resolver_for(&placeholder.kind, &displayed_path)?;
            let kind = resolver.kind();
            self.fixed_value(placeholder, kind, path, &displayed_path)
        })?;
        Ok(Value::String(rendered))
    }

    fn fixed_value(
        &mut self,
        placeholder: &Placeholder,
        kind: PlaceholderKind,
        path: &[String],
        displayed_path: &str,
    ) -> Result<String, ResolverError> {
        match kind.phase() {
            Phase::Creation => {
                let context = self.context(placeholder, None, path);
                let resolver = resolver_for(&placeholder.kind, displayed_path)?;
                Ok(resolver.resolve(&context)?.rendered)
            }
            Phase::Execution => Ok(placeholder.token()),
        }
    }

    fn context<'b>(
        &'b self,
        placeholder: &'b Placeholder,
        init_text: Option<&'b str>,
        path: &'b [String],
    ) -> ResolveContext<'b> {
        let auto_value = placeholder
            .category
            .as_deref()
            .and_then(|category| self.auto.get(category))
            .map(String::as_str);
        ResolveContext {
            file: self.file,
            path,
            occurrence: 0,
            placeholder,
            init_value: init_text,
            auto_value,
            vault: self.vault,
            literals: self.literals,
            system: self.system,
        }
    }

    fn expect_verbatim(
        &self,
        placeholder: &Placeholder,
        init_text: Option<&str>,
        path: &str,
    ) -> Result<(), ResolverError> {
        self.expect_verbatim_text(&placeholder.token(), init_text, path)
    }

    fn expect_verbatim_text(
        &self,
        expected: &str,
        init_text: Option<&str>,
        path: &str,
    ) -> Result<(), ResolverError> {
        match init_text {
            Some(text) if text == expected => Ok(()),
            Some(text) => Err(ResolverError::NonEditablePlaceholderModified {
                path: path.to_owned(),
                expected: expected.to_owned(),
                found: text.to_owned(),
            }),
            None => Err(ResolverError::NonEditablePlaceholderModified {
                path: path.to_owned(),
                expected: expected.to_owned(),
                found: String::new(),
            }),
        }
    }

    fn record_value(
        &mut self,
        placeholder: &Placeholder,
        path: &str,
        rendered: &str,
    ) -> Result<(), ResolverError> {
        self.record_value_as(placeholder, path, rendered, false)
    }

    fn record_value_as(
        &mut self,
        placeholder: &Placeholder,
        path: &str,
        rendered: &str,
        redact: bool,
    ) -> Result<(), ResolverError> {
        let Some(identity) = qualified_identity(placeholder) else {
            return Ok(());
        };
        let mut values = self.values.borrow_mut();
        let shown = |value: &str| {
            if redact {
                REDACTED_VALUE.to_owned()
            } else {
                value.to_owned()
            }
        };
        match values.get(&identity) {
            Some(existing) if existing == rendered => Ok(()),
            Some(existing) => Err(ResolverError::DivergingPlaceholderValue {
                identity,
                path: path.to_owned(),
                first: shown(existing),
                second: shown(rendered),
            }),
            None => {
                values.insert(identity, rendered.to_owned());
                Ok(())
            }
        }
    }

    fn structure_mismatch(&self, path: &[String]) -> ResolverError {
        ResolverError::StructureMismatch {
            path: self.displayed(path),
        }
    }

    fn structure_mismatch_at(&self, path: &[String], segment: &str) -> ResolverError {
        let mut full = path.to_vec();
        full.push(segment.to_owned());
        ResolverError::StructureMismatch {
            path: full.join(PATH_SEPARATOR),
        }
    }
}

fn is_keyed_map_sequence(template_items: &[Value], schema_reaches: bool) -> bool {
    !template_items.is_empty()
        && template_items
            .iter()
            .all(|item| matches!(item, Value::Mapping(_)))
        && template_items.iter().all(first_value_is_scalar)
        && (schema_reaches || template_items.iter().any(node_contains_placeholder))
}

fn first_value_is_scalar(item: &Value) -> bool {
    match item {
        Value::Mapping(map) => matches!(
            map.iter().next(),
            Some((_, Value::String(_) | Value::Number(_) | Value::Bool(_)))
        ),
        _ => false,
    }
}

fn item_identity(
    item: &Value,
    shape_key: &str,
    path: &str,
    item_index: usize,
) -> Result<String, ResolverError> {
    let Value::Mapping(map) = item else {
        return Err(ResolverError::SequenceMixedItems {
            path: path.to_owned(),
            item_index,
        });
    };
    let (key_node, value_node) =
        map.iter()
            .next()
            .ok_or_else(|| ResolverError::SequenceEmptyItem {
                path: path.to_owned(),
                item_index,
            })?;
    let key = scalar_key(key_node);
    if key != shape_key {
        return Err(ResolverError::SequenceFirstKeyMismatch {
            path: path.to_owned(),
            first_key: shape_key.to_owned(),
            item_index,
            other_key: key,
        });
    }
    identity_value(value_node, path, item_index)
}

fn first_key(item: &Value) -> Option<String> {
    match item {
        Value::Mapping(map) => map.iter().next().map(|(key, _)| scalar_key(key)),
        _ => None,
    }
}

fn identity_value(value: &Value, path: &str, item_index: usize) -> Result<String, ResolverError> {
    match value {
        Value::String(text) if contains_placeholder(text) => {
            Err(ResolverError::PlaceholderAsIdentity {
                path: path.to_owned(),
            })
        }
        Value::String(text) => Ok(text.clone()),
        Value::Number(number) => Ok(number.to_string()),
        Value::Bool(boolean) => Ok(boolean.to_string()),
        _ => Err(ResolverError::SequenceFirstValueNonScalar {
            path: path.to_owned(),
            item_index,
        }),
    }
}

fn node_contains_placeholder(node: &Value) -> bool {
    match node {
        Value::String(text) => contains_placeholder(text),
        Value::Mapping(map) => map.values().any(node_contains_placeholder),
        Value::Sequence(items) => items.iter().any(node_contains_placeholder),
        _ => false,
    }
}

fn qualified_identity(placeholder: &Placeholder) -> Option<String> {
    placeholder
        .category
        .as_deref()
        .filter(|category| !category.is_empty())
        .map(|category| format!("{}:{}", placeholder.kind, category))
}

fn scalar_text<'a>(value: &'a Value, path: &str) -> Result<Option<Cow<'a, str>>, ResolverError> {
    match value {
        Value::String(text) => Ok(Some(Cow::Borrowed(text.as_str()))),
        Value::Number(number) => Ok(Some(Cow::Owned(number.to_string()))),
        Value::Bool(boolean) => Ok(Some(Cow::Owned(boolean.to_string()))),
        Value::Null => Ok(None),
        _ => Err(ResolverError::StructureMismatch {
            path: path.to_owned(),
        }),
    }
}

fn scalar_value(rendered: String) -> Value {
    if let Ok(integer) = rendered.parse::<i64>() {
        return Value::Number(integer.into());
    }
    if let Ok(unsigned) = rendered.parse::<u64>() {
        return Value::Number(unsigned.into());
    }
    match rendered.as_str() {
        "true" => Value::Bool(true),
        "false" => Value::Bool(false),
        YAML_NULL => Value::Null,
        _ => Value::String(rendered),
    }
}

fn scalar_key(key: &Value) -> String {
    match key {
        Value::String(text) => text.clone(),
        Value::Bool(boolean) => boolean.to_string(),
        Value::Number(number) => number.to_string(),
        other => format!("{other:?}"),
    }
}

#[cfg(test)]
mod tests;
