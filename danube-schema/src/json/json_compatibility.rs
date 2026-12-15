//! JSON Schema compatibility over a defined subset of keywords.
//!
//! Everything reduces to one question, "is every document valid under schema A also
//! valid under schema B?" (`A ⊆ B`):
//! - Backward (new reads old data): `old ⊆ new`
//! - Forward (old reads new data): `new ⊆ old`
//! - Full: both
//!
//! Content model: objects are open unless `additionalProperties: false`. A property
//! declared only by the wider schema is assumed absent from documents written under
//! the narrower open schema, so adding an optional property is compatible.
//!
//! Supported: `type` (including type arrays), `enum`, `const`, `properties`,
//! `required`, `additionalProperties`, `items` (single schema), local `$ref`
//! (`#`, `#/definitions/..`, `#/$defs/..`), and the numeric/length bounds below.
//! Annotation keywords are ignored. Any other keyword whose value differs between
//! the two schemas is reported as an unsupported construct: conservative by design.

use crate::metadata::{CompatibilityResult, JsonSchemaDefinition};
use crate::types::CompatibilityMode;
use anyhow::{anyhow, Result};
use serde_json::{Map, Value};
use std::collections::{BTreeSet, HashSet};
use std::sync::LazyLock;

/// An empty object schema: accepts anything. Used where a side has no keywords.
static EMPTY: LazyLock<Map<String, Value>> = LazyLock::new(Map::new);

/// Keywords that never change which documents are valid.
const ANNOTATIONS: &[&str] = &[
    "title",
    "description",
    "$comment",
    "$schema",
    "$id",
    "examples",
    "default",
    "deprecated",
    "readOnly",
    "writeOnly",
    // Containers of reusable subschemas, compared through `$ref`.
    "definitions",
    "$defs",
];

/// Keywords compared structurally by this checker.
const STRUCTURAL: &[&str] = &[
    "type",
    "enum",
    "const",
    "properties",
    "required",
    "additionalProperties",
    "items",
    "$ref",
];

/// Lower bounds: the wider schema's bound must be <= the narrower one's.
const LOWER_BOUNDS: &[&str] = &[
    "minimum",
    "exclusiveMinimum",
    "minLength",
    "minItems",
    "minProperties",
];

/// Upper bounds: the wider schema's bound must be >= the narrower one's.
const UPPER_BOUNDS: &[&str] = &[
    "maximum",
    "exclusiveMaximum",
    "maxLength",
    "maxItems",
    "maxProperties",
];

/// Constraints that must be identical when the wider schema sets them.
const EXACT: &[&str] = &["pattern", "format", "multipleOf", "uniqueItems"];

#[derive(Debug, Default)]
pub struct JsonCompatibilityChecker;

impl JsonCompatibilityChecker {
    pub fn new() -> Self {
        Self
    }

    pub fn check(
        &self,
        old: &JsonSchemaDefinition,
        new: &JsonSchemaDefinition,
        mode: CompatibilityMode,
    ) -> Result<CompatibilityResult> {
        let old: Value = serde_json::from_str(&old.raw_schema)
            .map_err(|e| anyhow!("stored JSON schema does not parse: {}", e))?;
        let new: Value = serde_json::from_str(&new.raw_schema)
            .map_err(|e| anyhow!("new JSON schema does not parse: {}", e))?;

        let mut errors = Vec::new();
        if matches!(mode, CompatibilityMode::Backward | CompatibilityMode::Full) {
            Subset::new("backward", ("old", &old), ("new", &new)).run(&mut errors);
        }
        if matches!(mode, CompatibilityMode::Forward | CompatibilityMode::Full) {
            Subset::new("forward", ("new", &new), ("old", &old)).run(&mut errors);
        }
        Ok(if errors.is_empty() {
            CompatibilityResult::compatible()
        } else {
            CompatibilityResult::incompatible(errors)
        })
    }
}

/// One `narrow ⊆ wide` check over two whole schemas.
struct Subset<'a> {
    label: &'static str,
    narrow_name: &'static str,
    wide_name: &'static str,
    narrow_root: &'a Value,
    wide_root: &'a Value,
    /// `$ref` pairs already being compared, to stop on recursive schemas.
    in_progress: HashSet<(String, String)>,
}

impl<'a> Subset<'a> {
    fn new(
        label: &'static str,
        narrow: (&'static str, &'a Value),
        wide: (&'static str, &'a Value),
    ) -> Self {
        Self {
            label,
            narrow_name: narrow.0,
            narrow_root: narrow.1,
            wide_name: wide.0,
            wide_root: wide.1,
            in_progress: HashSet::new(),
        }
    }

    fn run(mut self, errors: &mut Vec<String>) {
        let (narrow, wide) = (self.narrow_root, self.wide_root);
        self.subset(narrow, wide, "", errors);
    }

    fn fail(&self, errors: &mut Vec<String>, path: &str, msg: String) {
        let at = if path.is_empty() { "/" } else { path };
        errors.push(format!("{} incompatible at {}: {}", self.label, at, msg));
    }

    /// Every document valid under `narrow` must be valid under `wide`.
    fn subset(&mut self, narrow: &'a Value, wide: &'a Value, path: &str, errors: &mut Vec<String>) {
        // Follow local references first, guarding against recursion.
        let narrow_ref = ref_of(narrow);
        let wide_ref = ref_of(wide);
        if narrow_ref.is_some() || wide_ref.is_some() {
            let key = (
                narrow_ref.unwrap_or_default().to_string(),
                wide_ref.unwrap_or_default().to_string(),
            );
            if !self.in_progress.insert(key.clone()) {
                return;
            }
            let n = match self.resolve(narrow, self.narrow_root, self.narrow_name, path, errors) {
                Some(v) => v,
                None => return,
            };
            let w = match self.resolve(wide, self.wide_root, self.wide_name, path, errors) {
                Some(v) => v,
                None => return,
            };
            self.subset_resolved(n, w, path, errors);
            self.in_progress.remove(&key);
            return;
        }
        self.subset_resolved(narrow, wide, path, errors);
    }

    fn resolve(
        &self,
        schema: &'a Value,
        root: &'a Value,
        name: &str,
        path: &str,
        errors: &mut Vec<String>,
    ) -> Option<&'a Value> {
        let Some(reference) = ref_of(schema) else {
            return Some(schema);
        };
        let target = reference
            .strip_prefix('#')
            .and_then(|pointer| root.pointer(pointer));
        if target.is_none() {
            self.fail(
                errors,
                path,
                format!(
                    "unsupported construct '$ref' ({}) in the {} schema: only local references are compared",
                    reference, name
                ),
            );
        }
        target
    }

    fn subset_resolved(
        &mut self,
        narrow: &'a Value,
        wide: &'a Value,
        path: &str,
        errors: &mut Vec<String>,
    ) {
        // Boolean schemas: `true` accepts everything, `false` nothing.
        if narrow == &Value::Bool(false) || wide == &Value::Bool(true) {
            return;
        }
        let narrow_obj = narrow.as_object().unwrap_or(&EMPTY);
        let wide_obj = match wide {
            Value::Bool(false) => {
                self.fail(
                    errors,
                    path,
                    format!("the {} schema rejects every document", self.wide_name),
                );
                return;
            }
            Value::Object(o) => o,
            _ => return,
        };

        self.check_unsupported(narrow_obj, wide_obj, path, errors);
        self.check_types(narrow_obj, wide_obj, path, errors);
        self.check_enum(narrow_obj, wide_obj, path, errors);
        self.check_bounds(narrow_obj, wide_obj, path, errors);
        self.check_object(narrow_obj, wide_obj, path, errors);
        self.check_items(narrow_obj, wide_obj, path, errors);
    }

    fn check_unsupported(
        &self,
        narrow: &Map<String, Value>,
        wide: &Map<String, Value>,
        path: &str,
        errors: &mut Vec<String>,
    ) {
        let keys: BTreeSet<&String> = narrow.keys().chain(wide.keys()).collect();
        for key in keys {
            let k = key.as_str();
            let known = ANNOTATIONS.contains(&k)
                || STRUCTURAL.contains(&k)
                || LOWER_BOUNDS.contains(&k)
                || UPPER_BOUNDS.contains(&k)
                || EXACT.contains(&k);
            if !known && narrow.get(k) != wide.get(k) {
                self.fail(
                    errors,
                    path,
                    format!(
                        "unsupported construct '{}' changed; use compatibility mode none",
                        k
                    ),
                );
            }
        }
    }

    fn check_types(
        &self,
        narrow: &Map<String, Value>,
        wide: &Map<String, Value>,
        path: &str,
        errors: &mut Vec<String>,
    ) {
        let Some(wide_types) = types_of(wide) else {
            return;
        };
        let Some(narrow_types) = types_of(narrow) else {
            self.fail(
                errors,
                path,
                format!(
                    "the {} schema allows any type, the {} schema only {}",
                    self.narrow_name,
                    self.wide_name,
                    list(&wide_types)
                ),
            );
            return;
        };
        let missing: BTreeSet<String> = narrow_types
            .iter()
            .filter(|t| {
                !(wide_types.contains(*t)
                    || (t.as_str() == "integer" && wide_types.contains("number")))
            })
            .cloned()
            .collect();
        if !missing.is_empty() {
            self.fail(
                errors,
                path,
                format!(
                    "type {} of the {} schema is not accepted by the {} schema ({})",
                    list(&missing),
                    self.narrow_name,
                    self.wide_name,
                    list(&wide_types)
                ),
            );
        }
    }

    fn check_enum(
        &self,
        narrow: &Map<String, Value>,
        wide: &Map<String, Value>,
        path: &str,
        errors: &mut Vec<String>,
    ) {
        let Some(wide_values) = enum_of(wide) else {
            return;
        };
        let Some(narrow_values) = enum_of(narrow) else {
            self.fail(
                errors,
                path,
                format!(
                    "the {} schema restricts values to an enum, the {} schema does not",
                    self.wide_name, self.narrow_name
                ),
            );
            return;
        };
        let missing: Vec<String> = narrow_values
            .iter()
            .filter(|v| !wide_values.contains(v))
            .map(|v| v.to_string())
            .collect();
        if !missing.is_empty() {
            self.fail(
                errors,
                path,
                format!(
                    "enum values [{}] of the {} schema are not accepted by the {} schema",
                    missing.join(", "),
                    self.narrow_name,
                    self.wide_name
                ),
            );
        }
    }

    fn check_bounds(
        &self,
        narrow: &Map<String, Value>,
        wide: &Map<String, Value>,
        path: &str,
        errors: &mut Vec<String>,
    ) {
        let bound = |m: &Map<String, Value>, k: &str| m.get(k).and_then(Value::as_f64);
        for k in LOWER_BOUNDS {
            if let Some(w) = bound(wide, k) {
                match bound(narrow, k) {
                    Some(n) if n >= w => {}
                    n => self.fail(errors, path, self.bound_msg(k, n, w)),
                }
            }
        }
        for k in UPPER_BOUNDS {
            if let Some(w) = bound(wide, k) {
                match bound(narrow, k) {
                    Some(n) if n <= w => {}
                    n => self.fail(errors, path, self.bound_msg(k, n, w)),
                }
            }
        }
        for k in EXACT {
            if let Some(w) = wide.get(*k) {
                if narrow.get(*k) != Some(w) {
                    self.fail(
                        errors,
                        path,
                        format!(
                            "'{}' {} in the {} schema is not guaranteed by the {} schema",
                            k, w, self.wide_name, self.narrow_name
                        ),
                    );
                }
            }
        }
    }

    fn bound_msg(&self, keyword: &str, narrow: Option<f64>, wide: f64) -> String {
        match narrow {
            Some(n) => format!(
                "'{}' tightened from {} ({} schema) to {} ({} schema)",
                keyword, n, self.narrow_name, wide, self.wide_name
            ),
            None => format!(
                "'{}' {} added by the {} schema",
                keyword, wide, self.wide_name
            ),
        }
    }

    fn check_object(
        &mut self,
        narrow: &'a Map<String, Value>,
        wide: &'a Map<String, Value>,
        path: &str,
        errors: &mut Vec<String>,
    ) {
        let narrow_props = narrow
            .get("properties")
            .and_then(Value::as_object)
            .unwrap_or(&EMPTY);
        let wide_props = wide
            .get("properties")
            .and_then(Value::as_object)
            .unwrap_or(&EMPTY);
        let narrow_extra = narrow.get("additionalProperties");
        let wide_extra = wide.get("additionalProperties");

        // Required fields of the wider schema must be required by the narrower one.
        let narrow_required = required_of(narrow);
        for field in required_of(wide) {
            if !narrow_required.contains(&field) {
                let how = if narrow_props.contains_key(&field) {
                    "optional"
                } else {
                    "absent"
                };
                self.fail(
                    errors,
                    path,
                    format!(
                        "field '{}' is required by the {} schema but {} in the {} schema",
                        field, self.wide_name, how, self.narrow_name
                    ),
                );
            }
        }

        // Properties declared on both sides, or only by the narrower schema.
        for (name, narrow_prop) in narrow_props {
            let child = format!("{}/properties/{}", path, name);
            match wide_props.get(name) {
                Some(wide_prop) => self.subset(narrow_prop, wide_prop, &child, errors),
                None => match wide_extra {
                    Some(Value::Bool(false)) => self.fail(
                        errors,
                        &child,
                        format!(
                            "property '{}' is allowed by the {} schema but rejected by the {} schema (additionalProperties: false)",
                            name, self.narrow_name, self.wide_name
                        ),
                    ),
                    Some(extra @ Value::Object(_)) => self.subset(narrow_prop, extra, &child, errors),
                    _ => {}
                },
            }
        }

        // Properties only the wider schema declares: documents of the narrower schema
        // carry them only through its additionalProperties.
        if let Some(extra @ Value::Object(_)) = narrow_extra {
            for (name, wide_prop) in wide_props {
                if !narrow_props.contains_key(name) {
                    let child = format!("{}/properties/{}", path, name);
                    self.subset(extra, wide_prop, &child, errors);
                }
            }
        }

        // Extra properties.
        match (narrow_extra, wide_extra) {
            (Some(Value::Bool(false)), _) | (_, None) | (_, Some(Value::Bool(true))) => {}
            (_, Some(Value::Bool(false))) => self.fail(
                errors,
                path,
                format!(
                    "the {} schema closes additionalProperties, the {} schema allows extra properties",
                    self.wide_name, self.narrow_name
                ),
            ),
            (Some(n @ Value::Object(_)), Some(w)) => {
                let child = format!("{}/additionalProperties", path);
                self.subset(n, w, &child, errors);
            }
            (_, Some(_)) => self.fail(
                errors,
                path,
                format!(
                    "the {} schema constrains additionalProperties, the {} schema does not",
                    self.wide_name, self.narrow_name
                ),
            ),
        }
    }

    fn check_items(
        &mut self,
        narrow: &'a Map<String, Value>,
        wide: &'a Map<String, Value>,
        path: &str,
        errors: &mut Vec<String>,
    ) {
        static ANY: Value = Value::Bool(true);
        let narrow_items = narrow.get("items");
        let wide_items = wide.get("items");
        if wide_items.is_none() {
            return;
        }
        if narrow_items.is_some_and(Value::is_array) || wide_items.is_some_and(Value::is_array) {
            if narrow_items != wide_items {
                self.fail(
                    errors,
                    path,
                    "unsupported construct 'items' (tuple form) changed; use compatibility mode none"
                        .to_string(),
                );
            }
            return;
        }
        let child = format!("{}/items", path);
        self.subset(
            narrow_items.unwrap_or(&ANY),
            wide_items.unwrap_or(&ANY),
            &child,
            errors,
        );
    }
}

fn ref_of(schema: &Value) -> Option<&str> {
    schema.get("$ref").and_then(Value::as_str)
}

/// Declared types, or the types of `enum`/`const` values when `type` is absent.
fn types_of(schema: &Map<String, Value>) -> Option<BTreeSet<String>> {
    match schema.get("type") {
        Some(Value::String(t)) => return Some(BTreeSet::from([t.clone()])),
        Some(Value::Array(ts)) => {
            return Some(
                ts.iter()
                    .filter_map(|t| t.as_str().map(String::from))
                    .collect(),
            )
        }
        _ => {}
    }
    enum_of(schema).map(|values| values.iter().map(json_type).collect())
}

fn enum_of(schema: &Map<String, Value>) -> Option<Vec<Value>> {
    if let Some(Value::Array(values)) = schema.get("enum") {
        return Some(values.clone());
    }
    schema.get("const").map(|v| vec![v.clone()])
}

fn required_of(schema: &Map<String, Value>) -> Vec<String> {
    schema
        .get("required")
        .and_then(Value::as_array)
        .map(|r| {
            r.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

fn json_type(value: &Value) -> String {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) if n.is_i64() || n.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
    .to_string()
}

fn list(types: &BTreeSet<String>) -> String {
    let items: Vec<&str> = types.iter().map(String::as_str).collect();
    format!("[{}]", items.join(", "))
}

#[cfg(test)]
#[path = "json_compatibility_test.rs"]
mod tests;
