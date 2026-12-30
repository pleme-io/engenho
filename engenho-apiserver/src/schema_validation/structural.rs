use std::fmt;

use serde_json::{Map, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CauseReason {
    Required,
    TypeInvalid,
    NotSupported,
    Invalid,
    TooLong,
    TooMany,
    Forbidden,
    Duplicate,
}

impl CauseReason {
    #[must_use]
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Required => "FieldValueRequired",
            Self::TypeInvalid => "FieldValueTypeInvalid",
            Self::NotSupported => "FieldValueNotSupported",
            Self::Invalid => "FieldValueInvalid",
            Self::TooLong => "FieldValueTooLong",
            Self::TooMany => "FieldValueTooMany",
            Self::Forbidden => "FieldValueForbidden",
            Self::Duplicate => "FieldValueDuplicate",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldCause {
    pub field: String,
    pub reason: CauseReason,
    pub message: String,
}

impl fmt::Display for FieldCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.field, self.message)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Admission {
    pub pruned: Vec<String>,
    pub causes: Vec<FieldCause>,
}

impl Admission {
    #[must_use]
    pub fn is_admitted(&self) -> bool {
        self.causes.is_empty()
    }
}

const ROOT_KEPT: [&str; 3] = ["apiVersion", "kind", "metadata"];

#[must_use]
pub fn admit(schema: &Value, candidate: &mut Value, prior: Option<&Value>) -> Admission {
    let mut admission = Admission::default();
    prune(schema, candidate, "", true, &mut admission.pruned);
    default_and_drop_nulls(schema, candidate, true);
    validate(schema, candidate, prior, "", true, &mut admission.causes);
    if carries_rules(schema) {
        if admission.causes.is_empty() {
            admission.causes = super::rules::judge(schema, candidate, prior);
        } else {
            admission.causes.push(FieldCause {
                field: "<nil>".into(),
                reason: CauseReason::Invalid,
                message: RULES_UNCHECKED.into(),
            });
        }
    }
    admission
}

const RULES_UNCHECKED: &str = "Invalid value: null: some validation rules were not checked because the object was invalid; correct the existing errors to complete validation";

fn carries_rules(schema: &Value) -> bool {
    match schema {
        Value::Object(map) => {
            map.contains_key("x-kubernetes-validations") || map.values().any(carries_rules)
        }
        Value::Array(items) => items.iter().any(carries_rules),
        _ => false,
    }
}

#[must_use]
pub fn judge(schema: &Value, stored: &Value) -> Admission {
    let mut candidate = stored.clone();
    admit(schema, &mut candidate, None)
}

fn through_items(schema: &Value) -> &Value {
    match schema.get("items") {
        Some(items) if schema.get("type").and_then(Value::as_str) == Some("array") => items,
        _ => schema,
    }
}

#[must_use]
pub fn is_granular_map(schema: &Value, segments: &[String]) -> bool {
    let mut at = schema;
    for segment in segments {
        let next = at
            .get("properties")
            .and_then(|p| p.get(segment))
            .or_else(|| at.get("additionalProperties").filter(|a| a.is_object()));
        match next {
            Some(sub) => at = through_items(sub),
            None => return false,
        }
    }
    at.get("properties").is_none()
        && at.get("additionalProperties").is_some_and(Value::is_object)
        && at.get("x-kubernetes-map-type").and_then(Value::as_str) != Some("atomic")
}

fn flag(schema: &Map<String, Value>, key: &str) -> bool {
    schema.get(key).and_then(Value::as_bool) == Some(true)
}

pub(super) fn child(path: &str, key: &str) -> String {
    if path.is_empty() {
        key.to_string()
    } else {
        [path, ".", key].concat()
    }
}

pub(super) fn index(path: &str, i: usize) -> String {
    let mut s = String::with_capacity(path.len() + 4);
    s.push_str(path);
    s.push('[');
    s.push_str(&i.to_string());
    s.push(']');
    s
}

fn additional(schema: &Map<String, Value>) -> Additional<'_> {
    match schema.get("additionalProperties") {
        Some(sub @ Value::Object(_)) => Additional::Schema(sub),
        Some(Value::Bool(true)) => Additional::Any,
        _ => Additional::None,
    }
}

enum Additional<'a> {
    Schema(&'a Value),
    Any,
    None,
}

/// What of `value` `schema` neither declares nor lets through, by path.
#[must_use]
pub fn undeclared(schema: &Value, value: &Value) -> Vec<String> {
    let mut out = Vec::new();
    prune(schema, &mut value.clone(), "", true, &mut out);
    out
}

/// The `metadata` of an object inside another has the fields every object has.
fn prune_metadata(metadata: &mut Value, path: &str, pruned: &mut Vec<String>) {
    let unknown = crate::field_validation::undeclared_of_metadata(metadata, path);
    if let Some(said) = metadata.as_object_mut() {
        said.retain(|name, _| !unknown.contains(&child(path, name)));
    }
    pruned.extend(unknown);
}

fn prune(schema: &Value, value: &mut Value, path: &str, root: bool, pruned: &mut Vec<String>) {
    let Some(schema) = schema.as_object() else {
        return;
    };
    match value {
        Value::Object(map) => {
            let preserve = flag(schema, "x-kubernetes-preserve-unknown-fields");
            let embedded = flag(schema, "x-kubernetes-embedded-resource");
            let props = schema.get("properties").and_then(Value::as_object);
            let extra = additional(schema);
            let keys: Vec<String> = map.keys().cloned().collect();
            for key in keys {
                if (root || embedded) && ROOT_KEPT.contains(&key.as_str()) {
                    if !root && key == "metadata" {
                        prune_metadata(&mut map[&key], &child(path, &key), pruned);
                    }
                    continue;
                }
                let at = child(path, &key);
                if let Some(sub) = props.and_then(|p| p.get(&key)) {
                    if let Some(v) = map.get_mut(&key) {
                        prune(sub, v, &at, false, pruned);
                    }
                    continue;
                }
                match extra {
                    Additional::Schema(sub) => {
                        if let Some(v) = map.get_mut(&key) {
                            prune(sub, v, &at, false, pruned);
                        }
                    }
                    Additional::Any => {}
                    Additional::None if preserve => {}
                    Additional::None => {
                        map.remove(&key);
                        pruned.push(at);
                    }
                }
            }
        }
        Value::Array(items) => {
            if let Some(item_schema) = schema.get("items") {
                for (i, item) in items.iter_mut().enumerate() {
                    prune(item_schema, item, &index(path, i), false, pruned);
                }
            }
        }
        _ => {}
    }
}

fn nullable(schema: &Value) -> bool {
    schema.get("nullable").and_then(Value::as_bool) == Some(true)
}

fn settle_entry(sub: &Value, map: &mut Map<String, Value>, key: &str) {
    match map.get(key) {
        None => {
            if let Some(d) = sub.get("default") {
                map.insert(key.to_string(), d.clone());
            }
        }
        Some(Value::Null) if !nullable(sub) => match sub.get("default") {
            Some(d) => {
                map.insert(key.to_string(), d.clone());
            }
            None => {
                map.remove(key);
            }
        },
        Some(_) => {}
    }
    if let Some(v) = map.get_mut(key) {
        default_and_drop_nulls(sub, v, false);
    }
}

fn default_and_drop_nulls(schema: &Value, value: &mut Value, root: bool) {
    let Some(obj) = schema.as_object() else {
        return;
    };
    match value {
        Value::Object(map) => {
            if let Some(props) = obj.get("properties").and_then(Value::as_object) {
                for (key, sub) in props {
                    if root && ROOT_KEPT.contains(&key.as_str()) {
                        continue;
                    }
                    settle_entry(sub, map, key);
                }
            }
            if let Some(sub @ Value::Object(_)) = obj.get("additionalProperties") {
                let declared = obj.get("properties").and_then(Value::as_object);
                let keys: Vec<String> = map
                    .keys()
                    .filter(|k| declared.is_none_or(|p| !p.contains_key(*k)))
                    .filter(|k| !(root && ROOT_KEPT.contains(&k.as_str())))
                    .cloned()
                    .collect();
                for key in keys {
                    settle_entry(sub, map, &key);
                }
            }
        }
        Value::Array(items) => {
            if let Some(item_schema) = obj.get("items") {
                for item in items {
                    default_and_drop_nulls(item_schema, item, false);
                }
            }
        }
        _ => {}
    }
}

fn type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                "integer"
            } else {
                "number"
            }
        }
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn type_matches(expected: &str, value: &Value) -> bool {
    match expected {
        "number" => value.is_number(),
        "integer" => {
            value.as_i64().is_some()
                || value.as_u64().is_some()
                || value
                    .as_f64()
                    .is_some_and(|f| f.fract() == 0.0 && f.is_finite())
        }
        other => other == type_name(value),
    }
}

fn number_text(n: f64) -> String {
    if n.fract() == 0.0 && n.abs() < 1e15 {
        format!("{n:.0}")
    } else {
        n.to_string()
    }
}

fn quote(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| s.to_string())
}

fn value_text(v: &Value) -> String {
    match v {
        Value::String(s) => quote(s),
        Value::Number(n) => n
            .as_i64()
            .map(|i| i.to_string())
            .or_else(|| n.as_u64().map(|u| u.to_string()))
            .unwrap_or_else(|| number_text(n.as_f64().unwrap_or_default())),
        Value::Bool(b) => b.to_string(),
        Value::Null => "null".to_string(),
        other => other.to_string(),
    }
}

pub(super) fn shown(path: &str) -> &str {
    if path.is_empty() { "<root>" } else { path }
}

fn push(out: &mut Vec<FieldCause>, path: &str, reason: CauseReason, message: String) {
    out.push(FieldCause {
        field: shown(path).to_string(),
        reason,
        message,
    });
}

fn invalid(out: &mut Vec<FieldCause>, path: &str, value: &Value, detail: &str) {
    let message = format!(
        "Invalid value: {}: {} in body {detail}",
        value_text(value),
        shown(path)
    );
    push(out, path, CauseReason::Invalid, message);
}

fn type_invalid(out: &mut Vec<FieldCause>, path: &str, expected: &str, found: &str) {
    let found = quote(found);
    let message = format!(
        "Invalid value: {found}: {} in body must be of type {expected}: {found}",
        shown(path)
    );
    push(out, path, CauseReason::TypeInvalid, message);
}

fn num(schema: &Map<String, Value>, key: &str) -> Option<f64> {
    schema.get(key).and_then(Value::as_f64)
}

fn count(schema: &Map<String, Value>, key: &str) -> Option<usize> {
    schema
        .get(key)
        .and_then(Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
}

pub(super) fn list_map_keys(schema: &Map<String, Value>) -> Option<Vec<&str>> {
    if schema.get("x-kubernetes-list-type").and_then(Value::as_str) != Some("map") {
        return None;
    }
    schema
        .get("x-kubernetes-list-map-keys")
        .and_then(Value::as_array)
        .map(|keys| keys.iter().filter_map(Value::as_str).collect())
}

pub(super) fn correlate<'a>(
    old: Option<&'a Value>,
    item: &Value,
    keys: Option<&[&str]>,
) -> Option<&'a Value> {
    let keys = keys?;
    old?.as_array()?
        .iter()
        .find(|candidate| keys.iter().all(|k| candidate.get(*k) == item.get(*k)))
}

fn check_scalar(schema: &Map<String, Value>, value: &Value, path: &str, out: &mut Vec<FieldCause>) {
    if let Some(allowed) = schema.get("enum").and_then(Value::as_array)
        && !allowed
            .iter()
            .any(|a| a == value || numbers_equal(a, value))
    {
        let supported: Vec<String> = allowed.iter().map(value_text).collect();
        let message = format!(
            "Unsupported value: {}: supported values: {}",
            value_text(value),
            supported.join(", ")
        );
        push(out, path, CauseReason::NotSupported, message);
    }
    if let Value::String(s) = value {
        check_string(schema, s, value, path, out);
    }
    if let Some(n) = value.as_f64() {
        let exclusive_min = flag(schema, "exclusiveMinimum");
        if let Some(min) = num(schema, "minimum") {
            if exclusive_min && n <= min {
                invalid(
                    out,
                    path,
                    value,
                    &format!("should be greater than {}", number_text(min)),
                );
            } else if !exclusive_min && n < min {
                invalid(
                    out,
                    path,
                    value,
                    &format!("should be greater than or equal to {}", number_text(min)),
                );
            }
        }
        let exclusive_max = flag(schema, "exclusiveMaximum");
        if let Some(max) = num(schema, "maximum") {
            if exclusive_max && n >= max {
                invalid(
                    out,
                    path,
                    value,
                    &format!("should be less than {}", number_text(max)),
                );
            } else if !exclusive_max && n > max {
                invalid(
                    out,
                    path,
                    value,
                    &format!("should be less than or equal to {}", number_text(max)),
                );
            }
        }
        if let Some(step) = num(schema, "multipleOf")
            && step > 0.0
            && ((n / step) - (n / step).round()).abs() > f64::EPSILON * (n / step).abs().max(1.0)
        {
            invalid(
                out,
                path,
                value,
                &format!("should be a multiple of {}", number_text(step)),
            );
        }
    }
}

fn check_string(
    schema: &Map<String, Value>,
    s: &str,
    value: &Value,
    path: &str,
    out: &mut Vec<FieldCause>,
) {
    let chars = s.chars().count();
    if let Some(max) = count(schema, "maxLength")
        && chars > max
    {
        push(
            out,
            path,
            CauseReason::TooLong,
            format!("Too long: may not be more than {max} bytes"),
        );
        return;
    }
    if let Some(min) = count(schema, "minLength")
        && chars < min
    {
        invalid(
            out,
            path,
            value,
            &format!("should be at least {min} chars long"),
        );
        return;
    }
    if let Some(pattern) = schema.get("pattern").and_then(Value::as_str)
        && let Ok(re) = regex::Regex::new(pattern)
        && !re.is_match(s)
    {
        invalid(out, path, value, &format!("should match '{pattern}'"));
    }
}

fn numbers_equal(a: &Value, b: &Value) -> bool {
    matches!((a.as_f64(), b.as_f64()), (Some(x), Some(y)) if (x - y).abs() == 0.0)
}

fn validate(
    schema: &Value,
    value: &Value,
    old: Option<&Value>,
    path: &str,
    root: bool,
    out: &mut Vec<FieldCause>,
) {
    let Some(schema) = schema.as_object() else {
        return;
    };
    if old == Some(value) {
        return;
    }
    let declared = schema.get("type").and_then(Value::as_str);
    if value.is_null() {
        if !flag(schema, "nullable")
            && let Some(t) = declared
        {
            type_invalid(out, path, t, "null");
        }
        return;
    }
    if flag(schema, "x-kubernetes-int-or-string") {
        if !(type_matches("integer", value) || value.is_string()) {
            type_invalid(out, path, "integer,string", type_name(value));
            return;
        }
    } else if let Some(t) = declared
        && !type_matches(t, value)
    {
        type_invalid(out, path, t, type_name(value));
        return;
    }
    check_scalar(schema, value, path, out);
    match value {
        Value::Array(items) => {
            if let Some(min) = count(schema, "minItems")
                && items.len() < min
            {
                invalid(
                    out,
                    path,
                    &Value::from(items.len()),
                    &format!("should have at least {min} items"),
                );
            }
            if let Some(max) = count(schema, "maxItems")
                && items.len() > max
            {
                push(
                    out,
                    path,
                    CauseReason::TooMany,
                    format!("Too many: {}: must have at most {max} items", items.len()),
                );
            }
            if let Some(item_schema) = schema.get("items") {
                let keys = list_map_keys(schema);
                for (i, item) in items.iter().enumerate() {
                    let old_item = correlate(old, item, keys.as_deref());
                    validate(item_schema, item, old_item, &index(path, i), false, out);
                }
            }
        }
        Value::Object(map) => {
            if let Some(required) = schema.get("required").and_then(Value::as_array) {
                for key in required.iter().filter_map(Value::as_str) {
                    if root && ROOT_KEPT.contains(&key) {
                        continue;
                    }
                    if !map.contains_key(key) {
                        push(
                            out,
                            &child(path, key),
                            CauseReason::Required,
                            "Required value".into(),
                        );
                    }
                }
            }
            if let Some(min) = count(schema, "minProperties")
                && map.len() < min
            {
                invalid(
                    out,
                    path,
                    &Value::from(map.len()),
                    &format!("should have at least {min} properties"),
                );
            }
            if let Some(max) = count(schema, "maxProperties")
                && map.len() > max
            {
                push(
                    out,
                    path,
                    CauseReason::TooMany,
                    format!("Too many: {}: must have at most {max} items", map.len()),
                );
            }
            let props = schema.get("properties").and_then(Value::as_object);
            let extra = additional(schema);
            for (key, v) in map {
                if root && ROOT_KEPT.contains(&key.as_str()) {
                    continue;
                }
                let old_child = old.and_then(|o| o.get(key));
                let at = child(path, key);
                if let Some(sub) = props.and_then(|p| p.get(key)) {
                    validate(sub, v, old_child, &at, false, out);
                } else if let Additional::Schema(sub) = extra {
                    validate(sub, v, old_child, &at, false, out);
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec_schema(spec: Value) -> Value {
        json!({
            "type": "object",
            "properties": {
                "apiVersion": {"type": "string"},
                "kind": {"type": "string"},
                "metadata": {"type": "object"},
                "spec": spec
            }
        })
    }

    fn causes(schema: &Value, mut object: Value) -> Vec<FieldCause> {
        admit(schema, &mut object, None).causes
    }

    fn template_schema() -> Value {
        spec_schema(json!({
            "type": "object",
            "properties": {
                "variableRefs": {
                    "type": "object",
                    "nullable": true,
                    "additionalProperties": {
                        "type": "object",
                        "required": ["outputKey", "templateRef"],
                        "properties": {
                            "outputKey": {"type": "string"},
                            "mockOutput": {"x-kubernetes-preserve-unknown-fields": true},
                            "templateRef": {
                                "type": "object",
                                "required": ["name"],
                                "properties": {
                                    "name": {"type": "string"},
                                    "namespace": {"type": "string", "nullable": true}
                                }
                            }
                        }
                    }
                }
            }
        }))
    }

    #[test]
    fn a_template_reference_without_a_name_is_refused() {
        let found = causes(
            &template_schema(),
            json!({"spec": {"variableRefs": {"cluster_endpoint": {"templateRef": {}}}}}),
        );
        let fields: Vec<(&str, CauseReason)> =
            found.iter().map(|c| (c.field.as_str(), c.reason)).collect();
        assert!(fields.contains(&(
            "spec.variableRefs.cluster_endpoint.templateRef.name",
            CauseReason::Required
        )));
        assert!(fields.contains(&(
            "spec.variableRefs.cluster_endpoint.outputKey",
            CauseReason::Required
        )));
        assert_eq!(found[0].message, "Required value");
    }

    #[test]
    fn a_schema_with_rules_says_they_were_not_checked_when_it_refuses() {
        let mut schema = template_schema();
        schema["properties"]["spec"]["x-kubernetes-validations"] = json!([{"rule": "true"}]);
        let found = causes(
            &schema,
            json!({"spec": {"variableRefs": {"a": {"templateRef": {}}}}}),
        );
        let last = found.last().unwrap();
        assert_eq!(
            (last.field.as_str(), last.reason),
            ("<nil>", CauseReason::Invalid)
        );
        assert!(causes(&schema, json!({"spec": {}})).is_empty());
    }

    #[test]
    fn a_complete_template_reference_is_admitted() {
        let found = causes(
            &template_schema(),
            json!({"spec": {"variableRefs": {"a": {"outputKey": "k", "templateRef": {"name": "up"}}}}}),
        );
        assert!(found.is_empty(), "{found:?}");
    }

    #[test]
    fn a_type_mismatch_names_both_types() {
        let schema =
            spec_schema(json!({"type": "object", "properties": {"size": {"type": "integer"}}}));
        let found = causes(&schema, json!({"spec": {"size": "x"}}));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].reason, CauseReason::TypeInvalid);
        assert_eq!(
            found[0].message,
            "Invalid value: \"string\": spec.size in body must be of type integer: \"string\""
        );
    }

    #[test]
    fn an_integral_float_is_an_integer_and_a_fraction_is_not() {
        let schema =
            spec_schema(json!({"type": "object", "properties": {"n": {"type": "integer"}}}));
        assert!(causes(&schema, json!({"spec": {"n": 3}})).is_empty());
        assert_eq!(causes(&schema, json!({"spec": {"n": 3.5}})).len(), 1);
    }

    #[test]
    fn an_enum_refuses_an_unlisted_value() {
        let schema = spec_schema(
            json!({"type": "object", "properties": {"mode": {"type": "string", "enum": ["a", "b"]}}}),
        );
        let found = causes(&schema, json!({"spec": {"mode": "c"}}));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].reason, CauseReason::NotSupported);
        assert_eq!(
            found[0].message,
            "Unsupported value: \"c\": supported values: \"a\", \"b\""
        );
        assert!(causes(&schema, json!({"spec": {"mode": "a"}})).is_empty());
    }

    #[test]
    fn a_pattern_refuses_a_non_matching_string() {
        let schema = spec_schema(
            json!({"type": "object", "properties": {"name": {"type": "string", "pattern": "^[a-z]+$"}}}),
        );
        let found = causes(&schema, json!({"spec": {"name": "Abc"}}));
        assert_eq!(found.len(), 1);
        assert_eq!(
            found[0].message,
            "Invalid value: \"Abc\": spec.name in body should match '^[a-z]+$'"
        );
        assert!(causes(&schema, json!({"spec": {"name": "abc"}})).is_empty());
    }

    #[test]
    fn a_string_reports_its_first_failing_bound_only() {
        let schema = spec_schema(
            json!({"type": "object", "properties": {"name": {"type": "string", "pattern": "^[a-z]+$", "minLength": 2}}}),
        );
        let found = causes(&schema, json!({"spec": {"name": "A"}}));
        assert_eq!(found.len(), 1);
        assert_eq!(
            found[0].message,
            "Invalid value: \"A\": spec.name in body should be at least 2 chars long"
        );
    }

    #[test]
    fn numeric_bounds_hold_inclusive_and_exclusive() {
        let schema = spec_schema(json!({"type": "object", "properties": {
            "a": {"type": "integer", "minimum": 1, "maximum": 3},
            "b": {"type": "integer", "minimum": 1, "exclusiveMinimum": true, "maximum": 3, "exclusiveMaximum": true}
        }}));
        assert!(causes(&schema, json!({"spec": {"a": 1, "b": 2}})).is_empty());
        let found = causes(&schema, json!({"spec": {"a": 0, "b": 1}}));
        assert_eq!(found.len(), 2, "{found:?}");
        let found = causes(&schema, json!({"spec": {"a": 4, "b": 3}}));
        let messages: Vec<&str> = found.iter().map(|c| c.message.as_str()).collect();
        assert!(
            messages
                .contains(&"Invalid value: 4: spec.a in body should be less than or equal to 3")
        );
        assert!(messages.contains(&"Invalid value: 3: spec.b in body should be less than 3"));
    }

    #[test]
    fn string_and_array_lengths_are_bounded() {
        let schema = spec_schema(json!({"type": "object", "properties": {
            "s": {"type": "string", "minLength": 2, "maxLength": 3},
            "l": {"type": "array", "minItems": 1, "maxItems": 2, "items": {"type": "string"}}
        }}));
        assert!(causes(&schema, json!({"spec": {"s": "ab", "l": ["x"]}})).is_empty());
        let reasons: Vec<CauseReason> = causes(
            &schema,
            json!({"spec": {"s": "abcd", "l": ["x", "y", "z"]}}),
        )
        .iter()
        .map(|c| c.reason)
        .collect();
        assert_eq!(reasons, [CauseReason::TooMany, CauseReason::TooLong]);
        assert_eq!(
            causes(&schema, json!({"spec": {"s": "a", "l": []}})).len(),
            2
        );
    }

    #[test]
    fn unknown_fields_are_pruned_and_named() {
        let schema =
            spec_schema(json!({"type": "object", "properties": {"keep": {"type": "string"}}}));
        let mut object = json!({"apiVersion": "x/v1", "kind": "K", "metadata": {"name": "n"}, "spec": {"keep": "a", "drop": 1}, "extra": true});
        let admission = admit(&schema, &mut object, None);
        assert!(admission.is_admitted());
        assert_eq!(admission.pruned, ["extra", "spec.drop"]);
        assert_eq!(
            object,
            json!({"apiVersion": "x/v1", "kind": "K", "metadata": {"name": "n"}, "spec": {"keep": "a"}})
        );
    }

    #[test]
    fn preserve_unknown_fields_keeps_what_it_marks_and_still_checks_declared_fields() {
        let schema = spec_schema(json!({
            "type": "object",
            "x-kubernetes-preserve-unknown-fields": true,
            "properties": {"size": {"type": "integer"}}
        }));
        let mut object = json!({"spec": {"free": {"any": [1]}, "size": 2}});
        let admission = admit(&schema, &mut object, None);
        assert!(admission.pruned.is_empty());
        assert_eq!(object["spec"]["free"], json!({"any": [1]}));
        assert_eq!(causes(&schema, json!({"spec": {"size": "x"}})).len(), 1);
    }

    #[test]
    fn a_map_keeps_its_keys_and_prunes_inside_its_values() {
        let mut object = json!({"spec": {"variableRefs": {"a": {"outputKey": "k", "templateRef": {"name": "n", "bogus": 1}}}}});
        let admission = admit(&template_schema(), &mut object, None);
        assert_eq!(admission.pruned, ["spec.variableRefs.a.templateRef.bogus"]);
        assert!(object["spec"]["variableRefs"]["a"].is_object());
    }

    #[test]
    fn a_null_on_a_non_nullable_field_is_dropped_and_a_nullable_one_kept() {
        let schema = spec_schema(json!({"type": "object", "properties": {
            "plain": {"type": "string"},
            "maybe": {"type": "string", "nullable": true}
        }}));
        let mut object = json!({"spec": {"plain": null, "maybe": null}});
        assert!(admit(&schema, &mut object, None).is_admitted());
        assert_eq!(object, json!({"spec": {"maybe": null}}));
    }

    #[test]
    fn a_null_required_field_is_dropped_and_then_required() {
        let schema = spec_schema(
            json!({"type": "object", "required": ["name"], "properties": {"name": {"type": "string"}}}),
        );
        let found = causes(&schema, json!({"spec": {"name": null}}));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].reason, CauseReason::Required);
    }

    #[test]
    fn defaults_fill_absent_and_non_nullable_null_fields_and_satisfy_required() {
        let schema = spec_schema(
            json!({"type": "object", "required": ["timeout"], "properties": {
                "timeout": {"type": "string", "default": "60s"},
                "inner": {"type": "object", "default": {}, "properties": {"depth": {"type": "integer", "default": 2}}}
            }}),
        );
        let mut object = json!({"spec": {}});
        assert!(admit(&schema, &mut object, None).is_admitted());
        assert_eq!(
            object,
            json!({"spec": {"timeout": "60s", "inner": {"depth": 2}}})
        );
        let mut object = json!({"spec": {"timeout": null}});
        assert!(admit(&schema, &mut object, None).is_admitted());
        assert_eq!(object["spec"]["timeout"], "60s");
    }

    #[test]
    fn defaults_reach_into_map_values() {
        let schema = spec_schema(json!({"type": "object", "properties": {"m": {
            "type": "object",
            "additionalProperties": {"type": "object", "properties": {"x": {"type": "integer", "default": 1}}}
        }}}));
        let mut object = json!({"spec": {"m": {"a": {}, "b": {"x": 5}}}});
        assert!(admit(&schema, &mut object, None).is_admitted());
        assert_eq!(object["spec"]["m"], json!({"a": {"x": 1}, "b": {"x": 5}}));
    }

    #[test]
    fn an_unchanged_invalid_field_ratchets_on_update() {
        let schema = spec_schema(json!({"type": "object", "properties": {
            "size": {"type": "integer", "maximum": 3},
            "label": {"type": "string"}
        }}));
        let prior = json!({"spec": {"size": 9, "label": "a"}});
        let mut candidate = json!({"spec": {"size": 9, "label": "b"}});
        assert!(admit(&schema, &mut candidate, Some(&prior)).is_admitted());
        let mut candidate = json!({"spec": {"size": 10, "label": "b"}});
        assert_eq!(admit(&schema, &mut candidate, Some(&prior)).causes.len(), 1);
    }

    #[test]
    fn int_or_string_takes_either_and_nothing_else() {
        let schema = spec_schema(
            json!({"type": "object", "properties": {"port": {"x-kubernetes-int-or-string": true}}}),
        );
        assert!(causes(&schema, json!({"spec": {"port": 80}})).is_empty());
        assert!(causes(&schema, json!({"spec": {"port": "http"}})).is_empty());
        assert_eq!(causes(&schema, json!({"spec": {"port": true}})).len(), 1);
    }

    #[test]
    fn array_items_are_named_by_index() {
        let schema = spec_schema(
            json!({"type": "object", "properties": {"tags": {"type": "array", "items": {"type": "string"}}}}),
        );
        let found = causes(&schema, json!({"spec": {"tags": ["a", 7]}}));
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].field, "spec.tags[1]");
    }

    #[test]
    fn a_map_of_objects_is_granular_and_a_struct_is_not() {
        let schema = template_schema();
        let at = |p: &str| p.split('.').map(str::to_string).collect::<Vec<_>>();
        assert!(is_granular_map(&schema, &at("spec.variableRefs")));
        assert!(!is_granular_map(&schema, &at("spec")));
        assert!(!is_granular_map(
            &schema,
            &at("spec.variableRefs.a.templateRef")
        ));
        assert!(!is_granular_map(&schema, &at("spec.absent")));
    }

    #[test]
    fn root_identity_fields_are_never_pruned_or_required() {
        let schema = json!({"type": "object", "required": ["spec"], "properties": {"spec": {"type": "object"}}});
        let mut object = json!({"apiVersion": "g/v1", "kind": "K", "metadata": {"name": "n", "labels": {"a": "b"}}, "spec": {}});
        let admission = admit(&schema, &mut object, None);
        assert!(admission.is_admitted() && admission.pruned.is_empty());
        assert_eq!(object["metadata"]["labels"]["a"], "b");
    }
}
