//! `x-kubernetes-validations`: the rules a custom kind's schema declares
//! about its fields, beside the types.
//!
//! A rule sees the value it is written on as `self`, typed by the schema, and
//! the value it replaces as `oldSelf`. One that names `oldSelf` is judged only
//! where there is an old value to name: a property or a key of a map by its
//! name, an item of a keyed list by its keys, and never an item of another
//! list. One that does not is passed over when the value is what it was, so an
//! object that was stored before its rule can still be changed elsewhere.

use engenho_controllers::expression::{Scope, Seen, uses};
use serde_json::{Map, Value};

use super::structural::{CauseReason, FieldCause, child, correlate, index, list_map_keys, shown};

const RULES: &str = "x-kubernetes-validations";

/// Every rule in `schema` that `value` breaks.
pub(super) fn judge(schema: &Value, value: &Value, old: Option<&Value>) -> Vec<FieldCause> {
    let mut broken = Vec::new();
    walk(schema, value, old, "", &mut broken);
    broken
}

fn walk(
    schema: &Value,
    value: &Value,
    old: Option<&Value>,
    path: &str,
    broken: &mut Vec<FieldCause>,
) {
    let Some(fields) = schema.as_object() else {
        return;
    };
    if value.is_null() {
        return;
    }
    for rule in fields
        .get(RULES)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        broken.extend(one(rule, schema, value, old, path));
    }
    match value {
        Value::Array(items) => {
            let Some(of) = fields.get("items") else {
                return;
            };
            let keys = list_map_keys(fields);
            for (i, item) in items.iter().enumerate() {
                let old = correlate(old, item, keys.as_deref());
                walk(of, item, old, &index(path, i), broken);
            }
        }
        Value::Object(map) => {
            for (name, field) in map {
                if let Some(sub) = sub_schema(fields, name) {
                    let old = old.and_then(|o| o.get(name));
                    walk(sub, field, old, &child(path, name), broken);
                }
            }
        }
        _ => {}
    }
}

fn sub_schema<'a>(schema: &'a Map<String, Value>, name: &str) -> Option<&'a Value> {
    schema
        .get("properties")
        .and_then(|p| p.get(name))
        .or_else(|| schema.get("additionalProperties").filter(|a| a.is_object()))
}

fn one(
    rule: &Value,
    schema: &Value,
    value: &Value,
    old: Option<&Value>,
    path: &str,
) -> Option<FieldCause> {
    let text = |name: &str| rule.get(name).and_then(Value::as_str);
    let source = text("rule")?;
    let root = path.is_empty();
    let of_type = schema
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("object");
    let broken = |message: &str| {
        let at = text("fieldPath").unwrap_or_default();
        let field = [path, at].concat();
        FieldCause {
            field: shown(field.trim_start_matches('.')).to_string(),
            reason: match text("reason") {
                Some("FieldValueForbidden") => CauseReason::Forbidden,
                Some("FieldValueRequired") => CauseReason::Required,
                Some("FieldValueDuplicate") => CauseReason::Duplicate,
                _ => CauseReason::Invalid,
            },
            message: match text("reason") {
                Some("FieldValueForbidden") => ["Forbidden: ", message].concat(),
                Some("FieldValueRequired") => ["Required value: ", message].concat(),
                Some("FieldValueDuplicate") => {
                    ["Duplicate value: \"", of_type, "\": ", message].concat()
                }
                _ => ["Invalid value: \"", of_type, "\": ", message].concat(),
            },
        }
    };
    let unanswered = |why: String| broken(&[&why, " evaluating rule: ", source].concat());

    let optional = rule.get("optionalOldSelf").and_then(Value::as_bool) == Some(true);
    let names_old = match uses(source, "oldSelf") {
        Ok(names_old) => names_old,
        Err(e) => return Some(unanswered(e.to_string())),
    };
    let mut names = vec![("self", Seen::shaped(schema, value, root))];
    match (names_old, old) {
        (true, Some(old)) => {
            let old = Seen::shaped(schema, old, root);
            names.push((
                "oldSelf",
                if optional {
                    Seen::maybe(Some(old))
                } else {
                    old
                },
            ));
        }
        (true, None) if optional => names.push(("oldSelf", Seen::maybe(None))),
        (true, None) => return None,
        (false, Some(old)) if old == value => return None,
        (false, _) => {}
    }
    let scope = match Scope::seeing(names) {
        Ok(scope) => scope,
        Err(e) => return Some(unanswered(e.to_string())),
    };
    match scope.holds(source) {
        Ok(true) => None,
        Ok(false) => Some(broken(
            &text("messageExpression")
                .and_then(|said| scope.text(said).ok())
                .filter(|said| !said.trim().is_empty())
                .or_else(|| text("message").map(str::to_string))
                .unwrap_or_else(|| ["failed rule: ", source].concat()),
        )),
        Err(e) => Some(unanswered(e.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ruled(field: Value, rules: Value) -> Value {
        let mut field = field;
        field[RULES] = rules;
        json!({ "type": "object", "properties": { "spec": field } })
    }

    fn said(schema: &Value, value: Value, old: Option<Value>) -> Vec<String> {
        judge(
            schema,
            &json!({ "spec": value }),
            old.map(|o| json!({ "spec": o })).as_ref(),
        )
        .iter()
        .map(ToString::to_string)
        .collect()
    }

    fn scaled() -> Value {
        let n = json!({ "type": "integer" });
        json!({ "type": "object", "properties": { "min": n, "max": n } })
    }

    #[test]
    fn a_broken_rule_says_what_its_author_wrote() {
        let schema = ruled(
            scaled(),
            json!([
                { "rule": "self.min <= self.max", "message": "min is above max",
                  "fieldPath": ".min", "reason": "FieldValueForbidden" },
                { "rule": "self.max < 10",
                  "messageExpression": "string(self.max) + ' is too many'" },
                { "rule": "self.max != 13" }
            ]),
        );
        assert!(said(&schema, json!({ "min": 1, "max": 2 }), None).is_empty());
        assert_eq!(
            said(&schema, json!({ "min": 14, "max": 13 }), None),
            [
                "spec.min: Forbidden: min is above max",
                "spec: Invalid value: \"object\": 13 is too many",
                "spec: Invalid value: \"object\": failed rule: self.max != 13",
            ]
        );
    }

    #[test]
    fn a_rule_about_the_old_value_is_judged_where_there_is_one() {
        let fixed = json!([{ "rule": "self == oldSelf", "message": "it is fixed" }]);
        let class = ruled(json!({ "type": "string" }), fixed.clone());
        assert!(said(&class, json!("a"), None).is_empty());
        assert!(said(&class, json!("a"), Some(json!("a"))).is_empty());
        assert_eq!(said(&class, json!("b"), Some(json!("a"))).len(), 1);

        let port = json!({
            "type": "object",
            "properties": { "name": { "type": "string" },
                            "port": { "type": "integer", RULES: fixed } }
        });
        let ports = |kind: &str| {
            json!({ "type": "object", "properties": { "spec": {
                "type": "array", "items": port,
                "x-kubernetes-list-type": kind, "x-kubernetes-list-map-keys": ["name"]
            } } })
        };
        let was = json!([{ "name": "a", "port": 1 }, { "name": "b", "port": 2 }]);
        let is = json!([{ "name": "b", "port": 3 }]);
        assert_eq!(
            said(&ports("map"), is.clone(), Some(was.clone())),
            ["spec[0].port: Invalid value: \"integer\": it is fixed"]
        );
        assert!(said(&ports("atomic"), is, Some(was)).is_empty());

        let maybe = ruled(
            json!({ "type": "integer" }),
            json!([{ "rule": "self >= oldSelf.orValue(5)", "optionalOldSelf": true }]),
        );
        assert_eq!(said(&maybe, json!(4), None).len(), 1);
        assert!(said(&maybe, json!(5), None).is_empty());
        assert!(said(&maybe, json!(3), Some(json!(2))).is_empty());
    }

    #[test]
    fn what_was_stored_before_its_rule_can_be_changed_elsewhere() {
        let mut schema = ruled(
            json!({ "type": "integer" }),
            json!([{ "rule": "self < 3" }]),
        );
        schema["properties"]["other"] = json!({ "type": "string" });
        let was = json!({ "spec": 7, "other": "a" });
        assert!(judge(&schema, &json!({ "spec": 7, "other": "b" }), Some(&was)).is_empty());
        assert_eq!(judge(&schema, &json!({ "spec": 8 }), Some(&was)).len(), 1);
    }

    #[test]
    fn a_value_is_seen_as_its_schema_types_it() {
        for (field, value, rule) in [
            (json!({ "type": "number" }), json!(1), "self / 2.0 == 0.5"),
            (
                json!({ "type": "string", "format": "date-time" }),
                json!("2026-01-02T03:04:05Z"),
                "self.getFullYear() == 2026",
            ),
            (
                json!({ "type": "string", "format": "duration" }),
                json!("90s"),
                "self > duration('1m')",
            ),
            (
                json!({ "x-kubernetes-int-or-string": true }),
                json!("50%"),
                "type(self) == string ? self.endsWith('%') : self > 0",
            ),
            (
                json!({ "type": "object", "properties": {
                    "a-b": { "type": "integer" }, "in": { "type": "integer" } } }),
                json!({ "a-b": 1, "in": 2 }),
                "self.a__dash__b == 1 && self.__in__ == 2",
            ),
            (
                json!({ "type": "object", "additionalProperties": { "type": "string" } }),
                json!({ "a-b": "x" }),
                "self['a-b'] == 'x' && self.all(k, size(k) == 3)",
            ),
        ] {
            let schema = ruled(field, json!([{ "rule": rule }]));
            assert_eq!(said(&schema, value, None), Vec::<String>::new(), "{rule}");
        }
    }

    #[test]
    fn a_rule_on_the_whole_sees_its_name_and_nothing_else_of_its_metadata() {
        let schema = |rule: &str| json!({ "type": "object", RULES: [{ "rule": rule }] });
        let object = json!({
            "apiVersion": "x/v1", "kind": "X",
            "metadata": { "name": "web", "labels": { "a": "b" } }
        });
        assert!(judge(&schema("self.metadata.name == 'web'"), &object, None).is_empty());
        assert!(judge(&schema("!has(self.metadata.labels)"), &object, None).is_empty());
    }

    #[test]
    fn a_rule_with_no_answer_refuses() {
        for rule in ["self.(", "self.nothing", "1"] {
            let schema = ruled(scaled(), json!([{ "rule": rule }]));
            let said = said(&schema, json!({ "min": 1 }), None);
            assert_eq!(said.len(), 1, "{rule}");
            assert!(said[0].contains("evaluating rule: "), "{said:?}");
        }
    }
}
