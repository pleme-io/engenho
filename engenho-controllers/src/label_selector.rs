//! A Kubernetes label selector, read once and asked many times.
//!
//! `matchLabels` and `matchExpressions` are both honoured. A selector that
//! cannot be read says so ([`LabelSelector::unreadable`]) rather than
//! matching everything or nothing: what that means is the caller's decision.

use std::collections::BTreeMap;

use serde_json::Value;

/// One `matchExpressions` row.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Requirement {
    In(String, Vec<String>),
    NotIn(String, Vec<String>),
    Exists(String),
    DoesNotExist(String),
    Unreadable,
}

/// A label selector. The empty one matches every object.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct LabelSelector {
    requirements: Vec<Requirement>,
}

impl LabelSelector {
    /// Read a `LabelSelector` object.
    #[must_use]
    pub fn read(selector: &Value) -> Self {
        let mut requirements = Vec::new();
        if let Some(exact) = selector.get("matchLabels").and_then(Value::as_object) {
            requirements.extend(exact.iter().map(|(key, want)| match want.as_str() {
                Some(want) => Requirement::In(key.clone(), vec![want.to_string()]),
                None => Requirement::Unreadable,
            }));
        }
        if let Some(rows) = selector.get("matchExpressions").and_then(Value::as_array) {
            requirements.extend(rows.iter().map(expression));
        }
        Self { requirements }
    }

    /// Whether every requirement holds of `labels`. An unreadable one never
    /// does.
    #[must_use]
    pub fn matches(&self, labels: &BTreeMap<String, String>) -> bool {
        self.requirements.iter().all(|r| match r {
            Requirement::In(key, any) => labels.get(key).is_some_and(|has| any.contains(has)),
            Requirement::NotIn(key, none) => labels.get(key).is_none_or(|has| !none.contains(has)),
            Requirement::Exists(key) => labels.contains_key(key),
            Requirement::DoesNotExist(key) => !labels.contains_key(key),
            Requirement::Unreadable => false,
        })
    }

    /// Whether some part of the selector could not be read.
    #[must_use]
    pub fn unreadable(&self) -> bool {
        self.requirements.contains(&Requirement::Unreadable)
    }
}

fn expression(row: &Value) -> Requirement {
    let Some(key) = row.get("key").and_then(Value::as_str).map(str::to_string) else {
        return Requirement::Unreadable;
    };
    let values: Vec<String> = row
        .get("values")
        .and_then(Value::as_array)
        .map(|vs| {
            vs.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    match row.get("operator").and_then(Value::as_str) {
        Some("In") if !values.is_empty() => Requirement::In(key, values),
        Some("NotIn") if !values.is_empty() => Requirement::NotIn(key, values),
        Some("Exists") if values.is_empty() => Requirement::Exists(key),
        Some("DoesNotExist") if values.is_empty() => Requirement::DoesNotExist(key),
        _ => Requirement::Unreadable,
    }
}

/// `metadata.labels` of `object`.
#[must_use]
pub fn labels_of(object: &Value) -> BTreeMap<String, String> {
    object
        .pointer("/metadata/labels")
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn each_operator_holds_and_fails_where_upstreams_does() {
        let web = labels(&[("app", "web")]);
        let bare = labels(&[]);
        for (row, on_web, on_bare) in [
            (
                json!({"key": "app", "operator": "In", "values": ["web", "db"]}),
                true,
                false,
            ),
            (
                json!({"key": "app", "operator": "In", "values": ["db"]}),
                false,
                false,
            ),
            (
                json!({"key": "app", "operator": "NotIn", "values": ["web"]}),
                false,
                true,
            ),
            (
                json!({"key": "app", "operator": "NotIn", "values": ["db"]}),
                true,
                true,
            ),
            (json!({"key": "app", "operator": "Exists"}), true, false),
            (
                json!({"key": "app", "operator": "DoesNotExist"}),
                false,
                true,
            ),
        ] {
            let selector = LabelSelector::read(&json!({ "matchExpressions": [row.clone()] }));
            assert!(!selector.unreadable(), "{row}");
            assert_eq!(selector.matches(&web), on_web, "{row} on app=web");
            assert_eq!(selector.matches(&bare), on_bare, "{row} on no labels");
        }
    }

    #[test]
    fn labels_and_expressions_must_all_hold() {
        let selector = LabelSelector::read(&json!({
            "matchLabels": { "app": "web" },
            "matchExpressions": [{ "key": "tier", "operator": "Exists" }]
        }));
        assert!(!selector.matches(&labels(&[("app", "web")])));
        assert!(!selector.matches(&labels(&[("tier", "front")])));
        assert!(selector.matches(&labels(&[("app", "web"), ("tier", "front")])));
    }

    #[test]
    fn an_empty_selector_matches_everything_and_a_broken_one_says_so() {
        assert!(LabelSelector::read(&json!({})).matches(&labels(&[])));
        for broken in [
            json!({ "matchLabels": { "app": 3 } }),
            json!({ "matchExpressions": [{ "operator": "Exists" }] }),
            json!({ "matchExpressions": [{ "key": "a", "operator": "Near" }] }),
            json!({ "matchExpressions": [{ "key": "a", "operator": "In", "values": [] }] }),
        ] {
            let selector = LabelSelector::read(&broken);
            assert!(selector.unreadable(), "{broken}");
            assert!(!selector.matches(&labels(&[("a", "b"), ("app", "3")])));
        }
    }
}
