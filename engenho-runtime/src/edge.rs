//! Where this system ends: which machines may come in, as its `System` says.
//!
//! A claim is always needed. The edge says which claims and which machines
//! are enough. What is near, or shares a site, is told nothing and asked
//! nothing: only what is declared counts.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{Value, json};

/// One way in. A machine must meet all that is said here.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Admits {
    key: Option<String>,
    claim_labels: BTreeMap<String, String>,
}

impl Admits {
    fn lets_in(&self, claim: &Value, key: &str) -> bool {
        let labels = &claim["metadata"]["labels"];
        self.key.as_ref().is_none_or(|named| named == key)
            && self
                .claim_labels
                .iter()
                .all(|(name, value)| labels[name] == **value)
    }
}

pub(crate) fn schema() -> Value {
    json!({
        "type": "object",
        "description": "Where this system ends. What is not declared here is as it always was.",
        "properties": {
            "admits": {
                "type": "array",
                "maxItems": 256,
                "description": "Which machines may come in with an open claim. One entry that a machine meets is enough. Without the list every open claim is; an empty list lets nobody in. A member stays one.",
                "items": {
                    "type": "object",
                    "properties": {
                        "key": {
                            "type": "string",
                            "pattern": "^sha256:[0-9a-f]{64}$",
                            "description": "Only the machine with this key. A machine that was refused is told its own."
                        },
                        "claimLabels": {
                            "type": "object",
                            "maxProperties": 16,
                            "additionalProperties": {"type": "string", "maxLength": 63},
                            "description": "Only with a claim that has all these labels."
                        }
                    }
                }
            }
        }
    })
}

/// Whether the machine with `key` may come in with this `claim`.
///
/// # Errors
///
/// Why not, for the machine to say.
pub(crate) fn admits(system: Option<&Value>, claim: &Value, key: &str) -> Result<(), String> {
    let declared = system.map_or(&Value::Null, |system| &system["spec"]["edge"]["admits"]);
    if declared.is_null() {
        return Ok(());
    }
    let ways: Vec<Admits> = serde_json::from_value(declared.clone())
        .map_err(|e| ["the edge of this system can not be read: ", &e.to_string()].concat())?;
    if ways.iter().any(|way| way.lets_in(claim, key)) {
        Ok(())
    } else {
        Err([
            "the edge of this system does not admit this machine, whose key is ",
            key,
        ]
        .concat())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_what_is_declared_comes_in() {
        let claim = json!({"metadata": {"labels": {"rack": "a", "floor": "2"}}});
        let comes_in = |edge: Value| {
            admits(Some(&json!({"spec": {"edge": edge}})), &claim, "sha256:aa").is_ok()
        };
        assert!(
            admits(None, &claim, "sha256:aa").is_ok(),
            "nothing is declared"
        );
        assert!(comes_in(Value::Null));
        assert!(comes_in(json!({})));
        assert!(!comes_in(json!({"admits": []})), "nobody");
        assert!(comes_in(json!({"admits": [{}]})));
        assert!(comes_in(
            json!({"admits": [{"key": "sha256:bb"}, {"key": "sha256:aa"}]})
        ));
        assert!(!comes_in(json!({"admits": [{"key": "sha256:bb"}]})));
        assert!(comes_in(
            json!({"admits": [{"claimLabels": {"rack": "a"}}]})
        ));
        assert!(!comes_in(
            json!({"admits": [{"claimLabels": {"rack": "a", "room": "1"}}]})
        ));
        let both = |key: &str| json!({"admits": [{"key": key, "claimLabels": {"rack": "a"}}]});
        assert!(comes_in(both("sha256:aa")) && !comes_in(both("sha256:bb")));
        assert!(
            !comes_in(json!({"admits": "everyone"})),
            "it can not be read"
        );
    }

    #[test]
    fn a_claim_without_labels_has_none() {
        let system = json!({"spec": {"edge": {"admits": [{"claimLabels": {"rack": "a"}}]}}});
        assert!(admits(Some(&system), &json!({"metadata": {}}), "sha256:aa").is_err());
    }
}
