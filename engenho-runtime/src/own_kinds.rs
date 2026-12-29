//! The kinds engenho brings by itself, as definitions any client can read.

use engenho_controllers::{ControllerError, Effect, ReconcileReport};
use engenho_store::{Reason, ResourceCommand, ResourceKey, StoreMesh};
use serde_json::{Value, json};

pub(crate) const OWN_GROUP: &str = "engenho.io";
pub(crate) const OWN_API: &str = "engenho.io/v1";
pub(crate) const VERSION: &str = "v1";

/// On the definition, how new its shape is. While a system is upgraded an
/// older engenho may hold the duty, and it leaves a newer shape alone.
const SHAPE: &str = "engenho.io/shape";

/// One kind of ours: cluster-scoped, with a status.
pub(crate) struct OwnKind {
    pub kind: &'static str,
    pub plural: &'static str,
    pub shape: u32,
    /// Name and JSON path of each column `kubectl get` prints.
    pub columns: &'static [(&'static str, &'static str)],
    pub spec: Value,
    pub status: Value,
    /// CEL rules over the whole object, with what each one says.
    pub rules: Value,
}

impl OwnKind {
    fn place(&self) -> ResourceKey {
        ResourceKey::cluster_scoped(
            "apiextensions.k8s.io",
            "v1",
            "CustomResourceDefinition",
            [self.plural, ".", OWN_GROUP].concat(),
        )
    }

    pub(crate) fn definition(&self) -> Value {
        let column =
            |(name, path): &(&str, &str)| json!({"name": name, "type": "string", "jsonPath": path});
        let mut columns: Vec<Value> = self.columns.iter().map(column).collect();
        columns.push(json!({
            "name": "Age", "type": "date", "jsonPath": ".metadata.creationTimestamp"
        }));
        json!({
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "CustomResourceDefinition",
            "metadata": {
                "name": self.place().name,
                "annotations": { SHAPE: self.shape.to_string() }
            },
            "spec": {
                "group": OWN_GROUP,
                "scope": "Cluster",
                "names": {
                    "kind": self.kind,
                    "listKind": ([self.kind, "List"].concat()),
                    "plural": self.plural,
                    "singular": self.kind.to_lowercase()
                },
                "versions": [{
                    "name": VERSION,
                    "served": true,
                    "storage": true,
                    "subresources": { "status": {} },
                    "additionalPrinterColumns": columns,
                    "schema": { "openAPIV3Schema": {
                        "type": "object",
                        "required": ["spec"],
                        "properties": {
                            "metadata": {"type": "object"},
                            "spec": self.spec,
                            "status": self.status
                        },
                        "x-kubernetes-validations": self.rules
                    } }
                }]
            }
        })
    }

    /// Bring the kind, or this newer shape of it.
    pub(crate) async fn serve(
        &self,
        store: &StoreMesh,
        report: &mut ReconcileReport,
    ) -> Result<(), ControllerError> {
        let key = self.place();
        let command = match store.get(&key).await {
            Some(held) if shape_of(&held) >= self.shape => return Ok(()),
            Some(_) => {
                let ours = self.definition();
                let part = json!({
                    "metadata": { "annotations": ours["metadata"]["annotations"] },
                    "spec": ours["spec"]
                });
                ResourceCommand::patch(key, part, Reason::Controller)
            }
            None => ResourceCommand::put(key, self.definition(), Reason::Controller),
        };
        report.record(Effect::of(store.propose(command).await?.op));
        Ok(())
    }
}

fn shape_of(definition: &Value) -> u32 {
    definition["metadata"]["annotations"][SHAPE]
        .as_str()
        .and_then(|shape| shape.parse().ok())
        .unwrap_or_default()
}

/// What is there. A null in a patch takes a field away, so it is not held.
fn said(value: &Value) -> Value {
    match value {
        Value::Object(fields) => fields
            .iter()
            .filter(|(_, value)| !value.is_null())
            .map(|(name, value)| (name.clone(), said(value)))
            .collect(),
        other => other.clone(),
    }
}

/// Write `status` when it says something new.
pub(crate) async fn say(
    store: &StoreMesh,
    of: ResourceKey,
    object: &Value,
    status: &Value,
    report: &mut ReconcileReport,
) -> Result<bool, ControllerError> {
    let says = |field: &str| object["status"].get(field).map(said).unwrap_or_default();
    let mut told = status.as_object().into_iter().flatten();
    if told.all(|(field, value)| says(field) == said(value)) {
        return Ok(false);
    }
    let command = ResourceCommand::patch(of, json!({"status": status}), Reason::Controller);
    report.record(Effect::of(store.propose(command).await?.op));
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_older_engenho_leaves_a_newer_shape_alone() {
        let kind = OwnKind {
            kind: "Thing",
            plural: "things",
            shape: 3,
            columns: &[],
            spec: json!({}),
            status: json!({}),
            rules: json!([]),
        };
        assert_eq!(shape_of(&kind.definition()), 3);
        assert_eq!(shape_of(&json!({"metadata": {}})), 0);
    }

    #[test]
    fn a_field_that_is_null_is_a_field_that_is_not_there() {
        let (told, held) = (json!({"a": {"b": null, "c": 1}}), json!({"a": {"c": 1}}));
        assert_eq!(said(&told), said(&held));
        assert_ne!(said(&told), said(&json!({"a": {"c": 2}})));
    }
}
