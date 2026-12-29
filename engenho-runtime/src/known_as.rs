//! Who this system is. A person declares it once, as a `System` named `this`:
//! the public half of a founding key that is kept away from every machine,
//! and a word for what kind of system it is. The id is made from that key, so
//! nobody hands numbers out and no two systems meet in one. Another founding
//! key is another system: it cannot be changed.

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use ed25519_dalek::VerifyingKey;
use ed25519_dalek::pkcs8::DecodePublicKey as _;
use engenho_control_types::pin::Spki;
use engenho_controllers::{
    Controller, ControllerError, DeclaresReads, Effect, Reads, ReconcileOutcome, ReconcileReport,
    ReconcileResult, gvk,
};
use engenho_store::{Reason, ResourceCommand, ResourceKey, StoreMesh};
use serde_json::{Value, json};

const GROUP: &str = "engenho.io";
const VERSION: &str = "v1";
const KIND: &str = "System";
/// The one `System` that is the system it is stored in.
const THIS: &str = "this";

/// On the definition, how new its shape is. While a system is upgraded an
/// older engenho may hold the duty, and it leaves a newer shape alone.
const SHAPE: &str = "engenho.io/shape";
const SHAPE_HERE: u32 = 1;

/// The one line between the first and the last of
/// `openssl pkey -in founding.pem -pubout`, for an ed25519 key. The last sign
/// carries four bits of the key and two that are nothing, which are zero: one
/// key has one spelling.
const KEY_LINE: &str = "^MCowBQYDK2VwAyEA[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=$";

/// 160 bits, so an id is also a name and a label.
const ID_SIGNS: usize = 40;

/// The id of the system whose founding key has this public half.
///
/// # Errors
///
/// It is no ed25519 key on one line.
fn id_of(founding_key: &str) -> Result<String, String> {
    let refused = |why: &dyn std::fmt::Display| format!("spec.foundingKey: {why}");
    let der = B64.decode(founding_key).map_err(|e| refused(&e))?;
    let key = VerifyingKey::from_public_key_der(&der).map_err(|e| refused(&e))?;
    if key.is_weak() {
        return Err(refused(&"anyone can sign for this key"));
    }
    let of = Spki::of_spki_der(&der).to_string();
    let digest = of.trim_start_matches("sha256:");
    Ok(digest.chars().take(ID_SIGNS).collect())
}

fn definition_key() -> ResourceKey {
    ResourceKey::cluster_scoped(
        "apiextensions.k8s.io",
        "v1",
        "CustomResourceDefinition",
        ["systems.", GROUP].concat(),
    )
}

pub(crate) fn place() -> ResourceKey {
    ResourceKey::cluster_scoped(GROUP, VERSION, KIND, THIS)
}

fn definition() -> Value {
    let spec = json!({
        "type": "object",
        "required": ["foundingKey", "type"],
        "properties": {
            "foundingKey": {
                "type": "string",
                "pattern": KEY_LINE,
                "description": "The public half of the founding key, as the one line `openssl pkey -pubout` prints for an ed25519 key. The private half is kept away from every machine.",
                "x-kubernetes-validations": [{
                    "rule": "self == oldSelf",
                    "message": "a system with another founding key is another system"
                }]
            },
            "type": {
                "type": "string",
                "maxLength": 63,
                "pattern": "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$",
                "description": "What kind of system it is, such as site, region, tenant, edge or lab. The list is open."
            }
        }
    });
    let status = json!({
        "type": "object",
        "properties": {
            "id": {
                "type": "string",
                "description": "Made from the founding key. It never changes and no other system has it."
            },
            "refused": {
                "type": "string",
                "description": "Why no id was made."
            }
        }
    });
    let column = |name: &str, path: &str| json!({"name": name, "type": "string", "jsonPath": path});
    json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {
            "name": definition_key().name,
            "annotations": { SHAPE: SHAPE_HERE.to_string() }
        },
        "spec": {
            "group": GROUP,
            "scope": "Cluster",
            "names": {
                "kind": KIND, "listKind": "SystemList", "plural": "systems", "singular": "system"
            },
            "versions": [{
                "name": VERSION,
                "served": true,
                "storage": true,
                "subresources": { "status": {} },
                "additionalPrinterColumns": [
                    (column("Id", ".status.id")),
                    (column("Type", ".spec.type")),
                    {"name": "Age", "type": "date", "jsonPath": ".metadata.creationTimestamp"}
                ],
                "schema": { "openAPIV3Schema": {
                    "type": "object",
                    "required": ["spec"],
                    "properties": {
                        "metadata": {"type": "object"},
                        "spec": spec,
                        "status": status
                    },
                    "x-kubernetes-validations": [{
                        "rule": (["self.metadata.name == '", THIS, "'"].concat()),
                        "message": (["the system this is stored in is named ", THIS].concat())
                    }]
                } }
            }]
        }
    })
}

fn shape_of(definition: &Value) -> u32 {
    definition["metadata"]["annotations"][SHAPE]
        .as_str()
        .and_then(|shape| shape.parse().ok())
        .unwrap_or_default()
}

/// Serves the kind and gives the declared system its id.
pub(crate) struct KnownAs {
    store: Arc<StoreMesh>,
}

impl KnownAs {
    pub(crate) const fn new(store: Arc<StoreMesh>) -> Self {
        Self { store }
    }

    async fn define(&self, report: &mut ReconcileReport) -> Result<(), ControllerError> {
        let key = definition_key();
        let command = match self.store.get(&key).await {
            Some(held) if shape_of(&held) >= SHAPE_HERE => return Ok(()),
            Some(_) => {
                let ours = definition();
                let part = json!({
                    "metadata": { "annotations": ours["metadata"]["annotations"] },
                    "spec": ours["spec"]
                });
                ResourceCommand::patch(key, part, Reason::Controller)
            }
            None => ResourceCommand::put(key, definition(), Reason::Controller),
        };
        report.record(Effect::of(self.store.propose(command).await?.op));
        Ok(())
    }

    async fn name(&self, report: &mut ReconcileReport) -> Result<(), ControllerError> {
        let Some(system) = self.store.get(&place()).await else {
            return Ok(());
        };
        report.objects_examined += 1;
        let declared = system["spec"]["foundingKey"].as_str().unwrap_or_default();
        let status = match id_of(declared) {
            Ok(id) => json!({"id": id, "refused": null}),
            Err(why) => json!({"id": null, "refused": why}),
        };
        let says = |field: &str| system["status"].get(field).cloned().unwrap_or_default();
        if says("id") == status["id"] && says("refused") == status["refused"] {
            return Ok(());
        }
        tracing::info!(id = %status["id"], refused = %status["refused"], "who this system is");
        let command =
            ResourceCommand::patch(place(), json!({"status": status}), Reason::Controller);
        report.record(Effect::of(self.store.propose(command).await?.op));
        Ok(())
    }
}

impl DeclaresReads for KnownAs {
    fn reads(&self) -> Reads {
        Reads::of(&[
            gvk("apiextensions.k8s.io", "v1", "CustomResourceDefinition"),
            gvk(GROUP, VERSION, KIND),
        ])
    }
}

#[async_trait::async_trait]
impl Controller for KnownAs {
    fn name(&self) -> &'static str {
        "system-identity"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let mut report = ReconcileReport::default();
        self.define(&mut report).await?;
        self.name(&mut report).await?;
        Ok(ReconcileOutcome::new(report, ReconcileResult::Done))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 8410, section 10.1.
    const PUBLIC: &str = "MCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE=";

    #[test]
    fn one_key_gives_one_id_and_what_is_no_key_gives_none() {
        let id = id_of(PUBLIC).unwrap();
        assert_eq!(id.len(), ID_SIGNS);
        assert!(
            id.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_uppercase())
        );
        assert_eq!(id_of(PUBLIC).unwrap(), id, "it never changes");
        let nobody = ["MCowBQYDK2VwAyEA", &"A".repeat(43), "="].concat();
        for not_a_key in ["", "site", &PUBLIC[..40], &nobody] {
            assert!(id_of(not_a_key).is_err(), "{not_a_key}");
        }
    }

    #[test]
    fn an_older_engenho_leaves_a_newer_shape_alone() {
        assert_eq!(shape_of(&definition()), SHAPE_HERE);
        assert_eq!(shape_of(&json!({"metadata": {}})), 0);
    }
}
