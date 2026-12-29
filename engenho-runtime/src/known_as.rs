//! Who this system is. A person declares it once, as a `System` named `this`:
//! the public half of a founding key that is kept away from every machine,
//! and a word for what kind of system it is. The id is made from that key, so
//! nobody hands numbers out and no two systems meet in one. Another founding
//! key is another system: it cannot be changed.

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use ed25519_dalek::VerifyingKey;
use engenho_control_types::pin::Spki;
use engenho_controllers::{
    Controller, ControllerError, DeclaresReads, Effect, Reads, ReconcileOutcome, ReconcileReport,
    ReconcileResult, gvk,
};
use engenho_store::{Reason, ResourceCommand, ResourceKey, ResourceOp, StoreMesh};
use serde_json::{Value, json};

use crate::signing_key::{self, Grant, Held};

const GROUP: &str = "engenho.io";
const VERSION: &str = "v1";
const KIND: &str = "System";
/// The one `System` that is the system it is stored in.
const THIS: &str = "this";

/// On the definition, how new its shape is. While a system is upgraded an
/// older engenho may hold the duty, and it leaves a newer shape alone.
const SHAPE: &str = "engenho.io/shape";
const SHAPE_HERE: u32 = 2;

/// The one line between the first and the last of
/// `openssl pkey -in founding.pem -pubout`, for an ed25519 key. The last sign
/// carries four bits of the key and two that are nothing, which are zero: one
/// key has one spelling.
const KEY_LINE: &str = "^MCowBQYDK2VwAyEA[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=$";

/// 160 bits, so an id is also a name and a label.
const ID_SIGNS: usize = 40;

/// The founding key with this public half, and the id of its system.
///
/// # Errors
///
/// It is no ed25519 key on one line.
fn founded_by(founding_key: &str) -> Result<(VerifyingKey, String), String> {
    let refused = |why: &dyn std::fmt::Display| format!("spec.foundingKey: {why}");
    let key = signing_key::read_line(founding_key).map_err(|e| refused(&e))?;
    let der = B64.decode(founding_key).map_err(|e| refused(&e))?;
    if key.is_weak() {
        return Err(refused(&"anyone can sign for this key"));
    }
    let of = Spki::of_spki_der(&der).to_string();
    let digest = of.trim_start_matches("sha256:");
    Ok((key, digest.chars().take(ID_SIGNS).collect()))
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
            },
            "signer": {
                "type": "object",
                "description": "The key this system signs with, granted by the founding key. Another may be declared at any time and the id stays.",
                "required": ["key", "until", "proof"],
                "properties": {
                    "key": {
                        "type": "string",
                        "pattern": KEY_LINE,
                        "description": "What status.next said."
                    },
                    "until": {
                        "type": "string",
                        "format": "date-time",
                        "maxLength": 40,
                        "description": "It is refused from then on."
                    },
                    "proof": {
                        "type": "string",
                        "pattern": "^[A-Za-z0-9+/]{86}==$",
                        "description": "The founding key's signature, in base64, over five lines: engenho.io/v1 signer, the id, the key, until, and an empty one."
                    }
                }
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
            },
            "next": {
                "type": "string",
                "description": "The public half of the key to be granted next. Its private half never left this system."
            },
            "signer": {
                "type": "object",
                "description": "The grant this system signs under.",
                "properties": {
                    "key": {"type": "string"},
                    "until": {"type": "string"},
                    "proof": {"type": "string"}
                }
            },
            "signerRefused": {
                "type": "string",
                "description": "Why the declared signer is not the one in use."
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
        let status = match founded_by(declared) {
            Ok(founded) => {
                let Some(signs) = self.signs(&founded, &system, report).await? else {
                    return Ok(());
                };
                json!({
                    "id": founded.1, "refused": null,
                    "signer": signs.signer, "signerRefused": signs.refused, "next": signs.next
                })
            }
            Err(why) => json!({
                "id": null, "refused": why,
                "signer": null, "signerRefused": null, "next": null
            }),
        };
        let says = |field: &str| system["status"].get(field).cloned().unwrap_or_default();
        let told = status.as_object().into_iter().flatten();
        if told.clone().all(|(field, value)| says(field) == *value) {
            return Ok(());
        }
        tracing::info!(id = %status["id"], refused = %status["refused"], "who this system is");
        let command =
            ResourceCommand::patch(place(), json!({"status": status}), Reason::Controller);
        report.record(Effect::of(self.store.propose(command).await?.op));
        Ok(())
    }
}

impl KnownAs {
    /// Under which grant this system signs. `None` when somebody else changed
    /// the keys meanwhile: that change is looked at next.
    async fn signs(
        &self,
        (founding, id): &(VerifyingKey, String),
        system: &Value,
        report: &mut ReconcileReport,
    ) -> Result<Option<signing_key::Decided>, ControllerError> {
        let grant = |at: &Value| serde_json::from_value::<Grant>(at.clone()).ok();
        let kept = self.store.get_with_meta(&Held::place()).await;
        let at = kept.as_ref().map(|(_, meta)| meta.mod_revision);
        let held = kept.and_then(|(value, _)| Held::of(&value));
        let made = held.is_none();
        let mut held = held.map_or_else(Held::first, Ok).map_err(no_key)?;
        let decided = signing_key::decide(
            (id, founding),
            grant(&system["spec"]["signer"]),
            grant(&system["status"]["signer"]),
            &mut held,
            chrono::Utc::now(),
        )
        .map_err(no_key)?;
        if made || decided.changed {
            let command = ResourceCommand::Put {
                key: Held::place(),
                value: held.value(),
                expected: at,
                reason: Reason::Controller,
            };
            let op = self.store.propose(command).await?.op;
            report.record(Effect::of(op));
            if !matches!(op, ResourceOp::Created | ResourceOp::Replaced) {
                return Ok(None);
            }
        }
        Ok(Some(decided))
    }
}

fn no_key(why: String) -> ControllerError {
    ControllerError::Internal(["the key this system signs with: ", &why].concat())
}

impl DeclaresReads for KnownAs {
    fn reads(&self) -> Reads {
        Reads::of(&[
            gvk("apiextensions.k8s.io", "v1", "CustomResourceDefinition"),
            gvk(GROUP, VERSION, KIND),
            gvk("", "v1", "Secret"),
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
        let id = founded_by(PUBLIC).unwrap().1;
        assert_eq!(id.len(), ID_SIGNS);
        assert!(
            id.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_uppercase())
        );
        assert_eq!(founded_by(PUBLIC).unwrap().1, id, "it never changes");
        let nobody = ["MCowBQYDK2VwAyEA", &"A".repeat(43), "="].concat();
        for not_a_key in ["", "site", &PUBLIC[..40], &nobody] {
            assert!(founded_by(not_a_key).is_err(), "{not_a_key}");
        }
    }

    #[test]
    fn an_older_engenho_leaves_a_newer_shape_alone() {
        assert_eq!(shape_of(&definition()), SHAPE_HERE);
        assert_eq!(shape_of(&json!({"metadata": {}})), 0);
    }
}
