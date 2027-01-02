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

use crate::neighbours::{self, Us};
use crate::own_kinds::{OWN_GROUP, OwnKind, VERSION, say};
use crate::signing_key::{self, Grant, Held};

const KIND: &str = "System";
/// The one `System` that is the system it is stored in.
const THIS: &str = "this";

const SHAPE_HERE: u32 = 4;

/// The one line between the first and the last of
/// `openssl pkey -in founding.pem -pubout`, for an ed25519 key. The last sign
/// carries four bits of the key and two that are nothing, which are zero: one
/// key has one spelling.
pub(crate) const KEY_LINE: &str = "^MCowBQYDK2VwAyEA[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=$";

/// 160 bits, so an id is also a name and a label.
const ID_SIGNS: usize = 40;

/// The founding key with this public half, and the id of its system.
///
/// # Errors
///
/// It is no ed25519 key on one line.
pub(crate) fn founded_by(founding_key: &str) -> Result<(VerifyingKey, String), String> {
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

pub(crate) fn place() -> ResourceKey {
    ResourceKey::this_system()
}

fn kind() -> OwnKind {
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
            "edge": (crate::edge::schema()),
            "lets": (neighbours::types_schema()),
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
    OwnKind {
        kind: KIND,
        plural: "systems",
        shape: SHAPE_HERE,
        columns: &[("Id", ".status.id"), ("Type", ".spec.type")],
        spec,
        status,
        rules: json!([{
            "rule": (["self.metadata.name == '", THIS, "'"].concat()),
            "message": (["the system this is stored in is named ", THIS].concat())
        }]),
    }
}

/// Serves the kinds, gives the declared system its id and its key, and tends
/// its ties to others.
pub(crate) struct KnownAs {
    store: Arc<StoreMesh>,
}

impl KnownAs {
    pub(crate) const fn new(store: Arc<StoreMesh>) -> Self {
        Self { store }
    }

    /// This system, once it has a key to speak with.
    async fn name(&self, report: &mut ReconcileReport) -> Result<Option<Us>, ControllerError> {
        let Some(system) = self.store.get(&place()).await else {
            return Ok(None);
        };
        report.objects_examined += 1;
        let declared = system["spec"]["foundingKey"].as_str().unwrap_or_default();
        let (status, us) = match founded_by(declared) {
            Ok(founded) => {
                let Some((signs, held)) = self.signs(&founded, &system, report).await? else {
                    return Ok(None);
                };
                let status = json!({
                    "id": founded.1, "refused": null,
                    "signer": signs.signer, "signerRefused": signs.refused, "next": signs.next
                });
                let with = signs.signer.zip(held.into_current());
                let us = with.map(|(grant, key)| Us {
                    id: founded.1,
                    grant,
                    key,
                    kind: system["spec"]["type"].as_str().unwrap_or_default().into(),
                    reads: neighbours::READS.into(),
                });
                (status, us)
            }
            Err(why) => (
                json!({
                    "id": null, "refused": why,
                    "signer": null, "signerRefused": null, "next": null
                }),
                None,
            ),
        };
        if say(&self.store, place(), &system, &status, report).await? {
            tracing::info!(id = %status["id"], refused = %status["refused"], "who this system is");
        }
        Ok(us)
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
    ) -> Result<Option<(signing_key::Decided, Held)>, ControllerError> {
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
        Ok(Some((decided, held)))
    }
}

fn no_key(why: String) -> ControllerError {
    ControllerError::Internal(["the key this system signs with: ", &why].concat())
}

impl DeclaresReads for KnownAs {
    fn reads(&self) -> Reads {
        Reads::of(&[
            gvk("apiextensions.k8s.io", "v1", "CustomResourceDefinition"),
            gvk(OWN_GROUP, VERSION, KIND),
            gvk(OWN_GROUP, VERSION, "Neighbour"),
            gvk(OWN_GROUP, VERSION, "Hello"),
            gvk(OWN_GROUP, VERSION, "News"),
            gvk(OWN_GROUP, VERSION, "Offer"),
            gvk("", "v1", "Service"),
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
        let own = neighbours::kinds().into_iter().chain(crate::news::kinds());
        for kind in own.chain([kind()]) {
            kind.serve(&self.store, &mut report).await?;
        }
        let us = self.name(&mut report).await?;
        let next = neighbours::tend(&self.store, us.as_ref(), &mut report).await?;
        let again = next.and_then(|next| next.to_std().ok());
        let result = again.map_or(ReconcileResult::Done, ReconcileResult::Requeue);
        Ok(ReconcileOutcome::new(report, result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store that has a kind takes only a newer shape of it, so a change
    /// without a new number would reach new stores alone. Change both here.
    #[test]
    fn a_kind_that_changed_says_a_newer_shape() {
        let told: Vec<(String, u32, String)> = neighbours::kinds()
            .into_iter()
            .chain([kind()])
            .chain(crate::news::kinds())
            .map(|kind| {
                let mut whole = kind.definition();
                whole.sort_all_objects();
                let digest = blake3::hash(whole.to_string().as_bytes()).to_hex();
                (kind.kind.to_owned(), kind.shape, digest[..16].to_owned())
            })
            .collect();
        let known = [
            ("Neighbour", 4, "22066c75478580c6"),
            ("Hello", 2, "8061e3ddef85670f"),
            ("System", 4, "ffee224a74a08fa1"),
            ("News", 1, "8e7f8e124451b759"),
            ("Offer", 1, "45588dc3afb1cd77"),
        ];
        let known = known.map(|(kind, shape, digest)| (kind.to_owned(), shape, digest.to_owned()));
        assert_eq!(told, known);
    }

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
}
