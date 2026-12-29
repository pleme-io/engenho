//! The key this system signs with, under its founding key.
//!
//! The founding key is kept away from every machine, so it signs one thing:
//! which key speaks for the system, and until when. engenho always holds one
//! key more than it uses and says its public half. A person signs that, and
//! declares it. The private half is made here and never carried anywhere.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chrono::{DateTime, Utc};
use ed25519_dalek::pkcs8::{DecodePublicKey as _, EncodePublicKey as _};
use ed25519_dalek::{Signature, SigningKey, VerifyingKey};
use engenho_store::ResourceKey;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const CURRENT: &str = "current";
const NEXT: &str = "next";

/// What a person declares, and what another system believes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Grant {
    /// The public half of the key that signs, on one line.
    pub key: String,
    /// It is refused from then on.
    pub until: String,
    /// The founding key's signature over [`statement`].
    pub proof: String,
}

#[cfg(test)]
impl Grant {
    pub(crate) fn signed(founding: &SigningKey, id: &str, key: &str, until: &str) -> Self {
        use ed25519_dalek::Signer as _;
        let mut grant = Self {
            key: key.into(),
            until: until.into(),
            proof: String::new(),
        };
        let proof = founding.sign(statement(id, &grant).as_bytes());
        grant.proof = B64.encode(proof.to_bytes());
        grant
    }
}

/// What the founding key signs.
fn statement(id: &str, grant: &Grant) -> String {
    ["engenho.io/v1 signer", id, &grant.key, &grant.until, ""].join("\n")
}

/// The founding key signed this grant for the system `id`.
fn proven(id: &str, founding: &VerifyingKey, grant: &Grant) -> bool {
    let signed = B64
        .decode(&grant.proof)
        .ok()
        .and_then(|bytes| Signature::from_slice(&bytes).ok());
    signed.is_some_and(|proof| {
        founding
            .verify_strict(statement(id, grant).as_bytes(), &proof)
            .is_ok()
    })
}

fn ended(grant: &Grant, now: DateTime<Utc>) -> bool {
    DateTime::parse_from_rfc3339(&grant.until).map_or(true, |until| until <= now)
}

/// Whether the system `id` signs under this grant, or why not.
pub(crate) fn stands(
    id: &str,
    founding: &VerifyingKey,
    grant: &Grant,
    now: DateTime<Utc>,
) -> Result<(), &'static str> {
    if !proven(id, founding, grant) {
        return Err("the founding key did not sign this");
    }
    if ended(grant, now) {
        return Err("it ended");
    }
    Ok(())
}

/// The key on the one line `openssl pkey -pubout` prints.
pub(crate) fn read_line(line: &str) -> Result<VerifyingKey, String> {
    let der = B64.decode(line).map_err(|e| e.to_string())?;
    VerifyingKey::from_public_key_der(&der).map_err(|e| e.to_string())
}

fn line(key: &SigningKey) -> Result<String, String> {
    let der = key.verifying_key().to_public_key_der();
    der.map(|der| B64.encode(der.as_bytes()))
        .map_err(|e| e.to_string())
}

/// The private halves: the one in use, and the one to be signed next.
pub(crate) struct Held {
    current: Option<SigningKey>,
    next: SigningKey,
}

impl Held {
    pub(crate) fn into_current(self) -> Option<SigningKey> {
        self.current
    }

    pub(crate) fn place() -> ResourceKey {
        ResourceKey::namespaced("", "v1", "Secret", "kube-system", "system-signer")
    }

    pub(crate) fn first() -> Result<Self, String> {
        let next = fresh()?;
        Ok(Self {
            current: None,
            next,
        })
    }

    /// `None` when it holds no next key that can be read.
    pub(crate) fn of(kept: &Value) -> Option<Self> {
        let key = |which: &str| {
            let seed = B64.decode(kept["data"][which].as_str()?).ok()?;
            Some(SigningKey::from_bytes(&seed.try_into().ok()?))
        };
        Some(Self {
            current: key(CURRENT),
            next: key(NEXT)?,
        })
    }

    pub(crate) fn value(&self) -> Value {
        let key = Self::place();
        let mut data = json!({ NEXT: B64.encode(self.next.to_bytes()) });
        if let Some(current) = &self.current {
            data[CURRENT] = B64.encode(current.to_bytes()).into();
        }
        json!({
            "apiVersion": "v1",
            "kind": key.kind,
            "metadata": { "name": key.name, "namespace": key.namespace },
            "type": "engenho.io/signer",
            "data": data
        })
    }
}

fn fresh() -> Result<SigningKey, String> {
    let seed = crate::entropy::random::<32>().map_err(|e| e.to_string())?;
    Ok(SigningKey::from_bytes(&seed))
}

/// What is to be done about the declared grant.
#[derive(Debug)]
pub(crate) struct Decided {
    /// The grant this system signs under.
    pub signer: Option<Grant>,
    /// Why the declared one is not it.
    pub refused: Option<String>,
    /// The public half to be signed next.
    pub next: String,
    /// The keys are held in another way now, and are to be kept.
    pub changed: bool,
}

/// `before` is the grant it signed under until now. A declared one that is no
/// good does not take it away; the same key declared to have ended does.
pub(crate) fn decide(
    (id, founding): (&str, &VerifyingKey),
    declared: Option<Grant>,
    before: Option<Grant>,
    held: &mut Held,
    now: DateTime<Utc>,
) -> Result<Decided, String> {
    let current = held.current.as_ref().map(line).transpose()?;
    let next = line(&held.next)?;
    let good = |grant: &Grant| stands(id, founding, grant, now).is_ok();
    let in_use = |grant: &Grant| Some(&grant.key) == current.as_ref();
    let Some(declared) = declared else {
        return Ok(Decided {
            signer: None,
            refused: None,
            next,
            changed: false,
        });
    };
    let why = if !proven(id, founding, &declared) {
        "the founding key did not sign this"
    } else if ended(&declared, now) {
        if in_use(&declared) {
            return Ok(Decided {
                signer: None,
                refused: Some("it ended".into()),
                next,
                changed: false,
            });
        }
        "it ended"
    } else if in_use(&declared) {
        return Ok(Decided {
            signer: Some(declared),
            refused: None,
            next,
            changed: false,
        });
    } else if declared.key == next {
        held.current = Some(std::mem::replace(&mut held.next, fresh()?));
        return Ok(Decided {
            signer: Some(declared),
            refused: None,
            next: line(&held.next)?,
            changed: true,
        });
    } else {
        "this system does not hold that key: sign status.next"
    };
    Ok(Decided {
        signer: before.filter(|grant| in_use(grant) && good(grant)),
        refused: Some(why.into()),
        next,
        changed: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "0123";
    const LATER: &str = "2030-01-01T00:00:00Z";

    fn at(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text).unwrap().to_utc()
    }

    fn sign(founding: &SigningKey, key: &str, until: &str) -> Grant {
        Grant::signed(founding, ID, key, until)
    }

    #[test]
    fn a_key_signs_from_when_it_is_granted_until_it_ends_or_another_is() {
        let founding = SigningKey::from_bytes(&[7; 32]);
        let who = founding.verifying_key();
        let mut held = Held::first().unwrap();
        let mut told = |declared: &Grant, before: Option<&Grant>, now: &str| {
            let (declared, before) = (Some(declared.clone()), before.cloned());
            let decided = decide((ID, &who), declared, before, &mut held, at(now)).unwrap();
            held = Held::of(&held.value()).unwrap();
            decided
        };
        let now = "2029-01-01T00:00:00Z";
        let nothing = sign(&founding, "", LATER);

        let first = sign(&founding, &told(&nothing, None, now).next, LATER);
        let mut forged = first.clone();
        forged.until = "2040-01-01T00:00:00Z".into();
        assert_eq!(told(&forged, None, now).signer, None, "signed for less");
        let one = told(&first, None, now);
        assert!(one.changed && one.signer.as_ref() == Some(&first));
        let again = told(&first, Some(&first), now);
        assert!(!again.changed && again.next == one.next);

        let kept = told(&nothing, Some(&first), now);
        assert!(kept.signer.as_ref() == Some(&first) && kept.refused.is_some());
        assert_eq!(told(&nothing, Some(&first), LATER).signer, None, "it ended");
        let short = sign(&founding, &first.key, now);
        assert_eq!(told(&short, Some(&first), now).signer, None, "taken back");

        let second = sign(&founding, &one.next, LATER);
        assert_eq!(
            told(&second, Some(&first), now).signer.as_ref(),
            Some(&second)
        );
        let old = told(&first, Some(&second), now);
        assert_eq!(old.signer.as_ref(), Some(&second), "the old one is no more");
        assert!(old.refused.unwrap().contains("does not hold"));
    }
}
