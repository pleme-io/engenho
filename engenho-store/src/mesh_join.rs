use async_trait::async_trait;
use engenho_control_types::pin::Spki;
use serde::{Deserialize, Serialize};

use crate::format::Format;
use crate::network::LearnerVerdict;
use crate::type_config::RaftNodeId;

const REQUEST: &[u8] = b"engenho mesh join request v1";
const ANSWER: &[u8] = b"engenho mesh join answer v1";

#[derive(Clone)]
pub struct JoinKey([u8; 32]);

impl std::fmt::Debug for JoinKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JoinKey(..)")
    }
}

impl JoinKey {
    pub fn derive(cluster_secret: &[u8]) -> Self {
        Self(blake3::derive_key(
            "engenho mesh join key v1",
            cluster_secret,
        ))
    }

    /// The key of one claim. Whoever holds the claim's secret has it, and it
    /// opens nothing but that claim.
    #[must_use]
    pub fn of_claim(secret: &str) -> Self {
        Self(blake3::derive_key(
            "engenho mesh claim key v1",
            secret.as_bytes(),
        ))
    }

    fn mac(&self, label: &[u8], body: &[u8]) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new_keyed(&self.0);
        hasher.update(&(label.len() as u64).to_be_bytes());
        hasher.update(label);
        hasher.update(body);
        hasher.finalize()
    }

    pub(crate) fn open_request(&self, sealed: &Sealed) -> Option<JoinRequest> {
        self.open(REQUEST, sealed)
    }

    pub(crate) fn seal_answer(&self, answer: &JoinAnswer) -> Result<Sealed, serde_json::Error> {
        self.seal(ANSWER, answer)
    }

    fn seal<T: Serialize>(&self, label: &[u8], value: &T) -> Result<Sealed, serde_json::Error> {
        let body = serde_json::to_string(value)?;
        let mac = self.mac(label, body.as_bytes()).to_hex().to_string();
        Ok(Sealed {
            body,
            mac,
            claim: None,
        })
    }

    fn open<T: for<'de> Deserialize<'de>>(&self, label: &[u8], sealed: &Sealed) -> Option<T> {
        let expected = self.mac(label, sealed.body.as_bytes());
        let presented = blake3::Hash::from_hex(&sealed.mac).ok()?;
        (expected == presented)
            .then(|| serde_json::from_str(&sealed.body).ok())
            .flatten()
    }
}

/// What a machine asks to be let in with: the name of one claim, and the
/// secret that proves it, written `name.secret`.
#[derive(Clone, PartialEq, Eq)]
pub struct Claim {
    pub name: String,
    pub secret: String,
}

impl std::fmt::Debug for Claim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Claim")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl std::str::FromStr for Claim {
    type Err = String;

    fn from_str(token: &str) -> Result<Self, Self::Err> {
        let reads = |part: &str, long: usize| {
            part.len() == long
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        };
        token
            .trim()
            .split_once('.')
            .filter(|(name, secret)| reads(name, 6) && reads(secret, 16))
            .map(|(name, secret)| Self {
                name: name.into(),
                secret: secret.into(),
            })
            .ok_or_else(|| {
                "a claim is six and sixteen lower-case letters and digits with a dot between".into()
            })
    }
}

/// Knows the open claims of a system, and lets each be used by one machine.
#[async_trait]
pub trait Doorkeeper: Send + Sync {
    /// The key of the open claim `name`.
    async fn key_of(&self, name: &str) -> Option<JoinKey>;

    /// Give the claim to the machine whose key is `by`. The same machine may
    /// ask again, any other is refused.
    ///
    /// # Errors
    /// Why it is not given.
    async fn take(&self, name: &str, by: &Spki) -> Result<(), String>;
}

#[derive(Clone, Debug)]
pub struct JoinGate {
    pub cluster: String,
    shows: Shows,
}

/// What a machine can show at the door of its system. One that was let in by a
/// claim never opens the door to whoever holds the same secret.
#[derive(Clone, Debug)]
enum Shows {
    System(JoinKey),
    Claim { name: String, key: JoinKey },
    Nothing,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Sealed {
    body: String,
    mac: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) claim: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct JoinRequest {
    pub(crate) cluster: String,
    pub(crate) node_id: RaftNodeId,
    pub(crate) addr: String,
    pub(crate) nonce: String,
    #[serde(default)]
    pub(crate) reads: Format,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct JoinAnswer {
    pub(crate) nonce: String,
    pub(crate) seed: Spki,
    pub(crate) verdict: LearnerVerdict,
}

impl JoinGate {
    /// The gate of whoever holds the system's own secret.
    #[must_use]
    pub fn of_system(cluster: impl Into<String>, secret: &[u8]) -> Self {
        Self {
            cluster: cluster.into(),
            shows: Shows::System(JoinKey::derive(secret)),
        }
    }

    /// The gate of a machine that holds one claim.
    #[must_use]
    pub fn of_claim(cluster: impl Into<String>, claim: Claim) -> Self {
        Self {
            cluster: cluster.into(),
            shows: Shows::Claim {
                key: JoinKey::of_claim(&claim.secret),
                name: claim.name,
            },
        }
    }

    /// The gate of a member that has nothing left to show, and needs nothing.
    #[must_use]
    pub fn of_member(cluster: impl Into<String>) -> Self {
        Self {
            cluster: cluster.into(),
            shows: Shows::Nothing,
        }
    }

    const fn key(&self) -> Option<&JoinKey> {
        match &self.shows {
            Shows::System(key) | Shows::Claim { key, .. } => Some(key),
            Shows::Nothing => None,
        }
    }

    pub(crate) fn seal_request(&self, request: &JoinRequest) -> Result<Sealed, String> {
        let key = self.key().ok_or("this machine has no claim to show")?;
        let sealed = key.seal(REQUEST, request).map_err(|e| e.to_string())?;
        Ok(match &self.shows {
            Shows::Claim { name, .. } => Sealed {
                claim: Some(name.clone()),
                ..sealed
            },
            Shows::System(_) | Shows::Nothing => sealed,
        })
    }

    /// The key a request must be sealed with to be read here.
    pub(crate) async fn key_for(
        &self,
        sealed: &Sealed,
        door: Option<&dyn Doorkeeper>,
    ) -> Option<JoinKey> {
        match &sealed.claim {
            Some(name) => door?.key_of(name).await,
            None => match &self.shows {
                Shows::System(key) => Some(key.clone()),
                Shows::Claim { .. } | Shows::Nothing => None,
            },
        }
    }

    pub(crate) fn open_answer(&self, sealed: &Sealed) -> Option<JoinAnswer> {
        self.key()?.open(ANSWER, sealed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> JoinRequest {
        JoinRequest {
            cluster: "aldeia".into(),
            node_id: 1 << 52,
            addr: "127.0.0.1:7946".into(),
            nonce: "00".into(),
            reads: Format::NEWEST,
        }
    }

    #[test]
    fn a_sealed_request_opens_only_under_the_key_and_label_it_was_sealed_with() {
        let gate = JoinGate::of_system("aldeia", b"the cluster CA key");
        let other = JoinGate::of_system("aldeia", b"another CA key");
        let sealed = gate.seal_request(&request()).unwrap();
        assert_eq!(gate.key().unwrap().open_request(&sealed), Some(request()));
        assert_eq!(other.key().unwrap().open_request(&sealed), None);
        let as_answer: Option<JoinAnswer> = gate.key().unwrap().open(ANSWER, &sealed);
        assert_eq!(as_answer, None);
        let mut tampered = sealed.clone();
        tampered.body = tampered.body.replace("aldeia", "aldeib");
        assert_eq!(gate.key().unwrap().open_request(&tampered), None);
        let mut garbage = sealed;
        garbage.mac = "not hex".into();
        assert_eq!(gate.key().unwrap().open_request(&garbage), None);
    }

    struct Door;

    #[async_trait]
    impl Doorkeeper for Door {
        async fn key_of(&self, name: &str) -> Option<JoinKey> {
            (name == "abcdef").then(|| JoinKey::of_claim("0123456789abcdef"))
        }

        async fn take(&self, _: &str, _: &Spki) -> Result<(), String> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_claim_opens_the_door_of_a_system_and_never_of_another_claim_holder() {
        let claim: Claim = "abcdef.0123456789abcdef\n".parse().unwrap();
        let asks = JoinGate::of_claim("aldeia", claim);
        let sealed = asks.seal_request(&request()).unwrap();
        for member in [
            JoinGate::of_system("aldeia", b"the cluster CA key"),
            JoinGate::of_member("aldeia"),
        ] {
            let key = member.key_for(&sealed, Some(&Door)).await.unwrap();
            assert_eq!(key.open_request(&sealed), Some(request()));
            assert!(member.key_for(&sealed, None).await.is_none());
        }
        let unclaimed = Sealed {
            claim: None,
            ..sealed
        };
        assert!(asks.key_for(&unclaimed, Some(&Door)).await.is_none());
        let member = JoinGate::of_member("aldeia");
        assert!(member.key_for(&unclaimed, Some(&Door)).await.is_none());
        assert!(member.seal_request(&request()).is_err());
        for bad in [
            "abcdef",
            "abcde.0123456789abcdef",
            "ABCDEF.0123456789abcdef",
        ] {
            assert!(bad.parse::<Claim>().is_err(), "{bad}");
        }
    }
}
