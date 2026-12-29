//! How a machine lives in a system without holding its key.
//!
//! It shows one claim at the door ([`OpenClaims`]). Once it is a member it asks
//! the others for what every member shares, and for a signature over each
//! certificate it needs ([`Vouched`]); a member that holds the system's key
//! answers ([`Holder`]).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use base64::Engine as _;
use engenho_apiserver::{
    Authority, ClusterCa, LeafAsk, LeafRole, LeafSeed, PkiError, PkiFile, SignedLeaf,
};
use engenho_control_types::pin::Spki;
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{Answers, Doorkeeper, JoinKey, RaftNodeId, ResourceKey, StoreMesh};
use serde::{Deserialize, Serialize};

use crate::cert_renewal::unix_now;
use crate::error::RuntimeError;
use crate::gossip::{Gossip, Known, Words};

/// The secrets a claim is kept in: upstream's bootstrap tokens.
const WHERE: &str = "kube-system";
const NAMED: &str = "bootstrap-token-";
const TYPE: &str = "bootstrap.kubernetes.io/token";
/// Only a token that says so lets a machine be a member. Upstream's usages
/// allow far less, so a token made for them opens nothing here.
const USAGE: &str = "usage-bootstrap-membership";
/// The key of the one machine that used the claim.
const TAKEN: &str = "engenho.io/taken-by";
/// The longest a certificate lasts that is given to a machine without the key.
const LONGEST: i64 = 400 * 86_400;
const ASK_AGAIN: Duration = Duration::from_millis(200);

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Question {
    Shared,
    Sign(LeafAsk),
    /// The words newer than these.
    Heard(Known),
}

/// What every member holds alike.
#[derive(Serialize, Deserialize)]
pub(crate) struct Shared {
    ca_cert_pem: String,
    /// The seed `ServiceAccount` tokens are signed with, base64.
    token_key: String,
}

impl Shared {
    pub(crate) fn token_key(&self) -> Result<[u8; 32], String> {
        base64::engine::general_purpose::STANDARD
            .decode(&self.token_key)
            .map_err(|e| e.to_string())?
            .try_into()
            .map_err(|_| "a token key of another length was told".into())
    }
}

/// What the first member that can say so tells every member holds.
pub(crate) async fn told(store: &StoreMesh) -> Result<Shared, String> {
    let question = serde_json::to_string(&Question::Shared).map_err(|e| e.to_string())?;
    let answer = store.ask_the_others(&question).await?;
    serde_json::from_str(&answer).map_err(|e| e.to_string())
}

/// The words `member` knows that are newer than the `known` ones.
pub(crate) async fn heard_by(
    store: &StoreMesh,
    member: RaftNodeId,
    known: Known,
) -> Result<Words, String> {
    let question = serde_json::to_string(&Question::Heard(known)).map_err(|e| e.to_string())?;
    let answer = store.ask(member, &question).await?;
    serde_json::from_str(&answer).map_err(|e| e.to_string())
}

#[cfg(test)]
pub(crate) fn heard_question(question: &str) -> Result<Known, String> {
    match serde_json::from_str(question) {
        Ok(Question::Heard(known)) => Ok(known),
        other => Err(format!("{other:?}")),
    }
}

/// Answers other members for as long as this one holds what they ask for.
pub(crate) struct Holder {
    pub(crate) ca_cert_pem: String,
    pub(crate) data_dir: PathBuf,
    /// The system's key, where this node holds it.
    pub(crate) ca: Option<ClusterCa>,
    pub(crate) store: Weak<StoreMesh>,
    pub(crate) gossip: Arc<Gossip>,
}

impl Holder {
    async fn shared(&self, asker: RaftNodeId) -> Result<Shared, String> {
        let store = self.store.upgrade().ok_or("the store is closed")?;
        let key = crate::token_keys::give(&store, &self.data_dir, asker).await?;
        Ok(Shared {
            ca_cert_pem: self.ca_cert_pem.clone(),
            token_key: base64::engine::general_purpose::STANDARD.encode(key.as_bytes()),
        })
    }

    fn sign(&self, asker: RaftNodeId, ask: LeafAsk) -> Result<SignedLeaf, String> {
        let ca = self
            .ca
            .as_ref()
            .ok_or("this member holds no key to sign with")?;
        let ends = ask.lease.not_after.saturating_sub(unix_now()) <= LONGEST;
        if !ends && ask.role != LeafRole::FrontProxy {
            return Err("a machine without the system's key is given certificates that end".into());
        }
        ca.sign_leaf(&LeafAsk {
            member: Some(asker),
            ..ask
        })
        .map_err(|e| e.to_string())
    }
}

#[async_trait]
impl Answers for Holder {
    async fn answer(&self, asker: RaftNodeId, question: String) -> Result<String, String> {
        let words = |e: serde_json::Error| e.to_string();
        match serde_json::from_str(&question).map_err(words)? {
            Question::Shared => serde_json::to_string(&self.shared(asker).await?).map_err(words),
            Question::Sign(ask) => serde_json::to_string(&self.sign(asker, ask)?).map_err(words),
            Question::Heard(known) => {
                let store = self.store.upgrade().ok_or("the store is closed")?;
                let newer = self.gossip.tell(&store, asker, &known).await?;
                serde_json::to_string(&newer).map_err(words)
            }
        }
    }
}

/// Whether this node still has to be told what every member holds.
pub(crate) fn knows_too_little(data_dir: &Path, needs_ca: bool) -> bool {
    !PkiFile::SaKey.path(data_dir).exists()
        || (needs_ca && !PkiFile::CaCert.path(data_dir).exists())
}

/// Take over what every member holds, from whoever has it.
pub(crate) async fn take_over(
    store: &StoreMesh,
    data_dir: &Path,
    keeps_ca: bool,
    within: Duration,
) -> Result<(), RuntimeError> {
    let refused = |reason: String| RuntimeError::Mesh { reason };
    let deadline = tokio::time::Instant::now() + within;
    let shared = loop {
        match told(store).await {
            Ok(shared) => break shared,
            Err(why) if tokio::time::Instant::now() >= deadline => {
                return Err(refused(format!("nobody shared the system's keys: {why}")));
            }
            Err(_) => tokio::time::sleep(ASK_AGAIN).await,
        }
    };
    let key = shared.token_key().map_err(refused)?;
    let pki = |e: PkiError| RuntimeError::Server(e.into());
    if keeps_ca {
        PkiFile::CaCert
            .write(data_dir, shared.ca_cert_pem.as_bytes())
            .map_err(pki)?;
    }
    PkiFile::SaKey.write(data_dir, &key).map_err(pki)
}

/// A node's certificates, signed by a member that holds the system's key. What
/// was signed is kept, so a node starts again while no such member is reached.
pub(crate) struct Vouched {
    ca_cert_pem: String,
    seed: LeafSeed,
    data_dir: PathBuf,
    store: Weak<StoreMesh>,
    kept: tokio::sync::Mutex<Vec<(LeafAsk, SignedLeaf)>>,
}

impl Vouched {
    pub(crate) fn load(data_dir: &Path, store: &Arc<StoreMesh>) -> Result<Self, PkiError> {
        let path = PkiFile::CaCert.path(data_dir);
        let ca_cert_pem =
            std::fs::read_to_string(&path).map_err(|source| PkiError::Io { path, source })?;
        let kept = std::fs::read(PkiFile::Signed.path(data_dir))
            .ok()
            .and_then(|kept| serde_json::from_slice(&kept).ok())
            .unwrap_or_default();
        Ok(Self {
            ca_cert_pem,
            seed: LeafSeed::load_or_generate(data_dir)?,
            data_dir: data_dir.to_path_buf(),
            store: Arc::downgrade(store),
            kept: tokio::sync::Mutex::new(kept),
        })
    }

    async fn asked(&self, ask: &LeafAsk) -> Result<SignedLeaf, String> {
        let store = self.store.upgrade().ok_or("the store is closed")?;
        let question =
            serde_json::to_string(&Question::Sign(ask.clone())).map_err(|e| e.to_string())?;
        let answer = store.ask_the_others(&question).await?;
        serde_json::from_str(&answer).map_err(|e| e.to_string())
    }
}

#[async_trait]
impl Authority for Vouched {
    fn ca_cert_pem(&self) -> &str {
        &self.ca_cert_pem
    }

    fn leaf_seed(&self) -> &LeafSeed {
        &self.seed
    }

    async fn sign(&self, ask: &LeafAsk) -> Result<SignedLeaf, PkiError> {
        let asked = self.asked(ask).await;
        let mut kept = self.kept.lock().await;
        let same = |(known, signed): &(LeafAsk, SignedLeaf)| {
            known.role == ask.role
                && known.public_key == ask.public_key
                && signed.lease.not_after > unix_now()
        };
        match asked {
            Ok(signed) => {
                kept.retain(|(known, _)| {
                    std::mem::discriminant(&known.role) != std::mem::discriminant(&ask.role)
                });
                kept.push((ask.clone(), signed.clone()));
                let bytes =
                    serde_json::to_vec(&*kept).map_err(|e| PkiError::Renewal(e.to_string()))?;
                PkiFile::Signed.write(&self.data_dir, &bytes)?;
                Ok(signed)
            }
            Err(why) => kept
                .iter()
                .find(|one| same(one))
                .map(|(_, signed)| signed.clone())
                .ok_or(PkiError::Renewal(why)),
        }
    }
}

/// The open claims of this system, as its store holds them.
pub(crate) struct OpenClaims(pub(crate) Weak<StoreMesh>);

impl OpenClaims {
    fn key(name: &str) -> ResourceKey {
        ResourceKey::namespaced("", "v1", "Secret", WHERE, [NAMED, name].concat())
    }
}

/// The secret of the claim kept in `token`, while it is open at `now`.
fn open_secret(token: &serde_json::Value, name: &str, now: SystemTime) -> Option<String> {
    let said = |field: &str| {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(token["data"][field].as_str()?)
            .ok()?;
        String::from_utf8(bytes).ok()
    };
    let ends = engenho_types::time::parse_rfc3339_system_time(&said("expiration")?)?;
    let opens =
        token["type"] == TYPE && said(USAGE)? == "true" && said("token-id")? == name && now < ends;
    opens.then(|| said("token-secret")).flatten()
}

#[async_trait]
impl Doorkeeper for OpenClaims {
    async fn key_of(&self, name: &str) -> Option<JoinKey> {
        let token = self.0.upgrade()?.get(&Self::key(name)).await?;
        open_secret(&token, name, SystemTime::now()).map(|secret| JoinKey::of_claim(&secret))
    }

    async fn take(&self, name: &str, by: &Spki) -> Result<(), String> {
        let (store, key, by) = (
            self.0.upgrade().ok_or("the store is closed")?,
            Self::key(name),
            by.to_string(),
        );
        let (mut token, meta) = store.get_with_meta(&key).await.ok_or("the claim is gone")?;
        match token["metadata"]["annotations"][TAKEN].as_str() {
            Some(taken) if taken == by => return Ok(()),
            Some(_) => return Err("another machine used this claim".into()),
            None => {}
        }
        if open_secret(&token, name, SystemTime::now()).is_none() {
            return Err("the claim ended".into());
        }
        let system = store.get(&crate::known_as::place()).await;
        crate::edge::admits(system.as_ref(), &token, &by)?;
        token["metadata"]["annotations"][TAKEN] = by.into();
        let written = store
            .propose(ResourceCommand::Put {
                key,
                value: token,
                expected: Some(meta.mod_revision),
                reason: Reason::Operator,
            })
            .await
            .map_err(|e| e.to_string())?;
        match written.op {
            engenho_store::ResourceOp::Replaced => Ok(()),
            other => Err(format!("the claim was not taken: {other:?}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(edit: impl FnOnce(&mut serde_json::Value)) -> serde_json::Value {
        let said = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
        let mut token = serde_json::json!({
            "type": TYPE,
            "data": {
                "token-id": said("abcdef"),
                "token-secret": said("0123456789abcdef"),
                "expiration": said("2027-01-01T00:00:00Z"),
                USAGE: said("true"),
            }
        });
        edit(&mut token);
        token
    }

    #[test]
    fn only_an_open_claim_for_membership_has_a_key() {
        let now = engenho_types::time::parse_rfc3339_system_time("2026-12-31T00:00:00Z").unwrap();
        let opens = |token: &serde_json::Value| open_secret(token, "abcdef", now);
        assert_eq!(opens(&token(|_| {})).unwrap(), "0123456789abcdef");
        assert_eq!(open_secret(&token(|_| {}), "ghijkl", now), None);
        let late = now + Duration::from_secs(2 * 86_400);
        assert_eq!(open_secret(&token(|_| {}), "abcdef", late), None);
        for field in ["expiration", USAGE, "token-id"] {
            let without = token(|t| {
                t["data"].as_object_mut().unwrap().remove(field);
            });
            assert_eq!(opens(&without), None, "without {field}");
        }
        assert_eq!(opens(&token(|t| t["type"] = "Opaque".into())), None);
    }
}
