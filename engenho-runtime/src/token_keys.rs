//! The key `ServiceAccount` tokens are signed with, and how it is changed.
//!
//! Every member holds the same key, so a machine that leaves takes it along.
//! It is worth nothing there: the members that stay get another one first, and
//! once their pods hold tokens of it the old one ends.
//!
//! The history holds the public halves ([`Keys`]), newest first, and who was
//! given the newest. A token is good under any of them. The private half goes
//! from member to member over the mesh, and is written down as given before it
//! is ([`give`]). The leader changes it ([`TokenKeys::tend`]); every member
//! follows ([`TokenKeys::follow`]).

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use ed25519_dalek::{SigningKey, VerifyingKey};
use engenho_apiserver::PkiFile;
use engenho_apiserver::sa_token::Live;
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::revision::Revision;
use engenho_store::{Format, RaftNodeId, ResourceKey, ResourceOp, StoreMesh};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::leaving::{MEMBER, is_leaving, said};

/// How often a member looks whether the key was changed.
const LOOK_AGAIN: Duration = Duration::from_millis(500);
/// How long a new key is only accepted, so that every member knows it before
/// one of them signs with it.
const KNOWN_FIRST: Duration = Duration::from_secs(3);
/// How long the leader looks for somebody that holds the newest key before it
/// makes another.
const LOST_AFTER: Duration = Duration::from_secs(30);
/// How often two writers of the record may meet.
const TRIES: usize = 8;

/// The record of the system, under a kind the API does not serve.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Keys {
    /// Newest first.
    keys: Vec<Known>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Known {
    /// The public half, base64.
    public: String,
    since: String,
    /// Every member it was given to.
    given_to: BTreeSet<RaftNodeId>,
}

impl Known {
    fn half(&self) -> Option<VerifyingKey> {
        let bytes = B64.decode(&self.public).ok()?;
        VerifyingKey::from_bytes(&bytes.try_into().ok()?).ok()
    }

    fn age(&self) -> Duration {
        engenho_types::time::age_since_rfc3339(&self.since).unwrap_or_default()
    }
}

fn public_of(key: &SigningKey) -> String {
    B64.encode(key.verifying_key().to_bytes())
}

fn place() -> ResourceKey {
    ResourceKey::cluster_scoped("engenho.io", "v1", "TokenKeys", "system")
}

async fn read(store: &StoreMesh) -> Option<(Keys, Revision)> {
    let (value, meta) = store.get_with_meta(&place()).await?;
    let keys: Keys = serde_json::from_value(value["spec"].clone()).ok()?;
    (!keys.keys.is_empty()).then_some((keys, meta.mod_revision))
}

/// Whether the record was as `over` and is now `keys`.
async fn write(store: &StoreMesh, keys: &Keys, over: Option<Revision>) -> Result<bool, String> {
    let value = serde_json::json!({
        "apiVersion": "engenho.io/v1",
        "kind": "TokenKeys",
        "metadata": { "name": "system" },
        "spec": keys,
    });
    let command = ResourceCommand::Put {
        key: place(),
        value,
        expected: over,
        reason: Reason::Controller,
    };
    let written = store.propose(command).await.map_err(|e| e.to_string())?;
    Ok(matches!(
        written.op,
        ResourceOp::Created | ResourceOp::Replaced
    ))
}

fn kept_in(data_dir: &Path) -> std::io::Result<SigningKey> {
    engenho_apiserver::sa_token::load_or_generate_sa_key(data_dir).map(|pair| pair.signing)
}

/// The key this member holds, for the member `asker`, which is written down
/// first. One that leaves is given nothing, and an older key than the newest
/// is not given at all.
pub(crate) async fn give(
    store: &StoreMesh,
    data_dir: &Path,
    asker: RaftNodeId,
) -> Result<SigningKey, String> {
    for _ in 0..TRIES {
        let held = kept_in(data_dir).map_err(|e| e.to_string())?;
        let Some((mut keys, at)) = read(store).await else {
            return Ok(held);
        };
        if keys.keys[0].public != public_of(&held) {
            return Err("this member does not hold the newest key yet".into());
        }
        if leaving(store).await.contains(&asker) {
            return Err("a machine that leaves is given no key".into());
        }
        if !keys.keys[0].given_to.insert(asker) || write(store, &keys, Some(at)).await? {
            return Ok(held);
        }
    }
    Err("the record of the keys changes too often".into())
}

/// The members whose Node is being deleted.
async fn leaving(store: &StoreMesh) -> BTreeSet<RaftNodeId> {
    let nodes = store.list("", "v1", "Node", None).await;
    nodes
        .iter()
        .filter(|(_, node)| is_leaving(node))
        .filter_map(|(_, node)| said(node, MEMBER)?.parse().ok())
        .collect()
}

/// The keys as this member uses them.
pub(crate) struct TokenKeys {
    data_dir: PathBuf,
    /// A token signed with one of these is good.
    pub(crate) accepted: Live<Vec<VerifyingKey>>,
    /// Tokens are signed with this one here.
    pub(crate) signing: Live<SigningKey>,
    /// One made here that the history does not hold yet.
    made: Mutex<Option<SigningKey>>,
    /// One that is held and not signed with yet.
    next: Mutex<Option<(SigningKey, Instant)>>,
}

fn held<T>(slot: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

impl TokenKeys {
    pub(crate) fn load(data_dir: &Path) -> std::io::Result<Self> {
        let key = kept_in(data_dir)?;
        Ok(Self {
            data_dir: data_dir.to_path_buf(),
            accepted: key.verifying_key().into(),
            signing: key.into(),
            made: Mutex::default(),
            next: Mutex::default(),
        })
    }

    /// Follow the record for as long as the store is there.
    pub(crate) async fn follow(self: Arc<Self>, store: Weak<StoreMesh>) {
        while let Some(store) = store.upgrade() {
            if let Err(why) = self.look(&store).await {
                tracing::debug!(%why, "the newest token key is not here yet");
            }
            drop(store);
            tokio::time::sleep(LOOK_AGAIN).await;
        }
    }

    /// Write the first record of a system that begins now: its key was never
    /// held by anybody who left.
    pub(crate) async fn begin(&self, store: &StoreMesh) -> Result<(), String> {
        if read(store).await.is_some() {
            return Ok(());
        }
        let members = store.members().await;
        let first = Known {
            public: public_of(&self.signing.now()),
            since: engenho_types::time::now_rfc3339_utc(),
            given_to: members.into_iter().map(|(id, ..)| id).collect(),
        };
        let keys = Keys { keys: vec![first] };
        write(store, &keys, None).await.map(drop)
    }

    /// Do once what the record says.
    pub(crate) async fn look(&self, store: &StoreMesh) -> Result<(), String> {
        let Some((keys, _)) = read(store).await else {
            return Ok(());
        };
        let good: Vec<VerifyingKey> = keys.keys.iter().filter_map(Known::half).collect();
        if *self.accepted.now() != good {
            self.accepted.put(good.clone());
        }
        let newest = &keys.keys[0].public;
        if !self.holds(newest) {
            let key = self.fetch(store, newest).await?;
            PkiFile::SaKey
                .write(&self.data_dir, key.as_bytes())
                .map_err(|e| e.to_string())?;
            *held(&self.next) = Some((key, Instant::now()));
        }
        let mut next = held(&self.next);
        let signs = self.signing.now().verifying_key();
        if let Some((key, since)) = next.take() {
            if since.elapsed() < KNOWN_FIRST && good.contains(&signs) {
                *next = Some((key, since));
            } else {
                self.signing.put(key);
                tracing::info!("service account tokens are signed with a new key");
            }
        }
        Ok(())
    }

    fn holds(&self, public: &str) -> bool {
        let next = held(&self.next).as_ref().map(|(key, _)| public_of(key));
        next.unwrap_or_else(|| public_of(&self.signing.now())) == public
    }

    async fn fetch(&self, store: &StoreMesh, public: &str) -> Result<SigningKey, String> {
        let is_it = |key: &SigningKey| public_of(key) == public;
        if let Some(key) = held(&self.made).take_if(|key| is_it(key)) {
            return Ok(key);
        }
        let told = crate::vouch::told(store).await?;
        let key = SigningKey::from_bytes(&told.token_key()?);
        is_it(&key)
            .then_some(key)
            .ok_or_else(|| "another key was told".into())
    }

    /// Change the key where somebody holds it who is no member or leaves, and
    /// end the old one once tokens had `overlap` to follow. Only the leader
    /// does this. Says whether nothing is left to do.
    pub(crate) async fn tend(&self, store: &StoreMesh, overlap: Duration) -> Result<bool, String> {
        let me = store.node_id();
        let leaving = leaving(store).await;
        let members: BTreeSet<RaftNodeId> = store
            .members()
            .await
            .into_iter()
            .map(|(id, ..)| id)
            .collect();
        let mut stay: BTreeSet<RaftNodeId> = members.difference(&leaving).copied().collect();
        if stay.is_empty() {
            stay.insert(me);
        }
        let known = read(store).await;
        let due = match &known {
            // A system whose members could not all follow never changed its
            // key, and nobody wrote down who left with it.
            None => store.all_read().await >= Format::KEYS,
            Some((keys, _)) => {
                let newest = &keys.keys[0];
                let lost = !self.holds(&newest.public) && newest.age() > LOST_AFTER;
                lost || !newest.given_to.is_subset(&stay)
            }
        };
        if due && !stay.contains(&me) {
            return Ok(false);
        }
        if due {
            let mut seed = [0u8; 32];
            getrandom::fill(&mut seed).map_err(|e| e.to_string())?;
            let key = SigningKey::from_bytes(&seed);
            let now = Known {
                public: public_of(&key),
                since: engenho_types::time::now_rfc3339_utc(),
                given_to: BTreeSet::from([me]),
            };
            let (before, at) = match known {
                Some((keys, at)) => (keys.keys, Some(at)),
                None => {
                    let first = Known {
                        public: public_of(&self.signing.now()),
                        since: now.since.clone(),
                        given_to: members,
                    };
                    (vec![first], None)
                }
            };
            *held(&self.made) = Some(key);
            let keys = Keys {
                keys: std::iter::once(now).chain(before).collect(),
            };
            write(store, &keys, at).await?;
            return Ok(false);
        }
        let Some((mut keys, at)) = known else {
            return Ok(false);
        };
        if keys.keys.len() > 1 {
            if keys.keys[0].age() >= overlap && self.holds(&keys.keys[0].public) {
                keys.keys.truncate(1);
                write(store, &keys, Some(at)).await?;
                tracing::info!("the token keys before the newest ended");
            }
            return Ok(false);
        }
        Ok(true)
    }
}

/// Whether `member` holds no key that is still good. A system that cannot
/// change its key yet says yes, or no machine of an older engenho could leave.
pub(crate) async fn has_none(store: &StoreMesh, member: RaftNodeId) -> bool {
    read(store)
        .await
        .is_none_or(|(keys, _)| keys.keys.len() == 1 && !keys.keys[0].given_to.contains(&member))
}

#[cfg(test)]
mod tests {
    use engenho_store::InProcessRouter;
    use engenho_store::testing::fast_config;
    use serde_json::json;

    use super::*;

    async fn alone() -> Arc<StoreMesh> {
        let store = StoreMesh::start(
            1,
            "in-process://1".into(),
            InProcessRouter::new(),
            fast_config("token-keys").unwrap(),
        )
        .await
        .unwrap();
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        Arc::new(store)
    }

    async fn node(store: &StoreMesh, name: &str, member: &str) -> ResourceKey {
        let key = ResourceKey::cluster_scoped("", "v1", "Node", name);
        let node = json!({
            "apiVersion": "v1", "kind": "Node",
            "metadata": {
                "name": name,
                "finalizers": [crate::leaving::FINALIZER],
                "annotations": { MEMBER: member }
            }
        });
        store
            .propose(ResourceCommand::put(key.clone(), node, Reason::Operator))
            .await
            .unwrap();
        key
    }

    #[tokio::test]
    async fn the_key_is_changed_when_one_that_holds_it_leaves_and_the_old_one_ends_after() {
        let (store, home) = (alone().await, tempfile::tempdir().unwrap());
        let keys = TokenKeys::load(home.path()).unwrap();
        let first = keys.signing.now().verifying_key();

        assert!(!keys.tend(&store, Duration::ZERO).await.unwrap());
        assert_eq!(*keys.accepted.now(), [first], "nobody looked yet");
        keys.look(&store).await.unwrap();
        assert_eq!(keys.accepted.now().len(), 2, "both are good at first");
        assert_eq!(keys.signing.now().verifying_key(), first);
        assert!(!has_none(&store, 2).await);

        assert!(!keys.tend(&store, Duration::from_secs(60)).await.unwrap());
        assert_eq!(read(&store).await.unwrap().0.keys.len(), 2, "too early");
        assert!(!keys.tend(&store, Duration::ZERO).await.unwrap());
        keys.look(&store).await.unwrap();
        let second = keys.signing.now().verifying_key();
        assert_ne!(
            second, first,
            "one that is no longer good is not signed with"
        );
        assert_eq!(*keys.accepted.now(), [second]);
        assert!(keys.tend(&store, Duration::ZERO).await.unwrap());

        let two = node(&store, "two", "2").await;
        let given = give(&store, home.path(), 2).await.unwrap();
        assert_eq!(given.verifying_key(), second);
        assert!(!has_none(&store, 2).await, "it is written down as given");

        store
            .propose(ResourceCommand::delete(two, Reason::Operator))
            .await
            .unwrap();
        for _ in 0..2 {
            keys.tend(&store, Duration::ZERO).await.unwrap();
            keys.look(&store).await.unwrap();
        }
        assert!(has_none(&store, 2).await);
        let third = keys.signing.now().verifying_key();
        assert_eq!(*keys.accepted.now(), [third]);
        assert_ne!(third, second);
        let refused = give(&store, home.path(), 2).await.unwrap_err();
        assert!(refused.contains("leaves"), "{refused}");
        assert_eq!(
            TokenKeys::load(home.path())
                .unwrap()
                .signing
                .now()
                .verifying_key(),
            third,
            "it is there after a restart"
        );
    }

    #[tokio::test]
    async fn a_system_that_begins_keeps_the_key_it_began_with() {
        let (store, home) = (alone().await, tempfile::tempdir().unwrap());
        let keys = TokenKeys::load(home.path()).unwrap();
        let first = keys.signing.now().verifying_key();
        keys.begin(&store).await.unwrap();
        assert!(keys.tend(&store, Duration::ZERO).await.unwrap());
        keys.look(&store).await.unwrap();
        assert_eq!(*keys.accepted.now(), [first]);
        assert_eq!(keys.signing.now().verifying_key(), first);
    }

    #[tokio::test]
    async fn a_key_that_was_lost_is_not_given_and_an_older_one_neither() {
        let (store, home) = (alone().await, tempfile::tempdir().unwrap());
        let keys = TokenKeys::load(home.path()).unwrap();
        keys.tend(&store, Duration::ZERO).await.unwrap();
        let refused = give(&store, home.path(), 2).await.unwrap_err();
        assert!(refused.contains("newest"), "{refused}");
    }
}
