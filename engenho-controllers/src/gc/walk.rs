//! One look over everything stored, for the collector.
//!
//! The walk is by reference. It keeps what names an owner, what is going and
//! waits for the collector first, and which of the named owners were seen. An
//! object whose every owner was seen, and is not itself waiting for it to go,
//! is settled: nothing more is read for it. So a tick costs two passes over
//! the catalog and one copy for each object that may have to go.

use std::collections::{HashMap, HashSet};

use engenho_store::{ResourceKey, ResourceValue, StoreMesh, revision::Revision};
use serde_json::Value;

use super::collect::{Candidate, FOREGROUND_DELETION, owner_references};
use crate::meta::ObjectMeta;

/// The finalizer an owner carries while what it made is let go of.
pub const ORPHAN_DEPENDENTS: &str = "orphan";

/// One entry of `metadata.ownerReferences`, as much as the walk needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Named {
    /// The owner's uid.
    pub uid: String,
    name: String,
    kind: String,
    group: String,
    /// `blockOwnerDeletion`: a foreground delete of the owner waits for this.
    pub blocks: bool,
}

impl Named {
    fn read(entry: &Value) -> Option<Self> {
        let text = |field: &str| entry.get(field).and_then(Value::as_str);
        Some(Self {
            uid: text("uid")?.to_owned(),
            name: text("name")?.to_owned(),
            kind: text("kind")?.to_owned(),
            group: text("apiVersion")?
                .rsplit_once('/')
                .map_or("", |(group, _)| group)
                .to_owned(),
            blocks: entry.get("blockOwnerDeletion").and_then(Value::as_bool) == Some(true),
        })
    }
}

/// An object that names an owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Owned {
    /// What [`super::collect`] takes.
    pub candidate: Candidate,
    /// The owners it names. `None` when an entry could not be read, which
    /// settles nothing.
    pub owners: Option<Vec<Named>>,
}

impl Owned {
    /// Whether it names the object `uid` as an owner.
    #[must_use]
    pub fn names(&self, uid: &str) -> bool {
        self.owners.iter().flatten().any(|o| o.uid == uid)
    }

    /// Whether a foreground delete of `uid` waits for it.
    #[must_use]
    pub fn blocks(&self, uid: &str) -> bool {
        self.owners
            .iter()
            .flatten()
            .any(|o| o.uid == uid && o.blocks)
    }
}

/// An object being deleted that waits for the collector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ending {
    /// Where it lives.
    pub key: ResourceKey,
    /// Its uid.
    pub uid: String,
    /// The revision it was seen at.
    pub at: Revision,
    /// Everything that holds it.
    pub finalizers: Vec<String>,
}

impl Ending {
    /// Whether `finalizer` holds it.
    #[must_use]
    pub fn held_by(&self, finalizer: &str) -> bool {
        self.finalizers.iter().any(|f| f == finalizer)
    }

    /// What holds it once `finalizer` does not.
    #[must_use]
    pub fn without(&self, finalizer: &str) -> Vec<&str> {
        self.finalizers
            .iter()
            .map(String::as_str)
            .filter(|f| *f != finalizer)
            .collect()
    }
}

struct Seen {
    group: String,
    kind: String,
    name: String,
    namespace: Option<String>,
    waiting: bool,
}

/// What one look found.
#[derive(Default)]
pub struct Walk {
    /// Everything that names an owner.
    pub owned: Vec<Owned>,
    /// Everything that is going and waits for the collector.
    pub ending: Vec<Ending>,
    seen: HashMap<String, Seen>,
}

fn finalizers(value: &Value) -> Vec<String> {
    value
        .pointer("/metadata/finalizers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

fn waits_for_what_it_made(value: &Value) -> bool {
    value.is_terminating() && value.has_finalizer(FOREGROUND_DELETION)
}

impl Walk {
    fn meet(&mut self, key: &ResourceKey, value: &ResourceValue, at: Revision) {
        if value.is_terminating()
            && (value.has_finalizer(FOREGROUND_DELETION) || value.has_finalizer(ORPHAN_DEPENDENTS))
            && let Some(uid) = value.uid()
        {
            self.ending.push(Ending {
                key: key.clone(),
                uid: uid.to_owned(),
                at,
                finalizers: finalizers(value),
            });
        }
        if owner_references(value).is_ok_and(<[Value]>::is_empty) {
            return;
        }
        if let Some(candidate) = Candidate::listed(key.clone(), value) {
            self.owned.push(Owned {
                candidate,
                owners: owner_references(value)
                    .ok()
                    .and_then(|refs| refs.iter().map(Named::read).collect()),
            });
        }
    }

    fn see(&mut self, key: &ResourceKey, uid: &str, value: &ResourceValue) {
        self.seen.insert(
            uid.to_owned(),
            Seen {
                group: key.group.clone(),
                kind: key.kind.clone(),
                name: key.name.clone(),
                namespace: key.namespace.clone(),
                waiting: waits_for_what_it_made(value),
            },
        );
    }

    /// Look over the store, at `namespace` alone where one is given. An owner
    /// is seen wherever it lives.
    pub async fn over(store: &StoreMesh, namespace: Option<&str>) -> Self {
        let mut walk = Self::default();
        store
            .for_each_resource(|key, value, meta| {
                if namespace.is_none() || key.namespace.as_deref() == namespace {
                    walk.meet(key, value, meta.mod_revision);
                }
            })
            .await;
        if walk.owned.is_empty() {
            return walk;
        }
        let wanted: HashSet<String> = walk
            .owned
            .iter()
            .flat_map(|o| o.owners.iter().flatten())
            .map(|o| o.uid.clone())
            .collect();
        store
            .for_each_resource(|key, value, _| {
                if let Some(uid) = value.uid().filter(|uid| wanted.contains(*uid)) {
                    walk.see(key, uid, value);
                }
            })
            .await;
        walk
    }

    /// Whether every owner `owned` names was seen where the reference says it
    /// lives, and none of them waits for `owned` to go.
    ///
    /// `false` proves nothing: [`super::collect`] then reads the owners live.
    #[must_use]
    pub fn settled(&self, owned: &Owned) -> bool {
        let at = owned.candidate.key.namespace.as_deref();
        owned.owners.as_ref().is_some_and(|owners| {
            owners.iter().all(|owner| {
                self.seen.get(&owner.uid).is_some_and(|seen| {
                    !seen.waiting
                        && seen.name == owner.name
                        && seen.kind == owner.kind
                        && seen.group == owner.group
                        && (seen.namespace.is_none() || seen.namespace.as_deref() == at)
                })
            })
        })
    }

    /// Whether `owned` is going and itself waits, along whatever it owns, for
    /// the object `uid`: then neither would ever go, and none is waited for.
    #[must_use]
    pub fn waits_in_a_circle(&self, owned: &Owned, uid: &str) -> bool {
        let mut at = vec![&owned.candidate];
        let mut been: HashSet<&str> = HashSet::new();
        while let Some(next) = at.pop() {
            let waits = next.being_deleted
                && self
                    .ending
                    .iter()
                    .any(|ending| ending.uid == next.uid && ending.held_by(FOREGROUND_DELETION));
            if !waits || !been.insert(&next.uid) {
                continue;
            }
            for blocker in self.owned.iter().filter(|o| o.blocks(&next.uid)) {
                if blocker.candidate.uid == uid {
                    return true;
                }
                at.push(&blocker.candidate);
            }
        }
        false
    }

    /// Whether `owned` goes because an owner waits for it, and has something
    /// of its own that has to go first.
    #[must_use]
    pub fn goes_last(&self, owned: &Owned) -> bool {
        let waited_for = owned
            .owners
            .iter()
            .flatten()
            .any(|o| self.seen.get(&o.uid).is_some_and(|seen| seen.waiting));
        waited_for && self.owned.iter().any(|o| o.blocks(&owned.candidate.uid))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn what_waits_for_itself_through_others_is_waited_for_by_none() {
        let going = |name: &str, owner: &str| {
            json!({ "metadata": { "name": name, "uid": name,
                "deletionTimestamp": "2026-10-15T12:00:00Z", "finalizers": [FOREGROUND_DELETION],
                "ownerReferences": [{ "apiVersion": "v1", "kind": "Pod", "name": owner,
                    "uid": owner, "blockOwnerDeletion": true }] } })
        };
        let walked = |of: &[(&str, &str)]| {
            let mut walk = Walk::default();
            for (name, owner) in of {
                let key = ResourceKey::namespaced("", "v1", "Pod", "n", *name);
                walk.meet(&key, &going(name, owner), Revision(1));
            }
            walk
        };
        let circle = walked(&[("a", "c"), ("b", "a"), ("c", "b")]);
        let b = circle.owned.iter().find(|o| o.names("a")).unwrap();
        assert!(circle.waits_in_a_circle(b, "a"));
        let line = walked(&[("b", "a"), ("c", "b")]);
        let b = line.owned.iter().find(|o| o.names("a")).unwrap();
        assert!(!line.waits_in_a_circle(b, "a"));
    }

    fn key(kind: &str, ns: &str, name: &str) -> ResourceKey {
        ResourceKey::namespaced("apps", "v1", kind, ns, name)
    }

    fn owned(ns: &str) -> Owned {
        let value = json!({"metadata": {"uid": "d", "ownerReferences": [
            {"apiVersion": "apps/v1", "kind": "Deployment", "name": "o", "uid": "u"}
        ]}});
        let mut walk = Walk::default();
        walk.meet(&key("ReplicaSet", ns, "d"), &value, Revision(1));
        walk.owned.remove(0)
    }

    fn seen(at: &ResourceKey, value: &Value) -> Walk {
        let mut walk = Walk::default();
        walk.see(at, "u", value);
        walk
    }

    #[test]
    fn an_object_is_settled_only_by_the_owner_its_reference_describes() {
        let live = json!({"metadata": {"uid": "u"}});
        let owned = owned("ns");
        assert!(seen(&key("Deployment", "ns", "o"), &live).settled(&owned));
        for elsewhere in [
            key("Deployment", "ns", "other"),
            key("StatefulSet", "ns", "o"),
            key("Deployment", "other", "o"),
            ResourceKey::namespaced("", "v1", "Deployment", "ns", "o"),
        ] {
            assert!(!seen(&elsewhere, &live).settled(&owned), "{elsewhere:?}");
        }
        assert!(!Walk::default().settled(&owned));
        let everywhere = ResourceKey::cluster_scoped("apps", "v1", "Deployment", "o");
        assert!(seen(&everywhere, &live).settled(&owned));
    }

    #[test]
    fn an_owner_that_waits_settles_nothing_and_one_that_lets_go_does() {
        let going = |finalizer: &str| {
            json!({"metadata": {"uid": "u", "deletionTimestamp": "2026-01-01T00:00:00Z",
                "finalizers": [finalizer]}})
        };
        let at = key("Deployment", "ns", "o");
        assert!(!seen(&at, &going(FOREGROUND_DELETION)).settled(&owned("ns")));
        assert!(seen(&at, &going(ORPHAN_DEPENDENTS)).settled(&owned("ns")));
    }

    #[test]
    fn an_entry_that_cannot_be_read_settles_nothing() {
        let value = json!({"metadata": {"uid": "d", "ownerReferences": [{"uid": "u"}]}});
        let mut walk = Walk::default();
        walk.meet(&key("ReplicaSet", "ns", "d"), &value, Revision(1));
        assert_eq!(walk.owned[0].owners, None);
        assert!(!walk.settled(&walk.owned[0]));
    }

    #[test]
    fn only_what_is_going_and_waits_for_the_collector_is_ending() {
        let ts = "2026-01-01T00:00:00Z";
        let mut walk = Walk::default();
        for (name, meta) in [
            (
                "live",
                json!({"uid": "1", "finalizers": [ORPHAN_DEPENDENTS]}),
            ),
            (
                "other",
                json!({"uid": "2", "deletionTimestamp": ts, "finalizers": ["x/y"]}),
            ),
            (
                "ends",
                json!({"uid": "3", "deletionTimestamp": ts,
                "finalizers": ["x/y", ORPHAN_DEPENDENTS]}),
            ),
        ] {
            walk.meet(
                &key("Deployment", "ns", name),
                &json!({"metadata": meta}),
                Revision(4),
            );
        }
        assert_eq!(walk.ending.len(), 1);
        let ending = &walk.ending[0];
        assert_eq!((ending.uid.as_str(), ending.at), ("3", Revision(4)));
        assert!(ending.held_by(ORPHAN_DEPENDENTS) && !ending.held_by(FOREGROUND_DELETION));
        assert_eq!(ending.without(ORPHAN_DEPENDENTS), ["x/y"]);
    }
}
