//! `GcController` — orphan-reference garbage collector.
//!
//! K8s rule: a dependent is deleted when NONE of its
//! `metadata.ownerReferences` names a solid owner (kube-controller-manager's
//! garbage collector). References to owners that are gone are removed from a
//! dependent that still has a live one.
//!
//! ## The owner is resolved from the ownerReference, never from a list
//!
//! This controller used to build a set of live UIDs by listing TWO
//! hardcoded kinds — Deployment and `ReplicaSet` — and delete any Pod whose
//! controller UID was not in it. A `StatefulSet`'s Pod is therefore an
//! "orphan" on every single tick.
//!
//! Measured on ryn 2026-09-18: `pitr-lab/mysql-0` (owned by the
//! `StatefulSet` `pitr-lab/mysql`) was deleted ~10 times per SECOND for
//! days. The statefulset controller recreated it, the scheduler bound it,
//! gc deleted it, forever — three controllers at full tilt, `changed=1`
//! on every tick of each, and 14,306 log lines about one pod. The churn
//! was also the event storm that overflowed the kubelet's watch buffer,
//! which is what exposed the driver defect fixed in `watch_driver.rs`.
//!
//! The old doc comment called the fix "more entries in the scan list".
//! That is the wrong destination: the next owner kind would have re-armed
//! the same trap. Upstream does not keep a list — `garbagecollector`
//! resolves an ownerReference through the `RESTMapper` and does a live GET
//! of THAT owner, and it deletes only against a confirmed-absent owner
//! (`absentOwnerCache`). So do we, and the hardcoded enumeration is gone
//! rather than extended.
//!
//! **Fail closed.** Not knowing an owner's kind is not evidence the owner
//! is missing. A dependent is deleted only when a positive observation
//! says so: the owner is absent at its own coordinates, or an object with
//! that name exists under a DIFFERENT uid (the owner was recreated, so
//! this dependent belongs to a dead generation).
//!
//! ## Every owner reference, classified (I19 GC oracle)
//!
//! Checked row by row against upstream's garbage collector (v1.34.0,
//! `tests/oracle_gc.rs`). Three things the controlling-owner-only reading
//! got wrong, each a way to delete a dependent upstream keeps:
//!
//! - **Only the controller was consulted.** Upstream classifies EVERY
//!   ownerReference and deletes only when none is solid; with some solid
//!   and some dangling it patches the dangling ones out and keeps the
//!   object. A pod whose controller is gone but whose other owner lives is
//!   kept now, and the dead reference is removed.
//! - **An unserved apiVersion read as Absent.** `extensions/v1beta1`
//!   Deployment for an owner stored as `apps/v1` was looked up at a key
//!   nothing is written under, found missing, and the pod deleted.
//!   Resolution goes through the served catalog ([`ServedKinds`]), pinned
//!   to the reference's exact group/version; a miss is [`Unresolvable`] and
//!   the dependent is left alone.
//! - **The foreground finalizer was ignored.** An owner being deleted with
//!   `foregroundDeletion` waits for its dependents; it is not solid.
//!
//! ## Every served kind is collected
//!
//! The dependents used to be Pods and `ReplicaSets` alone, and widening that
//! was refused for two reasons that no longer hold. A lookup at one version
//! could read a live owner as absent: [`owner_state`] now asks every served
//! version first. And every object would pass through this path on every tick:
//! [`Walk`] now goes over the catalog by reference, and an object whose owners
//! are all there is settled without a copy or a read.
//!
//! ## What a delete asks for
//!
//! `propagationPolicy` arrives as a finalizer on the owner. `orphan`: what it
//! made is let go of, then it goes. `foregroundDeletion`: what blocks it goes
//! first, and that waits for its own in turn. Both are finished here.
//!
//! [`Collects`] says how far this goes on a node: a system that ran for months
//! without it may hold objects whose owners went long ago.

mod collect;
mod served;
mod walk;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use engenho_store::{
    ResourceKey, StoreMesh,
    command::{Reason, ResourceCommand},
    revision::Revision,
};
use serde_json::{Value, json};
use tracing::{debug, warn};

pub use collect::{
    Candidate, Classification, Classified, Collected, Decision, FOREGROUND_DELETION, GcEnv,
    OwnerState, classify, collect, owner_references, owner_state,
};
pub use served::{ServedKind, ServedKinds, Unresolvable};
pub use walk::{Ending, Named, ORPHAN_DEPENDENTS, Owned, Walk};

use crate::controller::{Controller, ReconcileOutcome, ReconcileReport};
use crate::effect::Effect;
use crate::error::ControllerError;
use crate::event_retention::{EventRetention, expire_events};
use crate::meta::ObjectMeta;
use crate::reads::{DeclaresReads, Reads};
use crate::status::resource_version_of;

/// The kinds collected whatever [`Collects`] says.
const ALWAYS_COLLECTED: [(&str, &str); 2] = [("", "Pod"), ("apps", "ReplicaSet")];

/// How many different findings an audit names before it falls silent.
const SAID_AT_MOST: usize = 1024;

/// Which objects go when their owner has gone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Collects {
    /// Every served kind.
    #[default]
    Every,
    /// Pods and replica sets; what else would go is logged once and stays.
    Audit,
    /// Pods and replica sets.
    PodsAndReplicaSets,
}

pub struct GcController {
    store: Arc<StoreMesh>,
    namespace: Option<String>,
    collects: Collects,
    said: Mutex<BTreeSet<String>>,
}

impl GcController {
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, namespace: Option<String>) -> Self {
        Self {
            store,
            namespace,
            collects: Collects::default(),
            said: Mutex::new(BTreeSet::new()),
        }
    }

    /// Collect what `collects` says.
    #[must_use]
    pub fn with_collects(mut self, collects: Collects) -> Self {
        self.collects = collects;
        self
    }

    /// Whether an object at `key` goes when its owner has gone.
    fn takes(&self, served: &ServedKinds, key: &ResourceKey) -> bool {
        served.find(&key.group, &key.version, &key.kind).is_some()
            && (self.collects == Collects::Every
                || ALWAYS_COLLECTED.contains(&(key.group.as_str(), key.kind.as_str())))
    }

    /// Finish `ending`, or do what it still waits for.
    async fn finish(
        &self,
        env: &StoreEnv<'_>,
        served: &ServedKinds,
        walk: &Walk,
        ending: &Ending,
        report: &mut ReconcileReport,
    ) -> Result<(), ControllerError> {
        let done = if ending.held_by(ORPHAN_DEPENDENTS) {
            let mut left = 0usize;
            for owned in walk.owned.iter().filter(|o| o.names(&ending.uid)) {
                left += 1;
                report.record(env.let_go(&owned.candidate.key, &ending.uid).await?);
            }
            (left == 0).then_some(ORPHAN_DEPENDENTS)
        } else {
            let waits = walk.owned.iter().any(|o| {
                o.blocks(&ending.uid)
                    && self.takes(served, &o.candidate.key)
                    && !walk.waits_in_a_circle(o, &ending.uid)
            });
            (!waits).then_some(FOREGROUND_DELETION)
        };
        if let Some(finalizer) = done {
            debug!(owner = %ending.key.label(), finalizer, "nothing is left to wait for");
            report.record(
                env.hold(&ending.key, json!(ending.without(finalizer)), ending.at)
                    .await?,
            );
        }
        Ok(())
    }

    /// Say once that an audit would have collected `owned`.
    fn say(&self, owned: &Owned, collected: &Collected) {
        let fate = match collected {
            Collected::Deleted(_) => "would be deleted",
            Collected::ReferencesRemoved { .. } => "would lose the owners that are gone",
            _ => return,
        };
        let who = owned.candidate.key.label();
        let mut said = self.said.lock().unwrap_or_else(PoisonError::into_inner);
        if said.len() < SAID_AT_MOST && said.insert([who.as_str(), " ", fate].concat()) {
            warn!(dependent = %who, fate, "under runtime.owner_collection: every");
        }
    }

    /// Every kind served right now: the compiled-in catalog plus each
    /// stored CRD's served versions.
    async fn served(&self) -> ServedKinds {
        let crds = self
            .store
            .list(
                "apiextensions.k8s.io",
                "v1",
                "CustomResourceDefinition",
                None,
            )
            .await;
        ServedKinds::builtin().with_crds(crds.iter().map(|(_, crd)| crd))
    }
}

/// [`GcEnv`] over the store. Every write carries the revision it is pinned
/// to, and a delete carries its clock (T3.6).
struct StoreEnv<'a> {
    store: &'a StoreMesh,
    goes_last: bool,
}

impl StoreEnv<'_> {
    /// Say what holds the object at `key`, if it is still at `pinned`.
    async fn hold(
        &self,
        key: &ResourceKey,
        finalizers: Value,
        pinned: Revision,
    ) -> Result<Effect, ControllerError> {
        let applied = self
            .store
            .propose(ResourceCommand::patch_cas(
                key.clone(),
                json!({"metadata": {"finalizers": finalizers}}),
                Some(pinned),
                Reason::GarbageCollector,
            ))
            .await?;
        Ok(Effect::of(applied.op))
    }

    /// Take the owner `uid` off the object at `key`.
    async fn let_go(&self, key: &ResourceKey, uid: &str) -> Result<Effect, ControllerError> {
        let Some(live) = self.store.get(key).await else {
            return Ok(Effect::Unchanged);
        };
        let (Ok(references), Some(pinned)) = (owner_references(&live), resource_version_of(&live))
        else {
            return Ok(Effect::Unchanged);
        };
        let rest: Vec<Value> = references
            .iter()
            .filter(|r| r.get("uid").and_then(Value::as_str) != Some(uid))
            .cloned()
            .collect();
        if rest.len() == references.len() {
            return Ok(Effect::Unchanged);
        }
        self.replace_owner_references(key, rest, pinned).await
    }
}

/// [`GcEnv`] that reads and never writes.
struct AuditEnv<'a>(&'a StoreMesh);

#[async_trait]
impl GcEnv for AuditEnv<'_> {
    async fn get(&self, key: &ResourceKey) -> Option<Value> {
        self.0.get(key).await
    }

    async fn delete(&self, _: &ResourceKey, _: Revision) -> Result<Effect, ControllerError> {
        Ok(Effect::Unchanged)
    }

    async fn replace_owner_references(
        &self,
        _: &ResourceKey,
        _: Vec<Value>,
        _: Revision,
    ) -> Result<Effect, ControllerError> {
        Ok(Effect::Unchanged)
    }
}

#[async_trait]
impl GcEnv for StoreEnv<'_> {
    async fn get(&self, key: &ResourceKey) -> Option<Value> {
        self.store.get(key).await
    }

    async fn delete(&self, key: &ResourceKey, pinned: Revision) -> Result<Effect, ControllerError> {
        // What it made goes first: it is held, and goes on the tick that finds
        // it held.
        if self.goes_last
            && let Some(live) = self.store.get(key).await
            && !live.has_finalizer(FOREGROUND_DELETION)
        {
            let mut holds = live
                .pointer("/metadata/finalizers")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            holds.push(json!(FOREGROUND_DELETION));
            return self.hold(key, Value::Array(holds), pinned).await;
        }
        let applied = self
            .store
            .propose(ResourceCommand::delete_at(
                key.clone(),
                Some(pinned),
                Reason::GarbageCollector,
                Some(engenho_types::time::now_rfc3339_utc()),
            ))
            .await?;
        Ok(Effect::of(applied.op))
    }

    async fn replace_owner_references(
        &self,
        key: &ResourceKey,
        references: Vec<Value>,
        pinned: Revision,
    ) -> Result<Effect, ControllerError> {
        // An RFC 7396 merge of a list replaces the list: upstream's JSON
        // merge-patch form of this write, with its resourceVersion
        // precondition.
        let applied = self
            .store
            .propose(ResourceCommand::patch_cas(
                key.clone(),
                json!({"metadata": {"ownerReferences": references}}),
                Some(pinned),
                Reason::GarbageCollector,
            ))
            .await?;
        Ok(Effect::of(applied.op))
    }
}

/// Every kind: it looks an owner up by whatever kind the dependent's
/// owner reference names, which it cannot know ahead of time, so any event
/// may be the deletion that orphans something.
impl DeclaresReads for GcController {
    fn reads(&self) -> Reads {
        Reads::every()
    }
}

#[async_trait]
impl Controller for GcController {
    fn name(&self) -> &'static str {
        "gc"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let mut report = ReconcileReport::default();
        let ns = self.namespace.as_deref();
        let served = self.served().await;
        expire_events(&self.store, ns, EventRetention::default(), &mut report).await?;

        let walk = Walk::over(&self.store, ns).await;
        report.objects_examined += walk.owned.len();
        for owned in &walk.owned {
            if owned.candidate.being_deleted || walk.settled(owned) {
                continue;
            }
            let candidate = &owned.candidate;
            if !self.takes(&served, &candidate.key) {
                if self.collects == Collects::Audit
                    && served
                        .find(
                            &candidate.key.group,
                            &candidate.key.version,
                            &candidate.key.kind,
                        )
                        .is_some()
                {
                    let would = collect(&AuditEnv(&self.store), &served, candidate).await?;
                    self.say(owned, &would);
                }
                continue;
            }
            let env = StoreEnv {
                store: &self.store,
                goes_last: walk.goes_last(owned),
            };
            match collect(&env, &served, candidate).await? {
                Collected::Deleted(effect) => {
                    debug!(dependent = %candidate.key.label(), "deleted: no owner is solid");
                    report.record(effect);
                }
                Collected::ReferencesRemoved { uids, effect } => {
                    debug!(
                        dependent = %candidate.key.label(),
                        removed = ?uids,
                        "removed owner references that are not solid"
                    );
                    report.record(effect);
                }
                Collected::Unresolvable(why) => {
                    debug!(dependent = %candidate.key.label(), %why, "left alone");
                }
                Collected::BeingDeleted
                | Collected::ItemGone
                | Collected::NoOwners
                | Collected::Unpinned
                | Collected::Kept => {}
            }
        }
        let env = StoreEnv {
            store: &self.store,
            goes_last: false,
        };
        for ending in &walk.ending {
            self.finish(&env, &served, &walk, ending, &mut report)
                .await?;
        }
        Ok(report.into())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::owner::{OwnerReference, controlling_owner, set_owner_reference};

    fn owner_ref(uid: &str) -> OwnerReference {
        OwnerReference {
            api_version: "apps/v1".into(),
            kind: "ReplicaSet".into(),
            name: "n".into(),
            uid: uid.into(),
            controller: true,
            block_owner_deletion: true,
        }
    }

    #[test]
    fn owner_uid_returns_controller_uid() {
        let mut pod = json!({"metadata": {"name": "p"}});
        set_owner_reference(&mut pod, owner_ref("uid-123")).unwrap();
        assert_eq!(
            controlling_owner(&pod).map(|o| o.uid),
            Some("uid-123".into())
        );
    }

    #[test]
    fn owner_uid_none_without_owner_ref() {
        let pod = json!({"metadata": {"name": "p"}});
        assert!(controlling_owner(&pod).map(|o| o.uid).is_none());
    }
}
