//! Publishing a node's `Ready` condition as a store write, WITHOUT undoing
//! anyone else's write to the Node (T1.3b).
//!
//! ── ★ THE ONE WRITER OF `Ready` ───────────────────────────────────────────
//! The condition reaches a client only through a committed write: a write
//! bumps `metadata.resourceVersion` and fans a `MODIFIED` to every watcher,
//! so an informer keyed on the revision sees each transition. Two callers
//! share this module and nothing else writes the condition:
//!
//!   * the kubelet, for its own node, every tick (it also refreshes the
//!     heartbeat every [`REPORT_FREQUENCY`], as upstream's kubelet posts
//!     status at least every `nodeStatusReportFrequency`);
//!   * the node-lifecycle controller ([`crate::node_lifecycle`]), for every
//!     Node, so a node whose kubelet wedged or whose process died is moved to
//!     `Unknown` by a process that is still running.
//!
//! Until 2026-10-15 the apiserver re-derived the condition on every GET and
//! LIST instead. That served content that changed under one
//! `resourceVersion` (measured on ryn: three reads 12 s apart, one revision,
//! three heartbeats; a LIST reading `NotReady` and a GET reading `Ready` at
//! the same revision), so no watch cache ever saw a heartbeat or a Ready
//! transition.
//!
//! ── ★ THE DEFECT THE PRECONDITION CLOSES ──────────────────────────────────
//! The kubelet read the whole Node, merged its `Ready` condition in, and wrote
//! the whole Node back with no precondition. Anything that committed between
//! that read and that write — `kubectl cordon` setting `spec.unschedulable`,
//! a taint, a label — was replaced by the kubelet's older copy. Nothing
//! errored: the write succeeded, the condition it carried was correct, and the
//! cordon was simply gone. The scheduler then placed onto a node an operator
//! had just drained.
//!
//! ── ★ THE SHAPE ───────────────────────────────────────────────────────────
//! The write is a `Put` whose precondition is the per-key revision the Node
//! carried when it was read. [`ObservedNode`] is the only thing the write
//! accepts, and it cannot be built without that revision, so this module has
//! no path to a Node write without a precondition. A lost race is refused by
//! the store (replicated CAS: no mutation, no revision, no watch event); the
//! Node is re-read, the condition is re-derived against the fresh copy, and
//! the write is tried ONCE more. A second loss is dropped: the next tick
//! recomputes from whatever is current then, so a busy concurrent writer can
//! delay a readiness publish by a tick but can never be overwritten by one.
//!
//! The condition itself comes from
//! [`crate::node_lease::project_ready_condition`], the one derivation of
//! `Ready` from a Lease, so the kubelet and the lifecycle controller cannot
//! compute it two ways.
//!
//! ── ★ TIER, STATED ────────────────────────────────────────────────────────
//! A stale write being refused is enforced by the store's CAS, identically on
//! every replica. That this module always states a precondition is a
//! construction discipline local to this file (a value that carries its
//! revision), not a crate-wide type: another module holding the store can
//! still issue an unconditional Node `Put`.

use std::time::Duration;

use crate::effect::Effect;
use crate::node_lease::{find_ready_condition, project_ready_condition, too_soon_to_tell};
use crate::status::resource_version_of;
use engenho_store::{
    ResourceKey, ResourceValue, StoreError, StoreMesh,
    command::{Reason, ResourceCommand, ResourceOp},
    revision::Revision,
};
use serde_json::Value;

pub const REPORT_FREQUENCY: Duration = Duration::from_secs(5 * 60);

/// A Node as read from the store, paired with the revision it was read at.
///
/// Every Node write in this module takes one of these, and the write's
/// precondition is `revision` — so what was written is always what was
/// derived from, or nothing.
#[derive(Debug, Clone)]
pub struct ObservedNode {
    value: ResourceValue,
    revision: Revision,
}

/// Why a Node could not be observed at a revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unobservable {
    /// No object at the key: registration has not landed, or the Node was
    /// deleted.
    Absent,
    /// The stored object carries no parseable `metadata.resourceVersion`.
    /// The store stamps one on every write, so this is a store defect; it is
    /// still a state rather than a guess, because the alternative — writing
    /// with no precondition — is the defect this module exists to remove.
    Unversioned,
}

impl ObservedNode {
    /// Pair a stored Node with the revision it carries.
    ///
    /// # Errors
    ///
    /// [`Unobservable::Unversioned`] when `metadata.resourceVersion` is
    /// absent or not a revision.
    pub fn from_stored(value: ResourceValue) -> Result<Self, Unobservable> {
        let revision = resource_version_of(&value).ok_or(Unobservable::Unversioned)?;
        Ok(Self { value, revision })
    }

    /// Read the Node at `key` together with its revision.
    ///
    /// # Errors
    ///
    /// [`Unobservable::Absent`] when there is no object at `key`;
    /// [`Unobservable::Unversioned`] as for [`Self::from_stored`].
    pub async fn read(store: &StoreMesh, key: &ResourceKey) -> Result<Self, Unobservable> {
        let value = store.get(key).await.ok_or(Unobservable::Absent)?;
        Self::from_stored(value)
    }
}

/// What one readiness publish did. Each arm is a fact the publish observed;
/// none is inferred from another.
#[derive(Debug)]
pub enum ReadinessPublish {
    /// The derived condition committed. `retried` is true when the first write
    /// lost to a concurrent one and the re-derived write committed instead.
    /// `condition` is the `Ready` condition as written.
    Published {
        /// Whether the committed write was the second attempt.
        retried: bool,
        /// The `Ready` condition that was written.
        condition: Value,
        /// What the store did with the write.
        effect: Effect,
    },
    /// The stored `Ready` condition already carries the derived status and
    /// reason, and its heartbeat is younger than the refresh interval the
    /// caller asked for. Nothing was proposed: writing on every tick would
    /// grow the journal without bound on an idle cluster.
    Unchanged,
    /// There is no Node at the key. It is never created here: a Node deleted
    /// between the read and the write stays deleted.
    NoNode,
    /// The stored Node carries no revision, so no precondition can be stated
    /// and nothing was proposed.
    Unversioned,
    /// The stored Node is not a JSON object, so it cannot carry a condition.
    /// Nothing was proposed: rewriting it is not the kubelet's call.
    Malformed,
    /// Both attempts lost to concurrent writes. Dropped; the next tick
    /// re-derives from the Node as it is then.
    Contended,
    /// The store could not take the proposal at all.
    Store(StoreError),
}

impl From<Unobservable> for ReadinessPublish {
    fn from(why: Unobservable) -> Self {
        match why {
            Unobservable::Absent => Self::NoNode,
            Unobservable::Unversioned => Self::Unversioned,
        }
    }
}

/// One CAS attempt, before the retry decision.
enum Attempt {
    Written(Value, Effect),
    Unchanged,
    Malformed,
    Lost,
    Failed(StoreError),
}

impl Attempt {
    /// The publish outcome for an attempt that did not lose the race.
    /// `Lost` is resolved by the caller, which alone knows whether a retry
    /// remains.
    fn settled(self, retried: bool) -> Option<ReadinessPublish> {
        match self {
            Self::Written(condition, effect) => Some(ReadinessPublish::Published {
                retried,
                condition,
                effect,
            }),
            Self::Unchanged => Some(ReadinessPublish::Unchanged),
            Self::Malformed => Some(ReadinessPublish::Malformed),
            Self::Failed(e) => Some(ReadinessPublish::Store(e)),
            Self::Lost => None,
        }
    }
}

/// Read the Node at `key`, derive its `Ready` condition from `lease`, and
/// write it with a precondition — retrying once after a re-read if a
/// concurrent write got there first.
///
/// `lease` is this node's Lease as read from the store (`None` when it has
/// none); `now` stamps `lastHeartbeatTime`. `refresh` is how old a stored
/// heartbeat may grow before an unchanged condition is written again; `None`
/// writes only on a change of status or reason. `silence` is how long a leader
/// must have led before the lack of a heartbeat says anything.
pub async fn publish_ready(
    store: &StoreMesh,
    key: &ResourceKey,
    lease: Option<&ResourceValue>,
    now: &str,
    refresh: Option<Duration>,
    silence: Duration,
) -> ReadinessPublish {
    match ObservedNode::read(store, key).await {
        Ok(observed) => {
            publish_ready_onto(store, key, observed, lease, now, refresh, silence).await
        }
        Err(why) => why.into(),
    }
}

/// [`publish_ready`] from a Node already read.
///
/// The seam exists so the race is testable: a caller may hand in an
/// observation that a concurrent write has since superseded, which is exactly
/// what happens when a cordon lands between the read and the write.
pub async fn publish_ready_onto(
    store: &StoreMesh,
    key: &ResourceKey,
    observed: ObservedNode,
    lease: Option<&ResourceValue>,
    now: &str,
    refresh: Option<Duration>,
    silence: Duration,
) -> ReadinessPublish {
    if let Some(done) = attempt(store, key, &observed, lease, now, refresh, silence)
        .await
        .settled(false)
    {
        return done;
    }
    // Lost the race once: whatever committed since our read is now the base.
    let fresh = match ObservedNode::read(store, key).await {
        Ok(fresh) => fresh,
        Err(why) => return why.into(),
    };
    attempt(store, key, &fresh, lease, now, refresh, silence)
        .await
        .settled(true)
        .unwrap_or(ReadinessPublish::Contended)
}

/// Derive the condition onto `observed` and write it at `observed.revision`.
async fn attempt(
    store: &StoreMesh,
    key: &ResourceKey,
    observed: &ObservedNode,
    lease: Option<&ResourceValue>,
    now: &str,
    refresh: Option<Duration>,
    silence: Duration,
) -> Attempt {
    if too_soon_to_tell(&observed.value, lease, store.listened_for(), silence) {
        return Attempt::Unchanged;
    }
    let mut desired = observed.value.clone();
    project_ready_condition(&mut desired, lease, now);
    // `project_ready_condition` leaves a Ready condition on every JSON
    // object, so its absence here means the stored Node is not one.
    let Some(condition) = find_ready_condition(&desired).cloned() else {
        return Attempt::Malformed;
    };

    let unchanged = find_ready_condition(&observed.value).is_some_and(|previous| {
        previous.get("status") == condition.get("status")
            && previous.get("reason") == condition.get("reason")
            && !heartbeat_due(previous, refresh)
    });
    if unchanged {
        return Attempt::Unchanged;
    }

    match store
        .propose(ResourceCommand::Put {
            key: key.clone(),
            value: desired,
            expected: Some(observed.revision),
            reason: Reason::Controller,
        })
        .await
    {
        Ok(applied) if applied.op == ResourceOp::Conflict => Attempt::Lost,
        Ok(applied) => Attempt::Written(condition, Effect::of(applied.op)),
        Err(e) => Attempt::Failed(e),
    }
}

fn heartbeat_due(previous: &Value, refresh: Option<Duration>) -> bool {
    let Some(refresh) = refresh else {
        return false;
    };
    previous
        .get("lastHeartbeatTime")
        .and_then(Value::as_str)
        .and_then(engenho_types::time::age_since_rfc3339)
        .is_none_or(|age| age >= refresh)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use crate::node_lease::lease_value;
    use engenho_store::{InProcessRouter, default_config};
    use serde_json::json;

    use super::*;

    async fn boot(name: &str) -> Arc<StoreMesh> {
        let router = InProcessRouter::new();
        let cfg = default_config(name).unwrap();
        let store = Arc::new(
            StoreMesh::start(1, "in-process://1".into(), router, cfg)
                .await
                .unwrap(),
        );
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        store
    }

    async fn shutdown(store: Arc<StoreMesh>) {
        Arc::try_unwrap(store)
            .ok()
            .unwrap()
            .terminate()
            .await
            .unwrap();
    }

    fn node_key() -> ResourceKey {
        ResourceKey::cluster_scoped("", "v1", "Node", "node-A")
    }

    /// A lease renewed just now — derives `Ready`.
    fn fresh_lease() -> ResourceValue {
        lease_value("node-A", &engenho_types::time::now_rfc3339_utc(), 0)
    }

    /// Seed the Node the way `register_node` stamps it at boot, plus a
    /// condition this kubelet does not own.
    async fn seed_node(store: &StoreMesh) {
        store
            .propose(ResourceCommand::Put {
                key: node_key(),
                value: json!({
                    "kind": "Node",
                    "apiVersion": "v1",
                    "metadata": { "name": "node-A" },
                    "status": { "conditions": [
                        { "type": "Ready", "status": "True" },
                        { "type": "MemoryPressure", "status": "False" }
                    ]}
                }),
                expected: None,
                reason: Reason::Operator,
            })
            .await
            .unwrap();
    }

    /// `kubectl cordon` plus a taint and a label, committed as an operator
    /// write on top of whatever the Node currently is.
    async fn cordon(store: &StoreMesh) {
        let mut node = store.get(&node_key()).await.unwrap();
        node["spec"] = json!({
            "unschedulable": true,
            "taints": [{
                "key": "node.kubernetes.io/unschedulable",
                "effect": "NoSchedule"
            }]
        });
        node["metadata"]["labels"] = json!({ "drain": "in-progress" });
        store
            .propose(ResourceCommand::Put {
                key: node_key(),
                value: node,
                expected: None,
                reason: Reason::Operator,
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_cordon_committed_between_read_and_write_survives() {
        let store = boot("readiness-cordon-race").await;
        seed_node(&store).await;

        // The kubelet reads the Node...
        let stale = ObservedNode::read(&store, &node_key()).await.unwrap();
        // ...an operator cordons it...
        cordon(&store).await;
        // ...and the kubelet writes what it derived from the older read.
        let lease = fresh_lease();
        let outcome = publish_ready_onto(
            &store,
            &node_key(),
            stale,
            Some(&lease),
            &engenho_types::time::now_rfc3339_utc(),
            None,
            Duration::ZERO,
        )
        .await;

        let node = store.get(&node_key()).await.unwrap();
        assert_eq!(
            node["spec"]["unschedulable"], true,
            "a readiness publish must never undo a cordon that committed after its read: {node}"
        );
        assert_eq!(
            node["spec"]["taints"][0]["key"], "node.kubernetes.io/unschedulable",
            "nor the taint that came with it: {node}"
        );
        assert_eq!(
            node["metadata"]["labels"]["drain"], "in-progress",
            "nor a label: {node}"
        );

        // Losing the race is not a reason to publish nothing: the retry
        // re-derives onto the cordoned Node and commits.
        assert!(
            matches!(outcome, ReadinessPublish::Published { retried: true, .. }),
            "the first write loses, the re-read write commits: {outcome:?}"
        );
        let ready = find_ready_condition(&node).expect("Ready was published");
        assert_eq!(ready["status"], "True", "{node}");
        assert_eq!(ready["reason"], "KubeletReady", "{node}");
        assert!(
            node["status"]["conditions"]
                .as_array()
                .is_some_and(|cs| cs.iter().any(|c| c["type"] == "MemoryPressure")),
            "a condition this kubelet does not own survives the merge: {node}"
        );

        shutdown(store).await;
    }

    #[tokio::test]
    async fn a_node_deleted_between_read_and_write_is_not_recreated() {
        let store = boot("readiness-delete-race").await;
        seed_node(&store).await;

        let stale = ObservedNode::read(&store, &node_key()).await.unwrap();
        store
            .propose(ResourceCommand::delete(node_key(), Reason::Operator))
            .await
            .unwrap();

        let lease = fresh_lease();
        let outcome = publish_ready_onto(
            &store,
            &node_key(),
            stale,
            Some(&lease),
            &engenho_types::time::now_rfc3339_utc(),
            None,
            Duration::ZERO,
        )
        .await;

        assert!(
            store.get(&node_key()).await.is_none(),
            "a readiness publish must not resurrect a deleted Node"
        );
        assert!(
            matches!(outcome, ReadinessPublish::NoNode),
            "the re-read finds nothing and says so: {outcome:?}"
        );

        shutdown(store).await;
    }

    #[tokio::test]
    async fn an_uncontended_publish_commits_first_time_then_holds() {
        let store = boot("readiness-uncontended").await;
        seed_node(&store).await;
        let lease = fresh_lease();

        let first = publish_ready(
            &store,
            &node_key(),
            Some(&lease),
            &engenho_types::time::now_rfc3339_utc(),
            None,
            Duration::ZERO,
        )
        .await;
        assert!(
            matches!(first, ReadinessPublish::Published { retried: false, .. }),
            "nothing raced it, so the first write commits: {first:?}"
        );

        // Same derivation again: nothing an operator acts on changed, so
        // nothing is proposed and the revision does not move.
        let before = store.current_revision().await;
        let second = publish_ready(
            &store,
            &node_key(),
            Some(&lease),
            &engenho_types::time::now_rfc3339_utc(),
            None,
            Duration::ZERO,
        )
        .await;
        assert!(matches!(second, ReadinessPublish::Unchanged), "{second:?}");
        assert_eq!(store.current_revision().await, before);

        shutdown(store).await;
    }

    #[tokio::test]
    async fn no_node_means_nothing_is_written() {
        let store = boot("readiness-no-node").await;
        let lease = fresh_lease();
        let outcome = publish_ready(
            &store,
            &node_key(),
            Some(&lease),
            &engenho_types::time::now_rfc3339_utc(),
            None,
            Duration::ZERO,
        )
        .await;
        assert!(matches!(outcome, ReadinessPublish::NoNode), "{outcome:?}");
        assert!(
            store.get(&node_key()).await.is_none(),
            "registration creates Nodes; a readiness publish never does"
        );
        shutdown(store).await;
    }

    #[tokio::test]
    async fn an_unchanged_condition_is_written_again_once_its_heartbeat_is_due() {
        let store = boot("readiness-heartbeat-refresh").await;
        seed_node(&store).await;
        let lease = fresh_lease();
        let now = engenho_types::time::now_rfc3339_utc();
        let first = publish_ready(
            &store,
            &node_key(),
            Some(&lease),
            &now,
            None,
            Duration::ZERO,
        )
        .await;
        assert!(
            matches!(first, ReadinessPublish::Published { .. }),
            "{first:?}"
        );

        let held = store.current_revision().await;
        let young = publish_ready(
            &store,
            &node_key(),
            Some(&lease),
            &now,
            Some(REPORT_FREQUENCY),
            Duration::ZERO,
        )
        .await;
        assert!(matches!(young, ReadinessPublish::Unchanged), "{young:?}");
        assert_eq!(store.current_revision().await, held);

        let mut node = store.get(&node_key()).await.unwrap();
        for c in node["status"]["conditions"].as_array_mut().unwrap() {
            if c["type"] == "Ready" {
                c["lastHeartbeatTime"] = serde_json::json!("2020-01-01T00:00:00Z");
            }
        }
        store
            .propose(ResourceCommand::Put {
                key: node_key(),
                value: node,
                expected: None,
                reason: Reason::Operator,
            })
            .await
            .unwrap();
        let stale_rv = resource_version_of(&store.get(&node_key()).await.unwrap()).unwrap();

        let due = publish_ready(
            &store,
            &node_key(),
            Some(&lease),
            &now,
            Some(REPORT_FREQUENCY),
            Duration::ZERO,
        )
        .await;
        assert!(matches!(due, ReadinessPublish::Published { .. }), "{due:?}");
        let node = store.get(&node_key()).await.unwrap();
        let ready = find_ready_condition(&node).unwrap();
        assert_eq!(ready["lastHeartbeatTime"], now.as_str(), "{node}");
        assert_ne!(
            resource_version_of(&node).unwrap(),
            stale_rv,
            "a moved heartbeat is a new revision: {node}"
        );

        shutdown(store).await;
    }

    #[test]
    fn a_node_without_a_revision_cannot_be_observed() {
        // No revision, no precondition — and so no write. An observation that
        // silently defaulted the revision would reopen the unconditional put.
        let unversioned = json!({ "kind": "Node", "metadata": { "name": "node-A" } });
        assert_eq!(
            ObservedNode::from_stored(unversioned).err(),
            Some(Unobservable::Unversioned)
        );
        let garbage = json!({ "metadata": { "resourceVersion": "not-a-number" } });
        assert_eq!(
            ObservedNode::from_stored(garbage).err(),
            Some(Unobservable::Unversioned)
        );
    }
}
