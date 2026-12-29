//! A machine leaves: its pods move, then its membership ends, then its Node.
//!
//! `kubectl delete node` starts it. The Node of a member carries [`FINALIZER`],
//! so it stays until the leader has seen the machine off.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::meta::ObjectMeta;
use engenho_controllers::placement::{DAEMONS_END, is_cordoned};
use engenho_controllers::replicaset::MAKES_WAY;
use engenho_controllers::silent_node::is_silent;
use engenho_controllers::status::pod_is_ready;
use engenho_controllers::{
    Controller, ControllerError, DeclaresReads, Effect, Reads, ReconcileOutcome, ReconcileReport,
    ReconcileResult, gvk,
};
use engenho_store::{RaftNodeId, Reason, ResourceCommand, ResourceKey, StoreMesh};
use serde_json::{Value, json};

use crate::node_registration::{finalizers, holds_membership};
use crate::token_keys::{self, TokenKeys};

/// Holds a member's Node until its membership has ended.
pub(crate) const FINALIZER: &str = "engenho.io/membership";
/// On a Node, the member it is.
pub(crate) const MEMBER: &str = engenho_store::hold::MEMBER;
/// On a Node, whether its machine holds the system's key.
pub(crate) const SIGNS: &str = "engenho.io/signs";
/// On a Node that leaves, what it still waits for.
pub(crate) const WAITS_FOR: &str = "engenho.io/leaving-waits-for";

const LOOK_AGAIN: Duration = Duration::from_secs(1);

pub(crate) struct Leaving {
    store: Arc<StoreMesh>,
    /// How long a pod is waited for that another may take over from.
    replaced_within: Duration,
    /// The keys tokens are signed with, where machines share them, and how
    /// long an old one is good beside a new one.
    keys: Option<(Arc<TokenKeys>, Duration)>,
}

/// What a machine that leaves waits for, or that it is gone.
enum Seen {
    Waits(String),
    Gone,
}

fn waits(what: impl Into<String>) -> Result<Seen, ControllerError> {
    Ok(Seen::Waits(what.into()))
}

impl Leaving {
    pub(crate) fn new(store: Arc<StoreMesh>, replaced_within: Duration) -> Self {
        Self {
            store,
            replaced_within,
            keys: None,
        }
    }

    pub(crate) fn changing(mut self, keys: Option<Arc<TokenKeys>>, overlap: Duration) -> Self {
        self.keys = keys.map(|keys| (keys, overlap));
        self
    }

    /// Whether `pod` still serves while its set starts another elsewhere. The
    /// set ends it; past the bound it is evicted like any other.
    async fn makes_way(&self, key: &ResourceKey, pod: &Value) -> Result<bool, ControllerError> {
        let set = controlled_by(pod, "ReplicaSet");
        if self.replaced_within.is_zero() || !set || !pod_is_ready(pod) {
            return Ok(false);
        }
        if let Some(since) = said(pod, MAKES_WAY) {
            let waited = engenho_types::time::age_since_rfc3339(since);
            return Ok(waited.is_some_and(|waited| waited < self.replaced_within));
        }
        let now = engenho_types::time::now_rfc3339_utc();
        self.annotate(key, MAKES_WAY, &now).await?;
        Ok(true)
    }

    async fn see_off(&self, key: &ResourceKey, node: &Value) -> Result<Seen, ControllerError> {
        let Some(member) = said(node, MEMBER).and_then(|id| id.parse::<RaftNodeId>().ok()) else {
            return waits("the annotation engenho.io/member, which names no member");
        };
        let members = self.store.members().await;
        let follows = members.iter().any(|(id, _, _)| *id == member);
        if follows && members.len() < 2 {
            return waits("another machine: this one is the whole system");
        }
        if follows && said(node, SIGNS) == Some("true") && self.nobody_else_signs(key).await {
            return waits("another machine that holds the system's key: no other could let one in");
        }
        if !is_cordoned(node) {
            self.patch(key, json!({"spec": {"unschedulable": true}}))
                .await?;
        }
        let here: Vec<(ResourceKey, Value)> = self
            .store
            .list("", "v1", "Pod", None)
            .await
            .into_iter()
            .filter(|(_, pod)| runs_on(pod, &key.name))
            .collect();
        let (daemons, movable): (Vec<_>, Vec<_>) =
            here.into_iter().partition(|(_, pod)| is_daemon(pod));
        let mut held = Vec::new();
        for (pod, value) in movable.iter().filter(|(_, pod)| !pod.is_terminating()) {
            if !is_silent(node) && self.makes_way(pod, value).await? {
                held.push(format!("another pod in place of {}", pod.label()));
                continue;
            }
            if let Err(why) = engenho_apiserver::eviction::evict(&self.store, pod).await {
                held.push(format!("pod {}: {why}", pod.label()));
            }
        }
        // One nobody hears can stop nothing and say nothing. Whoever deleted
        // its Node says that it is gone, and its pods follow the Node.
        let silent = is_silent(node);
        if !movable.is_empty() && !silent {
            return waits(held.into_iter().next().unwrap_or_else(|| "its pods".into()));
        }
        if said(node, DAEMONS_END).is_none() {
            self.annotate(key, DAEMONS_END, "true").await?;
        }
        if !daemons.is_empty() && !silent {
            return waits("its daemons");
        }
        if members.iter().any(|(id, _, votes)| *id == member && *votes) {
            return waits("somebody to take its seat");
        }
        if follows && self.keys.is_some() && !token_keys::has_none(&self.store, member).await {
            return waits("the token key it holds to end");
        }
        if follows {
            if let Err(why) = self.store.let_go(member).await {
                return waits(format!("its membership to end: {why}"));
            }
            tracing::info!(node = %key.name, member, "let a machine go");
        }
        self.store
            .propose(ResourceCommand::delete(
                engenho_controllers::node_lease::lease_key(&key.name),
                Reason::Controller,
            ))
            .await?;
        self.release(key).await?;
        Ok(Seen::Gone)
    }

    /// Whether every machine that stays says that it does not hold the key. One
    /// of an older engenho says nothing, and may.
    async fn nobody_else_signs(&self, leaves: &ResourceKey) -> bool {
        self.store
            .list("", "v1", "Node", None)
            .await
            .iter()
            .filter(|(key, node)| key != leaves && !is_leaving(node))
            .all(|(_, node)| said(node, SIGNS) == Some("false"))
    }

    async fn release(&self, key: &ResourceKey) -> Result<(), ControllerError> {
        let Some((node, meta)) = self.store.get_with_meta(key).await else {
            return Ok(());
        };
        let left: Vec<&str> = finalizers(&node)
            .filter(|held| *held != FINALIZER)
            .collect();
        self.store
            .propose(ResourceCommand::patch_cas(
                key.clone(),
                json!({"metadata": {"finalizers": left}}),
                Some(meta.mod_revision),
                Reason::Controller,
            ))
            .await?;
        Ok(())
    }

    async fn annotate(
        &self,
        key: &ResourceKey,
        name: &str,
        text: &str,
    ) -> Result<(), ControllerError> {
        self.patch(key, json!({"metadata": {"annotations": {name: text}}}))
            .await
    }

    async fn patch(&self, key: &ResourceKey, patch: Value) -> Result<(), ControllerError> {
        self.store
            .propose(ResourceCommand::patch_cas(
                key.clone(),
                patch,
                None,
                Reason::Controller,
            ))
            .await?;
        Ok(())
    }
}

pub(crate) fn said<'a>(node: &'a Value, name: &str) -> Option<&'a str> {
    node.get("metadata")?
        .get("annotations")?
        .get(name)?
        .as_str()
}

pub(crate) fn is_leaving(node: &Value) -> bool {
    node.pointer("/metadata/deletionTimestamp").is_some() && holds_membership(node)
}

/// The members whose Node is being deleted.
pub(crate) async fn who_leaves(store: &StoreMesh) -> BTreeSet<RaftNodeId> {
    let nodes = store.list("", "v1", "Node", None).await;
    nodes
        .iter()
        .filter(|(_, node)| is_leaving(node))
        .filter_map(|(_, node)| said(node, MEMBER)?.parse().ok())
        .collect()
}

/// The members that go on: those that do not leave, or this one when all do.
pub(crate) async fn who_stays(store: &StoreMesh) -> BTreeSet<RaftNodeId> {
    let leaves = who_leaves(store).await;
    let members = store.members().await.into_iter().map(|(id, ..)| id);
    let stays: BTreeSet<_> = members.filter(|id| !leaves.contains(id)).collect();
    if stays.is_empty() {
        BTreeSet::from([store.node_id()])
    } else {
        stays
    }
}

pub(crate) fn runs_on(pod: &Value, node: &str) -> bool {
    let phase = pod.pointer("/status/phase").and_then(Value::as_str);
    pod.pointer("/spec/nodeName").and_then(Value::as_str) == Some(node)
        && !matches!(phase, Some("Succeeded" | "Failed"))
}

pub(crate) fn is_daemon(pod: &Value) -> bool {
    controlled_by(pod, "DaemonSet")
}

fn controlled_by(pod: &Value, kind: &str) -> bool {
    pod.pointer("/metadata/ownerReferences")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .any(|owner| owner["kind"] == kind && owner["controller"].as_bool().unwrap_or_default())
}

impl DeclaresReads for Leaving {
    fn reads(&self) -> Reads {
        Reads::of(&[
            gvk("", "v1", "Node"),
            gvk("", "v1", "Pod"),
            gvk("policy", "v1", "PodDisruptionBudget"),
        ])
    }
}

#[async_trait::async_trait]
impl Controller for Leaving {
    fn name(&self) -> &'static str {
        "leaving"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let mut report = ReconcileReport::default();
        let mut waiting = false;
        if let Some((keys, overlap)) = &self.keys {
            match keys.tend(&self.store, *overlap).await {
                Ok(done) => waiting = !done,
                Err(why) => {
                    waiting = true;
                    tracing::warn!(%why, "the key of the tokens could not be changed yet");
                }
            }
        }
        for (key, node) in self.store.list("", "v1", "Node", None).await {
            if !is_leaving(&node) {
                continue;
            }
            report.objects_examined += 1;
            match self.see_off(&key, &node).await {
                Ok(Seen::Gone) => {
                    tracing::info!(node = %key.name, "a machine left the system");
                    report.record(Effect::answered(true));
                }
                Ok(Seen::Waits(what)) => {
                    waiting = true;
                    if said(&node, WAITS_FOR) != Some(what.as_str()) {
                        tracing::info!(node = %key.name, waits_for = %what, "a machine is leaving");
                        self.annotate(&key, WAITS_FOR, &what).await?;
                    }
                }
                Err(why) => {
                    waiting = true;
                    report.objects_skipped += 1;
                    tracing::warn!(node = %key.name, error = %why, "a machine could not be seen off yet");
                }
            }
        }
        Ok(ReconcileOutcome::new(
            report,
            if waiting {
                ReconcileResult::Requeue(LOOK_AGAIN)
            } else {
                ReconcileResult::Done
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use engenho_store::InProcessRouter;
    use engenho_store::testing::fast_config;

    use super::*;

    #[tokio::test]
    async fn a_machine_whose_membership_ended_is_seen_off_by_the_one_that_is_left() {
        let store = Arc::new(
            StoreMesh::start(
                1,
                "in-process://1".into(),
                InProcessRouter::new(),
                fast_config("leaving").unwrap(),
            )
            .await
            .unwrap(),
        );
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        let node = |name: &str| ResourceKey::cluster_scoped("", "v1", "Node", name);
        for (name, member) in [("gone", "2"), ("left", "1")] {
            let is = json!({
                "apiVersion": "v1", "kind": "Node",
                "metadata": {
                    "name": name, "finalizers": [FINALIZER],
                    "annotations": {MEMBER: member, SIGNS: "true"}
                }
            });
            for command in [
                ResourceCommand::put(node(name), is, Reason::Operator),
                ResourceCommand::delete(node(name), Reason::Operator),
            ] {
                store.propose(command).await.unwrap();
            }
        }

        let leaving = Leaving::new(store.clone(), Duration::ZERO);
        for _ in 0..3 {
            leaving.tick().await.unwrap();
        }
        assert!(store.get(&node("gone")).await.is_none());
        let left = store.get(&node("left")).await.expect("the last one stays");
        assert!(said(&left, WAITS_FOR).is_some_and(|why| why.contains("the whole system")));
    }
}
