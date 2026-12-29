//! A machine leaves: its pods move, then its membership ends, then its Node.
//!
//! `kubectl delete node` starts it. The Node of a member carries [`FINALIZER`],
//! so it stays until the leader has seen the machine off.

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::meta::ObjectMeta;
use engenho_controllers::placement::{DAEMONS_END, is_cordoned};
use engenho_controllers::silent_node::is_silent;
use engenho_controllers::{
    Controller, ControllerError, DeclaresReads, Effect, Reads, ReconcileOutcome, ReconcileReport,
    ReconcileResult, gvk,
};
use engenho_store::{RaftNodeId, Reason, ResourceCommand, ResourceKey, StoreMesh};
use serde_json::{Value, json};

use crate::node_registration::{finalizers, holds_membership};

/// Holds a member's Node until its membership has ended.
pub(crate) const FINALIZER: &str = "engenho.io/membership";
/// On a Node, the member it is.
pub(crate) const MEMBER: &str = "engenho.io/member";
/// On a Node, whether its machine holds the system's key.
pub(crate) const SIGNS: &str = "engenho.io/signs";
/// On a Node that leaves, what it still waits for.
pub(crate) const WAITS_FOR: &str = "engenho.io/leaving-waits-for";

const LOOK_AGAIN: Duration = Duration::from_secs(1);

pub(crate) struct Leaving {
    store: Arc<StoreMesh>,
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
    pub(crate) fn new(store: Arc<StoreMesh>) -> Self {
        Self { store }
    }

    async fn see_off(&self, key: &ResourceKey, node: &Value) -> Result<Seen, ControllerError> {
        let Some(member) = said(node, MEMBER).and_then(|id| id.parse::<RaftNodeId>().ok()) else {
            return waits("the annotation engenho.io/member, which names no member");
        };
        let members = self.store.members().await;
        if members.len() < 2 {
            return waits("another machine: this one is the whole system");
        }
        if said(node, SIGNS) == Some("true") && self.nobody_else_signs(key).await {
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
        for (pod, _) in movable.iter().filter(|(_, pod)| !pod.is_terminating()) {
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
        if members.iter().any(|(id, _, _)| *id == member) {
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

pub(crate) fn runs_on(pod: &Value, node: &str) -> bool {
    let phase = pod.pointer("/status/phase").and_then(Value::as_str);
    pod.pointer("/spec/nodeName").and_then(Value::as_str) == Some(node)
        && !matches!(phase, Some("Succeeded" | "Failed"))
}

pub(crate) fn is_daemon(pod: &Value) -> bool {
    pod.pointer("/metadata/ownerReferences")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .any(|owner| {
            owner["kind"] == "DaemonSet" && owner["controller"].as_bool().unwrap_or_default()
        })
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
