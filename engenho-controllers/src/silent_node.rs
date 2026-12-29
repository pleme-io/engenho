//! What becomes of the pods of a machine nobody hears, and of one that is no
//! longer there.
//!
//! A silent machine is tainted, its pods leave the Services at once, and after
//! the time each pod allows they are deleted. The record of a pod stays until
//! its machine lets it go, so a pod that must be one of its name is not started
//! elsewhere while the silent machine may still run it. That ends when the
//! machine answers, or when its Node is gone.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::resource::ResourceKey;
use engenho_store::{StoreError, StoreMesh};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::controller::ReconcileReport;
use crate::effect::Effect;
use crate::meta::ObjectMeta;
use crate::node_lease::{NodeReadiness, find_ready_condition};
use crate::placement::{Taint, TaintEffect, tolerations_for};
use crate::status::{pod_is_ready, resource_version_of};

/// On a Node nobody hears.
pub const UNREACHABLE: &str = "node.kubernetes.io/unreachable";

/// How long a pod that does not say stays on a machine nobody hears, as
/// upstream gives every pod.
pub const PODS_MOVE_AFTER: Duration = Duration::from_secs(300);

/// Whether the system said of this machine that nobody hears it.
#[must_use]
pub fn is_silent(node: &Value) -> bool {
    tainted_for(node).is_some()
}

fn tainted_for(node: &Value) -> Option<Duration> {
    let taints = node.pointer("/spec/taints")?.as_array()?;
    let taint = taints
        .iter()
        .find(|t| t["key"] == UNREACHABLE && t["effect"] == "NoExecute")?;
    let since = taint["timeAdded"].as_str();
    Some(
        since
            .and_then(engenho_types::time::age_since_rfc3339)
            .unwrap_or_default(),
    )
}

/// The taints `node` should have, or `None` when it has them.
fn taints_due(node: &Value, now: &str) -> Option<Vec<Value>> {
    let ready = find_ready_condition(node)?;
    let silent = ready["reason"] == NodeReadiness::Stale.reason();
    if silent == is_silent(node) || !(silent || ready["status"] == "True") {
        return None;
    }
    let have = node.pointer("/spec/taints").and_then(Value::as_array);
    let others = have
        .into_iter()
        .flatten()
        .filter(|taint| taint["key"] != UNREACHABLE)
        .cloned();
    let ours = ["NoSchedule", "NoExecute"]
        .into_iter()
        .filter(|_| silent)
        .map(|effect| json!({ "key": UNREACHABLE, "effect": effect, "timeAdded": now }));
    Some(others.chain(ours).collect())
}

/// How long `pod` stays on a machine nobody hears; `None` is for ever.
fn stays(pod: &Value, unsaid: Duration) -> Option<Duration> {
    let silent = Taint {
        key: UNREACHABLE.to_string(),
        value: None,
        effect: TaintEffect::NoExecute,
    };
    let said: Vec<Option<i64>> = tolerations_for(pod, &silent)
        .map(|toleration| toleration["tolerationSeconds"].as_i64())
        .collect();
    if said.is_empty() {
        return Some(unsaid);
    }
    let shortest = said.into_iter().flatten().min()?;
    Some(Duration::from_secs(u64::try_from(shortest).unwrap_or(0)))
}

fn has_ended(pod: &Value) -> bool {
    let phase = pod.pointer("/status/phase").and_then(Value::as_str);
    matches!(phase, Some("Succeeded" | "Failed"))
}

/// Since when each machine that pods are bound to was not there.
#[derive(Default)]
struct Absent {
    looked: Option<Instant>,
    since: BTreeMap<String, Instant>,
}

pub(crate) struct Silent {
    move_after: Duration,
    absent: Mutex<Absent>,
}

impl Silent {
    pub(crate) fn new(move_after: Duration) -> Self {
        Self {
            move_after,
            absent: Mutex::default(),
        }
    }

    /// Bring the taint of every machine, and the pods of those that are silent
    /// or not there, to what they should be. Answers whether to look again.
    pub(crate) async fn look(
        &self,
        store: &StoreMesh,
        silence: Duration,
        report: &mut ReconcileReport,
    ) -> Result<bool, StoreError> {
        let now = engenho_types::time::now_rfc3339_utc();
        let mut there = BTreeSet::new();
        let mut silent = BTreeMap::new();
        for (key, mut node) in store.list("", "v1", "Node", None).await {
            if let Some(taints) = taints_due(&node, &now) {
                let effect =
                    patch(store, &key, &node, json!({ "spec": { "taints": taints } })).await?;
                report.record(effect);
                node["spec"]["taints"] = taints.into();
                tracing::warn!(node = %key.name, silent = is_silent(&node), "what the system says of a machine's silence changed");
            }
            if let Some(age) = tainted_for(&node) {
                silent.insert(key.name.clone(), age.min(store.listened_for()));
            }
            there.insert(key.name);
        }
        if !self.pods_are_due(silence, !silent.is_empty()) {
            return Ok(false);
        }
        let mut absent = BTreeSet::new();
        for (key, pod) in store.list("", "v1", "Pod", None).await {
            let Some(on) = pod
                .pointer("/spec/nodeName")
                .and_then(Value::as_str)
                .filter(|on| !on.is_empty())
            else {
                continue;
            };
            if let Some(waited) = silent.get(on) {
                self.move_on(store, &key, &pod, *waited, &now, report)
                    .await?;
            } else if !there.contains(on) {
                absent.insert(on.to_string());
                if self.gone_for(on).min(store.listened_for()) >= silence {
                    tracing::info!(pod = %key.label(), node = on, "the machine of this pod is gone");
                    let command = ResourceCommand::delete_now(
                        key,
                        resource_version_of(&pod),
                        Reason::Controller,
                    );
                    report.record(Effect::of(store.propose(command).await?.op));
                }
            }
        }
        let again = !(silent.is_empty() && absent.is_empty());
        self.absent().since.retain(|on, _| absent.contains(on));
        Ok(again)
    }

    /// One pod on a machine nobody hears.
    async fn move_on(
        &self,
        store: &StoreMesh,
        key: &ResourceKey,
        pod: &Value,
        waited: Duration,
        now: &str,
        report: &mut ReconcileReport,
    ) -> Result<(), StoreError> {
        if has_ended(pod) {
            return Ok(());
        }
        if !pod.is_terminating() && stays(pod, self.move_after).is_some_and(|stay| waited >= stay) {
            tracing::info!(pod = %key.label(), "nobody hears the machine of this pod; it moves");
            let command = ResourceCommand::delete_at(
                key.clone(),
                resource_version_of(pod),
                Reason::Controller,
                Some(now.to_string()),
            );
            report.record(Effect::of(store.propose(command).await?.op));
        } else if pod_is_ready(pod) {
            let mut conditions = pod["status"]["conditions"].clone();
            for condition in conditions.as_array_mut().into_iter().flatten() {
                if condition["type"] == "Ready" {
                    condition["status"] = "False".into();
                    condition["lastTransitionTime"] = now.into();
                }
            }
            let not_ready = json!({ "status": { "conditions": conditions } });
            report.record(patch(store, key, pod, not_ready).await?);
        }
        Ok(())
    }

    fn absent(&self) -> std::sync::MutexGuard<'_, Absent> {
        self.absent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Every pod is read when a machine is silent or missing, and else a few
    /// times in one silence: heartbeats alone would read them all each time.
    fn pods_are_due(&self, silence: Duration, silent: bool) -> bool {
        let mut absent = self.absent();
        let due = silent
            || !absent.since.is_empty()
            || absent.looked.is_none_or(|at| at.elapsed() >= silence / 4);
        if due {
            absent.looked = Some(Instant::now());
        }
        due
    }

    fn gone_for(&self, on: &str) -> Duration {
        let mut absent = self.absent();
        absent
            .since
            .entry(on.to_string())
            .or_insert_with(Instant::now)
            .elapsed()
    }
}

async fn patch(
    store: &StoreMesh,
    key: &ResourceKey,
    seen: &Value,
    patch: Value,
) -> Result<Effect, StoreError> {
    let command = ResourceCommand::patch_cas(
        key.clone(),
        patch,
        resource_version_of(seen),
        Reason::Controller,
    );
    Ok(Effect::of(store.propose(command).await?.op))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pod_stays_as_long_as_it_says_and_a_daemon_for_ever() {
        let unsaid = Duration::from_secs(7);
        let pod = |tolerations: Value| json!({ "spec": { "tolerations": tolerations } });
        let toleration = |seconds: Value| {
            json!({ "key": UNREACHABLE, "operator": "Exists", "effect": "NoExecute",
                "tolerationSeconds": seconds })
        };
        assert_eq!(stays(&pod(json!([])), unsaid), Some(unsaid));
        assert_eq!(
            stays(&pod(json!([toleration(json!(3))])), unsaid),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            stays(
                &pod(json!([toleration(json!(9)), toleration(json!(0))])),
                unsaid
            ),
            Some(Duration::ZERO)
        );
        assert_eq!(stays(&pod(json!([toleration(json!(null))])), unsaid), None);
        let elsewhere = json!([{ "key": "other", "operator": "Exists" }]);
        assert_eq!(stays(&pod(elsewhere), unsaid), Some(unsaid));
        let daemon = crate::placement::daemon_tolerations(&json!({}));
        assert_eq!(stays(&pod(daemon.into()), unsaid), None);
    }

    #[test]
    fn a_machine_is_tainted_while_it_is_silent_and_keeps_its_other_taints() {
        let own = json!({ "key": "gpu", "effect": "NoSchedule" });
        let node = |status: &str, reason: &str, taints: Value| {
            json!({ "spec": { "taints": taints }, "status": { "conditions": [
                { "type": "Ready", "status": status, "reason": reason }] } })
        };
        let now = "2026-12-28T00:00:00Z";
        let silent = node("Unknown", "NodeStatusUnknown", json!([own]));
        let taints = taints_due(&silent, now).expect("a taint is due");
        assert_eq!(taints.len(), 3);
        assert_eq!(taints[0], own);
        let tainted = node("Unknown", "NodeStatusUnknown", taints.clone().into());
        assert!(is_silent(&tainted));
        assert_eq!(taints_due(&tainted, now), None);
        let back = node("True", "KubeletReady", taints.clone().into());
        assert_eq!(taints_due(&back, now), Some(vec![own.clone()]));
        let unsure = node("Unknown", "NodeStatusNeverUpdated", taints.into());
        assert_eq!(taints_due(&unsure, now), None);
    }
}
