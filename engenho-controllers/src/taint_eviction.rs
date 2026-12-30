//! A `NoExecute` taint ends the pods that do not tolerate it, and each that
//! tolerates it for a time when that time is over. The taint of a machine
//! nobody hears is not of these: see [`crate::silent_node`].

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::resource::ResourceKey;
use engenho_store::{StoreError, StoreMesh};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::admission_webhook::Asks;
use crate::condition::{ConditionStatus, DesiredCondition, upsert_condition};
use crate::controller::ReconcileReport;
use crate::effect::Effect;
use crate::meta::ObjectMeta;
use crate::placement::{Taint, TaintEffect, blocking_taints, tolerations_for};
use crate::silent_node::UNREACHABLE;
use crate::status::{resource_version_of, write_part};

/// Since when a pod has been beside the taints of its machine.
type Beside = BTreeMap<(ResourceKey, String), Instant>;

pub(crate) struct TaintEviction {
    asks: Asks,
    beside: Mutex<Beside>,
}

fn ends_pods(node: &Value) -> Vec<Taint> {
    let mut taints = blocking_taints(node);
    taints.retain(|t| t.effect == TaintEffect::NoExecute && t.key != UNREACHABLE);
    taints
}

/// How long `pod` may stay beside all of `taints`; `None` is for ever.
fn may_stay(pod: &Value, taints: &[Taint]) -> Option<Duration> {
    let mut shortest: Option<Duration> = None;
    for taint in taints {
        let said: Vec<Option<i64>> = tolerations_for(pod, taint)
            .map(|toleration| toleration["tolerationSeconds"].as_i64())
            .collect();
        if said.is_empty() {
            return Some(Duration::ZERO);
        }
        let own = said.into_iter().flatten().min();
        let own = own.map(|s| Duration::from_secs(u64::try_from(s).unwrap_or(0)));
        shortest = match (shortest, own) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
    shortest
}

fn named(taints: &[Taint]) -> String {
    let each = taints.iter().map(|t| {
        let value = t.value.as_deref().unwrap_or_default();
        [t.key.as_str(), "=", value].concat()
    });
    each.collect::<Vec<_>>().join(",")
}

impl TaintEviction {
    pub(crate) fn new(asks: Asks) -> Self {
        Self {
            asks,
            beside: Mutex::default(),
        }
    }

    /// End what has stayed as long as it may. Answers when the next is due.
    pub(crate) async fn look(
        &self,
        store: &StoreMesh,
        report: &mut ReconcileReport,
    ) -> Result<Option<Duration>, StoreError> {
        if self.asks == Asks::Off {
            return Ok(None);
        }
        let nodes = store.list("", "v1", "Node", None).await;
        let tainted: BTreeMap<String, Vec<Taint>> = nodes
            .into_iter()
            .map(|(key, node)| (key.name, ends_pods(&node)))
            .filter(|(_, taints)| !taints.is_empty())
            .collect();
        if tainted.is_empty() {
            self.beside().clear();
            return Ok(None);
        }
        let mut due = Vec::new();
        let mut next: Option<Duration> = None;
        let mut still = Beside::new();
        for (key, pod) in store.list("", "v1", "Pod", None).await {
            let on = pod.pointer("/spec/nodeName").and_then(Value::as_str);
            let Some(taints) = on.and_then(|on| tainted.get(on)) else {
                continue;
            };
            if pod.is_terminating() {
                continue;
            }
            let Some(may) = may_stay(&pod, taints) else {
                continue;
            };
            let id = (key.clone(), named(taints));
            let since = self.beside().get(&id).copied();
            let since = since.unwrap_or_else(Instant::now);
            still.insert(id, since);
            let left = may.saturating_sub(since.elapsed());
            if left.is_zero() {
                due.push((key, pod));
            } else {
                next = Some(next.map_or(left, |n| n.min(left)));
            }
        }
        *self.beside() = still;
        for (key, pod) in due {
            if self.asks == Asks::Audit {
                tracing::warn!(pod = %key.label(), "would end this pod for the taint of its machine under runtime.taint_eviction: enforce");
                continue;
            }
            report.record(end(store, &key, &pod).await?);
        }
        Ok(next)
    }

    fn beside(&self) -> std::sync::MutexGuard<'_, Beside> {
        self.beside.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

async fn end(store: &StoreMesh, key: &ResourceKey, pod: &Value) -> Result<Effect, StoreError> {
    let now = engenho_types::time::now_rfc3339_utc();
    let says = DesiredCondition {
        condition_type: "DisruptionTarget",
        status: ConditionStatus::True,
        reason: "DeletionByTaintManager",
        message: "Taint manager: deleting due to NoExecute taint".to_owned(),
    };
    tracing::info!(pod = %key.label(), "ended for the taint of its machine");
    if let Ok(upsert) = upsert_condition(pod, &says, &now)
        && let Some(status) = upsert.into_status_fields()
    {
        write_part(store, key, pod, json!({ "status": status })).await?;
    }
    let held = store.get(key).await;
    let command = ResourceCommand::delete_at(
        key.clone(),
        held.as_ref().and_then(resource_version_of),
        Reason::Controller,
        Some(now),
    );
    Ok(Effect::of(store.propose(command).await?.op))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pod_stays_as_long_as_it_tolerates_every_taint() {
        let node = json!({ "spec": { "taints": [
            { "key": "a", "value": "1", "effect": "NoExecute" },
            { "key": "b", "effect": "NoExecute" },
            { "key": "c", "effect": "NoSchedule" },
            { "key": UNREACHABLE, "effect": "NoExecute" }] } });
        let taints = ends_pods(&node);
        assert_eq!(named(&taints), "a=1,b=");
        let pod = |tolerations: Value| json!({ "spec": { "tolerations": tolerations } });
        let of = |key: &str, seconds: Value| json!({ "key": key, "operator": "Exists", "tolerationSeconds": seconds });
        assert_eq!(may_stay(&pod(json!([])), &taints), Some(Duration::ZERO));
        let one = pod(json!([of("a", Value::Null)]));
        assert_eq!(may_stay(&one, &taints), Some(Duration::ZERO));
        let both = pod(json!([of("a", json!(9)), of("b", json!(5))]));
        assert_eq!(may_stay(&both, &taints), Some(Duration::from_secs(5)));
        let ever = pod(json!([{ "operator": "Exists" }]));
        assert_eq!(may_stay(&ever, &taints), None);
    }
}
