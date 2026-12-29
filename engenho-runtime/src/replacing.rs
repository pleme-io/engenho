//! A new machine takes the place of another. `cluster.shared.replaces` names
//! the other one; it is asked to go once this one can do what it did.

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::placement::is_cordoned;
use engenho_controllers::{
    Controller, ControllerError, DeclaresReads, Effect, Reads, ReconcileOutcome, ReconcileReport,
    ReconcileResult, gvk,
};
use engenho_store::{Reason, ResourceCommand, ResourceKey, StoreMesh};
use serde_json::{Value, json};

use crate::leaving::{is_daemon, runs_on, said};
use crate::node_registration::node_key;
use crate::seats::is_ready;

/// On the Node of a new machine, the one whose place it took. It asks once: a
/// later machine of that name is another machine.
pub(crate) const REPLACED: &str = "engenho.io/replaced";
/// On the Node of a new machine, what it waits for before it asks.
pub(crate) const WAITS_FOR: &str = "engenho.io/replacing-waits-for";

const LOOK_AGAIN: Duration = Duration::from_secs(1);
const CATCH_UP_WITHIN: Duration = Duration::from_secs(3);

pub(crate) struct Replacing {
    store: Arc<StoreMesh>,
    node: String,
    replaces: Option<String>,
}

/// What the new machine lacks before the old one can be asked to go.
fn lacks(new: &str, old: &str, nodes: &[(ResourceKey, Value)], pods: &[Value]) -> Option<String> {
    let Some((_, mine)) = nodes.iter().find(|(key, _)| key.name == new) else {
        return Some("its own Node".into());
    };
    if goes(mine) {
        return Some("nothing any more: it leaves itself".into());
    }
    if !is_ready(mine) {
        return Some("this machine to be ready".into());
    }
    if is_cordoned(mine) {
        return Some("this machine to take pods: it is cordoned".into());
    }
    if let Some((other, _)) = nodes
        .iter()
        .find(|(key, node)| key.name != old && goes(node))
    {
        return Some(["machine ", &other.name, " to have left"].concat());
    }
    let ready_here: Vec<&Value> = pods
        .iter()
        .filter(|pod| runs_on(pod, new) && is_ready(pod))
        .filter_map(owner)
        .collect();
    pods.iter()
        .filter(|pod| runs_on(pod, old) && is_daemon(pod))
        .filter_map(|pod| Some((pod, owner(pod)?)))
        .find(|(_, owner)| !ready_here.contains(owner))
        .map(|(pod, _)| {
            let name = pod.pointer("/metadata/name").and_then(Value::as_str);
            [
                "the daemon that runs there as ",
                name.unwrap_or_default(),
                " to be ready here",
            ]
            .concat()
        })
}

fn goes(node: &Value) -> bool {
    node.pointer("/metadata/deletionTimestamp").is_some()
}

fn owner(pod: &Value) -> Option<&Value> {
    pod.pointer("/metadata/ownerReferences/0/uid")
}

impl Replacing {
    pub(crate) fn new(store: Arc<StoreMesh>, node: String, replaces: Option<String>) -> Self {
        Self {
            store,
            node,
            replaces,
        }
    }

    async fn look(
        &self,
        old: &str,
        report: &mut ReconcileReport,
    ) -> Result<ReconcileResult, ControllerError> {
        if self.store.read_the_newest(CATCH_UP_WITHIN).await.is_err() {
            return Ok(ReconcileResult::Requeue(LOOK_AGAIN));
        }
        let nodes = self.store.list("", "v1", "Node", None).await;
        report.objects_examined = nodes.len();
        let mine = nodes
            .iter()
            .find(|(key, _)| key.name == self.node)
            .map(|(_, node)| node);
        if mine.is_some_and(|node| said(node, REPLACED) == Some(old)) {
            return Ok(ReconcileResult::Done);
        }
        let asked = nodes
            .iter()
            .find(|(key, _)| key.name == old)
            .is_none_or(|(_, node)| goes(node));
        if !asked {
            let pods: Vec<Value> = self
                .store
                .list("", "v1", "Pod", None)
                .await
                .into_iter()
                .map(|(_, pod)| pod)
                .collect();
            if let Some(what) = lacks(&self.node, old, &nodes, &pods) {
                if mine.is_some_and(|node| said(node, WAITS_FOR) != Some(what.as_str())) {
                    tracing::info!(replaces = old, waits_for = %what, "the other machine stays for now");
                    self.annotate(json!({ (WAITS_FOR): what }), report).await?;
                }
                return Ok(ReconcileResult::Requeue(LOOK_AGAIN));
            }
            tracing::info!(
                replaces = old,
                "this machine is ready; the other is asked to go"
            );
            self.store
                .propose(ResourceCommand::delete(node_key(old), Reason::Controller))
                .await?;
        }
        self.annotate(json!({ (REPLACED): old, (WAITS_FOR): null }), report)
            .await?;
        Ok(ReconcileResult::Done)
    }

    async fn annotate(
        &self,
        annotations: Value,
        report: &mut ReconcileReport,
    ) -> Result<(), ControllerError> {
        let applied = self
            .store
            .propose(ResourceCommand::patch_cas(
                node_key(&self.node),
                json!({"metadata": {"annotations": annotations}}),
                None,
                Reason::Controller,
            ))
            .await?;
        report.record(Effect::of(applied.op));
        Ok(())
    }
}

impl DeclaresReads for Replacing {
    fn reads(&self) -> Reads {
        Reads::of(&[gvk("", "v1", "Node"), gvk("", "v1", "Pod")])
    }
}

#[async_trait::async_trait]
impl Controller for Replacing {
    fn name(&self) -> &'static str {
        "replacing"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let mut report = ReconcileReport::default();
        let next = match &self.replaces {
            Some(old) => self.look(old, &mut report).await?,
            None => ReconcileResult::Done,
        };
        Ok(ReconcileOutcome::new(report, next))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str, ready: &str, more: Value) -> (ResourceKey, Value) {
        let mut node = json!({
            "metadata": {"name": name},
            "status": {"conditions": [{"type": "Ready", "status": ready}]}
        });
        engenho_store::patch_apply::merge_rfc7396(&mut node, &more);
        (node_key(name), node)
    }

    fn daemon(of: &str, on: &str, ready: &str) -> Value {
        json!({
            "metadata": {
                "name": ([of, "-", on].concat()),
                "ownerReferences": [{"kind": "DaemonSet", "controller": true, "uid": of}]
            },
            "spec": {"nodeName": on},
            "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": ready}]}
        })
    }

    fn waits(nodes: &[(ResourceKey, Value)], pods: &[Value]) -> String {
        lacks("new", "old", nodes, pods).unwrap_or_default()
    }

    #[test]
    fn the_old_machine_stays_until_the_new_one_can_do_what_it_did() {
        let old = node("old", "True", json!({}));
        let new = node("new", "True", json!({}));
        let leaves = json!({"metadata": {"deletionTimestamp": "x"}});
        let cases = [
            (vec![old.clone()], vec![], "its own Node"),
            (
                vec![old.clone(), node("new", "Unknown", json!({}))],
                vec![],
                "to be ready",
            ),
            (
                vec![
                    old.clone(),
                    node("new", "True", json!({"spec": {"unschedulable": true}})),
                ],
                vec![],
                "cordoned",
            ),
            (
                vec![old.clone(), node("new", "True", leaves.clone())],
                vec![],
                "leaves itself",
            ),
            (
                vec![old.clone(), new.clone(), node("third", "True", leaves)],
                vec![],
                "machine third to have left",
            ),
            (
                vec![old.clone(), new.clone()],
                vec![daemon("logs", "old", "True")],
                "logs-old",
            ),
            (
                vec![old.clone(), new.clone()],
                vec![
                    daemon("logs", "old", "True"),
                    daemon("logs", "new", "False"),
                ],
                "logs-old",
            ),
        ];
        for (nodes, pods, wanted) in cases {
            let said = waits(&nodes, &pods);
            assert!(said.contains(wanted), "{wanted}: {said}");
        }
        let both = [daemon("logs", "old", "True"), daemon("logs", "new", "True")];
        assert_eq!(lacks("new", "old", &[old, new], &both), None);
    }
}
