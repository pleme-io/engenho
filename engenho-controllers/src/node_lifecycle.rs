use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use engenho_store::StoreMesh;
use engenho_store::resource::ResourceKey;

use crate::admission_webhook::Asks;
use crate::controller::{Controller, ReconcileOutcome, ReconcileReport, ReconcileResult};
use crate::effect::{Effect, Refusal};
use crate::error::ControllerError;
use crate::node_lease::{GRACE_PERIOD, heard_lease};
use crate::node_readiness::{ReadinessPublish, publish_ready};
use crate::reads::{DeclaresReads, Reads, gvk};
use crate::silent_node::{PODS_MOVE_AFTER, Silent};
use crate::taint_eviction::TaintEviction;

const LOOK_AGAIN: Duration = Duration::from_secs(1);

pub struct NodeLifecycleController {
    store: Arc<StoreMesh>,
    silence: Duration,
    silent: Silent,
    tainted: TaintEviction,
}

impl NodeLifecycleController {
    #[must_use]
    pub fn new(store: Arc<StoreMesh>) -> Self {
        Self {
            store,
            silence: GRACE_PERIOD,
            silent: Silent::new(PODS_MOVE_AFTER),
            tainted: TaintEviction::new(Asks::Enforce),
        }
    }

    /// How long a pod that does not say stays on a machine nobody hears.
    #[must_use]
    pub fn moving_pods_after(mut self, stay: Duration) -> Self {
        self.silent = Silent::new(stay);
        self
    }

    /// Whether a `NoExecute` taint ends the pods that do not tolerate it.
    #[must_use]
    pub fn ending_the_untolerated(mut self, asks: Asks) -> Self {
        self.tainted = TaintEviction::new(asks);
        self
    }

    /// How long this member must have listened to one leader before a node
    /// with no fresh heartbeat is called lost.
    #[must_use]
    pub fn with_silence(mut self, silence: Duration) -> Self {
        self.silence = silence;
        self
    }
}

impl DeclaresReads for NodeLifecycleController {
    fn reads(&self) -> Reads {
        Reads::of(&[
            gvk("", "v1", "Node"),
            gvk("", "v1", "Pod"),
            gvk("coordination.k8s.io", "v1", "Lease"),
        ])
    }
}

#[async_trait]
impl Controller for NodeLifecycleController {
    fn name(&self) -> &'static str {
        "node-lifecycle"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let mut report = ReconcileReport::default();
        let nodes = self.store.list("", "v1", "Node", None).await;
        for (key, node) in nodes {
            report.objects_examined += 1;
            let Some(name) = node
                .pointer("/metadata/name")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
            else {
                report.objects_skipped += 1;
                continue;
            };
            let lease = heard_lease(&self.store, &name).await;
            let now = engenho_types::time::now_rfc3339_utc();
            record(
                &mut report,
                &key,
                publish_ready(&self.store, &key, lease.as_ref(), &now, None, self.silence).await,
            );
        }
        let again = self
            .silent
            .look(&self.store, self.silence, &mut report)
            .await?;
        let due = self.tainted.look(&self.store, &mut report).await?;
        let again = again.then_some(LOOK_AGAIN).into_iter().chain(due).min();
        Ok(ReconcileOutcome::new(
            report,
            again.map_or(ReconcileResult::Done, ReconcileResult::Requeue),
        ))
    }
}

fn record(report: &mut ReconcileReport, key: &ResourceKey, outcome: ReadinessPublish) {
    match outcome {
        ReadinessPublish::Published {
            condition, effect, ..
        } => {
            tracing::info!(
                node = %key.name,
                status = condition.get("status").and_then(serde_json::Value::as_str),
                reason = condition.get("reason").and_then(serde_json::Value::as_str),
                "node Ready condition published from its lease"
            );
            report.record(effect);
        }
        ReadinessPublish::Unchanged | ReadinessPublish::NoNode => {}
        ReadinessPublish::Contended => report.record(Effect::Rejected(Refusal::Conflict)),
        ReadinessPublish::Unversioned | ReadinessPublish::Malformed => {
            report.objects_skipped += 1;
        }
        ReadinessPublish::Store(e) => {
            tracing::warn!(node = %key.name, error = %e, "could not publish the node Ready condition");
            report.objects_skipped += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use engenho_store::command::{Reason, ResourceCommand};
    use engenho_store::{InProcessRouter, WatchEventKind, WatchOpts, WatchSignal, default_config};
    use serde_json::json;

    use super::*;
    use crate::node_lease::{find_ready_condition, lease_key, lease_value};
    use crate::status::resource_version_of;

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

    fn node_key() -> ResourceKey {
        ResourceKey::cluster_scoped("", "v1", "Node", "node-A")
    }

    async fn put(store: &StoreMesh, key: ResourceKey, value: serde_json::Value) {
        store
            .propose(ResourceCommand::Put {
                key,
                value,
                expected: None,
                reason: Reason::Operator,
            })
            .await
            .unwrap();
    }

    async fn seed_ready_node(store: &StoreMesh) {
        put(
            store,
            node_key(),
            json!({
                "kind": "Node",
                "apiVersion": "v1",
                "metadata": { "name": "node-A" },
                "status": { "conditions": [{
                    "type": "Ready",
                    "status": "True",
                    "reason": "KubeletReady",
                    "lastHeartbeatTime": "2026-10-15T12:00:00Z",
                    "lastTransitionTime": "2026-10-15T12:00:00Z"
                }]}
            }),
        )
        .await;
    }

    #[tokio::test]
    async fn a_stale_lease_moves_the_stored_node_to_unknown_with_a_new_revision_and_an_event() {
        let store = boot("node-lifecycle-stale").await;
        seed_ready_node(&store).await;
        put(
            &store,
            lease_key("node-A"),
            lease_value("node-A", "2020-01-01T00:00:00Z", 0),
        )
        .await;
        let before = store.get(&node_key()).await.unwrap();
        let from = store.current_revision().await;
        let mut watch = store
            .watch_from(WatchOpts::from_revision(from))
            .await
            .unwrap();

        let controller = NodeLifecycleController::new(store.clone()).with_silence(Duration::ZERO);
        controller.tick().await.unwrap();

        let after = store.get(&node_key()).await.unwrap();
        let ready = find_ready_condition(&after).unwrap();
        assert_eq!(ready["status"], "Unknown", "{after}");
        assert_eq!(ready["reason"], "NodeStatusUnknown", "{after}");
        assert!(
            resource_version_of(&after).unwrap() > resource_version_of(&before).unwrap(),
            "the transition is a new revision: {after}"
        );
        let event = tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await
            .expect("an event within 2s")
            .expect("the stream is open")
            .expect("not gone");
        let WatchSignal::Event(event) = event else {
            panic!("expected a MODIFIED event, got {event:?}");
        };
        assert_eq!(event.kind, WatchEventKind::Modified);
        assert_eq!(event.key, node_key());
        assert_eq!(
            find_ready_condition(&event.object).unwrap()["status"],
            "Unknown"
        );

        let held = store.current_revision().await;
        controller.tick().await.unwrap();
        assert_eq!(
            store.current_revision().await,
            held,
            "an unchanged judgement writes nothing"
        );
    }

    #[tokio::test]
    async fn a_fresh_lease_moves_an_unknown_node_back_to_ready() {
        let store = boot("node-lifecycle-fresh").await;
        put(
            &store,
            node_key(),
            json!({
                "kind": "Node",
                "apiVersion": "v1",
                "metadata": { "name": "node-A" },
                "status": { "conditions": [{ "type": "Ready", "status": "Unknown",
                    "reason": "NodeStatusNeverUpdated" }]}
            }),
        )
        .await;
        put(
            &store,
            lease_key("node-A"),
            lease_value("node-A", &engenho_types::time::now_rfc3339_utc(), 0),
        )
        .await;
        NodeLifecycleController::new(store.clone())
            .tick()
            .await
            .unwrap();
        let after = store.get(&node_key()).await.unwrap();
        assert_eq!(find_ready_condition(&after).unwrap()["status"], "True");
    }

    #[tokio::test]
    async fn a_node_whose_clock_is_wrong_is_judged_by_the_clock_of_who_looks() {
        let store = boot("node-lifecycle-wrong-clock").await;
        seed_ready_node(&store).await;
        let controller = NodeLifecycleController::new(store.clone()).with_silence(Duration::ZERO);
        let renew = async |at: &str| {
            put(&store, lease_key("node-A"), lease_value("node-A", at, 0)).await;
            controller.tick().await.unwrap();
            ready(&store).await["status"].clone()
        };
        assert_eq!(renew("2020-01-01T00:00:00Z").await, "Unknown");
        assert_eq!(renew("2020-01-01T00:00:10Z").await, "True", "years behind");
        assert_eq!(renew("2099-01-01T00:00:00Z").await, "True", "years ahead");

        tokio::time::pause();
        tokio::time::advance(GRACE_PERIOD + Duration::from_secs(1)).await;
        tokio::time::resume();
        assert_eq!(renew("2099-01-01T00:00:00Z").await, "Unknown", "silent");
        assert_eq!(renew("2020-01-01T00:00:00Z").await, "True", "set back");
    }

    async fn until<T>(mut ask: impl AsyncFnMut() -> Option<T>) -> T {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(answer) = ask().await {
                    return answer;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("it never came")
    }

    async fn ready(store: &StoreMesh) -> serde_json::Value {
        let node = store.get(&node_key()).await.unwrap();
        find_ready_condition(&node).unwrap().clone()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_new_leader_waits_one_full_silence_before_it_calls_a_node_lost() {
        let router = InProcessRouter::new();
        let mut meshes = Vec::new();
        for id in 1..=3u64 {
            let cfg = default_config("node-lifecycle-new-leader").unwrap();
            let mesh = StoreMesh::start(id, format!("n{id}"), router.clone(), cfg)
                .await
                .unwrap()
                .with_light_room(16);
            meshes.push(Arc::new(mesh));
        }
        let voters = (1..=3u64).map(|id| (id, format!("n{id}"))).collect();
        meshes[0].initialize_with_voters(voters).await.unwrap();
        let first = until(async || {
            for (at, mesh) in meshes.iter().enumerate() {
                if mesh.is_leader().await {
                    return Some(at);
                }
            }
            None
        })
        .await;
        let old = &meshes[first];
        seed_ready_node(old).await;
        let now = engenho_types::time::now_rfc3339_utc();
        put(old, lease_key("node-A"), lease_value("node-A", &now, 0)).await;
        let silence = Duration::from_secs(3);
        let judge =
            |on: &Arc<StoreMesh>| NodeLifecycleController::new(on.clone()).with_silence(silence);
        judge(old).tick().await.unwrap();
        assert_eq!(ready(old).await["status"], "True");

        let new = &meshes[(first + 1) % 3];
        until(async || {
            new.campaign().await.ok()?;
            new.is_leader().await.then_some(())
        })
        .await;
        put(new, lease_key("node-B"), lease_value("node-B", &now, 0)).await;
        let lost = ResourceCommand::delete(lease_key("node-A"), Reason::Controller);
        new.propose(lost).await.unwrap();
        let controller = judge(new);
        controller.tick().await.unwrap();
        assert_eq!(
            ready(new).await["status"],
            "True",
            "not heard is not silent"
        );

        tokio::time::sleep(silence).await;
        controller.tick().await.unwrap();
        let lost = ready(new).await;
        assert_eq!(lost["status"], "Unknown");
        assert_eq!(lost["reason"], "NodeStatusUnknown");

        put(new, lease_key("node-A"), lease_value("node-A", &now, 0)).await;
        controller.tick().await.unwrap();
        assert_eq!(ready(new).await["status"], "True");
    }
}
