//! A pod that finds no room takes that of pods that matter less, and of as few
//! as it needs.

mod common;

use std::sync::Arc;
use std::time::Duration;

use engenho_config::Preemption;
use engenho_scheduler::{RoundRobinStrategy, Scheduler};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};
use serde_json::{Value, json};

struct Room {
    store: Arc<StoreMesh>,
    scheduler: Scheduler,
}

fn key(pod: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", pod)
}

impl Room {
    async fn with(preemption: Preemption) -> Self {
        let router = InProcessRouter::new();
        let config = default_config("preemption").unwrap();
        let store = StoreMesh::start(1, "in-process://1".into(), router, config);
        let store = Arc::new(store.await.unwrap());
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        let has = json!({ "cpu": "4", "memory": "8Gi", "example.com/fake": "5" });
        let node = json!({ "kind": "Node", "apiVersion": "v1", "metadata": { "name": "n" },
            "status": { "allocatable": has, "capacity": has,
                "conditions": [{ "type": "Ready", "status": "True" }] } });
        let at = ResourceKey::cluster_scoped("", "v1", "Node", "n");
        let put = ResourceCommand::put(at, node, Reason::Operator);
        store.propose(put).await.unwrap();
        common::put_fresh_lease(&store, "n").await;
        let scheduler = Scheduler::new(store.clone(), RoundRobinStrategy::new(), None)
            .with_preemption(preemption);
        Self { store, scheduler }
    }

    async fn ask(&self, name: &str, priority: i64, amount: u32, port: Option<u16>) {
        let mut pod = json!({ "kind": "Pod", "apiVersion": "v1", "metadata": { "name": name,
                "finalizers": ["example.com/kept"] },
            "spec": { "priority": priority, "containers": [{ "name": "c", "image": "i",
                "resources": { "requests": { "example.com/fake": amount.to_string() } } }] } });
        if let Some(port) = port {
            let port = json!([{ "containerPort": 80, "hostPort": port }]);
            pod["spec"]["containers"][0]["ports"] = port;
        }
        let put = ResourceCommand::put(key(name), pod, Reason::Operator);
        self.store.propose(put).await.unwrap();
        self.scheduler.tick().await.unwrap();
    }

    async fn pod(&self, name: &str) -> Value {
        self.store.get(&key(name)).await.unwrap()
    }

    async fn placed(&self, name: &str) -> bool {
        self.pod(name).await["spec"]["nodeName"] == "n"
    }

    async fn goes(&self, name: &str) -> bool {
        self.pod(name).await["metadata"]["deletionTimestamp"].is_string()
    }
}

#[tokio::test]
async fn it_ends_the_one_that_matters_least_and_gets_its_place() {
    let room = Room::with(Preemption::Evict).await;
    room.ask("low", 1, 2, None).await;
    room.ask("middle", 100, 2, None).await;
    assert!(room.placed("low").await && room.placed("middle").await);
    room.ask("high", 1000, 2, None).await;
    assert!(room.goes("low").await && !room.goes("middle").await);
    let low = room.pod("low").await;
    let says = &low["status"]["conditions"][0];
    assert_eq!(says["type"], "DisruptionTarget", "{low}");
    assert_eq!(says["reason"], "PreemptionByScheduler");
    let high = room.pod("high").await;
    assert_eq!(high["status"]["nominatedNodeName"], "n");
    // One more look ends nobody else, and one who matters less does not take
    // the place that comes free.
    room.ask("late", 1, 1, None).await;
    assert!(!room.goes("middle").await && !room.placed("late").await);
    let gone = ResourceCommand::delete_now(key("low"), None, Reason::Controller);
    room.store.propose(gone).await.unwrap();
    let kept = json!({ "metadata": { "finalizers": null } });
    let patch = ResourceCommand::patch(key("low"), kept, Reason::Operator);
    room.store.propose(patch).await.unwrap();
    room.scheduler.tick().await.unwrap();
    assert!(room.placed("high").await);
}

#[tokio::test]
async fn nobody_is_ended_where_that_is_switched_off_or_would_not_help() {
    let room = Room::with(Preemption::Never).await;
    room.ask("low", 1, 5, None).await;
    room.ask("high", 1000, 2, None).await;
    assert!(!room.goes("low").await && !room.placed("high").await);
    let room = Room::with(Preemption::Evict).await;
    room.ask("low", 1, 5, None).await;
    room.ask("greedy", 1000, 6, None).await;
    assert!(!room.goes("low").await && !room.placed("greedy").await);
}

#[tokio::test]
async fn a_port_of_the_machine_is_given_once() {
    let room = Room::with(Preemption::Evict).await;
    room.ask("a", 0, 1, Some(80)).await;
    room.ask("b", 0, 1, Some(80)).await;
    room.ask("c", 0, 1, Some(81)).await;
    assert!(room.placed("a").await && !room.placed("b").await && room.placed("c").await);
}
