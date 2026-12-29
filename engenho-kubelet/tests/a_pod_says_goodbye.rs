//! What a pod still does between its delete and its stop.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use engenho_controllers::Controller;
use engenho_controllers::event_recorder::{CollectingEventSink, Reason as Told};
use engenho_kubelet::backend::ExecOutcome;
use engenho_kubelet::{FakeBackend, Kubelet};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};
use serde_json::{Value, json};

struct Node {
    store: Arc<StoreMesh>,
    backend: Arc<FakeBackend>,
    kubelet: Kubelet,
    now: Arc<Mutex<Instant>>,
    events: Arc<CollectingEventSink>,
}

fn key(kind: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", kind, "default", name)
}

impl Node {
    async fn running(container: Value) -> Self {
        let config = default_config("goodbye").unwrap();
        let router = InProcessRouter::new();
        let store = StoreMesh::start(1, "in-process://1".into(), router, config);
        let store = Arc::new(store.await.unwrap());
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        let backend = Arc::new(FakeBackend::new());
        let now = Arc::new(Mutex::new(Instant::now()));
        let clock = now.clone();
        let events = Arc::new(CollectingEventSink::default());
        let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
            .with_clock(Arc::new(move || *clock.lock().unwrap()))
            .with_event_sink(events.clone())
            .serving_on(Duration::from_secs(2));
        let node = Self {
            store,
            backend,
            kubelet,
            now,
            events,
        };
        let pod = json!({
            "kind": "Pod", "apiVersion": "v1",
            "metadata": { "name": "p", "labels": { "app": "web" } },
            "spec": { "nodeName": "node-A", "containers": [container] }
        });
        node.put(key("Pod", "p"), pod).await;
        node.tick().await;
        assert_eq!(node.backend.running_count().await, 1);
        node
    }

    async fn put(&self, key: ResourceKey, value: Value) {
        let put = ResourceCommand::put(key, value, Reason::Operator);
        self.store.propose(put).await.unwrap();
    }

    async fn sent_to_by_a_service(self) -> Self {
        let service = json!({
            "kind": "Service", "apiVersion": "v1", "metadata": { "name": "web" },
            "spec": { "selector": { "app": "web" }, "ports": [{ "port": 80 }] }
        });
        self.put(key("Service", "web"), service).await;
        self
    }

    async fn tick(&self) {
        self.kubelet.tick().await.unwrap();
    }

    async fn after(&self, time: Duration) {
        *self.now.lock().unwrap() += time;
        self.tick().await;
    }

    async fn delete(&self, grace: Option<u32>) {
        let delete = ResourceCommand::delete(key("Pod", "p"), Reason::Operator);
        let delete = delete.with_grace(grace);
        self.store.propose(delete).await.unwrap();
        self.tick().await;
    }

    async fn is_there(&self) -> bool {
        let held = self.store.get(&key("Pod", "p")).await.is_some();
        assert_eq!(held, self.backend.running_count().await == 1);
        held
    }
}

fn plain() -> Value {
    json!({ "name": "c", "image": "img" })
}

fn with_hook(hook: Value) -> Value {
    json!({ "name": "c", "image": "img", "lifecycle": { "preStop": hook } })
}

#[tokio::test]
async fn a_pod_a_service_sends_to_serves_on_until_every_machine_has_heard() {
    let node = Node::running(plain()).await.sent_to_by_a_service().await;
    node.delete(None).await;
    assert!(node.is_there().await);
    node.after(Duration::from_millis(1900)).await;
    assert!(node.is_there().await);
    node.after(Duration::from_millis(200)).await;
    assert!(!node.is_there().await);
}

#[tokio::test]
async fn a_pod_nobody_sends_to_is_stopped_at_once() {
    let node = Node::running(plain()).await;
    node.delete(None).await;
    assert!(!node.is_there().await);
}

#[tokio::test]
async fn a_forced_delete_waits_for_nothing() {
    let container = with_hook(json!({ "sleep": { "seconds": 60 } }));
    let node = Node::running(container).await.sent_to_by_a_service().await;
    node.delete(Some(0)).await;
    assert!(!node.is_there().await);
}

#[tokio::test]
async fn a_container_is_stopped_once_its_hook_has_ended() {
    let node = Node::running(with_hook(json!({ "sleep": { "seconds": 1 } }))).await;
    node.delete(None).await;
    assert!(node.is_there().await);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    node.tick().await;
    assert!(!node.is_there().await);
}

#[tokio::test]
async fn a_hook_that_fails_is_told_of_and_the_container_stops_all_the_same() {
    let node = Node::running(with_hook(json!({ "exec": { "command": ["drain"] } }))).await;
    let refused = ExecOutcome {
        exit_code: 3,
        stdout: String::new(),
        stderr: "not now".into(),
    };
    node.backend.set_default_exec(refused).await;
    node.delete(None).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    node.tick().await;
    assert!(!node.is_there().await);
    let told = node.events.drain();
    let hook = told.iter().find(|e| e.reason == Told::FailedPreStopHook);
    let message = &hook.expect("it says so").message;
    assert!(message.contains("c: it ended with 3: not now"), "{message}");
}

#[tokio::test]
async fn a_hook_that_never_ends_is_given_up_when_the_grace_is_over() {
    let node = Node::running(with_hook(json!({ "sleep": { "seconds": 600 } }))).await;
    node.delete(Some(5)).await;
    node.after(Duration::from_secs(4)).await;
    assert!(node.is_there().await);
    node.after(Duration::from_secs(2)).await;
    assert!(!node.is_there().await);
}
