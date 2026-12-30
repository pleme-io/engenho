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

/// A sandbox given up while its pod still says goodbye takes the pod's network
/// and its processes with it.
#[tokio::test]
async fn a_pod_keeps_what_it_runs_in_until_it_has_gone() {
    let node = Node::running(with_hook(json!({ "sleep": { "seconds": 600 } }))).await;
    let pod = node.store.get(&key("Pod", "p")).await.unwrap();
    let uid = pod["metadata"]["uid"].as_str().unwrap().to_string();
    node.delete(Some(5)).await;
    let kept = node.backend.releases().await.pop().expect("one was made");
    assert!(kept.contains(&uid), "{kept:?}");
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

/// A container added to look at a pod that runs is started beside the others,
/// told of in its own list, and never started again.
#[tokio::test]
async fn an_ephemeral_container_runs_once_beside_the_others() {
    let node = Node::running(json!({ "name": "c", "image": "i" })).await;
    let mut pod = node.store.get(&key("Pod", "p")).await.unwrap();
    pod["spec"]["ephemeralContainers"] = json!([{ "name": "look", "image": "tools" }]);
    node.put(key("Pod", "p"), pod).await;
    node.tick().await;
    assert_eq!(node.backend.running_count().await, 2);
    let told = async || {
        let pod = node.store.get(&key("Pod", "p")).await.unwrap();
        pod["status"]["ephemeralContainerStatuses"][0].clone()
    };
    let look = told().await;
    assert_eq!(look["name"], "look");
    assert!(look["state"]["running"].is_object(), "{look}");
    let id = look["containerID"].as_str().unwrap().to_owned();
    node.backend.set_exit(&id, 0).await;
    node.after(Duration::from_secs(60)).await;
    let look = told().await;
    assert_eq!(look["state"]["terminated"]["exitCode"], 0, "{look}");
    assert_eq!(node.backend.running_count().await, 1);
}

/// A pod runs for the time it is given, and what restarts it otherwise does
/// not after that.
#[tokio::test]
async fn a_pod_past_its_deadline_is_stopped_and_failed() {
    let node = Node::running(plain()).await;
    let mut pod = node.store.get(&key("Pod", "p")).await.unwrap();
    pod["spec"]["activeDeadlineSeconds"] = json!(3600);
    node.put(key("Pod", "p"), pod.clone()).await;
    node.tick().await;
    assert_eq!(node.backend.running_count().await, 1);
    pod["spec"]["activeDeadlineSeconds"] = json!(5);
    pod["status"]["startTime"] = json!("2026-01-01T00:00:00Z");
    node.put(key("Pod", "p"), pod).await;
    for _ in 0..3 {
        node.after(Duration::from_secs(60)).await;
    }
    let pod = node.store.get(&key("Pod", "p")).await.unwrap();
    assert_eq!(node.backend.running_count().await, 0);
    assert_eq!(pod["status"]["phase"], "Failed");
    assert_eq!(pod["status"]["reason"], "DeadlineExceeded");
    let container = &pod["status"]["containerStatuses"][0];
    assert!(container["state"]["terminated"].is_object(), "{container}");
}

/// A pod that names its machine itself, and wants a port another holds there.
#[tokio::test]
async fn a_pod_whose_port_is_held_is_turned_away() {
    let on = |port: u16| {
        json!({ "name": "c", "image": "i",
            "ports": [{ "containerPort": 80, "hostPort": port }] })
    };
    let node = Node::running(on(8080)).await;
    for (name, port, phase) in [("q", 8080, "Failed"), ("r", 8081, "Running")] {
        let pod = json!({ "kind": "Pod", "apiVersion": "v1", "metadata": { "name": name },
            "spec": { "nodeName": "node-A", "containers": [on(port)] } });
        node.put(key("Pod", name), pod).await;
        node.tick().await;
        let pod = node.store.get(&key("Pod", name)).await.unwrap();
        assert_eq!(pod["status"]["phase"], phase, "{}", pod["status"]);
    }
    let pod = node.store.get(&key("Pod", "q")).await.unwrap();
    assert_eq!(pod["status"]["reason"], "NodePorts");
}

/// An init container that fails is run again: the pod says how it ended last,
/// and that its others wait.
#[tokio::test]
async fn an_init_container_that_is_run_again_says_how_it_ended() {
    let node = Node::running(plain()).await;
    let pod = json!({ "kind": "Pod", "apiVersion": "v1", "metadata": { "name": "q" },
        "spec": { "nodeName": "node-A", "containers": [plain()],
            "initContainers": [{ "name": "first", "image": "i" }] } });
    node.put(key("Pod", "q"), pod).await;
    node.tick().await;
    let told = async || node.store.get(&key("Pod", "q")).await.unwrap()["status"].clone();
    let status = told().await;
    let id = status["initContainerStatuses"][0]["containerID"].clone();
    let other = &status["containerStatuses"][0]["state"]["waiting"]["reason"];
    assert_eq!(other, "PodInitializing", "{status}");
    node.backend.set_exit(id.as_str().unwrap(), 7).await;
    node.after(Duration::from_secs(1)).await;
    node.after(Duration::from_secs(1)).await;
    let first = told().await["initContainerStatuses"][0].clone();
    assert_eq!(first["lastState"]["terminated"]["exitCode"], 7, "{first}");
}
