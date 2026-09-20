//! HOST NETWORK — a pod asking for the node's network namespace is REFUSED on
//! a runtime that gives every pod a network of its own, and runs on one that
//! does not.
//!
//! ★ WHY THIS FILE EXISTS. `spec.hostNetwork: true` was accepted by the
//! apiserver, ignored by the kubelet, and the pod started anyway — isolated —
//! on every backend except the native one. That is the expensive shape of
//! wrong: nothing looks broken. The container starts, the pod reports Running
//! and Ready, its probes pass, and the one thing it was deployed to reach is
//! the one thing it cannot see. On rio and plo the host loopback is where
//! :10250 and :2379 listen (T4.9), so a pod asking for the host network is
//! asking for the only route there is, and silently not getting it means a
//! node-agent that reports healthy and monitors nothing.
//!
//! The refusal is about the RUNTIME, never about the field — which is why H3
//! runs the same manifest on a `PodNetwork::Host` backend and requires it to
//! start. A test that only pinned the refusal would be satisfied by a kubelet
//! that refuses `hostNetwork` everywhere, including where it can be granted.
//!
//! Invariants:
//!   H1 a `hostNetwork: true` pod on an isolating runtime starts NO container,
//!      stays Pending, and every container says `HostNetworkUnsupported`
//!   H2 the same pod without the field starts, so H1 pins the field and not
//!      the pod
//!   H3 the same pod WITH the field starts on a runtime whose network is the
//!      host's, so H1 pins the runtime and not the field
//!   H4 the refusal is announced as a Warning naming the pod and the runtime,
//!      ONCE per `metadata.generation` and not once per tick — a permanent
//!      refusal must not write an Event forever
//!   H5 a pod whose SPEC is edited is announced again, so the Events track
//!      the manifest rather than the loop
//!
//! H4 and H5 are why the announce is keyed on `metadata.generation` and not
//! on `metadata.resourceVersion`: the refusal WRITES a status, and a status
//! write bumps `resourceVersion`, so the kubelet's own write read as an
//! operator edit and every refusal announced twice. H4 caught exactly that.

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::Controller;
use engenho_controllers::event_recorder::{CollectingEventSink, Reason as EventReason};
use engenho_kubelet::backend::FakeEvent;
use engenho_kubelet::{FakeBackend, Kubelet, PodNetwork};
use engenho_store::{
    InProcessRouter, ResourceKey, StoreMesh,
    command::{Reason, ResourceCommand},
    default_config,
};
use serde_json::{Value, json};

/// `containerStatuses[].state.waiting.reason` the kubelet must write for a
/// pod whose runtime cannot give it the host network.
const REFUSED: &str = "HostNetworkUnsupported";

async fn boot_store(name: &str) -> Arc<StoreMesh> {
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

fn pod_key(name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", name)
}

/// Put a pod bound to `node-A` with one container `app`, asking for the host
/// network or not. The two manifests differ in exactly that one field.
async fn put_pod(store: &StoreMesh, name: &str, host_network: bool) {
    put_pod_with_image(store, name, host_network, "busybox").await;
}

/// The same, with the container image named — the one knob H5 turns to make
/// an edit the store recognises as a new `metadata.generation`, since a
/// byte-identical re-put is not a spec change and does not bump it.
async fn put_pod_with_image(store: &StoreMesh, name: &str, host_network: bool, image: &str) {
    let mut spec = json!({
        "nodeName": "node-A",
        "restartPolicy": "Always",
        "containers": [ { "name": "app", "image": image } ],
    });
    if host_network {
        spec["hostNetwork"] = json!(true);
    }
    store
        .propose(ResourceCommand::Put {
            key: pod_key(name),
            value: json!({
                "kind": "Pod",
                "apiVersion": "v1",
                "metadata": { "name": name },
                "spec": spec,
            }),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();
}

async fn pod(store: &StoreMesh, name: &str) -> Value {
    store.get(&pod_key(name)).await.expect("pod present")
}

fn phase(p: &Value) -> Option<String> {
    p.pointer("/status/phase")?.as_str().map(String::from)
}

fn status_of<'a>(p: &'a Value, cname: &str) -> Option<&'a Value> {
    p.pointer("/status/containerStatuses")?
        .as_array()?
        .iter()
        .find(|c| c.get("name").and_then(Value::as_str) == Some(cname))
}

fn waiting_reason(p: &Value, cname: &str) -> Option<String> {
    status_of(p, cname)?
        .pointer("/state/waiting/reason")?
        .as_str()
        .map(String::from)
}

fn is_running(p: &Value, cname: &str) -> bool {
    status_of(p, cname).is_some_and(|c| c.pointer("/state/running").is_some())
}

/// Every `start` the backend was asked for, by spec name.
async fn starts(backend: &FakeBackend) -> Vec<String> {
    backend
        .events()
        .await
        .into_iter()
        .filter_map(|e| match e {
            FakeEvent::Start(name) => Some(name),
            _ => None,
        })
        .collect()
}

async fn teardown(store: Arc<StoreMesh>, kubelet: Kubelet) {
    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}

#[tokio::test]
async fn h1_a_host_network_pod_starts_nothing_on_an_isolating_runtime() {
    let store = boot_store("host-network-h1").await;
    let backend = Arc::new(FakeBackend::new().with_network(PodNetwork::Isolated));
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A");
    put_pod(&store, "agent", true).await;

    kubelet.tick().await.unwrap();

    assert_eq!(
        starts(&backend).await,
        Vec::<String>::new(),
        "a pod whose network cannot be granted must not have a container started"
    );
    let p = pod(&store, "agent").await;
    assert_eq!(phase(&p).as_deref(), Some("Pending"), "{p}");
    assert_eq!(
        waiting_reason(&p, "app").as_deref(),
        Some(REFUSED),
        "the refusal must be readable on the pod, not only in a log: {p}"
    );

    teardown(store, kubelet).await;
}

#[tokio::test]
async fn h2_the_same_pod_without_the_field_starts() {
    let store = boot_store("host-network-h2").await;
    let backend = Arc::new(FakeBackend::new().with_network(PodNetwork::Isolated));
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A");
    put_pod(&store, "agent", false).await;

    kubelet.tick().await.unwrap();

    assert_eq!(
        starts(&backend).await,
        vec!["default_agent_app".to_string()],
        "H1 must pin `spec.hostNetwork`, not the pod: without the field it starts"
    );
    let p = pod(&store, "agent").await;
    assert!(is_running(&p, "app"), "{p}");

    teardown(store, kubelet).await;
}

#[tokio::test]
async fn h3_a_host_network_pod_starts_on_a_runtime_whose_network_is_the_hosts() {
    let store = boot_store("host-network-h3").await;
    // The native backend's answer: every workload is an ordinary process in
    // the node's own network namespace, so `hostNetwork` is already true of
    // every pod and one that asks for it is granted.
    let backend = Arc::new(FakeBackend::new().with_network(PodNetwork::Host));
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A");
    put_pod(&store, "agent", true).await;

    kubelet.tick().await.unwrap();

    assert_eq!(
        starts(&backend).await,
        vec!["default_agent_app".to_string()],
        "H1 must pin the RUNTIME, not the field: a host-network runtime grants it"
    );
    let p = pod(&store, "agent").await;
    assert!(is_running(&p, "app"), "{p}");

    teardown(store, kubelet).await;
}

#[tokio::test]
async fn h4_the_refusal_is_announced_once_per_pod_version_not_once_per_tick() {
    let store = boot_store("host-network-h4").await;
    let backend = Arc::new(FakeBackend::new().with_network(PodNetwork::Isolated));
    let events = Arc::new(CollectingEventSink::new());
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_event_sink(events.clone() as Arc<_>);
    put_pod(&store, "agent", true).await;

    for _ in 0..5 {
        kubelet.tick().await.unwrap();
    }

    let recorded = events.drain();
    let warnings: Vec<_> = recorded
        .iter()
        .filter(|e| e.reason == EventReason::Failed)
        .collect();
    assert_eq!(
        warnings.len(),
        1,
        "a permanent refusal announced per tick writes an Event forever; got {recorded:?}"
    );
    let w = warnings[0];
    assert_eq!(w.involved.name, "agent", "the Event must name the pod");
    assert!(
        w.message.contains("hostNetwork") && w.message.contains("fake"),
        "the Warning must say what was asked for and which runtime refused: {}",
        w.message
    );
    // Still refused on every one of those ticks — quiet is not granted.
    assert_eq!(starts(&backend).await, Vec::<String>::new());
    let p = pod(&store, "agent").await;
    assert_eq!(waiting_reason(&p, "app").as_deref(), Some(REFUSED), "{p}");

    teardown(store, kubelet).await;
}

#[tokio::test]
async fn h5_an_edited_pod_is_announced_again() {
    let store = boot_store("host-network-h5").await;
    let backend = Arc::new(FakeBackend::new().with_network(PodNetwork::Isolated));
    let events = Arc::new(CollectingEventSink::new());
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_event_sink(events.clone() as Arc<_>);
    put_pod(&store, "agent", true).await;

    kubelet.tick().await.unwrap();
    kubelet.tick().await.unwrap();
    // Edit the pod's SPEC — still asking for the host network, but a real
    // change, so the store bumps `metadata.generation`.
    put_pod_with_image(&store, "agent", true, "alpine").await;
    kubelet.tick().await.unwrap();
    kubelet.tick().await.unwrap();

    let warnings = events
        .drain()
        .into_iter()
        .filter(|e| e.reason == EventReason::Failed)
        .count();
    assert_eq!(
        warnings, 2,
        "the Warning tracks the manifest: one per version, and the edit is a new version"
    );

    teardown(store, kubelet).await;
}
