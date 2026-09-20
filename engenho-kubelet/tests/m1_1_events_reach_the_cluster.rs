//! EVENTS — proving they reach the STORE, not just a collector.
//!
//! ★ WHY THE COLLECTOR TESTS WERE NOT ENOUGH. `Reason`, `Severity`,
//! `EventRecord` and `EventSink` all shipped fully tested against
//! `CollectingEventSink`, and no event ever reached a cluster, because
//! nothing constructed a sink that wrote to one and nothing called the
//! recorder from a lifecycle path. That is why diagnosing a pod stuck at
//! 149 restarts had to bypass the cluster entirely and read podman
//! directly. A cluster that cannot explain itself makes every operator an
//! engenho developer.
//!
//! Invariants:
//!   E1 starting a container emits `Started`, readable as a v1.Event
//!   E2 a backoff hold emits `BackOff` — the line that would have explained
//!      the 149 restarts — and it is a Warning, not Normal
//!   E3 the event's involvedObject names the pod, so `kubectl describe pod`
//!      can find it

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::Controller;
use engenho_controllers::event_recorder::{EventStore, StoreEventSink};
use engenho_kubelet::kubelet::TestClock;
use engenho_kubelet::{FakeBackend, Kubelet};
use engenho_store::{
    InProcessRouter, ResourceKey, StoreMesh,
    command::{Reason, ResourceCommand},
    default_config,
};
use serde_json::{Value, json};

struct MeshEventStore {
    store: Arc<StoreMesh>,
}

#[async_trait::async_trait]
impl EventStore for MeshEventStore {
    async fn put_event(&self, key: ResourceKey, value: Value) -> Result<(), String> {
        self.store
            .propose(ResourceCommand::Put {
                key,
                value,
                expected: None,
                reason: Reason::Controller,
            })
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

async fn boot(name: &str) -> (Arc<StoreMesh>, Arc<FakeBackend>, Arc<Kubelet>) {
    let router = InProcessRouter::new();
    let cfg = default_config(name).unwrap();
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .unwrap(),
    );
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    let backend = Arc::new(FakeBackend::new());
    let sink = Arc::new(StoreEventSink::new(Arc::new(MeshEventStore {
        store: store.clone(),
    })));
    let kubelet =
        Arc::new(Kubelet::new(store.clone(), backend.clone(), "node-A").with_event_sink(sink));
    (store, backend, kubelet)
}

async fn put_pod(store: &StoreMesh, name: &str) {
    store
        .propose(ResourceCommand::Put {
            key: ResourceKey::namespaced("", "v1", "Pod", "default", name),
            value: json!({
                "kind": "Pod",
                "apiVersion": "v1",
                "metadata": { "name": name },
                "spec": {
                    "nodeName": "node-A",
                    "restartPolicy": "Always",
                    "containers": [ { "name": "app", "image": "busybox" } ]
                }
            }),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();
}

/// Every Event object in the store.
async fn events(store: &StoreMesh) -> Vec<Value> {
    store
        .list("", "v1", "Event", Some("default"))
        .await
        .into_iter()
        .map(|(_, v)| v)
        .collect()
}

fn reasons(evs: &[Value]) -> Vec<String> {
    evs.iter()
        .filter_map(|e| e["reason"].as_str().map(String::from))
        .collect()
}

#[tokio::test]
async fn e1_e2_e3_lifecycle_events_land_in_the_store() {
    let (store, backend, kubelet) = boot("events").await;
    put_pod(&store, "crasher").await;

    // E1 — start.
    kubelet.tick().await.unwrap();
    let evs = events(&store).await;
    assert!(
        reasons(&evs).contains(&"Started".to_string()),
        "a start is announced: {:?}",
        reasons(&evs)
    );

    // E3 — the involvedObject is what `kubectl describe pod` matches on.
    let started = evs
        .iter()
        .find(|e| e["reason"] == "Started")
        .expect("Started event");
    assert_eq!(started["involvedObject"]["kind"], "Pod");
    assert_eq!(started["involvedObject"]["name"], "crasher");
    assert_eq!(started["involvedObject"]["namespace"], "default");
    assert_eq!(started["apiVersion"], "v1", "a real v1.Event: {started}");

    // Crash twice: the first restart is immediate, the second is held.
    for _ in 0..2 {
        let id = backend
            .containers()
            .await
            .into_iter()
            .find(|(_, s)| s.is_running())
            .map(|(id, _)| id)
            .expect("a running container");
        backend.set_exit(&id, 1).await;
        kubelet.tick().await.unwrap();
    }

    // E2 — the line that would have explained 149 restarts.
    let evs = events(&store).await;
    let backoff = evs
        .iter()
        .find(|e| e["reason"] == "BackOff")
        .unwrap_or_else(|| panic!("a BackOff event: {:?}", reasons(&evs)));
    assert_eq!(
        backoff["type"], "Warning",
        "severity is derived from the reason, never passed per call site: {backoff}"
    );
    let msg = backoff["message"].as_str().unwrap_or_default();
    assert!(
        msg.contains("Back-off") && msg.contains("app"),
        "the message names the container: {msg}"
    );

    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}

// ── NODE LEASE ────────────────────────────────────────────────────────
//
// ★ THE KUBELET IS JUDGED BY THE LEASE; IT IS NOT A WRITER OF IT. Until
// T1.3c the kubelet renewed its own node Lease at the top of its own tick,
// which is a loop vouching for itself: the one write that attested the loop
// was made BY the loop, so a tick that ran long renewed nothing while the
// kubelet was working, and a wedged kubelet still read alive right up to its
// last renewal. It was also a second writer on one key. The single writer is
// now the runtime's node-lease child (`engenho-runtime/src/node_lease.rs`),
// which renews from OUTSIDE against this kubelet's liveness row and withholds
// the renewal while that row is not alive.
//
// These tests pin what the kubelet keeps: it READS that Lease and derives the
// Node's `Ready` condition from it, and it writes no Lease of its own.
//
// Invariants:
//   L1 no number of kubelet ticks produces a Lease, and a Lease written by
//      someone else survives them byte for byte — including across the
//      renew cadence the deleted renewal fired on
//   L2 the kubelet still DECLARES the Lease it reads, so the lease child's
//      renewal is an event that wakes it
//   L3 a fresh Lease derives Ready=True/KubeletReady on the Node object and
//      a stale one Ready=Unknown/NodeStatusUnknown — the kubelet reads the
//      heartbeat it no longer writes

/// Put a Lease for `node` at upstream's key, as the lease child would.
async fn put_lease(store: &StoreMesh, node: &str, renew_time: &str) -> Value {
    use engenho_kubelet::node_lease::{lease_key, lease_value};

    store
        .propose(ResourceCommand::Put {
            key: lease_key(node),
            value: lease_value(node, renew_time, 0),
            expected: None,
            reason: Reason::Controller,
        })
        .await
        .expect("the lease child's write");
    store
        .get(&lease_key(node))
        .await
        .expect("the lease is in the store")
}

/// A renewTime far enough in the past to be past `GRACE_PERIOD` on any clock.
const STALE_RENEW_TIME: &str = "2020-01-01T00:00:00Z";

/// Boot a store and a kubelet on a test clock, with a Node to publish onto.
async fn boot_with_node(name: &str) -> (Arc<StoreMesh>, Arc<Kubelet>, TestClock, ResourceKey) {
    let router = InProcessRouter::new();
    let cfg = default_config(name).unwrap();
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .unwrap(),
    );
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    let clock = TestClock::new();
    let kubelet = Arc::new(
        Kubelet::new(store.clone(), Arc::new(FakeBackend::new()), "node-A")
            .with_clock(clock.as_clock()),
    );

    // ── ★ SEEDED AS A PRE-T1.3a NODE, DELIBERATELY. A bare `Ready=True` with
    // no reason and no timestamps is NOT what registration writes today (it
    // creates `Ready=Unknown`, reason `NodeStatusNeverUpdated`, and never
    // writes a condition onto an existing Node). An upgraded cluster still
    // carries Nodes of that shape, and the reason-less literal is the hardest
    // case for "was this superseded or merely left alone?". A second condition
    // this kubelet does not own rides along, so the merge is exercised rather
    // than assumed.
    let node_key = ResourceKey::cluster_scoped("", "v1", "Node", "node-A");
    store
        .propose(ResourceCommand::Put {
            key: node_key.clone(),
            value: json!({
                "kind": "Node",
                "apiVersion": "v1",
                "metadata": { "name": "node-A" },
                "status": { "conditions": [
                    { "type": "Ready", "status": "True" },
                    { "type": "MemoryPressure", "status": "False" }
                ]}
            }),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .expect("seed the node");

    (store, kubelet, clock, node_key)
}

/// The Node's `Ready` condition as the store holds it, by (status, reason).
async fn stored_ready(store: &StoreMesh, key: &ResourceKey) -> (String, String) {
    let node = store.get(key).await.expect("the node object exists");
    let ready = engenho_kubelet::node_lease::find_ready_condition(&node)
        .unwrap_or_else(|| panic!("the kubelet published a Ready condition: {node}"));
    let field = |name: &str| {
        ready
            .get(name)
            .and_then(Value::as_str)
            .unwrap_or("<missing>")
            .to_owned()
    };
    (field("status"), field("reason"))
}

#[tokio::test]
async fn l1_l2_the_kubelet_writes_no_lease_and_leaves_the_one_it_reads_alone() {
    use engenho_controllers::DeclaresReads;
    use engenho_kubelet::node_lease::{RENEW_INTERVAL, lease_key};
    use std::time::Duration as StdDuration;

    let (store, kubelet, clock, node_key) = boot_with_node("no-lease-writer").await;

    // Six ticks spanning more than two renew intervals — the cadence the
    // deleted renewal fired on, so it would have written at least twice.
    for _ in 0..3 {
        kubelet.tick().await.unwrap();
    }
    clock.advance(RENEW_INTERVAL * 2 + StdDuration::from_secs(1));
    for _ in 0..3 {
        kubelet.tick().await.unwrap();
    }

    // L1, first half — nothing at upstream's key. The kubelet is not a
    // writer of its own node Lease.
    assert!(
        store.get(&lease_key("node-A")).await.is_none(),
        "the kubelet wrote a node Lease; its only writer is the runtime's \
         node-lease child"
    );

    // ★ POSITIVE CONTROL, and it is not optional. The assertion above passes
    // just as well against a kubelet whose tick did nothing at all — against
    // a panic swallowed, a store that refused every write, a tick that
    // returned before the readiness path. The `Ready` condition is written
    // ONLY by `publish_node_readiness`, and `NodeStatusNeverUpdated` is the
    // projection for a node with NO lease, so this says: the tick ran, it
    // reached the lease consumer, it read no heartbeat, and it still wrote
    // no Lease of its own.
    assert_eq!(
        stored_ready(&store, &node_key).await,
        ("Unknown".to_owned(), "NodeStatusNeverUpdated".to_owned()),
        "with no Lease the kubelet must derive never-heartbeat, not invent a \
         heartbeat for itself"
    );

    // L1, second half — the lease child's write, and the kubelet must leave
    // it EXACTLY as it found it. Byte-for-byte, because a renewal is
    // precisely a rewrite of `spec.renewTime`: an equality that only checked
    // "a Lease is present" would pass against the renewer this deletes.
    let child_wrote = put_lease(&store, "node-A", &engenho_types::time::now_rfc3339_utc()).await;
    clock.advance(RENEW_INTERVAL * 2 + StdDuration::from_secs(1));
    for _ in 0..3 {
        kubelet.tick().await.unwrap();
    }
    assert_eq!(
        store.get(&lease_key("node-A")).await.as_ref(),
        Some(&child_wrote),
        "the kubelet rewrote a Lease it does not own"
    );

    // L2 — deleting the WRITE must not cost the READ. The driver's wake
    // filter is derived from this declaration and from nothing else, so a
    // kubelet that stopped declaring Lease would sleep through every renewal
    // the child makes and re-derive its Ready condition only on the coarse
    // fallback.
    assert!(
        kubelet.reads().includes("Lease"),
        "the kubelet reads the Lease it no longer writes, so it must still \
         declare it"
    );

    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}

#[tokio::test]
async fn l3_the_node_condition_follows_the_lease_the_kubelet_did_not_write() {
    let (store, kubelet, _clock, node_key) = boot_with_node("lease-drives-readiness").await;

    // A fresh heartbeat, written by somebody else.
    put_lease(&store, "node-A", &engenho_types::time::now_rfc3339_utc()).await;
    kubelet.tick().await.unwrap();

    assert_eq!(
        stored_ready(&store, &node_key).await,
        ("True".to_owned(), "KubeletReady".to_owned()),
        "a fresh Lease must supersede the boot-time literal, and the reason \
         must be the kubelet's own, not the lifecycle controller's"
    );

    let node = store.get(&node_key).await.expect("the node object exists");
    assert!(
        node["status"]["conditions"]
            .as_array()
            .is_some_and(|cs| cs.iter().any(|c| c["type"] == "MemoryPressure")),
        "merging by type must preserve a condition this kubelet does not own: {node}"
    );
    // The two stamps are DIFFERENT FIELDS with different jobs, and the
    // published condition must carry both — the boot-time literal carries
    // neither, which is the cheapest way to tell them apart.
    let ready = engenho_kubelet::node_lease::find_ready_condition(&node)
        .expect("the kubelet published a Ready condition");
    assert!(
        ready
            .get("lastHeartbeatTime")
            .and_then(Value::as_str)
            .is_some(),
        "a published condition records that we looked: {node}"
    );
    assert!(
        ready
            .get("lastTransitionTime")
            .and_then(Value::as_str)
            .is_some(),
        "and when the state last changed: {node}"
    );

    // The child stops renewing — a wedged kubelet, or a dead one. The Lease
    // ages out, and the Node must follow it DOWN. This is the direction that
    // self-renewal could never report: a kubelet renewing its own lease at
    // tick start is alive by construction whenever the write happens.
    put_lease(&store, "node-A", STALE_RENEW_TIME).await;
    kubelet.tick().await.unwrap();

    assert_eq!(
        stored_ready(&store, &node_key).await,
        ("Unknown".to_owned(), "NodeStatusUnknown".to_owned()),
        "a stale heartbeat is a node that stopped reporting — Unknown, not \
         False, and distinct in REASON from one that never reported"
    );

    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}
