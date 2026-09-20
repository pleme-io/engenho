//! T1.7 — a node's heartbeat wakes the scheduler.
//!
//! A [`WatchDriver`]'s wake filter is derived from its controller's
//! [`DeclaresReads`] declaration and from nothing else, so a kind the
//! scheduler reads and does not declare is a kind whose changes it sleeps
//! through until the fallback tick.
//!
//! The scheduler reads three kinds: the Pods it binds, the Nodes it binds
//! them to, and each candidate Node's **Lease** — its `Ready` is derived from
//! its own heartbeat, never from the condition storage holds. The Lease read
//! lives one call away in `observed.rs`, so the runtime's read census, which
//! scans `scheduler.rs` for store reads by literal kind, cannot see it: the
//! declaration is the only place it can be said, and a declaration missing it
//! fails nothing that is checked anywhere else.
//!
//! What that costs is what this pins. A node whose kubelet has just started
//! heartbeating is the moment a pending pod becomes placeable, and the Lease
//! is the only object that changes when it happens. Deaf to it, the scheduler
//! waits out its whole fallback interval — 30 s in production — with a
//! schedulable node and a pod that fits it sitting in the store.
//!
//! So the driver here is built the way `engenho_runtime::drive` builds one —
//! `filter: scheduler.reads().filter()` — and its fallback is set an hour out.
//! Within that hour the ONLY thing that can tick it is an event its filter
//! admits.

mod common;

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::{DeclaresReads, TickState, WatchDriver, WatchDriverConfig};
use engenho_scheduler::{NamespaceScope, RoundRobinStrategy, Scheduler};
use engenho_store::{
    InProcessRouter, ResourceKey, StoreMesh,
    command::{Reason, ResourceCommand},
    default_config,
};
use serde_json::{Value, json};

/// Far enough out that no fallback tick can run inside this test: a bind
/// observed here was woken by an event, not by the clock.
const NO_FALLBACK: Duration = Duration::from_secs(3600);

/// How long a bind is waited for after the heartbeat lands. The driver
/// coalesces events over a debounce window first, so this is a bound, not an
/// expectation — a woken driver binds in milliseconds.
const BIND_DEADLINE: Duration = Duration::from_secs(2);

/// How long the pod is watched for BEFORE any heartbeat exists. Long enough
/// that a bind driven by the Node and Pod events would have landed.
const SETTLE: Duration = Duration::from_millis(600);

async fn boot_store() -> Arc<StoreMesh> {
    let router = InProcessRouter::new();
    let cfg = default_config("scheduler-lease-wake").unwrap();
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .unwrap(),
    );
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    store
}

/// A schedulable-looking Node with room on it. No Lease: readiness is not
/// this object's to state.
async fn put_node(store: &StoreMesh, name: &str) {
    store
        .propose(ResourceCommand::Put {
            key: ResourceKey::cluster_scoped("", "v1", "Node", name),
            value: json!({
                "kind": "Node",
                "apiVersion": "v1",
                "metadata": { "name": name },
                "spec": { "unschedulable": false },
                "status": {
                    "capacity": { "cpu": "4", "memory": "8Gi" },
                    "allocatable": { "cpu": "4", "memory": "8Gi" },
                },
            }),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();
}

async fn put_pending_pod(store: &StoreMesh, name: &str) {
    store
        .propose(ResourceCommand::Put {
            key: ResourceKey::namespaced("", "v1", "Pod", "default", name),
            value: json!({
                "kind": "Pod",
                "apiVersion": "v1",
                "metadata": { "name": name },
                "spec": { "containers": [{ "name": "main", "image": "podinfo:6" }] }
            }),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();
}

async fn pod(store: &StoreMesh, name: &str) -> Value {
    store
        .get(&ResourceKey::namespaced("", "v1", "Pod", "default", name))
        .await
        .expect("the pod is in the store")
}

fn node_name_of(pod: &Value) -> Option<&str> {
    pod.get("spec")?.get("nodeName")?.as_str()
}

/// Whether the pod carries the `PodScheduled=False / reason=Unschedulable`
/// condition a tick writes when no node admits it. Only a tick writes it, so
/// it is the proof that the driver ran at all.
fn refused(pod: &Value) -> bool {
    pod.get("status")
        .and_then(|s| s.get("conditions"))
        .and_then(Value::as_array)
        .is_some_and(|conditions| {
            conditions.iter().any(|c| {
                c.get("type").and_then(Value::as_str) == Some("PodScheduled")
                    && c.get("reason").and_then(Value::as_str) == Some("Unschedulable")
            })
        })
}

/// Poll until the pod names a node, or `deadline` passes.
async fn bound_within(store: &StoreMesh, name: &str, deadline: Duration) -> Option<String> {
    let until = tokio::time::Instant::now() + deadline;
    loop {
        let pod = pod(store, name).await;
        if let Some(node) = node_name_of(&pod) {
            return Some(node.to_owned());
        }
        if tokio::time::Instant::now() >= until {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn a_fresh_lease_wakes_the_scheduler_and_the_pod_is_bound() {
    let store = boot_store().await;

    let scheduler = Scheduler::new(
        store.clone(),
        RoundRobinStrategy::new(),
        NamespaceScope::All,
    );
    // Exactly what `engenho_runtime::drive` builds a driver's filter from:
    // the controller's own declaration, and nothing else.
    let filter = scheduler.reads().filter();
    let driver = WatchDriver::new(
        scheduler,
        store.clone(),
        WatchDriverConfig {
            filter,
            debounce: Duration::from_millis(20),
            fallback_interval: NO_FALLBACK,
            stuck_tick_after: Duration::from_secs(120),
            tick_state: TickState::Stateless,
        },
    );
    let running = tokio::spawn(driver.run());

    // ── A node with no heartbeat, and a pod that would fit it. Both are
    // kinds the scheduler declares, so both wake it: whatever happens next,
    // it is not that the driver never ran.
    put_node(&store, "node-1").await;
    put_pending_pod(&store, "pending-pod").await;
    tokio::time::sleep(SETTLE).await;

    let before = pod(&store, "pending-pod").await;
    assert_eq!(
        node_name_of(&before),
        None,
        "a node nobody has heard from took a pod: {before:#}"
    );
    assert!(
        refused(&before),
        "the driver never ticked, so the assertion above proves nothing: {before:#}"
    );

    // ── The heartbeat. The Lease is the only object written from here on,
    // and the fallback is an hour out, so a bind now is a bind the Lease
    // event woke.
    common::put_fresh_lease(&store, "node-1").await;

    let bound = bound_within(&store, "pending-pod", BIND_DEADLINE).await;
    assert_eq!(
        bound.as_deref(),
        Some("node-1"),
        "a Lease renewal did not wake the scheduler: {:#}",
        pod(&store, "pending-pod").await
    );

    running.abort();
}
