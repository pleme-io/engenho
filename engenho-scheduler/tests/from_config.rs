//! T5.8: every `SchedulerConfig` field reaches the running scheduler.
//!
//! Before T5.8, `scheduler.namespace` and `scheduler.tick_interval_seconds`
//! were validated at boot and read by nothing: the runtime scoped the
//! scheduler by `controllers.namespace` and drove it on the controllers'
//! fallback tick. It builds the scheduler through `Scheduler::from_config`
//! now, which is the only reader of the config and the only constructor
//! that reads every field. These tests build it that way and check each
//! field's effect against a real `StoreMesh`, including across
//! `ConfiguredScheduler::into_parts`, the handover a host that owns its own
//! driver wiring takes.

mod common;

use std::sync::Arc;
use std::time::Duration;

use engenho_config::{SchedulerConfig, SchedulerStrategyKind};
use engenho_controllers::{KindFilter, WatchDriverConfig};
use engenho_scheduler::{NamespaceScope, RoundRobinStrategy, Scheduler, SchedulerError};
use engenho_store::{
    InProcessRouter, ResourceKey, StoreMesh,
    command::{Reason, ResourceCommand},
    default_config,
};
use serde_json::{Value, json};

async fn boot_store() -> Arc<StoreMesh> {
    let router = InProcessRouter::new();
    let cfg = default_config("scheduler-from-config").unwrap();
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .unwrap(),
    );
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    store
}

/// Terminate the mesh when this test holds its last handle. A driver task
/// that was aborted may still be dropping its clone; the process exit
/// reclaims the mesh in that case.
async fn teardown(store: Arc<StoreMesh>) {
    if let Ok(mesh) = Arc::try_unwrap(store) {
        mesh.terminate().await.unwrap();
    }
}

fn config(namespace: &str, tick_interval_seconds: u32) -> SchedulerConfig {
    SchedulerConfig {
        strategy: SchedulerStrategyKind::RoundRobin,
        namespace: namespace.to_owned(),
        tick_interval_seconds,
    }
}

/// A heartbeating, sized, Ready node.
async fn put_node(store: &StoreMesh, name: &str) {
    common::put_fresh_lease(store, name).await;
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
                    "conditions": [{ "type": "Ready", "status": "True" }]
                }
            }),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();
}

fn pod_key(namespace: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", namespace, name)
}

async fn put_pending_pod(store: &StoreMesh, namespace: &str, name: &str) {
    store
        .propose(ResourceCommand::Put {
            key: pod_key(namespace, name),
            value: json!({
                "kind": "Pod",
                "apiVersion": "v1",
                "metadata": { "name": name, "namespace": namespace },
                "spec": { "containers": [{ "name": "main", "image": "podinfo:6" }] }
            }),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();
}

async fn get_pod(store: &StoreMesh, namespace: &str, name: &str) -> Value {
    store
        .get(&pod_key(namespace, name))
        .await
        .expect("pod exists")
}

fn bound_node(pod: &Value) -> Option<&str> {
    pod.pointer("/spec/nodeName")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

/// One node, and one pending pod in each of `team-a` and `team-b`.
async fn two_namespaces() -> Arc<StoreMesh> {
    let store = boot_store().await;
    put_node(&store, "node-1").await;
    put_pending_pod(&store, "team-a", "pa").await;
    put_pending_pod(&store, "team-b", "pb").await;
    store
}

#[tokio::test]
async fn the_configured_namespace_is_the_only_one_scheduled() {
    let store = two_namespaces().await;

    let configured = Scheduler::from_config(store.clone(), &config("team-a", 5)).unwrap();
    let report = configured.scheduler().tick().await.unwrap();
    drop(configured);

    assert_eq!(report.pending_pods, 1, "only team-a's pod is in scope");
    assert_eq!(
        bound_node(&get_pod(&store, "team-a", "pa").await),
        Some("node-1")
    );
    // Out of scope means untouched: no binding and no condition.
    let other = get_pod(&store, "team-b", "pb").await;
    assert_eq!(bound_node(&other), None, "team-b is out of scope");
    assert!(
        other.pointer("/status/conditions").is_none(),
        "nothing is written to an out-of-scope pod: {other}"
    );

    teardown(store).await;
}

#[tokio::test]
async fn an_empty_configured_namespace_schedules_every_namespace() {
    let store = two_namespaces().await;

    let configured = Scheduler::from_config(store.clone(), &config("", 5)).unwrap();
    let report = configured.scheduler().tick().await.unwrap();
    drop(configured);

    assert_eq!(report.bound.len(), 2, "both namespaces are in scope");
    for (namespace, name) in [("team-a", "pa"), ("team-b", "pb")] {
        assert_eq!(
            bound_node(&get_pod(&store, namespace, name).await),
            Some("node-1"),
            "{namespace}/{name}"
        );
    }

    teardown(store).await;
}

#[tokio::test]
async fn a_scheduler_given_an_empty_namespace_is_not_scoped_to_nothing() {
    // `Scheduler::new` used to take `Option<String>` and resolve it
    // itself, so `Some(String::new())` was writable at any call site: it
    // reached the store as a filter for the namespace named "", which
    // holds no pod, and every tick succeeded having placed nothing. The
    // constructor now takes a `NamespaceScope`, and the empty name is
    // resolved once on the way in.
    let store = two_namespaces().await;

    let sched = Scheduler::new(
        store.clone(),
        RoundRobinStrategy::new(),
        NamespaceScope::from_name(""),
    );
    let report = sched.tick().await.unwrap();
    drop(sched);

    assert_eq!(report.pending_pods, 2);
    assert_eq!(report.bound.len(), 2);

    teardown(store).await;
}

#[tokio::test]
async fn the_configured_tick_is_the_fallback_interval() {
    let store = boot_store().await;
    let configured = Scheduler::from_config(store.clone(), &config("", 7)).unwrap();
    assert_eq!(configured.fallback_interval(), Duration::from_secs(7));
    drop(configured);
    teardown(store).await;
}

#[tokio::test]
async fn a_zero_tick_interval_is_refused() {
    let store = boot_store().await;
    match Scheduler::from_config(store.clone(), &config("", 0)) {
        Err(SchedulerError::ZeroTickInterval) => {}
        Err(other) => panic!("expected ZeroTickInterval, got {other:?}"),
        Ok(c) => panic!(
            "a zero tick must be refused, got a fallback of {:?}",
            c.fallback_interval()
        ),
    }
    teardown(store).await;
}

#[tokio::test]
async fn the_driver_ticks_on_the_configured_interval() {
    // The base driver config wakes on no event and falls back once an
    // hour. Only the configured 1s fallback can bind this pod in time.
    let store = boot_store().await;
    put_node(&store, "node-1").await;
    put_pending_pod(&store, "default", "p").await;

    let configured = Scheduler::from_config(store.clone(), &config("", 1)).unwrap();
    let base = WatchDriverConfig {
        filter: KindFilter::Kinds(Vec::new()),
        fallback_interval: Duration::from_secs(3600),
        ..WatchDriverConfig::default()
    };
    // T2.6: a driver is a future that never returns (`run -> Infallible`);
    // the caller owns the task.
    let handle = tokio::spawn(configured.into_watch_driver(base).run());

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut landed = None;
    while tokio::time::Instant::now() < deadline {
        landed = bound_node(&get_pod(&store, "default", "p").await).map(str::to_owned);
        if landed.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    handle.abort();
    let _ = handle.await;

    assert_eq!(
        landed.as_deref(),
        Some("node-1"),
        "the configured 1s fallback tick never ran the scheduler"
    );

    teardown(store).await;
}

/// `Scheduler::from_config` is now the only way to read `strategy`.
/// `make_scheduling_strategy` used to be a second, public one, and these
/// two are its unit tests, re-aimed at the surviving reader: the strategy
/// still reaches the scheduler, and an unimplemented one is still a typed
/// error rather than a round-robin wearing the requested name.
#[tokio::test]
async fn the_configured_strategy_is_the_one_the_scheduler_runs() {
    let store = boot_store().await;
    let configured = Scheduler::from_config(store.clone(), &config("", 5)).unwrap();
    assert_eq!(configured.scheduler().strategy_name(), "round_robin");
    drop(configured);
    teardown(store).await;
}

#[tokio::test]
async fn every_unimplemented_strategy_is_refused() {
    let store = boot_store().await;
    for kind in [
        SchedulerStrategyKind::BinPack,
        SchedulerStrategyKind::Affinity,
    ] {
        let cfg = SchedulerConfig {
            strategy: kind,
            ..config("", 5)
        };
        match Scheduler::from_config(store.clone(), &cfg) {
            Err(SchedulerError::UnsupportedStrategy { requested }) => {
                assert_eq!(requested, kind);
            }
            Err(other) => panic!("expected UnsupportedStrategy for {kind:?}, got {other:?}"),
            Ok(_) => panic!(
                "unimplemented strategy {kind:?} must be a typed error, NOT a round-robin fallback"
            ),
        }
    }
    teardown(store).await;
}

/// `into_parts` is how a host that owns its own driver wiring gets the
/// scheduler out. Both configured fields have to survive the handover: the
/// scheduler it yields must still be scoped by `scheduler.namespace`, and
/// the cadence it yields must still be `scheduler.tick_interval_seconds`.
/// A handover that rebuilt the scheduler, or reached past the config for a
/// default scope, would leave the host driving an unscoped scheduler on
/// someone else's tick with nothing saying so.
#[tokio::test]
async fn into_parts_hands_out_the_configured_scheduler_and_its_cadence() {
    let store = two_namespaces().await;

    let (scheduler, fallback) = Scheduler::from_config(store.clone(), &config("team-a", 7))
        .unwrap()
        .into_parts();

    assert_eq!(
        fallback,
        Duration::from_secs(7),
        "into_parts must yield the configured tick, not a default"
    );

    // Behaviour, not a field read: drive the scheduler it handed back and
    // see which pods it places.
    let report = scheduler.tick().await.unwrap();
    drop(scheduler);

    assert_eq!(report.pending_pods, 1, "only team-a's pod is in scope");
    assert_eq!(
        bound_node(&get_pod(&store, "team-a", "pa").await),
        Some("node-1")
    );
    assert_eq!(
        bound_node(&get_pod(&store, "team-b", "pb").await),
        None,
        "the scheduler into_parts handed back lost its namespace scope"
    );

    teardown(store).await;
}
