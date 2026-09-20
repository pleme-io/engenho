//! T2.5 — the scheduler's two writes, against a real `StoreMesh`.
//!
//! ★ THE DEFECTS these pin, all of them the scheduler's tick as it stood
//! before it adopted `engenho_controllers::pod_scheduling`:
//!
//!   * **The scheduler woke itself.** The Unschedulable condition was a
//!     merge patch that replaced the whole `conditions` list and stamped a
//!     fresh `lastTransitionTime` every tick. The scheduler watches Pods,
//!     so its own write woke it, which rewrote the condition, which woke
//!     it: one pod nothing could place spun the loop for as long as it was
//!     pending. Measured on the pre-T2.5 shape: 38 ticks in 2 s
//!     (`engenho-controllers/tests/t2_5_condition_cas.rs`).
//!   * **"Pending" was one bit** — `spec.nodeName` empty — so a
//!     Terminating pod, or one naming another scheduler, was placed like
//!     any other.
//!   * **The bind was unconditional**, on a pod read at the top of the
//!     tick, and both the report and the capacity ledger were updated
//!     whatever the store answered. A pod that moved in between was bound
//!     onto a node chosen for the pod as it was, and a bind that never
//!     landed still spent the node's capacity for the rest of the tick.
//!   * **No scheduling Event was ever recorded**, so `kubectl describe
//!     pod` on a pod that would not schedule showed nothing at all.
//!
//! The self-wake test is the one that needs a driver: a tick counter under
//! a `WatchDriver` whose fallback is an hour out, so every tick inside the
//! window was woken by an event — and the only writer in the window is the
//! scheduler itself.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use engenho_controllers::event_recorder::{CollectingEventSink, EventSink, Reason as EventReason};
use engenho_controllers::{
    Controller, ControllerError, DeclaresReads, ReconcileOutcome, TickState, WatchDriver,
    WatchDriverConfig,
};
use engenho_scheduler::{
    Feasible, NamespaceScope, RoundRobinStrategy, Scheduler, SchedulingStrategy, TickReport,
};
use engenho_store::{
    InProcessRouter, ResourceKey, StoreMesh,
    command::{Reason, ResourceCommand},
    default_config,
};
use serde_json::{Value, json};

/// Far enough out that no fallback tick can run inside a test: a tick
/// counted here was woken by an event, not by the clock.
const NO_FALLBACK: Duration = Duration::from_secs(3600);

/// The production debounce (`WatchDriverConfig::default()`).
const DEBOUNCE: Duration = Duration::from_millis(50);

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

async fn teardown(store: Arc<StoreMesh>) {
    if let Ok(mesh) = Arc::try_unwrap(store) {
        let _ = mesh.terminate().await;
    }
}

fn pod_key(name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", name)
}

/// A Ready, schedulable node with `cpu` allocatable. Ready means a fresh
/// Lease: the scheduler derives readiness from the heartbeat.
async fn put_node(store: &StoreMesh, name: &str, cpu: &str) {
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
                    "capacity": { "cpu": cpu, "memory": "8Gi" },
                    "allocatable": { "cpu": cpu, "memory": "8Gi" },
                },
            }),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();
}

async fn put_pod(store: &StoreMesh, name: &str, spec: Value) {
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

async fn read_pod(store: &StoreMesh, name: &str) -> Value {
    store.get(&pod_key(name)).await.expect("the pod is stored")
}

fn node_name_of(pod: &Value) -> Option<&str> {
    pod.pointer("/spec/nodeName").and_then(Value::as_str)
}

/// The pod's `PodScheduled=False / reason=Unschedulable` condition, if it
/// carries one. Only a tick writes it.
fn unschedulable_condition(pod: &Value) -> Option<&Value> {
    pod.pointer("/status/conditions")
        .and_then(Value::as_array)?
        .iter()
        .find(|c| {
            c.get("type").and_then(Value::as_str) == Some("PodScheduled")
                && c.get("status").and_then(Value::as_str) == Some("False")
                && c.get("reason").and_then(Value::as_str) == Some("Unschedulable")
        })
}

/// A container asking for `cpu` cores, so two pods can be made to contend
/// for one node's capacity.
fn wants(cpu: &str) -> Value {
    json!([{
        "name": "main",
        "image": "podinfo:6",
        "resources": { "requests": { "cpu": cpu, "memory": "256Mi" } }
    }])
}

// ──────────────────────────────────────────────────────────────────────
// 1. The scheduler does not wake itself.
// ──────────────────────────────────────────────────────────────────────

/// Counts the ticks a driver drives the scheduler through, and delegates
/// everything else — including [`DeclaresReads`], so the driver's wake
/// filter is the scheduler's own and not a filter this test invented.
struct Counted {
    scheduler: Arc<Scheduler>,
    ticks: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Controller for Counted {
    fn name(&self) -> &'static str {
        "t2_5_counted_scheduler"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        self.ticks.fetch_add(1, Ordering::SeqCst);
        // The scheduler's own Controller impl, not its inherent `tick`:
        // what the driver would have called had this counter not been
        // wrapped around it.
        Controller::tick(self.scheduler.as_ref()).await
    }
}

impl DeclaresReads for Counted {
    fn reads(&self) -> engenho_controllers::Reads {
        self.scheduler.reads()
    }
}

/// One pod no node admits must not keep the scheduler running.
///
/// The condition is derived afresh on every tick and is identical every
/// time, so a tick that writes it again is a tick that wakes the next one.
/// The fallback is an hour out, so the only thing that can tick inside the
/// window is a watch event — and inside the window the only writer is the
/// scheduler.
#[tokio::test]
async fn one_unschedulable_pod_wakes_the_scheduler_at_most_three_times_in_two_seconds() {
    let store = boot_store("scheduler-self-wake").await;
    put_node(&store, "node-1", "4").await;

    let scheduler = Arc::new(Scheduler::new(
        store.clone(),
        RoundRobinStrategy::new(),
        NamespaceScope::All,
    ));
    let ticks = Arc::new(AtomicUsize::new(0));
    let counted = Counted {
        scheduler: scheduler.clone(),
        ticks: ticks.clone(),
    };
    // Exactly what `engenho_runtime::drive` builds a driver's filter from:
    // the controller's own declaration, and nothing else.
    let filter = counted.reads().filter();
    let driver = WatchDriver::new(
        counted,
        store.clone(),
        WatchDriverConfig {
            filter,
            debounce: DEBOUNCE,
            fallback_interval: NO_FALLBACK,
            stuck_tick_after: Duration::from_secs(120),
            tick_state: TickState::Stateful,
        },
    );
    let running = tokio::spawn(driver.run());
    // Let the driver subscribe; it ticks on events, not at start.
    tokio::time::sleep(DEBOUNCE).await;

    // No node carries this label, so nothing can ever place it.
    put_pod(
        &store,
        "stuck",
        json!({"nodeSelector": {"gpu": "true"}, "containers": []}),
    )
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    running.abort();
    let _ = running.await;

    let pod = read_pod(&store, "stuck").await;
    // Positive control: without this, "few ticks" is also what a driver
    // that never ran looks like.
    assert!(
        unschedulable_condition(&pod).is_some(),
        "the scheduler marked the pod, so the loop did run: {pod:#}"
    );
    assert_eq!(node_name_of(&pod), None, "nothing placed it: {pod:#}");

    let count = ticks.load(Ordering::SeqCst);
    assert!(
        count <= 3,
        "one unschedulable pod woke the scheduler {count} times in 2 s (at most 3): \
         the tick is rewriting a condition that has not changed"
    );

    drop(scheduler);
    teardown(store).await;
}

// ──────────────────────────────────────────────────────────────────────
// 2-3. Unbound is not the same as this scheduler's to place.
// ──────────────────────────────────────────────────────────────────────

/// One tick of a default scheduler over `store`.
async fn tick_once(store: &Arc<StoreMesh>) -> TickReport {
    let scheduler = Scheduler::new(
        store.clone(),
        RoundRobinStrategy::new(),
        NamespaceScope::All,
    );
    scheduler.tick().await.expect("the tick reached the store")
}

/// A pod whose `spec.schedulerName` names someone else belongs to that
/// someone else, however placeable it looks.
#[tokio::test]
async fn a_pod_naming_another_scheduler_is_never_bound() {
    let store = boot_store("scheduler-other-name").await;
    put_node(&store, "node-1", "4").await;
    put_pod(
        &store,
        "theirs",
        json!({"schedulerName": "stork", "containers": []}),
    )
    .await;
    // Positive control: the same pod WITHOUT the name is bound by this
    // tick, so the assertion below is about the name and nothing else.
    put_pod(&store, "ours", json!({"containers": []})).await;

    let report = tick_once(&store).await;

    assert_eq!(report.pending_pods, 2, "both pods are unbound");
    assert_eq!(report.not_ours, 1, "one of them is not ours to place");
    assert_eq!(report.bound.len(), 1, "and the other one was bound");
    assert_eq!(report.bound[0].pod_key().name, "ours");
    assert_eq!(
        node_name_of(&read_pod(&store, "ours").await),
        Some("node-1")
    );
    let theirs = read_pod(&store, "theirs").await;
    assert_eq!(node_name_of(&theirs), None, "{theirs:#}");
    assert!(
        unschedulable_condition(&theirs).is_none(),
        "another scheduler's pod gets no verdict from this one: {theirs:#}"
    );

    teardown(store).await;
}

/// A pod whose delete has been accepted is not started somewhere: placing
/// it would run a container nobody wants.
#[tokio::test]
async fn an_unbound_terminating_pod_is_never_bound() {
    let store = boot_store("scheduler-terminating").await;
    put_node(&store, "node-1", "4").await;
    store
        .propose(ResourceCommand::Put {
            key: pod_key("dying"),
            value: json!({
                "kind": "Pod",
                "apiVersion": "v1",
                "metadata": {
                    "name": "dying",
                    "deletionTimestamp": "2026-09-19T12:00:00Z",
                },
                "spec": { "containers": [] },
            }),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();

    // Positive control: the store kept the timestamp, so the pod really is
    // Terminating rather than merely named "dying".
    let before = read_pod(&store, "dying").await;
    assert!(
        before.pointer("/metadata/deletionTimestamp").is_some(),
        "the fixture is not Terminating; the assertion below would be vacuous: {before:#}"
    );

    let report = tick_once(&store).await;

    assert_eq!(report.pending_pods, 1);
    assert_eq!(report.not_ours, 1);
    assert_eq!(report.bound.len(), 0);
    let after = read_pod(&store, "dying").await;
    assert_eq!(node_name_of(&after), None, "{after:#}");

    teardown(store).await;
}

// ──────────────────────────────────────────────────────────────────────
// 4. A bind is conditioned on the pod it was decided for.
// ──────────────────────────────────────────────────────────────────────

/// A strategy that moves ONE pod in the store while picking a node for it
/// — exactly the window between the list that classified the pod and the
/// bind that acts on the classification.
struct MovesThePod {
    store: Arc<StoreMesh>,
    /// The `metadata.name` of the pod to move. Every other pod is picked
    /// for untouched.
    moves: &'static str,
}

#[async_trait::async_trait]
impl SchedulingStrategy for MovesThePod {
    fn name(&self) -> &'static str {
        "t2_5_moves_the_pod"
    }

    async fn pick<'a>(&self, pod: &'a Value, feasible: &'a Feasible<'a>) -> String {
        if pod.pointer("/metadata/name").and_then(Value::as_str) == Some(self.moves) {
            self.store
                .propose(ResourceCommand::patch(
                    pod_key(self.moves),
                    json!({"metadata": {"labels": {"moved": "yes"}}}),
                    Reason::Operator,
                ))
                .await
                .expect("the racing write reached the store");
        }
        feasible.nth_wrapping(0).name().to_owned()
    }
}

/// The node fits exactly one of the two pods. The first pod moves under
/// the scheduler between its classification and its bind, so its bind is
/// refused — and because nothing was placed, its capacity was never spent,
/// which is what leaves room for the second pod.
///
/// Before T2.5 both halves failed the other way: the unconditional patch
/// bound the moved pod anyway, and the ledger was debited off the decision,
/// so the second pod was reported unschedulable against capacity the first
/// pod's bind had reserved.
#[tokio::test]
async fn a_pod_that_moved_between_the_list_and_the_bind_is_not_bound_and_spends_no_capacity() {
    let store = boot_store("scheduler-moved-pod").await;
    // Room for exactly one of the two pods below.
    put_node(&store, "node-1", "2").await;
    // Listed in key order, so "a-racer" is classified and picked for first.
    put_pod(&store, "a-racer", json!({"containers": wants("2")})).await;
    put_pod(&store, "b-quiet", json!({"containers": wants("2")})).await;

    let scheduler = Scheduler::new(
        store.clone(),
        MovesThePod {
            store: store.clone(),
            moves: "a-racer",
        },
        NamespaceScope::All,
    );
    let report = scheduler.tick().await.expect("the tick reached the store");

    assert_eq!(report.pending_pods, 2);
    assert_eq!(
        report.bind_refused, 1,
        "the racer reached the bind and the store refused it; \
         0 here means the racer never got that far and this test proves nothing"
    );
    assert_eq!(
        report.unschedulable, 0,
        "the quiet pod fit, so the refused bind spent no capacity"
    );
    assert_eq!(report.bound.len(), 1, "exactly one bind landed");
    assert_eq!(report.bound[0].pod_key().name, "b-quiet");

    let racer = read_pod(&store, "a-racer").await;
    assert_eq!(
        node_name_of(&racer),
        None,
        "the pod that moved was bound anyway: {racer:#}"
    );
    assert_eq!(
        node_name_of(&read_pod(&store, "b-quiet").await),
        Some("node-1")
    );

    drop(scheduler);
    teardown(store).await;
}

// ──────────────────────────────────────────────────────────────────────
// 5. An Event follows a write, never a decision.
// ──────────────────────────────────────────────────────────────────────

/// Two ticks over a pod nothing can place derive the SAME reason twice.
/// The second derivation writes nothing, so it announces nothing: an event
/// per tick would fill the events namespace with copies of a fact that has
/// not changed, and `kubectl describe` would render the same line over and
/// over.
#[tokio::test]
async fn the_same_diagnosis_on_two_ticks_records_one_failed_scheduling_event() {
    let store = boot_store("scheduler-one-event").await;
    put_node(&store, "node-1", "4").await;

    let sink = Arc::new(CollectingEventSink::new());
    let scheduler = Scheduler::new(
        store.clone(),
        RoundRobinStrategy::new(),
        NamespaceScope::All,
    )
    .with_event_sink(sink.clone() as Arc<dyn EventSink>);

    put_pod(
        &store,
        "stuck",
        json!({"nodeSelector": {"gpu": "true"}, "containers": []}),
    )
    .await;

    let first = scheduler.tick().await.expect("the tick reached the store");
    assert_eq!(first.unschedulable_written, 1, "the condition was written");
    let second = scheduler.tick().await.expect("the tick reached the store");
    assert_eq!(
        second.unschedulable, 1,
        "the second tick derived the same verdict"
    );
    assert_eq!(
        second.unschedulable_written, 0,
        "and wrote nothing, because the condition already said so"
    );

    assert_eq!(
        sink.reasons(),
        vec![EventReason::FailedScheduling],
        "one write, one event"
    );
    let recorded = sink.drain();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].involved.name, "stuck");
    assert_eq!(recorded[0].involved.namespace.as_deref(), Some("default"));
    assert_eq!(
        recorded[0].message,
        "0/1 nodes are available: 1 node(s) didn't match Pod's node selector."
    );

    drop(scheduler);
    teardown(store).await;
}

/// A bind the store confirmed is announced the way upstream announces it,
/// on the pod that was placed.
#[tokio::test]
async fn a_landed_bind_records_upstreams_scheduled_event() {
    let store = boot_store("scheduler-bound-event").await;
    put_node(&store, "node-1", "4").await;

    let sink = Arc::new(CollectingEventSink::new());
    let scheduler = Scheduler::new(
        store.clone(),
        RoundRobinStrategy::new(),
        NamespaceScope::All,
    )
    .with_event_sink(sink.clone() as Arc<dyn EventSink>);

    put_pod(&store, "placeable", json!({"containers": []})).await;
    let report = scheduler.tick().await.expect("the tick reached the store");
    assert_eq!(report.bound.len(), 1);

    let recorded = sink.drain();
    assert_eq!(recorded.len(), 1, "one bind, one event");
    assert_eq!(recorded[0].reason, EventReason::Scheduled);
    assert_eq!(
        recorded[0].message,
        "Successfully assigned default/placeable to node-1"
    );

    drop(scheduler);
    teardown(store).await;
}
