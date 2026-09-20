//! node-23 — A FAILED CONTAINER STATUS POLL BACKS OFF ON THE POD'S OWN CURVE.
//!
//! ★ WHY THIS FILE EXISTS. A status poll the runtime could not answer says
//! nothing about the container, so the kubelet withholds the pod's status
//! write and has to come back. There are three sites that withhold — the
//! running-pod fold, the init sequencer's poll, and the init-status re-read —
//! and they used to disagree about when "come back" is: the re-read armed a
//! FLAT 1 s, and the other two armed NOTHING AT ALL. That is both failure
//! modes of a missing curve in one crate. Flat, a node whose runtime is down
//! polls it once a second for the whole outage; unarmed, nothing brings the
//! tick back at all, because a withheld write leaves the store exactly as it
//! was and no watch event follows.
//!
//! These tests drive the real reconcile loop, so they fail if the curve is
//! ever unwired — a tested ledger no loop consults is a well-tested opinion.
//!
//! Invariants:
//!   S1 the app path requeues on a growing curve (1, 2, 4, 8 s) capped at
//!      upstream's 10 s pod-worker `backOffPeriod`, instead of not at all
//!   S2 the init path does the same, instead of re-arming a flat second
//!   S3 a poll that answers again writes the status and CLEARS the streak,
//!      so the next failure owes the base again and not the grown step
//!   S4 the pod's last published status stands untouched while polls fail

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::{Controller, ReconcileOutcome, ReconcileResult};
use engenho_kubelet::kubelet::TestClock;
use engenho_kubelet::{FakeBackend, Kubelet};
use engenho_store::{
    InProcessRouter, ResourceKey, StoreMesh,
    command::{Reason, ResourceCommand},
    default_config,
};
use serde_json::{Value, json};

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

/// The requeue a tick asked for, if any.
fn requeue_of(outcome: &ReconcileOutcome) -> Option<Duration> {
    match outcome.result {
        ReconcileResult::Requeue(after) | ReconcileResult::RequeueWithProgress(after) => {
            Some(after)
        }
        ReconcileResult::Done => None,
    }
}

/// The one live container's backend id.
async fn live_id(backend: &FakeBackend) -> String {
    backend
        .containers()
        .await
        .into_iter()
        .find(|(_, s)| s.is_running())
        .map(|(id, _)| id)
        .expect("a running container")
}

fn phase(p: &Value) -> Option<String> {
    p.get("status")?.get("phase")?.as_str().map(String::from)
}

/// Tick, landing exactly when the previous tick asked to come back, and
/// collect `n` consecutive requeues. Every tick MUST ask — a withheld write
/// that arms nothing is the defect.
async fn requeues_while_blind(kubelet: &Kubelet, clock: &TestClock, n: usize) -> Vec<Duration> {
    let mut asked = Vec::with_capacity(n);
    for _ in 0..n {
        let after = requeue_of(&kubelet.tick().await.unwrap())
            .expect("a pod whose status was withheld always asks to come back");
        asked.push(after);
        clock.advance(after);
    }
    asked
}

async fn teardown(store: Arc<StoreMesh>, kubelet: Kubelet) {
    drop(kubelet);
    let mesh = Arc::try_unwrap(store).ok().unwrap();
    mesh.terminate().await.unwrap();
}

const fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}

/// The curve, as an operator waiting on it would see it: 1 s, doubling, held
/// at upstream's 10 s pod-worker `backOffPeriod`.
const CURVE: [Duration; 6] = [secs(1), secs(2), secs(4), secs(8), secs(10), secs(10)];

// ── S1 + S3 + S4: the running-pod path ─────────────────────────────────────

#[tokio::test]
async fn a_running_pods_failed_status_poll_backs_off_and_the_streak_clears() {
    let store = boot_store("status-unseen-app").await;
    let backend = Arc::new(FakeBackend::new());
    let clock = TestClock::new();
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_clock(clock.as_clock());
    put_pod(
        &store,
        "p1",
        json!({
            "nodeName": "node-A",
            "containers": [ { "name": "app", "image": "busybox" } ]
        }),
    )
    .await;

    // One clean tick: the container starts and the pod is published Running.
    kubelet.tick().await.unwrap();
    let published = store.get(&pod_key("p1")).await.expect("pod present");
    assert_eq!(phase(&published).as_deref(), Some("Running"));

    // The runtime stops answering about that container.
    let id = live_id(&backend).await;
    backend
        .seed_status_fault(&id, "podman: connection refused")
        .await;

    assert_eq!(
        requeues_while_blind(&kubelet, &clock, CURVE.len()).await,
        CURVE,
        "a poll that cannot be made comes back on the pod's own curve, \
         not never and not once a second forever"
    );

    // S4: the last truthful status stands; nothing was fabricated over it.
    let held = store.get(&pod_key("p1")).await.expect("pod present");
    assert_eq!(
        phase(&held).as_deref(),
        Some("Running"),
        "a withheld write leaves the last published status alone"
    );

    // S3: the runtime answers again. The status is written, and the streak
    // that was 10 s deep is gone — proven by what the NEXT failure owes.
    backend.clear_status_fault(&id).await;
    kubelet.tick().await.unwrap();
    assert_eq!(
        phase(&store.get(&pod_key("p1")).await.expect("pod present")).as_deref(),
        Some("Running")
    );
    backend
        .seed_status_fault(&id, "podman: connection refused")
        .await;
    assert_eq!(
        requeues_while_blind(&kubelet, &clock, 2).await,
        [secs(1), secs(2)],
        "a poll that answered forgives the streak: the next failure owes the \
         base again, not the cap the old run had reached"
    );

    teardown(store, kubelet).await;
}

// ── S2: the init path ──────────────────────────────────────────────────────

#[tokio::test]
async fn a_mid_init_pods_failed_status_poll_backs_off_instead_of_a_flat_second() {
    let store = boot_store("status-unseen-init").await;
    let backend = Arc::new(FakeBackend::new());
    let clock = TestClock::new();
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_clock(clock.as_clock());
    put_pod(
        &store,
        "p1",
        json!({
            "nodeName": "node-A",
            // The init container never exits, so the pod stays mid-init and
            // every tick goes through the init sequencer's poll.
            "initContainers": [ { "name": "setup", "image": "busybox" } ],
            "containers": [ { "name": "app", "image": "busybox" } ]
        }),
    )
    .await;

    // One clean tick: the init container starts; the pod is published Pending
    // and the tick asks to come back on the flat init-ADVANCE cadence, which
    // is an observation cadence and deliberately stays at the 1 s floor.
    let first = kubelet.tick().await.unwrap();
    assert_eq!(requeue_of(&first), Some(secs(1)));
    let published = store.get(&pod_key("p1")).await.expect("pod present");
    assert_eq!(phase(&published).as_deref(), Some("Pending"));

    let id = live_id(&backend).await;
    backend
        .seed_status_fault(&id, "podman: connection refused")
        .await;

    assert_eq!(
        requeues_while_blind(&kubelet, &clock, CURVE.len()).await,
        CURVE,
        "the init sequencer's held poll grows on the pod's curve instead of \
         re-arming a flat second"
    );

    // The sequence is held, not advanced: no app container was started on a
    // guess while the init container's state was unknown.
    assert_eq!(
        backend.containers().await.len(),
        1,
        "nothing is started while the init sequence cannot be observed"
    );

    // And a poll that answers again resumes the flat advance cadence.
    backend.clear_status_fault(&id).await;
    assert_eq!(
        requeue_of(&kubelet.tick().await.unwrap()),
        Some(secs(1)),
        "once the poll answers, the init sequence is back on its observation \
         cadence"
    );

    teardown(store, kubelet).await;
}
