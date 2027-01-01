//! CRASHLOOP BACKOFF — proving the DECISION is wired into the LOOP.
//!
//! ★ WHY THIS FILE EXISTS SEPARATELY FROM `backoff.rs`'s unit tests.
//! The crash backoff decision (then `backoff::decide`, now
//! `backoff::crash_gate`) was fully tested from the day it landed,
//! and the kubelet restarted a failing container on EVERY tick anyway,
//! because nothing called it. A tested pure function that no loop consults
//! is not a feature — it is a well-tested opinion. These tests exercise the
//! reconcile path, so they fail if the call is ever removed.
//!
//! This is the class behind the pod measured at 149 restarts on cid with
//! nothing in the cluster able to explain why.
//!
//! Invariants:
//!   B1 the FIRST restart is immediate — backoff answers repetition, not one exit
//!   B2 the SECOND exit is HELD, and the container is not restarted
//!   B3 the hold ends exactly when the owed delay elapses
//!   B4 a held container publishes `CrashLoopBackOff`, and the pod stays
//!      Running — not Pending, which would read as "still pulling the image"
//!   B5 a container that stayed up past RESET_AFTER restarts immediately,
//!      never inheriting an old crash's penalty
//!   B6 restartPolicy:Never never restarts and never backs off
//!   B7 the reset RE-INITIALISES the penalty: a forgiven container's next
//!      short crash owes 10s again, not the cap its restart count would say
//!   B9 an init container that keeps failing is paced by the same curve, and
//!      the pod says so while it is Pending
//!   B8 a pod being deleted is neither restarted nor held in backoff, and a
//!      pod that is already being deleted is never started

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::Controller;
use engenho_kubelet::backend::FakeEvent;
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

async fn put_pod(store: &StoreMesh, name: &str, restart_policy: &str) {
    let value = json!({
        "kind": "Pod",
        "apiVersion": "v1",
        "metadata": { "name": name },
        "spec": {
            "nodeName": "node-A",
            "restartPolicy": restart_policy,
            "containers": [ { "name": "app", "image": "busybox" } ]
        }
    });
    store
        .propose(ResourceCommand::Put {
            key: pod_key(name),
            value,
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();
}

async fn put_pod_that_starts_with(store: &StoreMesh, name: &str, init: Value) {
    let value = json!({
        "kind": "Pod",
        "apiVersion": "v1",
        "metadata": { "name": name },
        "spec": {
            "nodeName": "node-A",
            "restartPolicy": "Always",
            "initContainers": [ init ],
            "containers": [ { "name": "app", "image": "busybox" } ]
        }
    });
    store
        .propose(ResourceCommand::Put {
            key: pod_key(name),
            value,
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();
}

fn starts(events: &[FakeEvent]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, FakeEvent::Start(_)))
        .count()
}

async fn pod(store: &StoreMesh, name: &str) -> Value {
    store.get(&pod_key(name)).await.expect("pod present")
}

fn phase(p: &Value) -> Option<String> {
    p.get("status")?.get("phase")?.as_str().map(String::from)
}

fn waiting_reason(p: &Value) -> Option<String> {
    p.get("status")?
        .get("containerStatuses")?
        .as_array()?
        .first()?
        .get("state")?
        .get("waiting")?
        .get("reason")?
        .as_str()
        .map(String::from)
}

/// The live container id, so a test can crash whatever is currently up.
async fn live_id(backend: &FakeBackend) -> String {
    backend
        .containers()
        .await
        .into_iter()
        .find(|(_, s)| s.is_running())
        .map(|(id, _)| id)
        .expect("a running container")
}

/// Crash the running container and reconcile once.
async fn crash_and_tick(backend: &FakeBackend, kubelet: &Kubelet) {
    let id = live_id(backend).await;
    backend.set_exit(&id, 1).await;
    kubelet.tick().await.unwrap();
}

#[tokio::test]
async fn b1_b2_b3_the_first_restart_is_immediate_and_the_second_is_held() {
    let store = boot_store("backoff-curve").await;
    let backend = Arc::new(FakeBackend::new());
    let clock = TestClock::new();
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_clock(clock.as_clock());
    let _key = pod_key("crasher");
    put_pod(&store, "crasher", "Always").await;

    // Start.
    kubelet.tick().await.unwrap();
    assert_eq!(starts(&backend.events().await), 1, "initial start");

    // B1 — first exit restarts immediately (restart_count was 0).
    crash_and_tick(&backend, &kubelet).await;
    assert_eq!(
        starts(&backend.events().await),
        2,
        "the FIRST restart is immediate: backoff answers repetition, not a single exit"
    );

    // B2 — second exit is held. Ticking repeatedly must not start anything:
    // this is precisely the hot loop the wiring exists to stop.
    crash_and_tick(&backend, &kubelet).await;
    for _ in 0..5 {
        kubelet.tick().await.unwrap();
    }
    assert_eq!(
        starts(&backend.events().await),
        2,
        "five ticks inside the hold started nothing"
    );

    // B3 — the hold ends when the owed delay (10s after 1 restart) elapses.
    clock.advance(Duration::from_secs(9));
    kubelet.tick().await.unwrap();
    assert_eq!(starts(&backend.events().await), 2, "still held at 9s");

    clock.advance(Duration::from_secs(2));
    kubelet.tick().await.unwrap();
    assert_eq!(
        starts(&backend.events().await),
        3,
        "restarted once the 10s delay elapsed"
    );

    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}

/// Measured in a machine under test: an init container whose program fails at
/// once was started 2138 times in 18 minutes.
#[tokio::test]
async fn b9_an_init_container_that_keeps_failing_is_paced_like_any_other() {
    let store = boot_store("backoff-init").await;
    let backend = Arc::new(FakeBackend::new());
    let clock = TestClock::new();
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_clock(clock.as_clock());
    put_pod_that_starts_with(
        &store,
        "crasher",
        json!({ "name": "setup", "image": "busybox" }),
    )
    .await;

    kubelet.tick().await.unwrap();
    crash_and_tick(&backend, &kubelet).await;
    assert_eq!(
        starts(&backend.events().await),
        2,
        "the first restart is immediate"
    );

    for (owed, begun) in [(10, 2), (20, 3), (40, 4)] {
        crash_and_tick(&backend, &kubelet).await;
        let held = pod(&store, "crasher").await;
        let setup = &held["status"]["initContainerStatuses"][0];
        assert_eq!(phase(&held).as_deref(), Some("Pending"), "{held}");
        assert_eq!(
            setup["state"]["waiting"]["reason"], "CrashLoopBackOff",
            "{held}"
        );
        assert_eq!(setup["restartCount"], begun - 1, "{held}");

        clock.advance(Duration::from_secs(owed - 1));
        kubelet.tick().await.unwrap();
        assert_eq!(
            starts(&backend.events().await),
            begun,
            "held for {owed}s and not less"
        );
        assert_eq!(
            pod(&store, "crasher").await["status"],
            held["status"],
            "a hold writes nothing while it lasts"
        );
        clock.advance(Duration::from_secs(1));
        kubelet.tick().await.unwrap();
        assert_eq!(
            starts(&backend.events().await),
            begun + 1,
            "started again once {owed}s are over"
        );
    }

    let id = live_id(&backend).await;
    backend.set_exit(&id, 0).await;
    kubelet.tick().await.unwrap();
    let done = pod(&store, "crasher").await;
    assert_eq!(phase(&done).as_deref(), Some("Running"), "{done}");

    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}

#[tokio::test]
async fn b4_a_held_container_says_crashloopbackoff_and_the_pod_stays_running() {
    let store = boot_store("backoff-status").await;
    let backend = Arc::new(FakeBackend::new());
    let clock = TestClock::new();
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_clock(clock.as_clock());
    let _key = pod_key("crasher");
    put_pod(&store, "crasher", "Always").await;

    kubelet.tick().await.unwrap();
    crash_and_tick(&backend, &kubelet).await; // immediate restart
    crash_and_tick(&backend, &kubelet).await; // now held

    let p = pod(&store, "crasher").await;
    assert_eq!(
        waiting_reason(&p).as_deref(),
        Some("CrashLoopBackOff"),
        "the exact upstream string every alerting rule matches: {p}"
    );
    // ★ Running, NOT Pending. A crash-looping pod reported Pending is
    // indistinguishable from one still pulling its image — the opposite
    // diagnosis, from the same screen.
    assert_eq!(phase(&p).as_deref(), Some("Running"), "{p}");

    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}

#[tokio::test]
async fn b5_a_container_that_stayed_up_long_enough_restarts_immediately() {
    let store = boot_store("backoff-reset").await;
    let backend = Arc::new(FakeBackend::new());
    let clock = TestClock::new();
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_clock(clock.as_clock());
    let _key = pod_key("crasher");
    put_pod(&store, "crasher", "Always").await;

    kubelet.tick().await.unwrap();
    crash_and_tick(&backend, &kubelet).await; // restart 1, immediate
    assert_eq!(starts(&backend.events().await), 2);

    // The replacement stays up well past RESET_AFTER (600s), then dies.
    clock.advance(Duration::from_secs(700));
    crash_and_tick(&backend, &kubelet).await;

    assert_eq!(
        starts(&backend.events().await),
        3,
        "a container that earned a clean slate is not penalised for an old crash"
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
async fn b6_restart_policy_never_neither_restarts_nor_backs_off() {
    let store = boot_store("backoff-never").await;
    let backend = Arc::new(FakeBackend::new());
    let clock = TestClock::new();
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_clock(clock.as_clock());
    let _key = pod_key("oneshot");
    put_pod(&store, "oneshot", "Never").await;

    kubelet.tick().await.unwrap();
    crash_and_tick(&backend, &kubelet).await;
    kubelet.tick().await.unwrap();

    assert_eq!(starts(&backend.events().await), 1, "never restarted");
    let p = pod(&store, "oneshot").await;
    // Terminal, and NOT wearing a backoff label — a pod that will never be
    // retried must not look like one that is merely waiting its turn.
    assert_ne!(
        waiting_reason(&p).as_deref(),
        Some("CrashLoopBackOff"),
        "{p}"
    );
    assert_eq!(phase(&p).as_deref(), Some("Failed"), "{p}");

    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}

/// B7 — upstream's reset re-initialises the backoff entry
/// (`HasExpiredFunc`, kubelet.go:1004-1006, then `Next`). The kubelet read the
/// penalty off `restartCount`, which never goes down, so the reset forgave
/// ONE restart and the next short crash of a container with a long history
/// owed the 5-minute cap. Oracle row: `do-backoff/container ran >600s before
/// crashing: reset, restart immediately, entry back to initial`.
#[tokio::test]
async fn b7_a_forgiven_container_owes_ten_seconds_again_not_five_minutes() {
    let store = boot_store("backoff-reset-reinit").await;
    let backend = Arc::new(FakeBackend::new());
    let clock = TestClock::new();
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_clock(clock.as_clock());
    put_pod(&store, "crasher", "Always").await;

    kubelet.tick().await.unwrap();
    crash_and_tick(&backend, &kubelet).await; // restart 1, immediate
    // Six more short crashes, each served in full: the penalty reaches the cap.
    for n in 2..=7 {
        crash_and_tick(&backend, &kubelet).await;
        clock.advance(Duration::from_secs(301));
        kubelet.tick().await.unwrap();
        assert_eq!(starts(&backend.events().await), n + 1, "restart {n} served");
    }

    // The replacement stays up past RESET_AFTER, then dies: restarted at once.
    clock.advance(Duration::from_secs(700));
    crash_and_tick(&backend, &kubelet).await;
    assert_eq!(
        starts(&backend.events().await),
        9,
        "forgiven: restarted at once"
    );

    // Its next crash is held 10s — the base, not the cap.
    crash_and_tick(&backend, &kubelet).await;
    assert_eq!(starts(&backend.events().await), 9, "the next crash is held");
    clock.advance(Duration::from_secs(9));
    kubelet.tick().await.unwrap();
    assert_eq!(starts(&backend.events().await), 9, "still held at 9s");
    clock.advance(Duration::from_secs(2));
    kubelet.tick().await.unwrap();
    assert_eq!(
        starts(&backend.events().await),
        10,
        "a forgiven container's next crash owes 10s, not the 5-minute cap its restart count says"
    );

    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}

/// Mark the pod as being deleted, the way the store leaves one that still
/// carries a finalizer.
async fn mark_deleting(store: &StoreMesh, name: &str) {
    let mut value = pod(store, name).await;
    value["metadata"]["deletionTimestamp"] = json!("2026-09-19T00:00:00Z");
    value["metadata"]["finalizers"] = json!(["example.com/hold"]);
    store
        .propose(ResourceCommand::Put {
            key: pod_key(name),
            value,
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .unwrap();
}

/// B8 — upstream's `ShouldContainerBeRestarted` returns false for a pod
/// with a deletionTimestamp before it reads the policy (helpers.go:82-117;
/// oracle rows `scbr/deleted/*`). The kubelet read only the policy, so a
/// crashed container of a pod waiting on its finalizers was restarted, and
/// held in CrashLoopBackOff, for as long as the pod lingered.
#[tokio::test]
async fn b8_a_pod_being_deleted_is_neither_restarted_nor_held() {
    let store = boot_store("backoff-deleting").await;
    let backend = Arc::new(FakeBackend::new());
    let clock = TestClock::new();
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_clock(clock.as_clock());
    put_pod(&store, "leaving", "Always").await;

    kubelet.tick().await.unwrap();
    assert_eq!(starts(&backend.events().await), 1, "initial start");

    mark_deleting(&store, "leaving").await;
    crash_and_tick(&backend, &kubelet).await;
    for _ in 0..3 {
        clock.advance(Duration::from_secs(301));
        kubelet.tick().await.unwrap();
    }
    assert_eq!(
        starts(&backend.events().await),
        1,
        "a pod being deleted restarts nothing"
    );
    let p = pod(&store, "leaving").await;
    assert_ne!(
        waiting_reason(&p).as_deref(),
        Some("CrashLoopBackOff"),
        "a container that will never be restarted is not waiting its turn: {p}"
    );

    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}

/// B8, the other half — oracle rows `scbr/deleted/no-history/*`: a pod
/// already being deleted when this kubelet first sees it is never started.
#[tokio::test]
async fn b8_a_pod_already_being_deleted_is_never_started() {
    let store = boot_store("backoff-deleted-unstarted").await;
    let backend = Arc::new(FakeBackend::new());
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A");
    put_pod(&store, "gone", "Always").await;
    mark_deleting(&store, "gone").await;

    for _ in 0..3 {
        kubelet.tick().await.unwrap();
    }
    assert_eq!(
        starts(&backend.events().await),
        0,
        "a pod being deleted starts nothing"
    );

    drop(kubelet);
    Arc::try_unwrap(store)
        .ok()
        .unwrap()
        .terminate()
        .await
        .unwrap();
}
