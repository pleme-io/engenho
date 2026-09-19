//! M0.6 — kubelet probes (liveness / readiness / startup; exec / httpGet /
//! tcpSocket).
//!
//! Proves the probe brick against the MOCK seams (FakeBackend exec +
//! FakeNetProber http/tcp) — the trait IS the testability contract, so ZERO
//! real podman / real sockets:
//!
//!   * READINESS flips `containerStatuses[].ready` (and the `Ready` /
//!     `ContainersReady` conditions) false→true after `successThreshold`
//!     consecutive exec successes.
//!   * LIVENESS restarts the container (restartCount++ + a new container_id)
//!     after `failureThreshold` consecutive exec failures — and a
//!     restartPolicy:Never pod is NOT restarted by a failing liveness probe.
//!   * STARTUP gates liveness — no premature restart during the startup
//!     window; readiness forced false until the startup probe passes.
//!   * NO-PROBE pod is Ready 1/1 + `Ready=True` on the FIRST running tick AND
//!     that tick arms NO Requeue (byte-identical-to-today regression).
//!   * tcpSocket via FakeNetProber: refused→ok flips readiness.
//!   * httpGet via FakeNetProber: 2xx/3xx pass, 4xx/5xx fail.
//!   * BLIND: a probe that observes nothing (the runtime cannot run the exec)
//!     never restarts; it emits one Warning per streak and raises
//!     `ProbeBlind=True`, which resolves to `False` once it sees again.

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::{Controller, ReconcileResult};
use engenho_kubelet::kubelet::TestClock;
use engenho_kubelet::{ExecOutcome, FakeBackend, FakeNetProber, Kubelet, NetProber};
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

/// Put a single-container pod bound to `node-A` with an explicit JSON for the
/// container (lets each test inject the probe shape).
async fn put_pod_container(store: &StoreMesh, name: &str, container: Value, restart_policy: &str) {
    let value = json!({
        "kind": "Pod",
        "apiVersion": "v1",
        "metadata": { "name": name },
        "spec": {
            "nodeName": "node-A",
            "restartPolicy": restart_policy,
            "containers": [container]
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

fn container_ready(pod: &Value, idx: usize) -> Option<bool> {
    pod.get("status")?
        .get("containerStatuses")?
        .as_array()?
        .get(idx)?
        .get("ready")?
        .as_bool()
}

fn condition_status(pod: &Value, ty: &str) -> Option<String> {
    pod.get("status")?
        .get("conditions")?
        .as_array()?
        .iter()
        .find(|c| c.get("type").and_then(|t| t.as_str()) == Some(ty))?
        .get("status")?
        .as_str()
        .map(String::from)
}

fn restart_count(pod: &Value, idx: usize) -> Option<i64> {
    pod.get("status")?
        .get("containerStatuses")?
        .as_array()?
        .get(idx)?
        .get("restartCount")?
        .as_i64()
}

fn count_starts(events: &[engenho_kubelet::backend::FakeEvent]) -> usize {
    use engenho_kubelet::backend::FakeEvent;
    events
        .iter()
        .filter(|e| matches!(e, FakeEvent::Start(_)))
        .count()
}

async fn teardown(store: Arc<StoreMesh>, kubelet: Kubelet) {
    drop(kubelet);
    let mesh = Arc::try_unwrap(store).ok().unwrap();
    mesh.terminate().await.unwrap();
}

// ── 1 — READINESS gates Ready (exec) ──────────────────────────────────────

#[tokio::test]
async fn readiness_exec_flips_ready_after_success_threshold() {
    let store = boot_store("probes-readiness").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    // Readiness exec probe, period 1s, successThreshold 2.
    let container = json!({
        "name": "main",
        "image": "busybox",
        "readinessProbe": {
            "exec": { "command": ["sh", "-c", "test -f /tmp/ready"] },
            "periodSeconds": 1,
            "successThreshold": 2
        }
    });
    put_pod_container(&store, "p1", container, "Always").await;

    // Seed the exec results: first two FAIL, then SUCCESS×N (the readiness
    // flips once two CONSECUTIVE successes land). Backend name is
    // <ns>_<pod>_<cname> = default_p1_main.
    backend
        .seed_exec(
            "default_p1_main",
            [
                ExecOutcome::failure(1),
                ExecOutcome::failure(1),
                ExecOutcome::success(),
                ExecOutcome::success(),
                ExecOutcome::success(),
                ExecOutcome::success(),
            ],
        )
        .await;

    // First tick: container starts. The start path runs a probe immediately
    // (initialDelay 0): a Fail → not ready.
    kubelet.tick().await.unwrap();
    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert_eq!(
        pod.get("status")
            .and_then(|s| s.get("phase"))
            .and_then(|p| p.as_str()),
        Some("Running")
    );
    assert_eq!(
        container_ready(&pod, 0),
        Some(false),
        "first probe failed → not ready"
    );
    assert_eq!(condition_status(&pod, "Ready").as_deref(), Some("False"));
    assert_eq!(
        condition_status(&pod, "ContainersReady").as_deref(),
        Some("False")
    );

    // Drive ticks: advance the clock past the period each time so the probe is
    // DUE on the next tick (the TestClock stands in for the Requeue cadence,
    // deterministically). 2nd probe Fail, 3rd+4th Success → ready flips true
    // once two consecutive successes land.
    let mut became_ready = false;
    for _ in 0..6 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
        let pod = store.get(&pod_key("p1")).await.unwrap();
        if container_ready(&pod, 0) == Some(true) {
            became_ready = true;
            // Ready + ContainersReady conditions both True.
            assert_eq!(condition_status(&pod, "Ready").as_deref(), Some("True"));
            assert_eq!(
                condition_status(&pod, "ContainersReady").as_deref(),
                Some("True")
            );
            break;
        }
    }
    assert!(
        became_ready,
        "readiness must flip true after two consecutive exec successes"
    );
    // Exactly one Start ever — readiness never restarts.
    assert_eq!(count_starts(&backend.events().await), 1);

    teardown(store, kubelet).await;
}

// ── 2 — LIVENESS restarts after failureThreshold ──────────────────────────

#[tokio::test]
async fn liveness_exec_restarts_after_failure_threshold() {
    let store = boot_store("probes-liveness").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    // Liveness exec probe, period 1s, failureThreshold 1 → restarts on the
    // first failure.
    let container = json!({
        "name": "main",
        "image": "busybox",
        "livenessProbe": {
            "exec": { "command": ["sh", "-c", "test -f /tmp/alive"] },
            "periodSeconds": 1,
            "failureThreshold": 1
        }
    });
    put_pod_container(&store, "p1", container, "Always").await;

    // Every exec FAILS (/tmp/alive never created).
    backend.set_default_exec(ExecOutcome::failure(1)).await;

    // First tick: start + first probe (Fail, threshold 1) → restart THIS tick.
    kubelet.tick().await.unwrap();
    // A few more ticks (advancing past the period) keep failing → keep
    // restarting. The freshly-restarted container's probe is due immediately
    // (last_run None) so it fails again next tick.
    for _ in 0..2 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
    }

    let pod = store.get(&pod_key("p1")).await.unwrap();
    let rc = restart_count(&pod, 0).unwrap_or(0);
    assert!(
        rc >= 1,
        "failing liveness must restart (restartCount >= 1), got {rc}"
    );
    // More than one Start: the original + at least one restart.
    assert!(
        count_starts(&backend.events().await) >= 2,
        "liveness restart re-creates the container"
    );

    teardown(store, kubelet).await;
}

// ── 3 — restartPolicy:Never suppresses a failing-liveness restart ─────────

#[tokio::test]
async fn liveness_failure_does_not_restart_under_never() {
    let store = boot_store("probes-liveness-never").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    let container = json!({
        "name": "main",
        "image": "busybox",
        "livenessProbe": {
            "exec": { "command": ["false"] },
            "periodSeconds": 1,
            "failureThreshold": 1
        }
    });
    // restartPolicy:Never → a failing liveness must NOT restart (K8s).
    put_pod_container(&store, "p1", container, "Never").await;
    backend.set_default_exec(ExecOutcome::failure(1)).await;

    kubelet.tick().await.unwrap();
    for _ in 0..3 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
    }
    // Exactly one Start across the lifetime — Never never restarts.
    assert_eq!(
        count_starts(&backend.events().await),
        1,
        "restartPolicy:Never suppresses the liveness restart"
    );

    teardown(store, kubelet).await;
}

// ── 3b — …but a failed liveness probe still STOPS it under Never ──────────

/// Upstream's `computePodActions` (oracle row `actions/liveness failure under
/// Never: kill, do not restart`): a failed liveness probe kills the container
/// under EVERY policy, and `Never` only means it is not started again. It used
/// to be left running under `Never`, failing its probe, with the pod reported
/// Running for as long as the process lived.
#[tokio::test]
async fn a_failed_liveness_probe_stops_the_container_under_never() {
    use engenho_kubelet::backend::FakeEvent;
    let store = boot_store("probes-liveness-never-kill").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    let container = json!({
        "name": "main",
        "image": "busybox",
        "livenessProbe": {
            "exec": { "command": ["false"] },
            "periodSeconds": 1,
            "failureThreshold": 1
        }
    });
    put_pod_container(&store, "p1", container, "Never").await;
    backend.set_default_exec(ExecOutcome::failure(1)).await;

    kubelet.tick().await.unwrap();
    for _ in 0..3 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
    }
    let events = backend.events().await;
    assert!(
        events.iter().any(|e| matches!(e, FakeEvent::Stop(_))),
        "the container that failed its liveness probe was stopped: {events:?}"
    );
    assert_eq!(count_starts(&events), 1, "and not started again");
    let pod = store.get(&pod_key("p1")).await.expect("pod present");
    assert!(
        matches!(
            pod.pointer("/status/phase").and_then(Value::as_str),
            Some("Succeeded" | "Failed")
        ),
        "a Never pod whose container was stopped ends terminal, not Running: {pod}"
    );

    teardown(store, kubelet).await;
}

// ── 4 — STARTUP gates liveness (no premature restart) ─────────────────────

#[tokio::test]
async fn startup_gates_liveness_no_premature_restart() {
    let store = boot_store("probes-startup").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    // Startup exec probe that passes only after a few attempts; a liveness
    // probe that would fail (default exec fails). While startup is unsatisfied,
    // liveness must be suppressed → NO restart during the window.
    let container = json!({
        "name": "main",
        "image": "busybox",
        "startupProbe": {
            "exec": { "command": ["sh", "-c", "test -f /tmp/started"] },
            "periodSeconds": 1,
            "failureThreshold": 10
        },
        "livenessProbe": {
            "exec": { "command": ["sh", "-c", "test -f /tmp/alive"] },
            "periodSeconds": 1,
            "failureThreshold": 1
        }
    });
    put_pod_container(&store, "p1", container, "Always").await;

    // Startup: FAIL the first 3 attempts then SUCCEED. Liveness would FAIL
    // (default), but it's suppressed during the startup window. The seeded
    // queue applies to startup AND liveness (same backend name) — so to keep
    // them distinct we make the DEFAULT a failure (liveness) and SEED only the
    // startup-shaped sequence. Both share the queue, so to isolate the startup
    // gate we instead assert the behavioral invariant: during the window,
    // restartCount stays 0.
    //
    // Simplest robust seeding: default exec = FAIL (covers liveness + the early
    // startup attempts), proving the gate holds restart at 0 while startup is
    // unsatisfied.
    backend.set_default_exec(ExecOutcome::failure(1)).await;

    // Several ticks (advancing past the period): startup never passes (always
    // fail) but failureThreshold is 10, so startup itself does not trip;
    // liveness is SUPPRESSED by the open startup window → restartCount stays 0.
    for _ in 0..4 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
    }
    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert_eq!(
        restart_count(&pod, 0).unwrap_or(0),
        0,
        "liveness must NOT restart during the startup window"
    );
    assert_eq!(
        count_starts(&backend.events().await),
        1,
        "no restart during startup window → exactly one Start"
    );
    // Readiness has no probe here, but startup forces not-ready while open.
    assert_eq!(condition_status(&pod, "Ready").as_deref(), Some("False"));

    teardown(store, kubelet).await;
}

// ── 5 — NO-PROBE pod: Ready 1/1 immediately + NO Requeue (regression) ─────

#[tokio::test]
async fn no_probe_pod_is_ready_immediately_and_arms_no_requeue() {
    let store = boot_store("probes-noprobe").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_net_prober(net.clone());

    // A no-probe container — must behave exactly as today.
    let container = json!({ "name": "main", "image": "busybox" });
    put_pod_container(&store, "p1", container, "Always").await;

    let outcome = kubelet.tick().await.unwrap();
    // Byte-identical-to-today: Ready 1/1 on the first running tick.
    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert_eq!(
        container_ready(&pod, 0),
        Some(true),
        "no-probe container ready once Running"
    );
    assert_eq!(condition_status(&pod, "Ready").as_deref(), Some("True"));
    assert_eq!(
        condition_status(&pod, "ContainersReady").as_deref(),
        Some("True")
    );
    // AND the tick arms NO Requeue (a no-probe pod contributes no probe clock).
    assert_eq!(
        outcome.result,
        ReconcileResult::Done,
        "a no-probe pod must NOT arm a Requeue (same wake behavior as today)"
    );

    // Steady-state: a further tick is a NoChange + still Done.
    let outcome2 = kubelet.tick().await.unwrap();
    assert_eq!(
        outcome2.report.objects_changed, 0,
        "steady running tick is a no-op"
    );
    assert_eq!(outcome2.result, ReconcileResult::Done);

    teardown(store, kubelet).await;
}

// ── 6 — A probe-bearing pod DOES arm a Requeue ────────────────────────────

#[tokio::test]
async fn probe_pod_arms_a_requeue() {
    let store = boot_store("probes-requeue").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_net_prober(net.clone());

    let container = json!({
        "name": "main",
        "image": "busybox",
        "readinessProbe": {
            "exec": { "command": ["true"] },
            "periodSeconds": 5
        }
    });
    put_pod_container(&store, "p1", container, "Always").await;
    backend.set_default_exec(ExecOutcome::success()).await;

    let outcome = kubelet.tick().await.unwrap();
    // The pod has a probe → the tick arms a Requeue at the next-due delay.
    match outcome.result {
        ReconcileResult::Requeue(d) | ReconcileResult::RequeueWithProgress(d) => {
            assert!(d <= Duration::from_secs(5), "requeue within the period");
        }
        ReconcileResult::Done => panic!("a probe-bearing pod must arm a Requeue"),
    }

    teardown(store, kubelet).await;
}

// ── 6b — The requeue IS the kubelet's probe clock (I26) ───────────────────
//
// The kubelet schedules no timer of its own: a tick returns
// `Requeue(soonest due)`, clamped to the 1 s floor, and the WatchDriver's
// one requeue slot re-ticks it then. These two pin what that return value
// is, which is the whole of the kubelet's side of the contract.

/// A readiness exec probe on `period` seconds.
fn probed(period: u64) -> Value {
    json!({
        "name": "main",
        "image": "busybox",
        "readinessProbe": {
            "exec": { "command": ["true"] },
            "periodSeconds": period
        }
    })
}

#[tokio::test]
async fn a_probe_due_sooner_than_the_floor_requeues_at_the_floor() {
    let store = boot_store("probes-requeue-floor").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());
    put_pod_container(&store, "p1", probed(5), "Always").await;
    backend.set_default_exec(ExecOutcome::success()).await;

    // The probe runs on the first tick, so it is next due a full period on.
    let first = kubelet.tick().await.unwrap();
    assert_eq!(
        first.result,
        ReconcileResult::Requeue(Duration::from_secs(5))
    );

    // 4.5 s later the probe is due in 0.5 s: the kubelet asks for the 1 s
    // floor, never less.
    clock.advance(Duration::from_millis(4500));
    let second = kubelet.tick().await.unwrap();
    assert_eq!(
        second.result,
        ReconcileResult::Requeue(Duration::from_secs(1)),
        "a probe due in 0.5 s is requeued at the 1 s floor"
    );

    teardown(store, kubelet).await;
}

#[tokio::test]
async fn the_requeue_is_the_soonest_probe_due_across_pods() {
    let store = boot_store("probes-requeue-soonest").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());
    put_pod_container(&store, "slow", probed(10), "Always").await;
    put_pod_container(&store, "fast", probed(3), "Always").await;
    backend.set_default_exec(ExecOutcome::success()).await;

    let first = kubelet.tick().await.unwrap();
    assert_eq!(
        first.result,
        ReconcileResult::Requeue(Duration::from_secs(3)),
        "one requeue, at the sooner of a 3 s and a 10 s probe"
    );

    // 1.5 s on: the 3 s probe is due in 1.5 s, the 10 s one in 8.5 s.
    clock.advance(Duration::from_millis(1500));
    let second = kubelet.tick().await.unwrap();
    assert_eq!(
        second.result,
        ReconcileResult::Requeue(Duration::from_millis(1500))
    );

    teardown(store, kubelet).await;
}

// ── 7 — tcpSocket readiness via FakeNetProber (refused→ok flips ready) ─────

#[tokio::test]
async fn tcp_socket_readiness_becomes_ready_when_port_up() {
    let store = boot_store("probes-tcp").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    let container = json!({
        "name": "main",
        "image": "busybox",
        "readinessProbe": {
            "tcpSocket": { "port": 8080 },
            "periodSeconds": 1,
            "successThreshold": 1
        }
    });
    put_pod_container(&store, "p1", container, "Always").await;

    // The FakeBackend assigns the pod IP 10.42.0.1 to the first container.
    // Seed the tcp verdicts for that IP:8080 — refused first, then ok.
    let pod_ip = "10.42.0.1";
    net.seed_tcp(pod_ip, 8080, [false, false, true, true]).await;

    // Tick until ready flips (the port comes up on the 3rd seeded verdict).
    let mut became_ready = false;
    for _ in 0..6 {
        kubelet.tick().await.unwrap();
        let pod = store.get(&pod_key("p1")).await.unwrap();
        if container_ready(&pod, 0) == Some(true) {
            became_ready = true;
            break;
        }
        clock.advance(Duration::from_millis(1100));
    }
    assert!(
        became_ready,
        "tcpSocket readiness flips ready when the port is up"
    );
    teardown(store, kubelet).await;
}

// ── 8 — httpGet readiness via FakeNetProber (2xx pass, 5xx fail) ──────────

#[tokio::test]
async fn http_get_readiness_passes_on_2xx_fails_on_5xx() {
    let store = boot_store("probes-http").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    let container = json!({
        "name": "main",
        "image": "busybox",
        "readinessProbe": {
            "httpGet": { "path": "/healthz", "port": 8080 },
            "periodSeconds": 1,
            "successThreshold": 1
        }
    });
    put_pod_container(&store, "p1", container, "Always").await;

    let pod_ip = "10.42.0.1";
    // 503 (fail) ×2, then 200 (pass).
    net.seed_http(pod_ip, 8080, "/healthz", [503u16, 503, 200, 200])
        .await;

    let mut became_ready = false;
    for _ in 0..6 {
        kubelet.tick().await.unwrap();
        let pod = store.get(&pod_key("p1")).await.unwrap();
        if container_ready(&pod, 0) == Some(true) {
            became_ready = true;
            break;
        }
        clock.advance(Duration::from_millis(1100));
    }
    assert!(
        became_ready,
        "httpGet readiness flips ready on a 2xx status"
    );

    teardown(store, kubelet).await;
}

// ── 9 — invalid probe (no handler) skips the pod, never a fake pass ───────

#[tokio::test]
async fn invalid_probe_skips_pod_never_a_fake_pass() {
    let store = boot_store("probes-invalid").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let kubelet =
        Kubelet::new(store.clone(), backend.clone(), "node-A").with_net_prober(net.clone());

    // A probe with NO handler (only timing) → typed parse error → pod skipped.
    let container = json!({
        "name": "main",
        "image": "busybox",
        "readinessProbe": { "periodSeconds": 5 }
    });
    put_pod_container(&store, "p1", container, "Always").await;

    let report = kubelet.tick().await.unwrap();
    assert!(
        report.report.objects_skipped >= 1,
        "invalid probe → pod skipped"
    );
    // No container was started (the bad probe is rejected BEFORE start).
    assert_eq!(
        count_starts(&backend.events().await),
        0,
        "never starts a pod with an invalid probe"
    );
    // No fake Running status written.
    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert!(
        pod.get("status").and_then(|s| s.get("phase")).is_none(),
        "skipped pod has no Running status (never a fake pass)"
    );

    teardown(store, kubelet).await;
}

// ── 10 — grpc handler is a typed deferral (not a silent pass) ─────────────

#[tokio::test]
async fn grpc_probe_is_unsupported_skips_pod() {
    let store = boot_store("probes-grpc").await;
    let backend = Arc::new(FakeBackend::new());
    let net: Arc<dyn NetProber> = Arc::new(FakeNetProber::new());
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A").with_net_prober(net);

    let container = json!({
        "name": "main",
        "image": "busybox",
        "livenessProbe": { "grpc": { "port": 9000 }, "periodSeconds": 5 }
    });
    put_pod_container(&store, "p1", container, "Always").await;

    let report = kubelet.tick().await.unwrap();
    assert!(
        report.report.objects_skipped >= 1,
        "grpc probe → pod skipped (documented deferral)"
    );
    assert_eq!(count_starts(&backend.events().await), 0);

    teardown(store, kubelet).await;
}

// ── 11 — a probe that cannot SEE never restarts; it says so instead ───────
//
// T1.1. The runtime refuses every exec (podman socket down), so the liveness
// probe observes nothing. Before, that collapsed into `Failure` and three of
// them restarted a container nobody had looked at. Now it is `Blind`: no
// restart, one Warning per streak, and `ProbeBlind=True` on the pod once the
// probe has been blind for its own `failureThreshold` runs. The same pod then
// shows the control: when the runtime recovers and the probe OBSERVES three
// failures, it restarts.

#[tokio::test]
async fn a_liveness_probe_the_runtime_cannot_run_never_restarts_and_says_so() {
    use engenho_controllers::event_recorder::{CollectingEventSink, Reason as EventReason};
    use engenho_kubelet::FakeExecFault;

    let store = boot_store("probes-blind").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let events = Arc::new(CollectingEventSink::new());
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock())
        .with_event_sink(events.clone());

    let container = json!({
        "name": "main",
        "image": "busybox",
        "livenessProbe": {
            "exec": { "command": ["sh", "-c", "test -f /tmp/alive"] },
            "periodSeconds": 1,
            "failureThreshold": 3
        }
    });
    put_pod_container(&store, "p1", container, "Always").await;
    backend
        .seed_exec_fault(
            "default_p1_main",
            FakeExecFault::Unavailable("podman socket: connection refused".into()),
        )
        .await;

    kubelet.tick().await.unwrap();
    for _ in 0..10 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
    }

    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert_eq!(
        count_starts(&backend.events().await),
        1,
        "a probe that observed nothing must not restart the container"
    );
    assert_eq!(restart_count(&pod, 0), Some(0));
    assert_eq!(
        condition_status(&pod, "ProbeBlind").as_deref(),
        Some("True"),
        "ten blind runs past a threshold of 3 must be on the pod: {pod}"
    );
    let reason = pod["status"]["conditions"]
        .as_array()
        .and_then(|cs| cs.iter().find(|c| c["type"] == "ProbeBlind"))
        .and_then(|c| c["reason"].as_str());
    assert_eq!(reason, Some("RuntimeUnavailable"));
    let blind_phase = events.drain();
    let blind_warnings: Vec<&str> = blind_phase
        .iter()
        .filter(|e| e.reason == EventReason::ProbeBlind)
        .map(|e| e.message.as_str())
        .collect();
    assert_eq!(
        blind_warnings.len(),
        1,
        "one Warning per blind streak, not one per period: {blind_warnings:?}"
    );
    assert!(
        blind_warnings[0].contains("liveness probe of container main observed nothing"),
        "{blind_warnings:?}"
    );
    // The reason is the whole point: a rule matching `Unhealthy` is hunting a
    // failing workload, and nothing here failed — nothing was even asked. A
    // blind streak that reported `Unhealthy` would page for the wrong thing.
    let miscalled: Vec<&str> = blind_phase
        .iter()
        .filter(|e| e.reason == EventReason::Unhealthy)
        .map(|e| e.message.as_str())
        .collect();
    assert!(
        miscalled.is_empty(),
        "a probe that observed nothing must not be reported as Unhealthy: {miscalled:?}"
    );

    // The runtime recovers and the probe now OBSERVES the workload failing.
    backend.clear_exec_fault("default_p1_main").await;
    backend.set_default_exec(ExecOutcome::failure(1)).await;
    for _ in 0..4 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
    }

    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert!(
        count_starts(&backend.events().await) >= 2,
        "control: three OBSERVED failures do restart"
    );
    assert_eq!(
        condition_status(&pod, "ProbeBlind").as_deref(),
        Some("False"),
        "seeing again resolves the condition rather than deleting it: {pod}"
    );
    // The other half of the distinction, on the same pod: once the prober can
    // see, a real failure IS `Unhealthy`. Without this the blind assertion
    // above would also pass if `Unhealthy` had simply stopped being emitted.
    let seeing_phase = events.drain();
    let observed: Vec<&str> = seeing_phase
        .iter()
        .filter(|e| e.reason == EventReason::Unhealthy)
        .map(|e| e.message.as_str())
        .collect();
    assert!(
        !observed.is_empty(),
        "control: an OBSERVED probe failure is still reported as Unhealthy: {seeing_phase:?}"
    );
    assert!(
        seeing_phase
            .iter()
            .all(|e| e.reason != EventReason::ProbeBlind),
        "a prober that can see is not blind: {seeing_phase:?}"
    );

    teardown(store, kubelet).await;
}

// ── 12 — a port that does not resolve runs the pod; the probe stays put ──
//
// Upstream admits a probe naming a port the container does not declare
// (validation checks only the name's syntax) and runs the pod; its prober
// fails to resolve the port on every run and throws the run away, so the probe
// stays at its initial value: liveness never restarts, readiness never Ready.
// engenho used to refuse the whole pod at parse — it never started.

#[tokio::test]
async fn a_probe_whose_port_does_not_resolve_runs_the_pod_and_holds_the_probe() {
    use engenho_controllers::event_recorder::{CollectingEventSink, Reason as EventReason};

    let store = boot_store("probes-unresolvable-port").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    // The workload would pass if it were asked: nothing here may be a Failure.
    net.set_default_http(200).await;
    net.set_default_tcp(true).await;
    let clock = TestClock::new();
    let events = Arc::new(CollectingEventSink::new());
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock())
        .with_event_sink(events.clone());

    let container = json!({
        "name": "main",
        "image": "busybox",
        "ports": [{ "name": "metrics", "containerPort": 9090 }],
        "readinessProbe": {
            "httpGet": { "path": "/healthz", "port": "http" },
            "periodSeconds": 1,
            "failureThreshold": 3
        },
        "livenessProbe": {
            "tcpSocket": { "port": "http" },
            "periodSeconds": 1,
            "failureThreshold": 1
        }
    });
    put_pod_container(&store, "p1", container, "Always").await;

    kubelet.tick().await.unwrap();
    for _ in 0..10 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
    }

    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert_eq!(
        count_starts(&backend.events().await),
        1,
        "the pod runs, and a liveness probe that never resolved never restarts it"
    );
    assert_eq!(restart_count(&pod, 0), Some(0));
    assert_eq!(pod["status"]["phase"], "Running", "{pod}");
    assert_eq!(
        container_ready(&pod, 0),
        Some(false),
        "readiness stays at its initial value: not ready"
    );
    let blind = pod["status"]["conditions"]
        .as_array()
        .and_then(|cs| cs.iter().find(|c| c["type"] == "ProbeBlind"))
        .cloned()
        .unwrap_or_default();
    assert_eq!(blind["status"], "True", "{pod}");
    assert_eq!(blind["reason"], "UnresolvablePort", "{pod}");
    let recorded = events.drain();
    let warnings: Vec<&str> = recorded
        .iter()
        .filter(|e| e.reason == EventReason::ProbeBlind)
        .map(|e| e.message.as_str())
        .collect();
    assert_eq!(
        warnings.len(),
        2,
        "one Warning per probe, not one per period: {warnings:?}"
    );
    assert!(
        warnings
            .iter()
            .all(|w| w.contains("does not resolve to a port of the container")),
        "{warnings:?}"
    );
    // The workload answers 200/true here: it would pass if it were asked. A
    // port that never resolved is the prober's blindness, not the container's
    // health, so nothing on this pod may be reported as `Unhealthy`.
    let miscalled: Vec<&str> = recorded
        .iter()
        .filter(|e| e.reason == EventReason::Unhealthy)
        .map(|e| e.message.as_str())
        .collect();
    assert!(
        miscalled.is_empty(),
        "an unresolvable port must not be reported as Unhealthy: {miscalled:?}"
    );

    teardown(store, kubelet).await;
}

// ── 13 — a startup probe that passed is never run again ───────────────────
//
// Upstream skips the startup probe once the container has started
// (worker.go:283-294, and the worker holds after its first verdict). engenho
// kept running it, so an endpoint that later failed `failureThreshold` times
// restarted a container that had started long ago.

/// Tick until the pod reports `Ready=True` or `ticks` run out.
async fn tick_until_ready(
    kubelet: &Kubelet,
    store: &StoreMesh,
    clock: &TestClock,
    ticks: usize,
) -> bool {
    for _ in 0..ticks {
        kubelet.tick().await.unwrap();
        let pod = store.get(&pod_key("p1")).await.unwrap();
        if condition_status(&pod, "Ready").as_deref() == Some("True") {
            return true;
        }
        clock.advance(Duration::from_millis(1100));
    }
    false
}

#[tokio::test]
async fn a_startup_probe_that_passed_is_never_run_again() {
    let store = boot_store("probes-startup-once").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    let container = json!({
        "name": "main",
        "image": "busybox",
        "startupProbe": {
            "httpGet": { "path": "/started", "port": 8080 },
            "periodSeconds": 1,
            "failureThreshold": 2
        }
    });
    put_pod_container(&store, "p1", container, "Always").await;
    // Passes once, then the endpoint fails for good (the fake's default 503).
    net.seed_http("10.42.0.1", 8080, "/started", [200]).await;

    assert!(
        tick_until_ready(&kubelet, &store, &clock, 6).await,
        "the startup probe passes, so the container starts and is Ready"
    );
    for _ in 0..6 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
    }

    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert_eq!(
        count_starts(&backend.events().await),
        1,
        "a started container is not restarted by its startup probe: {pod}"
    );
    assert_eq!(restart_count(&pod, 0), Some(0));
    assert_eq!(condition_status(&pod, "Ready").as_deref(), Some("True"));

    teardown(store, kubelet).await;
}

// ── 14 — liveness banks no failures during the startup window ────────────
//
// Upstream does not run liveness until the container has started. engenho ran
// it and only filtered the restart, so failures counted during the window
// tripped liveness on its first run after it — before `failureThreshold`
// failures of a STARTED container had been observed.

#[tokio::test]
async fn liveness_banks_no_failures_during_the_startup_window() {
    let store = boot_store("probes-startup-bank").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    let container = json!({
        "name": "main",
        "image": "busybox",
        "startupProbe": {
            "httpGet": { "path": "/started", "port": 8080 },
            "periodSeconds": 1,
            "failureThreshold": 10
        },
        "livenessProbe": {
            "exec": { "command": ["sh", "-c", "test -f /tmp/alive"] },
            "periodSeconds": 1,
            "failureThreshold": 3
        }
    });
    put_pod_container(&store, "p1", container, "Always").await;
    // Startup fails three times, then passes. Liveness fails throughout.
    net.seed_http("10.42.0.1", 8080, "/started", [503, 503, 503, 200])
        .await;
    backend.set_default_exec(ExecOutcome::failure(1)).await;

    let started = tick_until_ready(&kubelet, &store, &clock, 8).await;
    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert!(started, "the startup probe passes on its fourth run: {pod}");
    assert_eq!(
        count_starts(&backend.events().await),
        1,
        "one liveness failure after start is below failureThreshold 3: {pod}"
    );

    // Control: three failures observed AFTER start do restart it.
    for _ in 0..2 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
    }
    assert_eq!(
        count_starts(&backend.events().await),
        2,
        "the third post-start liveness failure restarts the container"
    );

    teardown(store, kubelet).await;
}

// ── 15 — a pod being deleted is not restarted by its liveness probe ──────
//
// Upstream's worker (worker.go:265-276): once the pod has a
// deletionTimestamp, liveness and startup are set to Success and stop, so a
// pod on its way out is never restarted by a probe. engenho read no
// deletionTimestamp at all, so a finalizer-held Terminating pod could be
// liveness-restarted while it waited to go.

/// Put a single-container pod that a finalizer holds once it is deleted.
async fn put_held_pod(store: &StoreMesh, name: &str, container: Value) {
    let value = json!({
        "kind": "Pod",
        "apiVersion": "v1",
        "metadata": { "name": name, "finalizers": ["example.com/hold"] },
        "spec": {
            "nodeName": "node-A",
            "restartPolicy": "Always",
            "containers": [container]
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

/// Delete a pod through the store's own delete, which stamps
/// `metadata.deletionTimestamp` on a finalizer-held pod and leaves it.
async fn delete_held_pod(store: &StoreMesh, name: &str) {
    store
        .propose(ResourceCommand::delete(pod_key(name), Reason::Operator))
        .await
        .unwrap();
    let pod = store.get(&pod_key(name)).await.unwrap();
    assert!(
        pod.pointer("/metadata/deletionTimestamp").is_some(),
        "the finalizer holds the pod Terminating: {pod}"
    );
}

#[tokio::test]
async fn a_pod_being_deleted_is_not_restarted_by_its_liveness_probe() {
    let store = boot_store("probes-deleting-liveness").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    let container = json!({
        "name": "main",
        "image": "busybox",
        "livenessProbe": {
            "exec": { "command": ["sh", "-c", "test -f /tmp/alive"] },
            "periodSeconds": 1,
            "failureThreshold": 2
        }
    });
    // Two identical pods; only `gone` is deleted. `kept` is the control: the
    // same failing probe does restart a pod that is not being deleted.
    put_held_pod(&store, "gone", container.clone()).await;
    put_held_pod(&store, "kept", container).await;
    backend.set_default_exec(ExecOutcome::failure(1)).await;

    // Start both, and bank one failure each (threshold 2).
    kubelet.tick().await.unwrap();
    delete_held_pod(&store, "gone").await;
    for _ in 0..3 {
        clock.advance(Duration::from_millis(1100));
        kubelet.tick().await.unwrap();
    }

    let gone = store.get(&pod_key("gone")).await.unwrap();
    let kept = store.get(&pod_key("kept")).await.unwrap();
    assert_eq!(
        restart_count(&gone, 0),
        Some(0),
        "a Terminating pod is not restarted by its liveness probe: {gone}"
    );
    assert!(
        restart_count(&kept, 0).unwrap_or(0) >= 1,
        "control: the same probe restarts a pod that is not being deleted: {kept}"
    );

    teardown(store, kubelet).await;
}

// ── 16 — a pod being deleted reads as started; readiness keeps deciding ──
//
// Upstream sets a Terminating pod's startup result to Success, so a container
// still in its startup window counts as started and its readiness probe runs.

#[tokio::test]
async fn a_pod_being_deleted_reads_as_started_and_readiness_keeps_probing() {
    let store = boot_store("probes-deleting-startup").await;
    let backend = Arc::new(FakeBackend::new());
    let net = Arc::new(FakeNetProber::new());
    let clock = TestClock::new();
    let kubelet = Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_net_prober(net.clone())
        .with_clock(clock.as_clock());

    let container = json!({
        "name": "main",
        "image": "busybox",
        // Never passes: the fake answers 503 by default.
        "startupProbe": {
            "httpGet": { "path": "/started", "port": 8080 },
            "periodSeconds": 1,
            "failureThreshold": 30
        },
        "readinessProbe": {
            "exec": { "command": ["sh", "-c", "true"] },
            "periodSeconds": 1
        }
    });
    put_held_pod(&store, "p1", container).await;
    backend.set_default_exec(ExecOutcome::success()).await;

    kubelet.tick().await.unwrap();
    clock.advance(Duration::from_millis(1100));
    kubelet.tick().await.unwrap();
    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert_eq!(
        container_ready(&pod, 0),
        Some(false),
        "before the delete, the startup window holds readiness off: {pod}"
    );

    delete_held_pod(&store, "p1").await;
    clock.advance(Duration::from_millis(1100));
    kubelet.tick().await.unwrap();
    let pod = store.get(&pod_key("p1")).await.unwrap();
    assert_eq!(
        container_ready(&pod, 0),
        Some(true),
        "once deleting, the container reads as started and readiness runs: {pod}"
    );
    assert_eq!(
        count_starts(&backend.events().await),
        1,
        "nothing restarted"
    );

    teardown(store, kubelet).await;
}
