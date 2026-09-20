//! I23 / T0.11 — one would-reject ledger for the whole daemon.
//!
//! Every rollout gate in `Rollout::Shadow` counts what `Enforce` would have
//! refused into a `WouldRejectLedger`, and the apiserver's `/metrics` renders
//! the ledger its `RouterState` holds as
//! `engenho_would_reject_total{gate,reason}`. `RouterState::new` gives the
//! router a private ledger of its own, so unless the runtime installs the ONE
//! ledger it hands every other gate-owning component (the store's image
//! tripwire, the scheduler's filters), those components count into a ledger
//! no scrape ever reads: the operator sees zero would-rejects and flips a
//! gate to Enforce that is refusing real objects.
//!
//! What is pinned here is the observable half: a refusal a Shadow gate
//! records into the ledger the runtime exposes is on the running daemon's
//! `/metrics`, and the scrape follows the ledger live rather than a copy.
//!
//! ## The in-cluster half
//!
//! `/metrics` and the daemon's log are both OUTSIDE the cluster. The second
//! test here pins the other reader: the same refusal becomes a `v1.Event`
//! an operator holding only kubectl can list, emitted by the runtime's
//! `would-reject-events` driver off the same one ledger. It is an
//! end-to-end assertion on purpose — the unit tests beside the emitter say
//! it computes the right Event, and say nothing about whether the runtime
//! handed it the DAEMON's ledger and the store-backed sink rather than
//! fresh ones of its own, which is the way this wiring fails silently.
//!
//! Tier: only-mitigated. `RouterState::new` still builds a private default,
//! so a second ledger is representable; this test is what catches the
//! runtime forgetting to replace it.

use std::time::Duration;

use engenho_config::{EngenhoConfig, KubeletBackendKind};
use engenho_runtime::Runtime;
use engenho_substrate::{Gate, Proceed, RejectReason, Rollout};
use shikumi::TieredConfig;

/// A gate no production code declares, so its series can only come from
/// this test.
const PROBE_GATE: Gate = Gate::new("i23_one_ledger_probe", Rollout::Shadow);

/// The probe gate's one failure reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProbeFailed;

impl RejectReason for ProbeFailed {
    fn label(&self) -> &'static str {
        "probe_failed"
    }
}

/// The exact sample line the scrape carries for the probe gate at `count`.
fn probe_sample(count: u64) -> String {
    format!(
        "engenho_would_reject_total{{gate=\"{}\",reason=\"probe_failed\"}} {count}\n",
        PROBE_GATE.name()
    )
}

/// A gate for the Event half, distinct from [`PROBE_GATE`] so the two
/// tests cannot read each other's series. Its name is not a substring of
/// the other's: the assertions below match on the message text.
const EVENT_GATE: Gate = Gate::new("i23_event_probe", Rollout::Shadow);

/// Ephemeral store, fake kubelet backend, plaintext, every listener on an
/// ephemeral loopback port so this binary runs beside the others.
fn config(data_dir: &std::path::Path) -> EngenhoConfig {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.kubelet_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.durable = false;
    cfg.runtime.node_name = "node-A".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 5;
    cfg.runtime.tls.enabled = false;
    // Writable: the bootstrap admin bearer token is minted under data_dir/pki.
    cfg.runtime.data_dir = data_dir.to_path_buf();
    cfg
}

/// A client that authenticates as the bootstrap admin, so the scrape is
/// never refused by authorization.
fn admin_client(data_dir: &std::path::Path) -> reqwest::Client {
    let token = std::fs::read_to_string(data_dir.join("pki/admin.token"))
        .expect("the runtime minted the admin bearer token")
        .trim()
        .to_string();
    let mut auth = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
        .expect("a valid bearer header");
    auth.set_sensitive(true);
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(reqwest::header::AUTHORIZATION, auth);
    reqwest::Client::builder()
        .default_headers(headers)
        .timeout(Duration::from_secs(10))
        .build()
        .expect("the admin client builds")
}

/// One `GET /metrics` against the running daemon.
async fn scrape(client: &reqwest::Client, rt: &Runtime) -> String {
    let resp = client
        .get(format!("http://{}/metrics", rt.local_addr()))
        .send()
        .await
        .expect("GET /metrics reaches the daemon");
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "GET /metrics");
    resp.text().await.expect("the scrape body reads")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shadow_refusal_counted_in_the_runtime_ledger_is_on_the_daemons_scrape() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rt = Runtime::start(config(dir.path()))
        .await
        .expect("the runtime boots");
    let client = admin_client(dir.path());

    let before = scrape(&client, &rt).await;
    // An empty family renders nothing, so the precondition is that this is
    // the apiserver's exposition at all, not that the family is present.
    assert!(
        before.contains("# TYPE apiserver_registered_resources gauge"),
        "HARNESS PRECONDITION: this is the apiserver's /metrics; got:\n{before}"
    );
    assert!(
        !before.contains(PROBE_GATE.name()),
        "nothing has judged the probe gate yet; got:\n{before}"
    );

    // A gate owned by some component other than the apiserver, judged
    // against the ledger the runtime hands such components.
    let first = PROBE_GATE.judge(Err(ProbeFailed), rt.would_reject(), &"default/probe-a");
    assert_eq!(first, Ok(Proceed::Shadowed(ProbeFailed)));

    let after_one = scrape(&client, &rt).await;
    assert!(
        after_one.contains(&probe_sample(1)),
        "a refusal a Shadow gate counted into the runtime's ledger must be on the \
         daemon's /metrics: the apiserver must render the ONE ledger, not a private \
         one; got:\n{after_one}"
    );

    // The scrape follows the ledger itself, not a copy taken at boot.
    let second = PROBE_GATE.judge(Err(ProbeFailed), rt.would_reject(), &"default/probe-b");
    assert_eq!(second, Ok(Proceed::Shadowed(ProbeFailed)));
    let after_two = scrape(&client, &rt).await;
    assert!(
        after_two.contains(&probe_sample(2)),
        "the second refusal is on the next scrape; got:\n{after_two}"
    );

    rt.shutdown().await.expect("clean shutdown");
}

// ── the in-cluster half: the same refusal as an Event ──────────────────

/// Every Event in `default` whose message names `gate`, newest read last.
///
/// Listed over HTTP, the way `kubectl get events` reads them: a store read
/// would pass even if `Event` had fallen out of the served catalog.
async fn events_naming(
    client: &reqwest::Client,
    rt: &Runtime,
    gate: &str,
) -> Vec<serde_json::Value> {
    let resp = client
        .get(format!(
            "http://{}/api/v1/namespaces/default/events",
            rt.local_addr()
        ))
        .send()
        .await
        .expect("LIST events reaches the daemon");
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "LIST events");
    let body: serde_json::Value = resp.json().await.expect("the list body is JSON");
    body["items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|e| {
            e["message"]
                .as_str()
                .is_some_and(|message| message.contains(gate))
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shadow_refusal_becomes_an_event_an_operator_can_list_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = config(dir.path());
    // The emitter reads nothing from the store, so only the fallback tick
    // drives it; 30 s (the prescribed default) would make this test a
    // half-minute wait.
    cfg.controllers.fallback_interval_seconds = 1;
    let rt = Runtime::start(cfg).await.expect("the runtime boots");
    let client = admin_client(dir.path());

    // Two refusals of one gate, judged against the ledger the runtime hands
    // every gate-owning component — exactly as the apiserver's typed-decode
    // gate does in production.
    for subject in ["default/event-a", "default/event-b"] {
        assert_eq!(
            EVENT_GATE.judge(Err(ProbeFailed), rt.would_reject(), &subject),
            Ok(Proceed::Shadowed(ProbeFailed))
        );
    }

    // The driver ticks on its fallback; wait for the Event rather than for
    // a fixed number of seconds.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let found = loop {
        let events = events_naming(&client, &rt, EVENT_GATE.name()).await;
        if !events.is_empty() {
            break events;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no Event named the gate within 30 s: a Shadow refusal is visible only to /metrics \
             and the daemon log, which an operator holding kubectl cannot read"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    assert_eq!(
        found.len(),
        1,
        "one Event for the burst, not one per refusal"
    );
    let event = &found[0];
    assert_eq!(event["reason"], "WouldReject");
    assert_eq!(event["type"], "Warning");
    assert_eq!(event["involvedObject"]["kind"], "Node");
    assert_eq!(event["involvedObject"]["name"], "node-A");
    let message = event["message"]
        .as_str()
        .expect("the Event carries a message");
    assert!(
        message.contains("refuse 2 "),
        "the Event says how many were refused: {message}"
    );
    assert!(
        message.contains("probe_failed"),
        "the Event names the reason: {message}"
    );

    // And the ledger being cumulative does not become an Event per tick:
    // several more fallbacks pass with nothing new refused.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let again = events_naming(&client, &rt, EVENT_GATE.name()).await;
    assert_eq!(
        again.len(),
        1,
        "a ledger that has not grown must not put a fresh Event on the Node every tick"
    );

    rt.shutdown().await.expect("clean shutdown");
}
