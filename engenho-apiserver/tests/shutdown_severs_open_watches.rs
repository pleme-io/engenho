//! `ApiServer::shutdown` severs an open WATCH, on BOTH serve paths.
//!
//! A long-poll WATCH is the one body a graceful drain can never wait out:
//! it streams until its client goes away, so it has no reason of its own to
//! end. Before `StopSignal` existed, that had four visible consequences,
//! and this file asserts all four of them the other way round:
//!
//!   a. `shutdown()` cost the full grace, every time.
//!   b. The client's body stayed open across the shutdown — a watch that
//!      outlived the server it was watching.
//!   c. The serve task was aborted WITHOUT being awaited, so the router it
//!      owned — and through it every handler, and through THEM every `Arc`
//!      the store is shared by — was still alive when `shutdown()`
//!      returned. This is the leak the deferred note measured as ~57
//!      `Arc<StoreMesh>` clones surviving `ApiserverStopped`.
//!   d. Same cause: the listener was still bound, so rebinding the address
//!      `shutdown()` had just released failed with `EADDRINUSE`.
//!
//! Every assertion here is on BEHAVIOUR a client or an operator can see —
//! elapsed time, end-of-stream, a strong count, a bind — never on which
//! channel or which task the implementation uses to get there.
//!
//! The strong-count assertion carries its own POSITIVE CONTROL: it first
//! asserts the count is ABOVE the pre-server baseline while the watch is
//! open, so "the count came back to baseline" cannot pass by the handler
//! never having held a clone at all.

use std::sync::Arc;
use std::time::{Duration, Instant};

use engenho_apiserver::health::FixedLiveness;
use engenho_apiserver::{
    ApiServer, ResourceHandler, RouterState, SHUTDOWN_GRACE, SHUTDOWN_JOIN_BOUND, ServerSanInputs,
    StoreBackedHandler, TlsMaterial, issue_server_material, load_or_generate_ca,
};
use engenho_store::{InProcessRouter, StoreMesh, default_config};
use engenho_substrate::WouldRejectLedger;
use futures::StreamExt;

/// How long the held body may take to notice the server is gone.
const BODY_ENDS_WITHIN: Duration = Duration::from_secs(3);

/// How long the router may take to actually drop after `shutdown()`
/// returned. Non-zero only because the last `Arc` drop can land on another
/// worker; the assertion is that it lands, not that it lands instantly.
const COUNT_SETTLES_WITHIN: Duration = Duration::from_secs(1);

/// A single-node in-process store, ready to serve.
async fn boot_store(name: &str) -> Arc<StoreMesh> {
    let router = InProcessRouter::new();
    let cfg = default_config(name).expect("store config");
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .expect("store starts"),
    );
    store.initialize_singleton().await.expect("singleton init");
    assert!(
        store.wait_for_leadership(Duration::from_secs(5)).await,
        "the single node takes leadership"
    );
    store
}

/// A router over ONE ConfigMap handler bound to `store`.
///
/// The handler is built and moved into the state in one expression, so the
/// test never holds a second `Arc<StoreMesh>` of its own: after this
/// returns, every clone but the test's `store` belongs to the server.
fn state_over(store: &Arc<StoreMesh>) -> RouterState {
    let handler: Arc<dyn ResourceHandler> = Arc::new(
        StoreBackedHandler::for_kind(store.clone(), "ConfigMap").expect("ConfigMap is cataloged"),
    );
    RouterState::new(vec![handler], Arc::new(WouldRejectLedger::new(|_| {})))
        .with_liveness_source(Arc::new(FixedLiveness::all_alive(&["apiserver"])))
}

/// A freshly-issued server cert + key over a tempdir-persisted cluster CA.
/// Returns the material, the CA PEM a verifying client needs, and the
/// tempdir (which must outlive the server).
fn tls_material() -> (TlsMaterial, String, tempfile::TempDir) {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let ca = load_or_generate_ca(data_dir.path()).expect("cluster CA");
    let ca_pem = ca.cert_pem().to_string();
    let material = issue_server_material(
        &ca,
        &ServerSanInputs {
            node_name: "engenho-node",
            listen_ip: None,
            extra_sans: &[],
        },
    )
    .expect("server material");
    (material, ca_pem, data_dir)
}

/// Create one ConfigMap, so the watch this test holds has delivered an
/// event and is therefore PARKED on the store inside the serve task —
/// not still being routed.
async fn create_configmap(client: &reqwest::Client, base: &str, name: &str) {
    let resp = client
        .post([base, "/api/v1/namespaces/default/configmaps"].concat())
        .json(&serde_json::json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": name, "namespace": "default"},
            "data": {"k": "v"},
        }))
        .send()
        .await
        .expect("POST configmap sent");
    assert!(
        resp.status().is_success(),
        "the watched kind is writable: {}",
        resp.status()
    );
}

/// The whole assertion, shared by both serve paths.
///
/// `base` is the URL root, `client` speaks whatever the path needs, and
/// `store` is the test's ONLY remaining `Arc<StoreMesh>`.
async fn assert_shutdown_severs(
    server: ApiServer,
    base: &str,
    client: &reqwest::Client,
    store: &Arc<StoreMesh>,
    baseline: usize,
    path: &str,
) {
    let addr = server.local_addr();

    // Open the watch and hold the body.
    let watch = client
        .get([base, "/api/v1/namespaces/default/configmaps?watch=1"].concat())
        .send()
        .await
        .expect("the watch request is answered");
    assert_eq!(
        watch.status(),
        reqwest::StatusCode::OK,
        "{path}: a watch is HTTP 200 the instant it starts"
    );
    let mut body = watch.bytes_stream();

    // Prove the stream is LIVE before we shut anything down: one real
    // event, delivered through the unfold we are about to interrupt.
    create_configmap(client, base, "watched").await;
    let first = tokio::time::timeout(BODY_ENDS_WITHIN, body.next())
        .await
        .unwrap_or_else(|_| panic!("{path}: the open watch delivers its first event"));
    assert!(
        first.expect("a line, not end-of-stream").is_ok(),
        "{path}: the first watch line arrives"
    );

    // POSITIVE CONTROL for (c): while the server is up, the store IS
    // shared more widely than the test's own handle. Without this, a
    // return-to-baseline could pass on a handler that never held a clone.
    let while_serving = Arc::strong_count(store);
    assert!(
        while_serving > baseline,
        "{path}: the serving router holds a store clone (baseline {baseline}, serving {while_serving})"
    );

    // (a) shutdown is bounded, and does not simply spend the whole grace.
    let started = Instant::now();
    server.shutdown().await.expect("a clean shutdown");
    let took = started.elapsed();
    assert!(
        took < SHUTDOWN_JOIN_BOUND + Duration::from_secs(1),
        "{path}: shutdown returned in {took:?}, past its own bound"
    );

    // (b) the held body ends — cleanly or as an error, never still open.
    let ended = tokio::time::timeout(BODY_ENDS_WITHIN, async {
        while let Some(chunk) = body.next().await {
            if chunk.is_err() {
                return;
            }
        }
    })
    .await;
    assert!(
        ended.is_ok(),
        "{path}: the watch body held across shutdown is still open {BODY_ENDS_WITHIN:?} later"
    );

    // (c) nothing the server owned still holds the store.
    let settle = Instant::now();
    loop {
        let now = Arc::strong_count(store);
        if now == baseline {
            break;
        }
        assert!(
            settle.elapsed() < COUNT_SETTLES_WITHIN,
            "{path}: {now} store clones survive shutdown (baseline {baseline})"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // (d) the address is free the moment shutdown returns.
    std::net::TcpListener::bind(addr)
        .unwrap_or_else(|e| panic!("{path}: rebinding {addr} after shutdown failed: {e}"));
}

#[tokio::test]
async fn plaintext_shutdown_severs_an_open_watch() {
    let store = boot_store("shutdown-watch-plain").await;
    let baseline = Arc::strong_count(&store);

    let server = ApiServer::start_with_state(
        "127.0.0.1:0".parse().expect("addr"),
        state_over(&store),
        None,
    )
    .await
    .expect("the plaintext server starts");
    let base = ["http://", &server.local_addr().to_string()].concat();

    assert_shutdown_severs(
        server,
        &base,
        &reqwest::Client::new(),
        &store,
        baseline,
        "plaintext",
    )
    .await;
}

#[tokio::test]
async fn tls_shutdown_severs_an_open_watch() {
    let store = boot_store("shutdown-watch-tls").await;
    let baseline = Arc::strong_count(&store);

    let (material, ca_pem, _data_dir) = tls_material();
    let server = ApiServer::start_with_state(
        "127.0.0.1:0".parse().expect("addr"),
        state_over(&store),
        Some(material),
    )
    .await
    .expect("the TLS server starts");
    let base = [
        "https://127.0.0.1:",
        &server.local_addr().port().to_string(),
    ]
    .concat();

    let client = reqwest::Client::builder()
        .use_rustls_tls()
        .tls_built_in_root_certs(false)
        .add_root_certificate(
            reqwest::Certificate::from_pem(ca_pem.as_bytes()).expect("the CA parses"),
        )
        .build()
        .expect("the trusting client builds");

    assert_shutdown_severs(server, &base, &client, &store, baseline, "tls").await;
}

/// The grace is what the join is waiting on, so the join's bound must be
/// strictly longer — an equal bound races the drain and loses, which is
/// how a server about to finish cleanly reached the abort path instead.
#[test]
fn the_join_bound_outlasts_the_grace_it_waits_on() {
    assert!(
        SHUTDOWN_JOIN_BOUND > SHUTDOWN_GRACE,
        "the join bound ({SHUTDOWN_JOIN_BOUND:?}) must outlast the grace ({SHUTDOWN_GRACE:?})"
    );
}
