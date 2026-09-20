//! T5.10 — the router's own decisions reach `/metrics`.
//!
//! Two families were decided, acted on and then forgotten. A protobuf
//! client answered in JSON left a `tracing::debug` nothing scrapes; how a
//! streaming watch ended left nothing at all but the line the client got.
//! So a Go client silently reading JSON for every Job in the cluster, or a
//! watcher relisting on every compaction, was invisible from outside the
//! log.
//!
//! These tests drive the real decisions over real HTTP and read the scrape
//! the way an operator would. They assert EXACT counts, not presence: a
//! counter that fires on every request would pass a presence check and is
//! exactly the defect worth catching. The watch-end half of the family is
//! driven at the router level in `src/router.rs`, where a store overflow
//! can be arranged; `end="compacted"` needs a mid-stream `CompactedTooOld`
//! that only `engenho-store` can arm, and its labelling is pinned in
//! `src/counters.rs` against the same public `WatchProgress::after` the
//! router calls.

use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::{ApiServer, handlers_from_catalog};
use engenho_store::{InProcessRouter, StoreMesh, default_config};
use serde_json::json;

/// `Accept: application/vnd.kubernetes.protobuf,application/json` — what
/// every client-go typed clientset sends. It prefers protobuf and selects
/// its decoder from the response `Content-Type`, so JSON is a correct
/// answer to it.
const PROTOBUF_OR_JSON: &str = "application/vnd.kubernetes.protobuf,application/json";

async fn boot(name: &str) -> (Arc<StoreMesh>, ApiServer) {
    let router = InProcessRouter::new();
    let cfg = default_config(name).unwrap();
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .unwrap(),
    );
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    let handlers = handlers_from_catalog(store.clone());
    let server = ApiServer::start("127.0.0.1:0".parse().unwrap(), handlers, None)
        .await
        .unwrap();
    (store, server)
}

async fn scrape(client: &reqwest::Client, base: &str) -> String {
    let resp = client
        .get([base, "/metrics"].concat())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    resp.text().await.unwrap()
}

/// The value of one `engenho_content_negotiation_total` series, read from
/// the exposition text the way Prometheus would select it.
fn negotiated(scrape: &str, direction: &str, served: &str) -> u64 {
    sample(
        scrape,
        &[
            "engenho_content_negotiation_total{direction=\"",
            direction,
            "\",served=\"",
            served,
            "\"} ",
        ]
        .concat(),
    )
}

fn sample(scrape: &str, prefix: &str) -> u64 {
    let line = scrape
        .lines()
        .find(|l| l.starts_with(prefix))
        .unwrap_or_else(|| panic!("no sample {prefix:?} in:\n{scrape}"));
    line[prefix.len()..]
        .trim()
        .parse()
        .unwrap_or_else(|e| panic!("{line:?}: {e}"))
}

async fn create_job(client: &reqwest::Client, base: &str) {
    let resp = client
        .post([base, "/apis/batch/v1/namespaces/default/jobs"].concat())
        .header("Content-Type", "application/json")
        .json(&json!({
            "apiVersion": "batch/v1", "kind": "Job",
            "metadata": { "name": "counted" },
            "spec": { "template": { "spec": {
                "restartPolicy": "Never",
                "containers": [{ "name": "c", "image": "busybox:1.36" }]
            } } }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::CREATED,
        "{:?}",
        resp.text().await
    );
}

/// A protobuf-preferring client asking for a kind with no vendored message
/// gets JSON, and the scrape says so — once as the protobuf `Accept` was
/// read, once as the fallback the render took. Both, because they are two
/// decisions: the second is the one that costs the client a wider body and
/// the operator a surprise, and it is the one that had no counter at all.
#[tokio::test]
async fn a_protobuf_client_answered_in_json_is_counted_as_a_fallback() {
    let (_store, server) = boot("apiserver-t510-fallback").await;
    let base = format!("http://{}", server.local_addr());
    let client = reqwest::Client::new();

    create_job(&client, &base).await;

    let resp = client
        .get([&base, "/apis/batch/v1/namespaces/default/jobs/counted"].concat())
        .header("Accept", PROTOBUF_OR_JSON)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert!(
        resp.headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .starts_with("application/json"),
        "a kind with no vendored message is served as JSON"
    );

    let scrape = scrape(&client, &base).await;
    assert_eq!(
        negotiated(&scrape, "response", "json_fallback"),
        1,
        "the one GET that could not be answered in protobuf:\n{scrape}"
    );
    assert_eq!(
        negotiated(&scrape, "response", "protobuf"),
        1,
        "that GET's Accept resolved to protobuf before the render fell back"
    );
    assert_eq!(
        negotiated(&scrape, "request", "json"),
        1,
        "the create's own body was JSON"
    );
    assert_eq!(
        negotiated(&scrape, "response", "json"),
        1,
        "the create's response, whose Accept named nothing"
    );
}

/// The two refusals are counted as themselves, not as the format they did
/// not serve: a 415 body and a 406 `Accept` each get their own series, so a
/// client wedged on either shows up as that and not as a drop in traffic.
#[tokio::test]
async fn a_refused_body_and_a_refused_accept_are_counted_as_refusals() {
    let (_store, server) = boot("apiserver-t510-refusals").await;
    let base = format!("http://{}", server.local_addr());
    let client = reqwest::Client::new();

    let resp = client
        .post([&base, "/api/v1/namespaces/default/configmaps"].concat())
        .header("Content-Type", "application/xml")
        .body("<ConfigMap/>")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::UNSUPPORTED_MEDIA_TYPE);

    let resp = client
        .get([&base, "/api/v1/namespaces/default/configmaps"].concat())
        .header("Accept", "text/html")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::NOT_ACCEPTABLE);

    let scrape = scrape(&client, &base).await;
    assert_eq!(
        negotiated(&scrape, "request", "unsupported_media_type"),
        1,
        "{scrape}"
    );
    assert_eq!(
        negotiated(&scrape, "response", "not_acceptable"),
        1,
        "{scrape}"
    );
    assert_eq!(
        negotiated(&scrape, "request", "protobuf"),
        0,
        "a refused body is not counted as one this server decoded"
    );
}

/// Every row of both families renders from the first scrape, zeros
/// included. A counter this process owns and never incremented is a
/// measurement, not a missing one — and an alert on the rate of a bad watch
/// end has to exist before the first bad watch end does.
#[tokio::test]
async fn every_row_renders_before_anything_has_happened() {
    let (_store, server) = boot("apiserver-t510-zeros").await;
    let base = format!("http://{}", server.local_addr());
    let client = reqwest::Client::new();

    let scrape = scrape(&client, &base).await;
    for end in [
        "compacted",
        "progressed",
        "resumed",
        "no_progress",
        "refused",
    ] {
        assert_eq!(
            sample(
                &scrape,
                &["engenho_watch_ends_total{end=\"", end, "\"} "].concat()
            ),
            0,
            "{end}"
        );
    }
    for direction in ["request", "response"] {
        for served in [
            "json",
            "protobuf",
            "json_fallback",
            "unsupported_media_type",
            "not_acceptable",
        ] {
            assert_eq!(
                negotiated(&scrape, direction, served),
                0,
                "{direction}/{served}"
            );
        }
    }
}
