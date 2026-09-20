//! T3.7 — a relabel that takes an object OUT of a watch's selector is
//! DELETED from the prior state, not silence.
//!
//! Upstream's `[sig-api-machinery] Watchers should observe an object
//! deletion if it stops meeting the requirements of the selector`
//! (test/e2e/apimachinery/watch.go, v1.34) driven through the REAL router
//! over HTTP: one ConfigMap, one watch selecting it by a set-based label,
//! and the seven writes that walk it out of the selector and back.
//!
//! What a relabel means depends on BOTH of a change's images, so a stream
//! that only asks the selector about the post-image cannot tell:
//!
//!   * an update that takes the object OUT of the view (owed a DELETED
//!     carrying the object as the watch last saw it), from
//!   * an update to an object that was never in the view (owed nothing).
//!
//! Testing only the post-image makes both look the same — a non-match, so
//! nothing is sent — and a client keeps the object forever at the last
//! state it was told about. That is the shape this file pins: the router
//! reads `WatchStream::next_change` and projects each committed change
//! through `engenho_store::project`, which reads the prior image too.
//!
//! The assertions are on the WIRE, not on the projection: the exact
//! sequence of line types, whose object each line carries, and the
//! revision each one is stamped with.

use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::{ApiServer, ResourceHandler, StoreBackedHandler};
use engenho_store::{InProcessRouter, StoreMesh, default_config};
use serde_json::{Value, json};

/// The label the watch selects on, and the value that is inside its view.
const KEY: &str = "watch-this-configmap";
const INSIDE: &str = "label-changed-and-restored";
/// A value of the same key that is OUTSIDE the view.
const OUTSIDE: &str = "wrong-value";
const NAME: &str = "e2e-watch-test-configmap";

/// `?watch=1&labelSelector=watch-this-configmap in (label-changed-and-restored)`,
/// percent-encoded. A SET-BASED selector, as upstream's test sends.
const WATCH_QUERY: &str =
    "?watch=1&labelSelector=watch-this-configmap%20in%20(label-changed-and-restored)";

/// How long a line may take to arrive before the read is called a hang.
const GUARD: Duration = Duration::from_secs(10);
/// How long to wait to conclude that NO further line is due. Every write
/// has already been acknowledged by the server before the stream is read,
/// so anything still owed is already queued.
const QUIET: Duration = Duration::from_millis(750);

// ── harness ───────────────────────────────────────────────────────

async fn boot() -> (Arc<StoreMesh>, ApiServer, reqwest::Client) {
    let store = StoreMesh::start(
        1,
        "in-process://1".into(),
        InProcessRouter::new(),
        default_config("apiserver-t37").expect("raft config"),
    )
    .await
    .expect("start the store");
    store.initialize_singleton().await.expect("initialize");
    assert!(
        store.wait_for_leadership(Duration::from_secs(10)).await,
        "the store became leader"
    );
    let store = Arc::new(store);
    let handlers: Vec<Arc<dyn ResourceHandler>> = vec![Arc::new(
        StoreBackedHandler::for_core_kind(store.clone(), "ConfigMap", true)
            .expect("ConfigMap is cataloged"),
    )];
    let server = ApiServer::start("127.0.0.1:0".parse().expect("addr"), handlers, None)
        .await
        .expect("start the apiserver");
    (store, server, reqwest::Client::new())
}

fn collection(server: &ApiServer) -> String {
    let mut url = String::from("http://");
    url.push_str(&server.local_addr().to_string());
    url.push_str("/api/v1/namespaces/default/configmaps");
    url
}

fn instance(server: &ApiServer) -> String {
    let mut url = collection(server);
    url.push('/');
    url.push_str(NAME);
    url
}

/// The ConfigMap as one `(label value, data value)` pair.
fn body(label: &str, data: &str) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": NAME, "namespace": "default", "labels": {KEY: label}},
        "data": {"mutation": data}
    })
}

/// `metadata.resourceVersion` of a served object, as a number.
fn rv_of(obj: &Value) -> u64 {
    obj["metadata"]["resourceVersion"]
        .as_str()
        .expect("an object carries a string resourceVersion")
        .parse()
        .expect("a resourceVersion is a number")
}

/// POST the ConfigMap; the revision it was created at.
async fn create(server: &ApiServer, client: &reqwest::Client, label: &str, data: &str) -> u64 {
    let resp = client
        .post(collection(server))
        .json(&body(label, data))
        .send()
        .await
        .expect("POST sent");
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED, "POST created");
    rv_of(&resp.json::<Value>().await.expect("POST body"))
}

/// PUT the whole ConfigMap; the revision the replace landed at.
async fn replace(server: &ApiServer, client: &reqwest::Client, label: &str, data: &str) -> u64 {
    let resp = client
        .put(instance(server))
        .json(&body(label, data))
        .send()
        .await
        .expect("PUT sent");
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "PUT replaced");
    rv_of(&resp.json::<Value>().await.expect("PUT body"))
}

/// DELETE the ConfigMap.
async fn remove(server: &ApiServer, client: &reqwest::Client) {
    let resp = client
        .delete(instance(server))
        .send()
        .await
        .expect("DELETE sent");
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "DELETE removed");
}

/// An open watch, read one NDJSON line at a time.
struct Watch {
    resp: reqwest::Response,
    buf: Vec<u8>,
}

impl Watch {
    async fn open(server: &ApiServer, client: &reqwest::Client) -> Self {
        let mut url = collection(server);
        url.push_str(WATCH_QUERY);
        let resp = client.get(url).send().await.expect("WATCH sent");
        assert_eq!(resp.status(), reqwest::StatusCode::OK, "a watch is 200");
        Self {
            resp,
            buf: Vec::new(),
        }
    }

    /// The next line, or `None` when the stream ends or nothing arrives
    /// `within`. BOOKMARKs are progress markers, not events: skipped.
    async fn next_event(&mut self, within: Duration) -> Option<Value> {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            if let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.buf.drain(..=pos).collect();
                if line.len() > 1 {
                    let line: Value =
                        serde_json::from_slice(&line[..line.len() - 1]).expect("an NDJSON line");
                    if line["type"] == "BOOKMARK" {
                        continue;
                    }
                    return Some(line);
                }
                continue;
            }
            match tokio::time::timeout_at(deadline, self.resp.chunk()).await {
                Ok(Ok(Some(bytes))) => self.buf.extend_from_slice(&bytes),
                // Stream ended, read failed, or nothing arrived in time.
                Ok(Ok(None) | Err(_)) | Err(_) => return None,
            }
        }
    }
}

// ── the test ──────────────────────────────────────────────────────

/// Upstream's watch-configmaps-label-changed, on the wire.
///
/// One watch, seven writes, six lines. The third is the one this test
/// exists for: the relabel OUT of the selector is a DELETED carrying the
/// object as the watch last saw it — the pre-relabel labels and data —
/// stamped with the RELABEL's revision, so a client that resumes from the
/// objects it received never moves backwards.
#[tokio::test]
async fn a_relabel_out_of_the_selector_is_deleted_from_the_prior_state() {
    let (store, server, client) = boot().await;

    // Opened BEFORE the first write: nothing matches yet, so the initial
    // snapshot is empty and every line below is live.
    let mut watch = Watch::open(&server, &client).await;

    // 1. create, inside the view          → ADDED
    let created = create(&server, &client, INSIDE, "one").await;
    // 2. update, still inside             → MODIFIED
    let updated = replace(&server, &client, INSIDE, "two").await;
    // 3. relabel OUT of the view          → DELETED, from the prior image
    let relabelled = replace(&server, &client, OUTSIDE, "three").await;
    // 4. update while OUTSIDE the view    → nothing
    let unseen = replace(&server, &client, OUTSIDE, "four").await;
    // 5. relabel BACK into the view       → ADDED
    let restored = replace(&server, &client, INSIDE, "five").await;
    // 6. update, inside again             → MODIFIED
    let after = replace(&server, &client, INSIDE, "six").await;
    // 7. delete                           → DELETED, the tombstone
    remove(&server, &client).await;
    let deleted = store.current_revision().await.get();

    // Every write is acknowledged, so every line the watch is owed is
    // already queued: read them.
    let mut lines = Vec::new();
    while let Some(line) = watch.next_event(GUARD).await {
        lines.push(line);
        if lines.len() == 6 {
            break;
        }
    }
    let types: Vec<&str> = lines
        .iter()
        .map(|l| l["type"].as_str().expect("a line has a type"))
        .collect();
    assert_eq!(
        types,
        [
            "ADDED", "MODIFIED", "DELETED", "ADDED", "MODIFIED", "DELETED"
        ],
        "the seven writes send six events: {lines:#?}"
    );

    // Nothing further is due — in particular no line for write 4, made
    // while the object was outside the view both before and after.
    assert!(
        watch.next_event(QUIET).await.is_none(),
        "the watch is owed nothing more"
    );

    // Each line is stamped with the revision of the write that caused it,
    // and write 4's revision appears nowhere.
    let stamped: Vec<u64> = lines.iter().map(|l| rv_of(&l["object"])).collect();
    assert_eq!(
        stamped,
        [created, updated, relabelled, restored, after, deleted],
        "each line carries its own write's revision (write 4 was at {unseen})"
    );
    assert!(
        !stamped.contains(&unseen),
        "no line carries the revision of the write made outside the view"
    );

    // The DELETED the relabel produced carries the object as the watch
    // last saw it — the INSIDE label and the data of write 2 — NOT the
    // post-image that no longer matches.
    let gone = &lines[2]["object"];
    assert_eq!(
        gone["metadata"]["labels"][KEY], INSIDE,
        "the DELETED carries the PRIOR image's labels: {gone:#?}"
    );
    assert_eq!(
        gone["data"]["mutation"], "two",
        "the DELETED carries the PRIOR image's data: {gone:#?}"
    );
    assert_eq!(
        gone["metadata"]["name"], NAME,
        "the DELETED names the object that left the view"
    );

    // And the real delete carries the tombstone, at the delete's revision.
    let tombstone = &lines[5]["object"];
    assert_eq!(tombstone["data"]["mutation"], "six");
    assert_eq!(tombstone["metadata"]["labels"][KEY], INSIDE);

    server.shutdown().await.expect("shutdown");
}
