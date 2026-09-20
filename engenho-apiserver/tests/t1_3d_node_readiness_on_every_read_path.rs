//! T1.3d — a Node's `Ready` is derived from THAT node's Lease, on EVERY read
//! path the apiserver serves.
//!
//! ## What this pins, and why it is behaviour rather than plumbing
//!
//! The apiserver refuses to serve a stored `Ready` condition: it replaces it
//! with the one the node's Lease implies, because a kubelet that wedges leaves
//! `Ready=True` standing (measured on rio: three days, 2,050 failed
//! reconciles, every pod Pending, node Ready). Every assertion below is made
//! against what a client RECEIVES — no handler internal is named — so the
//! extraction of the lookup+projection pair into one shared helper
//! (`engenho-controllers::node_lease`, item ctrl-17/node-15) cannot change any
//! of them.
//!
//! Two independent properties are at stake, and they fail differently:
//!
//!   1. **The projection RAN.** A stored `Ready=True` with no heartbeat must
//!      come back `Unknown`. If the projection is skipped the node reads
//!      `True` — the original bug.
//!   2. **It ran against the RIGHT Lease.** Each node is judged by its own
//!      `metadata.name`. A lookup keyed by anything else (a constant, an
//!      empty string, the first item of a page) would let one node's fresh
//!      heartbeat vouch for another's, or let a live node read as dead. That
//!      is why `node-b` sits next to a healthy `node-a` throughout and must
//!      stay `Unknown`: a shared or empty key makes those two answers swap.
//!
//! ## The third read path
//!
//! `get` and the unpaged `list_at` projected; the PAGED `list_page` did not.
//! It is not an exotic path — kubectl chunks every LIST at `--chunk-size`
//! (500 by default), so plain `kubectl get nodes` sends `?limit=500` and
//! lands there. The derivation was therefore bypassed by the default client,
//! which is precisely the failure the derivation exists to remove. The paged
//! cases below are the gate on that.

use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::params::Selectors;
use engenho_apiserver::{ResourceHandler, StoreBackedHandler};
use engenho_controllers::node_lease::{lease_key, lease_value};
use engenho_store::{
    ContinueToken, InProcessRouter, ResourceKey, StoreMesh,
    command::{Reason, ResourceCommand},
    default_config,
};
use serde_json::{Value, json};

/// A `renewTime` far past the grace period: this node stopped heartbeating.
const STALE: &str = "2020-01-01T00:00:00Z";

async fn boot_store() -> Arc<StoreMesh> {
    let router = InProcessRouter::new();
    let cfg = default_config("apiserver-t1-3d").expect("default config");
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .expect("store starts"),
    );
    store.initialize_singleton().await.expect("singleton");
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    store
}

/// Store a Node carrying a stored `Ready=True` — the lie the read path must
/// refuse to serve — beside a condition it does not own.
async fn put_lying_node(store: &StoreMesh, name: &str) {
    store
        .propose(ResourceCommand::Put {
            key: ResourceKey::cluster_scoped("", "v1", "Node", name),
            value: json!({
                "apiVersion": "v1",
                "kind": "Node",
                "metadata": { "name": name },
                "spec": { "unschedulable": false },
                "status": { "conditions": [
                    { "type": "MemoryPressure", "status": "False" },
                    { "type": "Ready", "status": "True", "reason": "KubeletReady",
                      "lastTransitionTime": "2026-01-01T00:00:00Z" }
                ]}
            }),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .expect("node stored");
}

async fn put_lease(store: &StoreMesh, node: &str, renew_time: &str) {
    store
        .propose(ResourceCommand::Put {
            key: lease_key(node),
            value: lease_value(node, renew_time, 0),
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .expect("lease stored");
}

fn node_handler(store: &Arc<StoreMesh>) -> StoreBackedHandler {
    StoreBackedHandler::for_core_kind(store.clone(), "Node", false).expect("Node is cataloged")
}

/// The served `Ready` condition's `(status, reason)`.
fn ready_of(node: &Value) -> (String, String) {
    let c = node
        .pointer("/status/conditions")
        .and_then(Value::as_array)
        .expect("conditions are served")
        .iter()
        .find(|c| c.get("type").and_then(Value::as_str) == Some("Ready"))
        .unwrap_or_else(|| panic!("a served Node carries a Ready condition: {node}"));
    (
        c["status"].as_str().unwrap_or_default().to_owned(),
        c["reason"].as_str().unwrap_or_default().to_owned(),
    )
}

/// Pull one named item out of a LIST/page result.
fn item_named<'a>(items: &'a [Value], name: &str) -> &'a Value {
    items
        .iter()
        .find(|i| i.pointer("/metadata/name").and_then(Value::as_str) == Some(name))
        .unwrap_or_else(|| panic!("{name} is in the page"))
}

/// The three nodes every case below reads: a live one, one that never
/// heartbeat, and one that stopped. All three carry a stored `Ready=True`.
async fn three_nodes() -> Arc<StoreMesh> {
    let store = boot_store().await;
    for n in ["node-a", "node-b", "node-c"] {
        put_lying_node(&store, n).await;
    }
    put_lease(&store, "node-a", &engenho_types::time::now_rfc3339_utc()).await;
    // node-b: no Lease at all.
    put_lease(&store, "node-c", STALE).await;
    store
}

#[tokio::test]
async fn a_get_judges_each_node_by_its_own_lease() {
    let store = three_nodes().await;
    let h = node_handler(&store);

    let a = h.get(None, "node-a").await.expect("node-a");
    assert_eq!(
        ready_of(&a),
        ("True".to_owned(), "KubeletReady".to_owned()),
        "a node renewing its own Lease is Ready: {a}"
    );

    // ★ THE WRONG-LEASE GATE. node-b's stored condition says True and
    // node-a's heartbeat is fresh; only a lookup keyed by node-b's own name
    // can tell them apart.
    let b = h.get(None, "node-b").await.expect("node-b");
    assert_eq!(
        ready_of(&b),
        ("Unknown".to_owned(), "NodeStatusNeverUpdated".to_owned()),
        "a node with no heartbeat must not borrow a neighbour's: {b}"
    );

    let c = h.get(None, "node-c").await.expect("node-c");
    assert_eq!(
        ready_of(&c),
        ("Unknown".to_owned(), "NodeStatusUnknown".to_owned()),
        "a stopped heartbeat reads Unknown, not the stored True: {c}"
    );
}

#[tokio::test]
async fn the_projection_replaces_only_ready() {
    // A read path that REBUILT the condition array would pass every status
    // assertion above while silently dropping every condition the kubelet
    // does not own. Negative control.
    let store = three_nodes().await;
    let h = node_handler(&store);
    let a = h.get(None, "node-a").await.expect("node-a");
    let conditions = a
        .pointer("/status/conditions")
        .and_then(Value::as_array)
        .expect("conditions");
    assert!(
        conditions
            .iter()
            .any(|c| c["type"] == "MemoryPressure" && c["status"] == "False"),
        "a foreign condition survives the projection: {a}"
    );
    assert_eq!(
        conditions.iter().filter(|c| c["type"] == "Ready").count(),
        1,
        "exactly one Ready, not one appended beside the old: {a}"
    );
}

#[tokio::test]
async fn the_status_subresource_agrees_with_the_object() {
    // `GET /nodes/x/status` serves the whole object in K8s. Two endpoints
    // answering differently about one field is worse than either answer.
    let store = three_nodes().await;
    let h = node_handler(&store);
    for n in ["node-a", "node-b", "node-c"] {
        let whole = h.get(None, n).await.expect("get");
        let status = h.get_status(None, n).await.expect("get_status");
        assert_eq!(ready_of(&whole), ready_of(&status), "{n}: {status}");
    }
}

#[tokio::test]
async fn an_unpaged_list_agrees_with_get() {
    let store = three_nodes().await;
    let h = node_handler(&store);
    let (items, _rv) = h
        .list_at(None, &Selectors::default())
        .await
        .expect("list_at");
    assert_eq!(items.len(), 3, "{items:?}");
    assert_eq!(
        ready_of(item_named(&items, "node-a")),
        ("True".to_owned(), "KubeletReady".to_owned())
    );
    assert_eq!(
        ready_of(item_named(&items, "node-b")),
        ("Unknown".to_owned(), "NodeStatusNeverUpdated".to_owned())
    );
    assert_eq!(
        ready_of(item_named(&items, "node-c")),
        ("Unknown".to_owned(), "NodeStatusUnknown".to_owned())
    );
}

#[tokio::test]
async fn a_paged_list_agrees_with_get_on_every_page() {
    // ★ THE PATH KUBECTL ACTUALLY TAKES. kubectl chunks LISTs at 500, so
    // `kubectl get nodes` is a `?limit=` request and lands in list_page.
    // Before this gate list_page served the STORED condition, so the
    // derivation was bypassed by the default client and a wedged node read
    // Ready=True again — on the one command an operator runs to check.
    //
    // limit=1 walks all three pages, which also proves the page is judged
    // item by item rather than once per page off the first item's name.
    let store = three_nodes().await;
    let h = node_handler(&store);

    let mut seen: Vec<(String, (String, String))> = Vec::new();
    let mut token = None;
    loop {
        let (items, _rv, cont, _remaining) = h
            .list_page(None, &Selectors::default(), 1, token)
            .await
            .expect("list_page");
        for item in &items {
            let name = item
                .pointer("/metadata/name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            seen.push((name, ready_of(item)));
        }
        match cont {
            Some(c) => token = Some(ContinueToken::decode(&c).expect("our own token")),
            None => break,
        }
    }

    seen.sort();
    assert_eq!(
        seen,
        vec![
            (
                "node-a".to_owned(),
                ("True".to_owned(), "KubeletReady".to_owned())
            ),
            (
                "node-b".to_owned(),
                ("Unknown".to_owned(), "NodeStatusNeverUpdated".to_owned())
            ),
            (
                "node-c".to_owned(),
                ("Unknown".to_owned(), "NodeStatusUnknown".to_owned())
            ),
        ],
        "every page derives Ready from each node's own Lease"
    );
}

#[tokio::test]
async fn only_nodes_are_touched() {
    // The projection is Node-only. A ConfigMap named like a node must come
    // back byte-identical — a read path that projected every kind would
    // invent a `status.conditions` on objects that have no such field.
    let store = boot_store().await;
    let stored = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": { "name": "node-a", "namespace": "default" },
        "data": { "k": "v" }
    });
    store
        .propose(ResourceCommand::Put {
            key: ResourceKey::namespaced("", "v1", "ConfigMap", "default", "node-a"),
            value: stored,
            expected: None,
            reason: Reason::Operator,
        })
        .await
        .expect("cm stored");
    put_lease(&store, "node-a", STALE).await;

    let h = StoreBackedHandler::for_core_kind(store.clone(), "ConfigMap", true)
        .expect("ConfigMap is cataloged");
    let cm = h.get(Some("default"), "node-a").await.expect("cm");
    assert!(
        cm.get("status").is_none(),
        "a ConfigMap gains no conditions from a node's Lease: {cm}"
    );
    assert_eq!(cm.pointer("/data/k").and_then(Value::as_str), Some("v"));
}
