//! T1.3d — a Node's `Ready` is derived from **its own** Lease.
//!
//! The projection itself is covered by pure tests, which hand it a Lease. The
//! thing those cannot reach is the LOOKUP: which Lease a node is judged
//! against. That used to live in `Scheduler::observe`, beside the call, and
//! nothing but a whole scheduler tick exercised it. It now lives in
//! [`ObservedNode::observe`], and this pins the attribution directly.
//!
//! Three nodes whose stored `status` is identical and whose heartbeats are
//! not: fresh, long stale, and never written. Each must read the verdict its
//! own Lease implies. A lookup that keys off anything but the node's own name
//! gets at least one of the three wrong, whatever it keys off — the answers
//! are pairwise distinct, down to the `reason` string.

mod common;

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::node_lease::find_ready_condition;
use engenho_scheduler::ObservedNode;
use engenho_store::{InProcessRouter, StoreMesh, default_config};
use serde_json::{Value, json};

async fn boot_store() -> Arc<StoreMesh> {
    let router = InProcessRouter::new();
    let cfg = default_config("scheduler-lease-lookup").unwrap();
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
    let mesh = Arc::try_unwrap(store).ok().expect("only owner left");
    mesh.terminate().await.unwrap();
}

/// The same stored Node for every case: `Ready=True`, as a wedged kubelet
/// leaves it. Nothing below may read that; readiness comes from the Lease.
fn node_storing_ready_true(name: &str) -> Value {
    json!({
        "kind": "Node",
        "apiVersion": "v1",
        "metadata": { "name": name },
        "status": { "conditions": [{ "type": "Ready", "status": "True" }] }
    })
}

/// The projected `Ready` condition's `(status, reason)`.
fn verdict(node: &ObservedNode) -> (String, String) {
    let ready = find_ready_condition(node.value()).expect("the projection writes Ready");
    let field = |name: &str| {
        ready
            .get(name)
            .and_then(Value::as_str)
            .unwrap_or("<missing>")
            .to_owned()
    };
    (field("status"), field("reason"))
}

#[tokio::test]
async fn each_node_is_judged_against_its_own_lease() {
    let store = boot_store().await;
    common::put_fresh_lease(&store, "beating").await;
    common::put_lease(&store, "wedged", common::STALE_RENEW_TIME).await;
    // "silent" deliberately gets no Lease at all.

    let now = engenho_types::time::now_rfc3339_utc();
    for (name, status, reason) in [
        ("beating", "True", "KubeletReady"),
        ("wedged", "Unknown", "NodeStatusUnknown"),
        ("silent", "Unknown", "NodeStatusNeverUpdated"),
    ] {
        let observed = ObservedNode::observe(&store, node_storing_ready_true(name), &now).await;
        assert_eq!(
            verdict(&observed),
            (status.to_owned(), reason.to_owned()),
            "{name} was judged against the wrong Lease: {:#}",
            observed.value()
        );
        assert_eq!(
            observed.is_ready(),
            status == "True",
            "{name} readiness disagrees with its own condition"
        );
    }

    teardown(store).await;
}

#[tokio::test]
async fn a_fresh_lease_next_door_does_not_make_a_silent_node_ready() {
    // The failure a single-node test cannot see: with one heartbeat in the
    // store, a lookup that reaches the wrong key still finds A Lease, and a
    // node nobody has heard from reads Ready.
    let store = boot_store().await;
    common::put_fresh_lease(&store, "beating").await;

    let now = engenho_types::time::now_rfc3339_utc();
    let silent = ObservedNode::observe(&store, node_storing_ready_true("silent"), &now).await;
    assert!(
        !silent.is_ready(),
        "a node with no Lease read ready: {:#}",
        silent.value()
    );
    assert_eq!(
        verdict(&silent),
        ("Unknown".to_owned(), "NodeStatusNeverUpdated".to_owned())
    );

    teardown(store).await;
}

#[tokio::test]
async fn a_node_with_no_name_has_no_lease_to_find() {
    // No name, so no key: the honest answer is "never heard from", not the
    // heartbeat of whichever node the store happens to hold.
    let store = boot_store().await;
    common::put_fresh_lease(&store, "beating").await;

    let now = engenho_types::time::now_rfc3339_utc();
    let nameless = ObservedNode::observe(
        &store,
        json!({ "kind": "Node", "apiVersion": "v1", "status": {} }),
        &now,
    )
    .await;
    assert_eq!(nameless.name(), None);
    assert!(!nameless.is_ready());
    assert_eq!(
        verdict(&nameless),
        ("Unknown".to_owned(), "NodeStatusNeverUpdated".to_owned())
    );

    teardown(store).await;
}
