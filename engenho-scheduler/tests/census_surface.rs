//! The capacity-and-filter surface the census reads, exercised from OUTSIDE
//! the crate.
//!
//! `examples/ledger_headroom.rs` used to be the only out-of-crate consumer of
//! `NodeLedger::seed`/`headroom`, `holds_capacity`, `pod_requests`,
//! `FilterPlugin::check` and `admit`. It was deleted once
//! `engenho census --predicate node-overcommitted` (T1.5) and
//! `--predicate bound-pod-rejected` (T5.7) shipped the same verdicts as a
//! typed report. The census lives in `engenho-runtime`, so nothing inside
//! this crate would fail if that surface were narrowed to `pub(crate)` — the
//! breakage would land in a different crate, or in nothing at all until the
//! census next compiled.
//!
//! This test is that consumer. It is an integration test, so it links the
//! crate exactly as the census does, and it asserts the VERDICTS the example
//! printed (which node is overcommitted, which pod its own node would now
//! refuse), not the shape of the code that produces them.

use std::collections::BTreeMap;

use engenho_controllers::node_lease::lease_value;
use engenho_scheduler::{
    FilterPlugin, Headroom, NodeLedger, ObservedNode, Rejection, admit, holds_capacity,
    pod_requests,
};
use engenho_substrate::rollout::WouldRejectLedger;
use serde_json::{Value, json};

/// A would-reject ledger for a call site that is not what this file is
/// about. Every filter gate enforces, so nothing records into it here.
fn quiet_ledger() -> WouldRejectLedger {
    WouldRejectLedger::new(|_| {})
}

/// A Node as `kubectl get nodes -o json` serves it.
fn node(name: &str, cpu: &str, memory: &str) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": { "name": name },
        "spec": { "unschedulable": false },
        "status": {
            "capacity": { "cpu": cpu, "memory": memory },
            "allocatable": { "cpu": cpu, "memory": memory },
        }
    })
}

/// A Pod as `kubectl get pods -A -o json` serves it.
fn pod(name: &str, node_name: &str, phase: &str, cpu: &str, memory: &str) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": name, "namespace": "default" },
        "spec": {
            "nodeName": node_name,
            "containers": [{
                "name": "app",
                "resources": { "requests": { "cpu": cpu, "memory": memory } }
            }]
        },
        "status": { "phase": phase }
    })
}

fn rows(ledger: &NodeLedger) -> BTreeMap<&str, Headroom<'_>> {
    ledger.headroom().map(|row| (row.node, row)).collect()
}

/// The example's exit code in one assertion: the overcommitted node is the
/// one charged past its allocatable, and no other node is named with it.
#[test]
fn headroom_names_the_overcommitted_node_and_only_it() {
    let nodes = vec![node("roomy", "4", "8Gi"), node("packed", "1", "1Gi")];
    let pods = vec![
        pod("small", "roomy", "Running", "500m", "256Mi"),
        pod("big", "packed", "Running", "2", "2Gi"),
    ];

    let ledger = NodeLedger::seed(&nodes, &pods);
    let rows = rows(&ledger);

    let packed = rows["packed"];
    assert!(packed.is_overcommitted(), "packed: {packed}");
    assert_eq!(packed.cpu_milli, -1000, "1 cpu allocatable, 2 charged");
    assert!(packed.mem_milli < 0, "1Gi allocatable, 2Gi charged");

    let roomy = rows["roomy"];
    assert!(!roomy.is_overcommitted(), "roomy: {roomy}");
    assert_eq!(roomy.cpu_milli, 3500, "4 cpu allocatable, 500m charged");

    assert_eq!(
        rows.values().filter(|r| r.is_overcommitted()).count(),
        1,
        "exactly one node is overcommitted"
    );
}

/// A terminated pod's requests return to its node, so a node is not reported
/// overcommitted on capacity nothing holds any more.
#[test]
fn a_terminated_pod_releases_its_charge() {
    let nodes = vec![node("packed", "1", "1Gi")];
    let finished = pod("big", "packed", "Succeeded", "2", "2Gi");
    assert!(
        !holds_capacity(&finished).holds(),
        "a Succeeded pod holds nothing"
    );

    let pods = vec![finished];
    let ledger = NodeLedger::seed(&nodes, &pods);
    let row = rows(&ledger)["packed"];
    assert!(!row.is_overcommitted(), "packed: {row}");
    assert_eq!(row.cpu_milli, 1000, "the whole allocatable is free again");
}

/// The T5.7 verdict: every plugin judges a bound pod against its own node,
/// charged with every OTHER pod there. The crowded node refuses on
/// `Resources`; the roomy one admits.
#[test]
fn every_plugin_judges_a_bound_pod_against_its_own_node() {
    let now = engenho_types::time::now_rfc3339_utc();
    let packed = node("packed", "1", "1Gi");
    let roomy = node("roomy", "4", "8Gi");
    let neighbour = pod("neighbour", "packed", "Running", "900m", "512Mi");
    let subject = pod("subject", "packed", "Running", "500m", "256Mi");

    let req = pod_requests(&subject);
    assert_eq!(req.cpu_milli, 500, "requests read from the container");
    assert!(!req.unparseable);

    // Charged with the neighbour only: the subject is already placed, so
    // charging it again would refuse a pod that fits exactly.
    let others = vec![neighbour];
    let crowded = NodeLedger::seed(std::iter::once(&packed), &others);
    let observed =
        ObservedNode::project(packed.clone(), Some(&lease_value("packed", &now, 0)), &now);

    assert_eq!(
        FilterPlugin::Resources.check(&subject, &req, &observed, &crowded),
        Err(Rejection::InsufficientResources),
        "900m of 1 cpu is spoken for"
    );
    assert_eq!(
        admit(&subject, &req, &observed, &crowded, &quiet_ledger()).err(),
        Some(Rejection::InsufficientResources),
        "the whole filter stage refuses for the same reason"
    );

    // The same requests, on a node with room for them.
    let elsewhere = pod("subject", "roomy", "Running", "500m", "256Mi");
    let spacious = NodeLedger::seed(std::iter::once(&roomy), std::iter::empty());
    let observed = ObservedNode::project(roomy, Some(&lease_value("roomy", &now, 0)), &now);
    for plugin in FilterPlugin::ALL {
        assert_eq!(
            plugin.check(&elsewhere, &req, &observed, &spacious),
            Ok(()),
            "{plugin} refused a pod that fits a ready, untainted node"
        );
    }
    assert_eq!(
        admit(&elsewhere, &req, &observed, &spacious, &quiet_ledger())
            .expect("admitted")
            .name(),
        "roomy"
    );
}
