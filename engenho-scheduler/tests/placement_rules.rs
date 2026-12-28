mod common;

use common::{boot_store, bound_node, get_pod, put_node, teardown, tick, unschedulable_message};
use engenho_scheduler::RoundRobinStrategy;
use engenho_store::{
    ResourceKey, StoreMesh,
    command::{Reason, ResourceCommand},
};
use serde_json::{Value, json};

const HOST: &str = "kubernetes.io/hostname";
const ZONE: &str = "topology.kubernetes.io/zone";

async fn put_pod(store: &StoreMesh, name: &str, spec: Value) {
    let pod = json!({
        "kind": "Pod", "apiVersion": "v1",
        "metadata": { "name": name, "namespace": "default", "labels": { "app": "web" } },
        "spec": spec
    });
    let key = ResourceKey::namespaced("", "v1", "Pod", "default", name);
    let put = ResourceCommand::put(key, pod, Reason::Operator);
    store.propose(put).await.unwrap();
}

async fn nodes(store: &StoreMesh) {
    for (name, zone) in [("a", "z1"), ("b", "z1"), ("c", "z2")] {
        put_node(store, name, json!({ HOST: name, ZONE: zone }), json!([])).await;
    }
}

fn web() -> Value {
    json!({ "matchLabels": { "app": "web" } })
}

fn keeps_off(key: &str) -> Value {
    json!({ "affinity": { "podAntiAffinity": {
        "requiredDuringSchedulingIgnoredDuringExecution": [
            { "labelSelector": web(), "topologyKey": key }
        ]
    } } })
}

async fn message_of(store: &StoreMesh, name: &str) -> String {
    let pod = get_pod(store, name).await;
    unschedulable_message(&pod).unwrap_or_default().to_string()
}

#[tokio::test]
async fn a_rule_of_placement_is_obeyed_or_refused_and_never_ignored() {
    let store = boot_store().await;
    nodes(&store).await;

    // One tick places three that must not share a node, and says why not of
    // the fourth.
    for name in ["one", "two", "three", "four"] {
        put_pod(&store, name, keeps_off(HOST)).await;
    }
    let report = tick(&store, RoundRobinStrategy::new()).await;
    let mut on: Vec<&str> = report.bound.iter().map(|b| b.node_name()).collect();
    on.sort_unstable();
    assert_eq!(on, ["a", "b", "c"], "{report:?}");
    assert_eq!(report.unschedulable_written, 1);
    let left = ["one", "two", "three", "four"];
    let mut said = Vec::new();
    for name in left {
        said.extend(Some(message_of(&store, name).await).filter(|m| !m.is_empty()));
    }
    assert_eq!(
        said,
        ["0/3 nodes are available: 3 node(s) didn't match pod anti-affinity rules."]
    );

    let odd = json!({ "affinity": { "podAffinity": {
        "requiredDuringSchedulingIgnoredDuringExecution": [
            { "labelSelector": { "matchExpressions": [{ "key": "app", "operator": "Near" }] },
              "topologyKey": HOST }
        ]
    } } });
    let nowhere = json!({ "affinity": { "nodeAffinity": {
        "requiredDuringSchedulingIgnoredDuringExecution": { "nodeSelectorTerms": [
            { "matchExpressions": [{ "key": ZONE, "operator": "In", "values": ["z9"] }] }
        ] }
    } } });
    for (name, spec, why) in [
        ("odd", odd, "unreadable placement rule"),
        ("nowhere", nowhere, "node affinity"),
    ] {
        put_pod(&store, name, spec).await;
        let report = tick(&store, RoundRobinStrategy::new()).await;
        assert!(report.bound.is_empty(), "{name}: {report:?}");
        let said = message_of(&store, name).await;
        assert!(said.contains(why), "{name}: {said}");
    }
    teardown(store).await;
}

#[tokio::test]
async fn pods_that_spread_are_placed_evenly_in_one_tick() {
    let store = boot_store().await;
    nodes(&store).await;
    for name in ["one", "two", "three", "four"] {
        let spec = json!({ "topologySpreadConstraints": [
            { "maxSkew": 1, "topologyKey": ZONE, "whenUnsatisfiable": "DoNotSchedule",
              "labelSelector": web() }
        ] });
        put_pod(&store, name, spec).await;
    }
    let report = tick(&store, RoundRobinStrategy::new()).await;
    assert_eq!(report.bound.len(), 4, "{report:?}");
    let in_z2 = report.bound.iter().filter(|b| b.node_name() == "c").count();
    assert_eq!(in_z2, 2, "{report:?}");
    teardown(store).await;
}

#[tokio::test]
async fn what_a_pod_prefers_chooses_among_the_nodes_it_may_have() {
    let store = boot_store().await;
    nodes(&store).await;
    let soft = json!([{ "key": "spot", "effect": "PreferNoSchedule" }]);
    put_node(&store, "a", json!({ HOST: "a", ZONE: "z1" }), soft).await;
    let likes = |zone: &str| {
        json!({ "affinity": { "nodeAffinity": {
            "preferredDuringSchedulingIgnoredDuringExecution": [
                { "weight": 10, "preference": { "matchExpressions": [
                    { "key": ZONE, "operator": "In", "values": [zone] }
                ] } }
            ]
        } } })
    };
    put_pod(&store, "in-z2", likes("z2")).await;
    put_pod(&store, "in-z1", likes("z1")).await;
    put_pod(&store, "in-z9", likes("z9")).await;
    tick(&store, RoundRobinStrategy::new()).await;
    assert_eq!(bound_node(&get_pod(&store, "in-z2").await), Some("c"));
    assert_eq!(bound_node(&get_pod(&store, "in-z1").await), Some("b"));
    let anywhere = get_pod(&store, "in-z9").await;
    assert!(
        matches!(bound_node(&anywhere), Some("b" | "c")),
        "{anywhere}"
    );
    teardown(store).await;
}

#[tokio::test]
async fn a_gated_pod_waits_and_a_pod_of_another_scheduler_is_left_alone() {
    let store = boot_store().await;
    nodes(&store).await;
    put_pod(
        &store,
        "gated",
        json!({ "schedulingGates": [{ "name": "wait" }] }),
    )
    .await;
    put_pod(&store, "theirs", json!({ "schedulerName": "other" })).await;
    let report = tick(&store, RoundRobinStrategy::new()).await;
    assert!(report.bound.is_empty(), "{report:?}");
    assert_eq!(report.pending_pods, 1);
    let gated = get_pod(&store, "gated").await;
    assert_eq!(
        gated["status"]["conditions"][0]["reason"],
        "SchedulingGated"
    );
    let again = tick(&store, RoundRobinStrategy::new()).await;
    assert_eq!(again.unschedulable_written, 0, "{again:?}");

    put_pod(&store, "gated", json!({})).await;
    let report = tick(&store, RoundRobinStrategy::new()).await;
    assert_eq!(report.bound.len(), 1, "{report:?}");
    teardown(store).await;
}
