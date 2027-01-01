//! What was stored before a rule and would be refused by it now.
//!
//! No upgrade takes away what is stored, so such an object stays and can be
//! changed. It is named instead: once in an event of its own, and whenever it
//! is asked for by `engenho census --predicate stored-would-reject`.

use std::time::Duration;

use engenho_apiserver::validation::{Violation, brought};
use engenho_controllers::event_recorder::{EventRecord, InvolvedObject, Reason as Told};
use engenho_store::command::{TxnCompare, TxnOp};
use engenho_store::{Reason, ResourceCommand, ResourceKey, StoreMesh};
use serde_json::Value;

const KINDS: [(&str, &str, &str); 13] = [
    ("", "v1", "Pod"),
    ("", "v1", "PodTemplate"),
    ("", "v1", "ReplicationController"),
    ("", "v1", "ConfigMap"),
    ("", "v1", "Secret"),
    ("", "v1", "Endpoints"),
    ("discovery.k8s.io", "v1", "EndpointSlice"),
    ("apps", "v1", "DaemonSet"),
    ("apps", "v1", "Deployment"),
    ("apps", "v1", "ReplicaSet"),
    ("apps", "v1", "StatefulSet"),
    ("batch", "v1", "CronJob"),
    ("batch", "v1", "Job"),
];

/// Whether engenho wrote it itself: what a Service leads to on this machine.
fn is_ours(object: &Value) -> bool {
    let owners = object["metadata"]["ownerReferences"].as_array();
    owners
        .into_iter()
        .flatten()
        .any(|owner| owner["kind"] == "Service" && owner["controller"] == true)
}

fn event(
    key: &ResourceKey,
    object: &Value,
    broken: &[Violation],
    now: &str,
) -> (ResourceKey, Value) {
    let said: Vec<String> = broken.iter().map(ToString::to_string).collect();
    let uid = object["metadata"]["uid"].as_str().unwrap_or_default();
    let record = EventRecord {
        involved: InvolvedObject {
            api_version: if key.group.is_empty() {
                key.version.clone()
            } else {
                [&key.group, "/", &key.version].concat()
            },
            kind: key.kind.clone(),
            namespace: key.namespace.clone(),
            name: key.name.clone(),
            uid: Some(uid.to_owned()),
        },
        reason: Told::WouldReject,
        message: [
            "it was stored before a rule that refuses it now, and stays: ",
            &said.join("; "),
        ]
        .concat(),
        component: "engenho".to_owned(),
        timestamp: now.to_owned(),
    };
    // Named by the object alone, so that whoever looks again finds it told.
    let name = [&key.name, ".held.", uid.get(..8).unwrap_or(uid)].concat();
    let mut value = record.to_value();
    value["metadata"]["name"] = Value::from(name.clone());
    let at = ResourceKey::namespaced(
        "",
        "v1",
        "Event",
        record.key().namespace.unwrap_or_default(),
        name,
    );
    (at, value)
}

/// Name each such object that no event names. How many were named.
pub(crate) async fn tell(store: &StoreMesh, now: &str) -> usize {
    let mut told = 0;
    for (group, version, kind) in KINDS {
        for (key, object) in store.list(group, version, kind, None).await {
            let broken = brought(group, kind, &object);
            if broken.is_empty() || is_ours(&object) {
                continue;
            }
            let (at, value) = event(&key, &object, &broken, now);
            let once = ResourceCommand::Txn {
                compares: vec![TxnCompare::NotExists { key: at.clone() }],
                success: vec![TxnOp::Put { key: at, value }],
                failure: Vec::new(),
                reason: Reason::Controller,
            };
            match store.propose(once).await {
                Ok(done) if engenho_controllers::Effect::of(done.op).landed() => {
                    tracing::warn!(object = %key.label(), broken = ?broken, "stored before a rule that refuses it now");
                    told += 1;
                }
                Ok(_) => {}
                Err(why) => tracing::debug!(object = %key.label(), %why, "not told"),
            }
        }
    }
    told
}

/// Tell once, by whoever leads when the system has settled.
pub(crate) async fn tell_when_settled(store: std::sync::Weak<StoreMesh>) {
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;
        let Some(store) = store.upgrade() else {
            return;
        };
        if store.is_leader().await {
            tell(&store, &engenho_types::time::now_rfc3339_utc()).await;
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn what_was_stored_before_its_rule_stays_and_is_named_once() {
        let (store, _state, _dir) =
            crate::apply_router::harness::router("held-values", "token").await;
        let at = |kind: &str, name: &str| ResourceKey::namespaced("", "v1", kind, "default", name);
        let pod = |volume: &str| json!({"spec": {"volumes": [{"name": volume}]}});
        let loops = json!({"subsets": [{"addresses": [{"ip": "127.0.0.1"}]}]});
        let mut ours = loops.clone();
        ours["metadata"] = json!({"ownerReferences": [{"kind": "Service", "controller": true}]});
        for (key, value) in [
            (at("Pod", "bad"), pod("../x")),
            (at("Pod", "good"), pod("x")),
            (at("Endpoints", "written"), loops),
            (at("Endpoints", "ours"), ours),
        ] {
            let put = ResourceCommand::put(key, value, Reason::Operator);
            store.propose(put).await.unwrap();
        }
        assert_eq!(tell(&store, "2026-12-30T00:00:00Z").await, 2);
        assert_eq!(tell(&store, "2026-12-31T00:00:00Z").await, 0, "once");
        let events = store.list("", "v1", "Event", Some("default")).await;
        let mut named: Vec<&str> = events
            .iter()
            .filter_map(|(_, e)| e["involvedObject"]["name"].as_str())
            .collect();
        named.sort_unstable();
        assert_eq!(named, ["bad", "written"]);
        assert!(events.iter().all(|(_, e)| e["type"] == "Warning"));
        assert!(store.get(&at("Pod", "bad")).await.is_some());
    }
}
