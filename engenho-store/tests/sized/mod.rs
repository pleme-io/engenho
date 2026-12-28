use std::time::{Duration, Instant};

use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{ResourceKey, StoreMesh, StoreShape};
use futures::StreamExt;
use serde_json::json;

const SHAPE: &str = "ENGENHO_STORE_SHAPE";
const WRITERS: usize = 64;

pub fn key(i: usize) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", format!("pod-{i:07}"))
}

pub fn pod(i: usize, round: usize) -> serde_json::Value {
    let env: Vec<_> = (0..12)
        .map(|n| json!({ "name": format!("SETTING_{n}"), "value": format!("value-{i}-{n}") }))
        .collect();
    json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": format!("pod-{i:07}"),
            "namespace": "default",
            "labels": { "app": format!("app-{}", i % 100), "round": round.to_string() },
            "annotations": { "example.com/checksum": format!("{:064x}", i.wrapping_mul(0x9e37_79b9)) }
        },
        "spec": {
            "nodeName": format!("node-{}", i % 50),
            "containers": [{
                "name": "main",
                "image": format!("registry.example.com/team/app-{}:v1.{}", i % 100, i % 17),
                "env": env,
                "resources": {
                    "requests": { "cpu": "100m", "memory": "128Mi" },
                    "limits": { "cpu": "500m", "memory": "256Mi" }
                }
            }]
        },
        "status": {
            "phase": "Running",
            "podIP": format!("10.{}.{}.{}", i / 65536 % 256, i / 256 % 256, i % 256),
            "conditions": [
                { "type": "Ready", "status": "True", "lastTransitionTime": "2026-01-01T00:00:00Z" },
                { "type": "PodScheduled", "status": "True", "lastTransitionTime": "2026-01-01T00:00:00Z" }
            ]
        }
    })
}

pub async fn put(store: &StoreMesh, i: usize, round: usize) -> Duration {
    let command = ResourceCommand::Put {
        key: key(i),
        value: pod(i, round),
        expected: None,
        reason: Reason::Operator,
    };
    let started = Instant::now();
    store.propose(command).await.unwrap();
    started.elapsed()
}

pub async fn put_many(
    store: &StoreMesh,
    ids: impl Iterator<Item = usize>,
    round: usize,
) -> Duration {
    let started = Instant::now();
    futures::stream::iter(ids)
        .for_each_concurrent(WRITERS, |i| async move {
            put(store, i, round).await;
        })
        .await;
    started.elapsed()
}

pub fn shape() -> (String, StoreShape) {
    let asked = std::env::var(SHAPE).unwrap_or_else(|_| "image".into());
    let shape = match asked.as_str() {
        "image" => StoreShape::Image,
        "records" => StoreShape::Records,
        other => panic!("{SHAPE} is image or records, not {other}"),
    };
    (asked, shape)
}

pub fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}
