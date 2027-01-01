use std::time::Duration;

use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};
use serde_json::json;

const BOUND: Duration = Duration::from_secs(20);

fn map(name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "ConfigMap", "default", name)
}

async fn put(mesh: &StoreMesh, key: &ResourceKey, value: serde_json::Value) -> u64 {
    let put = ResourceCommand::put(key.clone(), value, Reason::Operator);
    mesh.propose(put).await.unwrap().revision
}

async fn uid(mesh: &StoreMesh, key: &ResourceKey) -> String {
    let held = mesh.get(key).await.unwrap();
    held["metadata"]["uid"].as_str().unwrap().to_owned()
}

/// The number and the uid of one object, before and after the system that
/// makes it says which one it is.
async fn made_by(founding_key: &str) -> [(u64, String); 2] {
    let mesh = StoreMesh::start(
        1,
        "in-process://1".into(),
        InProcessRouter::new(),
        default_config("uids").unwrap(),
    )
    .await
    .unwrap();
    mesh.initialize_if_fresh().await.unwrap();
    assert!(mesh.wait_for_leadership(BOUND).await);
    let (before, after) = (map("before"), map("after"));
    let first = put(&mesh, &before, json!({"data": {"k": "v"}})).await;
    let this = json!({"spec": {"foundingKey": founding_key, "type": "lab"}});
    put(&mesh, &ResourceKey::this_system(), this).await;
    let second = put(&mesh, &after, json!({"data": {"k": "v"}})).await;
    let old = uid(&mesh, &before).await;
    put(&mesh, &before, json!({"data": {"k": "w"}})).await;
    assert_eq!(uid(&mesh, &before).await, old, "what has a uid keeps it");
    let made = [(first, old), (second, uid(&mesh, &after).await)];
    mesh.terminate().await.unwrap();
    made
}

#[tokio::test(flavor = "multi_thread")]
async fn a_uid_names_the_system_that_made_it() {
    let (one, again, other) = (
        made_by("one").await,
        made_by("one").await,
        made_by("other").await,
    );
    assert_eq!(one, again, "one system makes the same of the same history");
    assert_eq!(one[0], other[0], "nobody had said which system it is");
    assert_eq!(one[1].0, other[1].0, "HARNESS: both made it at one number");
    assert_ne!(one[1].1, other[1].1);
}
