use std::path::Path;
use std::time::Duration;

use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{
    InProcessRouter, ResourceKey, Room, RoomKept, StoreError, StoreMesh, StoreOptions,
    default_config,
};
use serde_json::{Value, json};

async fn open(dir: &Path, room: RoomKept) -> StoreMesh {
    let options = StoreOptions {
        room,
        ..StoreOptions::default()
    };
    let config = default_config("store-room").unwrap();
    let at = "in-process://1".to_string();
    let mesh = StoreMesh::start_durable_with(1, at, InProcessRouter::new(), config, dir, options)
        .await
        .unwrap();
    mesh.initialize_if_fresh().await.unwrap();
    assert!(mesh.wait_for_leadership(Duration::from_secs(30)).await);
    mesh
}

fn key(name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", name)
}

fn put(name: &str, value: Value) -> ResourceCommand {
    ResourceCommand::put(key(name), value, Reason::Operator)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_store_refuses_new_work_and_still_lets_things_go() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("store");
    let mesh = open(&dir, RoomKept::default()).await;
    assert!(matches!(mesh.room(), Room::Enough { free: Some(_) }));
    for name in ["kept", "going"] {
        let made = put(name, json!({ "spec": { "node": "a" } }));
        mesh.propose(made).await.unwrap();
    }
    mesh.terminate().await.unwrap();

    let nearly = RoomKept {
        keep_free: 0,
        warn_free: u64::MAX,
    };
    let mesh = open(&dir, nearly).await;
    assert!(matches!(mesh.room(), Room::Low { .. }), "a person is told");
    mesh.propose(put("last", json!({}))).await.unwrap();
    mesh.terminate().await.unwrap();

    let full = RoomKept {
        keep_free: u64::MAX,
        warn_free: u64::MAX,
    };
    let mesh = open(&dir, full).await;
    let long = "x".repeat(4096);
    for new in [
        put("new", json!({})),
        put("kept", json!({ "spec": { "node": long } })),
    ] {
        let refused = mesh.propose(new).await;
        assert!(
            matches!(refused, Err(StoreError::Full { .. })),
            "{refused:?}"
        );
    }
    let said = put(
        "kept",
        json!({ "spec": { "node": "b" }, "status": { "seen": long } }),
    );
    mesh.propose(said.clone()).await.unwrap();
    mesh.propose(ResourceCommand::delete(key("going"), Reason::Operator))
        .await
        .unwrap();
    assert!(mesh.get(&key("going")).await.is_none());
    assert!(mesh.get(&key("new")).await.is_none());
    let held = mesh.get(&key("kept")).await.unwrap();
    assert_eq!(held["spec"]["node"], "b");
    assert_eq!(held["status"]["seen"], long);
    mesh.terminate().await.unwrap();

    let mesh = open(&dir, RoomKept::default()).await;
    mesh.propose(put("new", json!({}))).await.unwrap();
    mesh.terminate().await.unwrap();
}
