#![cfg(target_os = "linux")]
//! What a node that says nothing about its store writes for one change.
//!
//! The only test of its binary: what a process wrote is counted for all of it.

mod support;

use std::path::Path;

use engenho_config::{EngenhoConfig, KubeletBackendKind, StoreShape};
use engenho_runtime::Runtime;
use engenho_store::{Reason, ResourceCommand, ResourceKey};
use serde_json::json;
use shikumi::TieredConfig;

const HELD: usize = 2000;
const CHANGES: usize = 128;

fn config(data_dir: &Path) -> EngenhoConfig {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.kubelet_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = "127.0.0.1:0".into();
    support::place(&mut cfg, data_dir);
    cfg.runtime.durable = true;
    cfg.runtime.node_name = "node-A".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.tls.enabled = false;
    cfg
}

fn put(i: usize, round: usize) -> ResourceCommand {
    let name = format!("held-{i:05}");
    ResourceCommand::put(
        ResourceKey::namespaced("", "v1", "ConfigMap", "default", &name),
        json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": name, "namespace": "default"},
            "data": {"round": round.to_string(), "much": "x".repeat(4096)},
        }),
        Reason::Operator,
    )
}

fn written() -> u64 {
    let io = std::fs::read_to_string("/proc/self/io").unwrap();
    let line = io.lines().find(|l| l.starts_with("wchar:")).unwrap();
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// Bytes written for `CHANGES` changes and a clean stop, with `HELD` objects
/// of 4 KiB in the store.
async fn for_the_changes(shape: Option<StoreShape>) -> u64 {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    if let Some(shape) = shape {
        cfg.runtime.store_shape = shape;
    }
    let node = Runtime::start(cfg).await.unwrap();
    let store = node.store();
    for i in 0..HELD {
        store.propose(put(i, 0)).await.unwrap();
    }
    store.flush().await.unwrap();
    let before = written();
    for i in 0..CHANGES {
        store.propose(put(i, 1)).await.unwrap();
    }
    drop(store);
    node.shutdown().await.unwrap();
    written() - before
}

#[tokio::test(flavor = "multi_thread")]
async fn one_change_writes_one_change_to_disk() {
    let whole = u64::try_from(HELD * 4096).unwrap();
    let image = for_the_changes(Some(StoreShape::Image)).await;
    assert!(
        image > whole,
        "HARNESS: a store that is one image writes all of it again, or this proves nothing: {image}"
    );
    let said_nothing = for_the_changes(None).await;
    assert!(
        said_nothing < whole / 2,
        "{CHANGES} changes of 4 KiB wrote {said_nothing} bytes beside {whole} that did not change"
    );
}
