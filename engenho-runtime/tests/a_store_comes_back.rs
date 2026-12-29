mod support;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use engenho_config::{EngenhoConfig, KubeletBackendKind};
use engenho_runtime::{Runtime, RuntimeError};
use engenho_store::copies::{Directory, copies};
use engenho_store::{Reason, ResourceCommand, ResourceKey, Revision, StoreMesh};
use serde_json::{Value, json};
use shikumi::TieredConfig;

const BOUND: Duration = Duration::from_secs(60);

fn config(data_dir: &Path, far: &Path) -> EngenhoConfig {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.cluster.name = "engenho-comes-back".into();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.kubelet_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = "127.0.0.1:0".into();
    support::place(&mut cfg, data_dir);
    cfg.runtime.durable = true;
    cfg.runtime.node_name = "node-A".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 5;
    cfg.runtime.tls.enabled = false;
    cfg.runtime.store_copies_to = Some(far.to_path_buf());
    cfg.runtime.store_copy_every_seconds = 1;
    cfg.runtime.store_copies_kept = 3;
    cfg
}

fn key(kind: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", kind, "default", name)
}

async fn write(store: &StoreMesh, kind: &str, name: &str, value: &str) -> Revision {
    let body = json!({
        "apiVersion": "v1", "kind": kind,
        "metadata": {"name": name, "namespace": "default"},
        "data": {"k": value},
    });
    let put = ResourceCommand::put(key(kind, name), body, Reason::Operator);
    Revision(store.propose(put).await.unwrap().revision)
}

async fn held(store: &Arc<StoreMesh>, kind: &str, name: &str) -> Option<Value> {
    Some(store.get(&key(kind, name)).await?["data"]["k"].clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_comes_back_from_its_copy_outside_the_system() {
    let tmp = tempfile::tempdir().unwrap();
    let (first, second) = (tmp.path().join("first"), tmp.path().join("second"));
    let far = tmp.path().join("far");
    let early = Runtime::start(config(&first, &far)).await;
    assert!(matches!(early, Err(RuntimeError::StoreCopy(_))));
    assert!(!first.join("store").exists(), "it began a system anyway");
    std::fs::create_dir(&far).unwrap();

    let rt = Runtime::start(config(&first, &far)).await.unwrap();
    let store = rt.store();
    write(&store, "ConfigMap", "kept", "here").await;
    let wrote = write(&store, "Secret", "door", "dg==").await;
    let place = Directory(far.clone());
    tokio::time::timeout(BOUND, async {
        loop {
            let taken = copies(&place).await.unwrap();
            assert!(taken.len() <= 4, "{}", taken.len());
            if taken
                .last()
                .is_some_and(|copy| copy.holds.revision >= wrote)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a copy that holds what was written");
    let last = store.current_revision().await;
    drop(store);
    rt.shutdown().await.unwrap();

    std::fs::create_dir_all(&second).unwrap();
    std::fs::rename(first.join("store.keys"), second.join("store.keys")).unwrap();
    std::fs::remove_dir_all(&first).unwrap();

    for _ in 0..2 {
        let rt = Runtime::start(config(&second, &far)).await.unwrap();
        let store = rt.store();
        assert_eq!(held(&store, "ConfigMap", "kept").await.unwrap(), "here");
        assert_eq!(held(&store, "Secret", "door").await.unwrap(), "dg==");
        assert!(write(&store, "ConfigMap", "more", "x").await > last);
        drop(store);
        rt.shutdown().await.unwrap();
    }
}
