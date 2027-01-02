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

/// An `age` key and the recipient that seals to it.
fn holder(at: &Path, name: &str) -> (std::path::PathBuf, String) {
    use age::secrecy::ExposeSecret as _;
    let key = age::x25519::Identity::generate();
    let file = at.join(name);
    std::fs::write(&file, key.to_string().expose_secret()).unwrap();
    (file, key.to_public().to_string())
}

/// What is declared, as it is checked out of git.
fn declare(git: &Path, name: &str) {
    std::fs::create_dir_all(git).unwrap();
    let object = json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": name, "namespace": "default"},
        "data": {"k": "from git"},
    });
    std::fs::write(git.join([name, ".yaml"].concat()), object.to_string()).unwrap();
}

async fn until_held(store: &Arc<StoreMesh>, name: &str) {
    tokio::time::timeout(BOUND, async {
        while held(store, "ConfigMap", name).await != Some("from git".into()) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("what git declares");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_system_is_made_again_from_git_and_one_sealed_key() {
    let tmp = tempfile::tempdir().unwrap();
    let (first, second) = (tmp.path().join("first"), tmp.path().join("second"));
    let (far, git) = (tmp.path().join("far"), tmp.path().join("git"));
    std::fs::create_dir(&far).unwrap();
    declare(&git, "declared");
    let (ours, recipient) = holder(tmp.path(), "ours");
    let (strangers, _) = holder(tmp.path(), "strangers");
    let config = |data_dir: &Path, with: Option<&Path>| {
        let mut cfg = config(data_dir, &far);
        cfg.runtime.tls.enabled = true;
        cfg.runtime.node_manifests_dir = git.clone();
        cfg.runtime.store_keys_sealed_to = vec![engenho_config::KeyHolder {
            who: "ana".into(),
            recipient: recipient.clone(),
        }];
        cfg.runtime.store_keys_opened_with = with.map(Path::to_path_buf);
        cfg
    };

    let rt = Runtime::start(config(&first, None)).await.unwrap();
    let store = rt.store();
    until_held(&store, "declared").await;
    let wrote = write(&store, "Secret", "door", "dg==").await;
    let place = Directory(far.clone());
    tokio::time::timeout(BOUND, async {
        while copies(&place)
            .await
            .unwrap()
            .last()
            .is_none_or(|copy| copy.holds.revision < wrote)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a copy that holds what was written");
    let uid = store.get(&key("Secret", "door")).await.unwrap()["metadata"]["uid"].clone();
    let access = |data_dir: &Path| {
        ["ca.crt", "ca.key", "admin.token", "sa.key"]
            .map(|file| std::fs::read(data_dir.join("pki").join(file)).unwrap())
    };
    let had = access(&first);
    drop(store);
    rt.shutdown().await.unwrap();
    std::fs::remove_dir_all(&first).unwrap();
    declare(&git, "declared-later");

    for with in [None, Some(strangers.as_path())] {
        let refused = Runtime::start(config(&second, with)).await;
        assert!(
            matches!(refused, Err(RuntimeError::StoreCopy(_))),
            "{with:?}"
        );
        assert!(!second.join("store").exists(), "it began a system anyway");
        assert!(!second.join("pki").exists(), "it made keys of its own");
    }

    let rt = Runtime::start(config(&second, Some(&ours))).await.unwrap();
    let store = rt.store();
    assert_eq!(held(&store, "Secret", "door").await.unwrap(), "dg==");
    assert_eq!(
        store.get(&key("Secret", "door")).await.unwrap()["metadata"]["uid"],
        uid
    );
    until_held(&store, "declared").await;
    until_held(&store, "declared-later").await;
    assert!(access(&second) == had, "who had access before has it still");
    drop(store);
    rt.shutdown().await.unwrap();
}
