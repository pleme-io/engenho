//! A VolumeSnapshot's data directory and its content are named by its UID.
//!
//! ★ THE DEFECT this pins. The snapshot controller derived its data
//! directory from `<snapshot_root>/<ns>-<name>` and its
//! `VolumeSnapshotContent` from `snapcontent-<ns>-<name>`. A name is
//! reusable and the join is not injective, so two different snapshots could
//! land on one directory and one content object — the second copy silently
//! overwriting the first, and a restore then serving the wrong bytes.
//!
//! Run against the real store, one tick at a time, because the thing under
//! test is what is WRITTEN: which directory was copied to, which content
//! object exists afterwards, and whether an earlier one survived.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use engenho_controllers::Controller;
use engenho_controllers::volume_snapshot::{
    FakeSnapshotEnv, SNAPSHOT_GROUP, SNAPSHOT_VERSION, VolumeSnapshotController,
};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};

const ROOT: &str = "/data/snapshots";

async fn boot(name: &str) -> Arc<StoreMesh> {
    let router = InProcessRouter::new();
    let cfg = default_config(name).unwrap();
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .unwrap(),
    );
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    store
}

async fn put(store: &StoreMesh, key: ResourceKey, value: Value) {
    store
        .propose(ResourceCommand::put(key, value, Reason::Operator))
        .await
        .unwrap();
}

async fn delete(store: &StoreMesh, key: ResourceKey) {
    store
        .propose(ResourceCommand::delete(key, Reason::Operator))
        .await
        .unwrap();
}

fn snapshot_key(namespace: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced(
        SNAPSHOT_GROUP,
        SNAPSHOT_VERSION,
        "VolumeSnapshot",
        namespace.to_string(),
        name.to_string(),
    )
}

fn content_key(name: &str) -> ResourceKey {
    ResourceKey::cluster_scoped(
        SNAPSHOT_GROUP,
        SNAPSHOT_VERSION,
        "VolumeSnapshotContent",
        name.to_string(),
    )
}

/// A bound PVC plus the local-path PV behind it, so a snapshot of that
/// claim has something to copy.
async fn source_volume(store: &StoreMesh, namespace: &str, claim: &str, host_path: &str) {
    let volume = ["pv-", namespace, "-", claim].concat();
    let claim_uid = ["uid-", namespace, "-", claim].concat();
    put(
        store,
        ResourceKey::namespaced(
            "",
            "v1",
            "PersistentVolumeClaim",
            namespace.to_string(),
            claim.to_string(),
        ),
        json!({"apiVersion": "v1", "kind": "PersistentVolumeClaim",
               "metadata": {"namespace": namespace, "name": claim, "uid": claim_uid},
               "spec": {"volumeName": volume}}),
    )
    .await;
    put(
        store,
        ResourceKey::cluster_scoped("", "v1", "PersistentVolume", volume.clone()),
        json!({"apiVersion": "v1", "kind": "PersistentVolume",
               "metadata": {"name": volume},
               "spec": {"hostPath": {"path": host_path}}}),
    )
    .await;
}

async fn declare_snapshot(store: &StoreMesh, namespace: &str, name: &str, uid: &str, claim: &str) {
    put(
        store,
        snapshot_key(namespace, name),
        json!({"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
               "metadata": {"namespace": namespace, "name": name, "uid": uid},
               "spec": {"source": {"persistentVolumeClaimName": claim}}}),
    )
    .await;
}

/// ★ THE REGRESSION. Delete a VolumeSnapshot and create another under the
/// same namespace and name. The new one gets its OWN directory and its OWN
/// content object, and the deleted one's content is left exactly as it was.
///
/// Under the name-derived scheme both incarnations landed on
/// `/data/snapshots/app-nightly` and `snapcontent-app-nightly`: the second
/// copy overwrote the first's data, and the Put overwrote its content.
#[tokio::test]
async fn a_recreated_snapshot_gets_its_own_directory_and_content() {
    let store = boot("snap-identity-recreate").await;
    source_volume(
        &store,
        "app",
        "data",
        "/data/local-path/pvc-uid-data_app_data",
    )
    .await;
    let env = Arc::new(FakeSnapshotEnv::default());
    let controller = VolumeSnapshotController::new(store.clone(), ROOT.to_string(), env.clone());

    declare_snapshot(&store, "app", "nightly", "uid-first", "data").await;
    controller.tick().await.unwrap();

    let first_dir = "/data/snapshots/snap-uid-first";
    assert_eq!(
        env.copies()
            .iter()
            .map(|(_, dst)| dst.clone())
            .collect::<Vec<_>>(),
        vec![first_dir.to_string()],
        "the first snapshot is copied to its uid's directory"
    );
    let first_content = store
        .get(&content_key("snapcontent-uid-first"))
        .await
        .expect("the content is named for the snapshot's uid");
    assert_eq!(first_content["status"]["snapshotHandle"], first_dir);
    assert_eq!(
        store.get(&snapshot_key("app", "nightly")).await.unwrap()["status"]["boundVolumeSnapshotContentName"],
        "snapcontent-uid-first"
    );

    // Deleted, then recreated under the SAME namespace and name.
    delete(&store, snapshot_key("app", "nightly")).await;
    declare_snapshot(&store, "app", "nightly", "uid-second", "data").await;
    controller.tick().await.unwrap();

    let second_dir = "/data/snapshots/snap-uid-second";
    assert_eq!(
        env.copies()
            .iter()
            .map(|(_, dst)| dst.clone())
            .collect::<Vec<_>>(),
        vec![first_dir.to_string(), second_dir.to_string()],
        "the recreated snapshot copies to a directory of its own"
    );
    let second_content = store
        .get(&content_key("snapcontent-uid-second"))
        .await
        .expect("and gets a content object of its own");
    assert_eq!(second_content["status"]["snapshotHandle"], second_dir);

    // The deleted incarnation's content is untouched — still pointing at
    // the directory holding ITS bytes, not the new snapshot's.
    assert_eq!(
        store.get(&content_key("snapcontent-uid-first")).await,
        Some(first_content),
        "the earlier content is left exactly as it was"
    );
}

/// Two LIVE snapshots whose namespace and name join to the same string.
/// `team-a`/`nightly` and `team`/`a-nightly` both rendered `team-a-nightly`,
/// so they shared one directory and one content object. Two uids are two
/// of each.
#[tokio::test]
async fn two_snapshots_whose_names_join_alike_do_not_share_a_directory() {
    let store = boot("snap-identity-collision").await;
    source_volume(&store, "team-a", "data", "/data/local-path/a").await;
    source_volume(&store, "team", "data", "/data/local-path/b").await;
    let env = Arc::new(FakeSnapshotEnv::default());
    let controller = VolumeSnapshotController::new(store.clone(), ROOT.to_string(), env.clone());

    declare_snapshot(&store, "team-a", "nightly", "uid-alpha", "data").await;
    declare_snapshot(&store, "team", "a-nightly", "uid-beta", "data").await;
    controller.tick().await.unwrap();

    let mut dirs: Vec<String> = env.copies().into_iter().map(|(_, dst)| dst).collect();
    dirs.sort();
    assert_eq!(
        dirs,
        vec![
            "/data/snapshots/snap-uid-alpha".to_string(),
            "/data/snapshots/snap-uid-beta".to_string(),
        ],
        "each snapshot copies to its own directory"
    );
    for (name, dir) in [
        ("snapcontent-uid-alpha", "/data/snapshots/snap-uid-alpha"),
        ("snapcontent-uid-beta", "/data/snapshots/snap-uid-beta"),
    ] {
        let content = store
            .get(&content_key(name))
            .await
            .unwrap_or_else(|| panic!("{name} exists"));
        assert_eq!(content["status"]["snapshotHandle"], dir);
    }
}

/// ★ NEGATIVE CONTROL. The uid becomes a path component, so a uid that is
/// not a lowercase DNS label has no directory: NOTHING is copied, no
/// content is written, and the snapshot is never reported ready — the
/// controller does not fall back to the name it used to derive from.
///
/// A malformed uid is the reachable case, not an absent one: the store
/// stamps a uid on any object created without one, so by the time a
/// snapshot reaches a controller the field is there. It is what is IN it
/// that has to be checked, and `../../etc` is exactly what must not reach
/// a directory the controller will later replace.
#[tokio::test]
async fn a_snapshot_whose_uid_is_not_a_path_component_is_not_copied() {
    let store = boot("snap-identity-bad-uid").await;
    source_volume(
        &store,
        "app",
        "data",
        "/data/local-path/pvc-uid-data_app_data",
    )
    .await;
    let env = Arc::new(FakeSnapshotEnv::default());
    let controller = VolumeSnapshotController::new(store.clone(), ROOT.to_string(), env.clone());

    declare_snapshot(&store, "app", "nightly", "../../etc", "data").await;
    let outcome = controller.tick().await.unwrap();

    assert!(env.copies().is_empty(), "{:?}", env.copies());
    assert_eq!(outcome.report.objects_skipped(), 1);
    assert_eq!(outcome.report.objects_changed(), 0);
    assert!(
        store
            .get(&snapshot_key("app", "nightly"))
            .await
            .unwrap()
            .get("status")
            .is_none(),
        "and it is never reported ready"
    );
}
