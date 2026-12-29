//! What a duty asks of a disk carries the number the duty was given with.
//!
//! Two sides hold it to that: the controller asks a majority whether its number
//! is still the newest before each call, and the driver refuses a number older
//! than one it was shown.

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::attach::{AttachRequest, VolumeAttacher};
use engenho_controllers::csi_provisioner::{CsiCreateRequest, CsiProvisioner};
use engenho_controllers::{Controller, FakeProvisionerEnv, PvBinderController};
use engenho_csi::client::CsiClient;
use engenho_csi::fence::Shown;
use engenho_csi::pb::DeleteVolumeRequest;
use engenho_csi::testdriver::{DriverCall, TestDriver};
use engenho_kubelet::csi_materializer::{DriverCsiProvisioner, DriverTable, RegisteredDriver};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::hold::{Under, under};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};
use serde_json::json;

const DRIVER: &str = "test.csi.engenho.io";
const DUTY: &str = "volumes";

async fn one_store() -> Arc<StoreMesh> {
    let config = default_config("nothing-outside").unwrap();
    let store = StoreMesh::start(1, "in-process://1".into(), InProcessRouter::new(), config);
    let store = Arc::new(store.await.unwrap());
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    store
}

/// Give the duty once more, and say what it is held under now.
async fn given(store: &StoreMesh) -> Under {
    let was = store.duty(DUTY).await;
    let order = Under::Order(store.leads_in().unwrap());
    let gives = store.give_duty(DUTY, was, Some("somebody"));
    assert!(under(order, gives).await.unwrap());
    Under::Duty {
        duty: DUTY.into(),
        number: store.duty(DUTY).await.unwrap().number,
    }
}

async fn dial(driver: &TestDriver) -> CsiClient {
    let socket = driver.driver_socket().display().to_string();
    CsiClient::dial(&socket).await.unwrap()
}

/// Every change a controller asks of a driver, one after the other.
async fn every_change(outside: &DriverCsiProvisioner) -> Vec<Result<(), String>> {
    let volume = CsiCreateRequest {
        driver: DRIVER.into(),
        name: "pvc-1".into(),
        capacity_bytes: 1,
        parameters: std::collections::BTreeMap::new(),
        multi_node: false,
    };
    let attach = AttachRequest {
        driver: DRIVER.into(),
        volume_handle: "disk-1".into(),
        node_id: "cloud-a".into(),
        ..AttachRequest::default()
    };
    vec![
        outside.create_volume(&volume).await.map(drop),
        outside.attach(&attach).await.map(drop),
        outside.detach(DRIVER, "disk-1", "cloud-a").await,
        outside.delete_volume(DRIVER, "disk-1").await,
    ]
}

#[tokio::test]
async fn a_leader_that_was_replaced_can_change_nothing_outside() {
    let store = one_store().await;
    let driver = TestDriver::start_default().await;
    let client = dial(&driver).await;
    let drivers = DriverTable::new();
    let registered = RegisteredDriver {
        client: client.clone(),
        stage_unstage: true,
        publish_unpublish: true,
        node_id: "cloud-a".into(),
    };
    drivers.insert(DRIVER, registered).await;
    let outside = DriverCsiProvisioner::new(drivers).held_in(store.clone());

    let old = given(&store).await;
    let new = given(&store).await;

    for refused in under(old.clone(), every_change(&outside)).await {
        let why = refused.unwrap_err();
        assert!(why.contains(DUTY), "{why}");
    }
    assert!(driver.calls().is_empty(), "the driver was not even asked");

    for done in under(new, every_change(&outside)).await {
        done.unwrap();
    }
    let done = driver.calls();
    assert_eq!(done.len(), 4, "{done:?}");

    // It was still the holder when it asked the majority, and slept since.
    let (duty, number) = old.shown();
    let late = client.showing(Shown::new(duty, number));
    let refused = late
        .delete_volume(DeleteVolumeRequest {
            volume_id: "disk-2".into(),
            ..DeleteVolumeRequest::default()
        })
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("somebody else"), "{refused}");
    assert_eq!(driver.calls(), done);
    assert!(!done.contains(&DriverCall::DeleteVolume("disk-2".into())));
    driver.stop().await;
}

#[tokio::test]
async fn a_replaced_holder_makes_no_directory_either() {
    let store = one_store().await;
    for (key, value) in [
        (
            ResourceKey::cluster_scoped("storage.k8s.io", "v1", "StorageClass", "local-path"),
            json!({
                "apiVersion": "storage.k8s.io/v1", "kind": "StorageClass",
                "metadata": { "name": "local-path" },
                "provisioner": "rancher.io/local-path", "volumeBindingMode": "Immediate",
            }),
        ),
        (
            ResourceKey::namespaced("", "v1", "PersistentVolumeClaim", "default", "data"),
            json!({
                "apiVersion": "v1", "kind": "PersistentVolumeClaim",
                "metadata": { "name": "data", "namespace": "default", "uid": "u-1" },
                "spec": {
                    "storageClassName": "local-path", "accessModes": ["ReadWriteOnce"],
                    "resources": { "requests": { "storage": "1Gi" } },
                },
            }),
        ),
    ] {
        let put = ResourceCommand::put(key, value, Reason::Operator);
        store.propose(put).await.unwrap();
    }
    let made = Arc::new(FakeProvisionerEnv::new());
    let binder =
        PvBinderController::with_env(store.clone(), None, "/data/local-path", made.clone());
    let old = given(&store).await;
    let new = given(&store).await;
    let _ = under(old, binder.tick()).await;
    assert!(made.ensured_dirs().is_empty());
    under(new, binder.tick()).await.unwrap();
    assert_eq!(made.ensured_dirs().len(), 1);
}
