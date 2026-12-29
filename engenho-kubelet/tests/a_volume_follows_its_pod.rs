//! A disk is at one machine at a time, and goes where its pod goes.
//!
//! Two machines with a real driver each, one store, and the controller that
//! attaches. The pods are written into the store as a scheduler would.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::Controller;
use engenho_controllers::attach::{AttachController, MOUNTED, attachment};
use engenho_controllers::event_recorder::{CollectingEventSink, Reason as EventReason};
use engenho_csi::testdriver::{DriverCall, DriverConfig, TestDriver};
use engenho_kubelet::csi_materializer::{
    CsiRegistrarController, CsiVolumeMaterializer, DriverCsiProvisioner, DriverTable,
};
use engenho_kubelet::pod_volume::{
    CsiPublishRequest, FakeVolumeMaterializer, VolumeMaterializer, VolumeResolveError,
};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};
use serde_json::{Value, json};
use tempfile::TempDir;

const DRIVER: &str = "test.csi.engenho.io";
const DISK: &str = "disk-1";

struct Machine {
    name: &'static str,
    driver: TestDriver,
    drivers: DriverTable,
    root: TempDir,
    volumes: CsiVolumeMaterializer,
}

struct System {
    store: Arc<StoreMesh>,
    events: Arc<CollectingEventSink>,
    a: Machine,
    b: Machine,
}

fn volumes_of(
    store: &Arc<StoreMesh>,
    drivers: &DriverTable,
    root: &Path,
    name: &str,
) -> CsiVolumeMaterializer {
    let base = Arc::new(FakeVolumeMaterializer::new());
    CsiVolumeMaterializer::new(base, drivers.clone(), root).at_node(store.clone(), name)
}

impl Machine {
    async fn start(store: &Arc<StoreMesh>, name: &'static str) -> Self {
        let driver = TestDriver::start(DriverConfig {
            node_id: ["cloud-", name].concat(),
            ..DriverConfig::default()
        })
        .await;
        let root = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(driver.dir(), root.path().join("plugins_registry")).unwrap();
        put(
            store,
            ResourceKey::cluster_scoped("", "v1", "Node", name),
            json!({ "apiVersion": "v1", "kind": "Node", "metadata": { "name": name } }),
        )
        .await;
        let drivers = DriverTable::new();
        CsiRegistrarController::new(root.path(), drivers.clone())
            .at_node(store.clone(), name)
            .tick()
            .await
            .unwrap();
        assert_eq!(drivers.names().await, [DRIVER]);
        let volumes = volumes_of(store, &drivers, root.path(), name);
        Self {
            name,
            driver,
            drivers,
            root,
            volumes,
        }
    }

    async fn mount(&self, pod: &str) -> Result<(), VolumeResolveError> {
        let disk = CsiPublishRequest {
            driver: DRIVER.into(),
            volume_handle: DISK.into(),
            ..CsiPublishRequest::default()
        };
        self.volumes
            .publish_csi("default", pod, pod, "data", &disk)
            .await
            .map(|_| ())
    }

    async fn unmount(&self, pod: &str) {
        self.volumes
            .unpublish_csi("default", pod, pod, "data")
            .await
            .unwrap();
    }

    fn count(&self, is: impl Fn(&DriverCall) -> bool) -> usize {
        self.driver.calls().iter().filter(|call| is(call)).count()
    }
}

async fn put(store: &StoreMesh, key: ResourceKey, value: Value) {
    store
        .propose(ResourceCommand::put(key, value, Reason::Operator))
        .await
        .unwrap();
}

fn pod(name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", name)
}

impl System {
    async fn start() -> Self {
        let config = default_config("volume-follows").unwrap();
        let store = StoreMesh::start(1, "in-process://1".into(), InProcessRouter::new(), config);
        let store = Arc::new(store.await.unwrap());
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        put(
            &store,
            ResourceKey::cluster_scoped("", "v1", "PersistentVolume", "pv-1"),
            json!({
                "apiVersion": "v1", "kind": "PersistentVolume", "metadata": { "name": "pv-1" },
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "csi": { "driver": DRIVER, "volumeHandle": DISK },
                },
            }),
        )
        .await;
        put(
            &store,
            ResourceKey::namespaced("", "v1", "PersistentVolumeClaim", "default", "data"),
            json!({
                "apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": { "name": "data" },
                "spec": { "volumeName": "pv-1" }, "status": { "phase": "Bound" },
            }),
        )
        .await;
        Self {
            a: Machine::start(&store, "a").await,
            b: Machine::start(&store, "b").await,
            events: Arc::new(CollectingEventSink::new()),
            store,
        }
    }

    fn attacher(&self) -> AttachController {
        let calls = Arc::new(DriverCsiProvisioner::new(self.a.drivers.clone()));
        AttachController::new(self.store.clone(), calls).with_event_sink(self.events.clone())
    }

    async fn place(&self, name: &str, at: &Machine) {
        let value = json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": { "name": name, "namespace": "default", "uid": name },
            "spec": { "nodeName": at.name, "volumes": [
                { "name": "data", "persistentVolumeClaim": { "claimName": "data" } }
            ]},
        });
        put(&self.store, pod(name), value).await;
    }

    /// As the machine of the pod does once the pod has stopped.
    async fn remove(&self, name: &str) {
        self.store
            .propose(ResourceCommand::delete_now(
                pod(name),
                None,
                Reason::Controller,
            ))
            .await
            .unwrap();
    }

    async fn settle(&self, attacher: &AttachController) {
        for _ in 0..6 {
            attacher.tick().await.unwrap();
        }
    }

    async fn at(&self, machine: &Machine) -> Option<Value> {
        self.store
            .get(&attachment(DRIVER, DISK, machine.name))
            .await
    }

    /// What the cloud was asked, in order.
    fn asked(&self) -> Vec<DriverCall> {
        let mut calls = self.a.driver.calls();
        calls.retain(|call| {
            matches!(
                call,
                DriverCall::ControllerPublish(..) | DriverCall::ControllerUnpublish(..)
            )
        });
        calls
    }

    async fn stop(self) {
        self.a.driver.stop().await;
        self.b.driver.stop().await;
    }
}

fn attached(to: &str) -> DriverCall {
    DriverCall::ControllerPublish(DISK.into(), to.into())
}

fn detached(from: &str) -> DriverCall {
    DriverCall::ControllerUnpublish(DISK.into(), from.into())
}

#[tokio::test]
async fn a_volume_follows_its_pod_to_another_machine() {
    let system = System::start().await;
    let attacher = system.attacher();
    let (a, b) = (&system.a, &system.b);

    system.place("first", a).await;
    let early = a.mount("first").await.unwrap_err();
    assert_eq!(early.pending_reason(), "VolumeNotAttached");
    let touched = |call: &DriverCall| {
        matches!(
            call,
            DriverCall::NodeStage(..) | DriverCall::NodePublish(..)
        )
    };
    assert_eq!(a.count(touched), 0, "nothing is mounted before");

    system.settle(&attacher).await;
    a.mount("first").await.unwrap();
    let here = system.at(a).await.unwrap();
    assert_eq!(
        here["status"]["attachmentMetadata"]["devicePath"],
        "/dev/test0"
    );
    assert!(here["metadata"]["annotations"][MOUNTED].is_string());

    system.place("second", b).await;
    system.settle(&attacher).await;
    assert!(system.at(b).await.is_none(), "one machine at a time");
    assert!(b.mount("second").await.is_err());
    let why = system.events.drain();
    assert!(
        why.iter()
            .any(|event| event.reason == EventReason::FailedAttachVolume
                && event.involved.name == "second"),
        "{why:?}"
    );

    system.remove("first").await;
    system.settle(&attacher).await;
    assert_eq!(system.asked(), [attached("cloud-a")], "it is still mounted");

    a.unmount("first").await;
    system.settle(&attacher).await;
    assert!(system.at(a).await.is_none());
    assert_eq!(
        system.asked(),
        [
            attached("cloud-a"),
            detached("cloud-a"),
            attached("cloud-b")
        ]
    );
    b.mount("second").await.unwrap();
    system.stop().await;
}

#[tokio::test]
async fn a_volume_stays_while_one_pod_of_two_here_still_has_it() {
    let system = System::start().await;
    let attacher = system.attacher();
    let a = &system.a;
    for name in ["first", "second"] {
        system.place(name, a).await;
        system.settle(&attacher).await;
        a.mount(name).await.unwrap();
    }
    a.unmount("first").await;
    let here = system.at(a).await.unwrap();
    assert!(here["metadata"]["annotations"][MOUNTED].is_string());
    let unstaged = |call: &DriverCall| matches!(call, DriverCall::NodeUnstage(..));
    assert_eq!(a.count(unstaged), 0);

    a.unmount("second").await;
    let here = system.at(a).await.unwrap();
    assert!(here["metadata"]["annotations"][MOUNTED].is_null());
    assert_eq!(a.count(unstaged), 1);
    system.stop().await;
}

/// The process that mounted a volume is gone, and so is the pod.
#[tokio::test]
async fn a_restarted_machine_lets_go_what_it_had_mounted_before() {
    let system = System::start().await;
    let attacher = system.attacher();
    let a = &system.a;
    system.place("first", a).await;
    system.settle(&attacher).await;
    a.mount("first").await.unwrap();

    let none_yet = DriverTable::new();
    let again = volumes_of(&system.store, &none_yet, a.root.path(), a.name);
    let here = ["first".to_owned()].into();
    again.unpublish_all_but(&here).await;
    let unpublished = |call: &DriverCall| matches!(call, DriverCall::NodeUnpublish(..));
    assert_eq!(a.count(unpublished), 0, "the pod is still here");

    system.remove("first").await;
    let nobody = std::collections::BTreeSet::new();
    again.unpublish_all_but(&nobody).await;
    assert!(system.at(a).await.unwrap()["metadata"]["annotations"][MOUNTED].is_string());

    let driver = a.drivers.get(DRIVER).await.unwrap();
    none_yet.insert(DRIVER, driver).await;
    again.unpublish_all_but(&nobody).await;
    assert_eq!(a.count(unpublished), 1);
    system.settle(&attacher).await;
    assert!(system.at(a).await.is_none());

    let third = volumes_of(&system.store, &a.drivers, a.root.path(), a.name);
    third.unpublish_all_but(&nobody).await;
    assert_eq!(a.count(unpublished), 1, "it is undone once");
    system.stop().await;
}

/// A machine that is off cannot say that it let go.
#[tokio::test]
async fn a_volume_is_taken_from_a_machine_a_person_says_is_off() {
    let system = System::start().await;
    let attacher = system.attacher();
    system.place("first", &system.a).await;
    system.settle(&attacher).await;
    system.a.mount("first").await.unwrap();
    system.remove("first").await;
    system.settle(&attacher).await;
    assert!(system.at(&system.a).await.is_some());

    let taint = json!({ "spec": { "taints": [
        { "key": "node.kubernetes.io/out-of-service", "effect": "NoExecute" }
    ]}});
    let node = ResourceKey::cluster_scoped("", "v1", "Node", "a");
    let said = ResourceCommand::patch(node, taint, Reason::Operator);
    system.store.propose(said).await.unwrap();
    system.settle(&attacher).await;
    assert!(system.at(&system.a).await.is_none());
    assert_eq!(system.asked(), [attached("cloud-a"), detached("cloud-a")]);
    system.stop().await;
}

#[tokio::test]
async fn a_volume_is_taken_from_a_machine_that_says_nothing_for_too_long() {
    let system = System::start().await;
    let attacher = system.attacher().letting_go_within(Duration::ZERO);
    system.place("first", &system.a).await;
    system.settle(&attacher).await;
    system.a.mount("first").await.unwrap();
    system.settle(&attacher).await;
    assert!(system.at(&system.a).await.is_some(), "its pod is there");
    system.remove("first").await;
    system.settle(&attacher).await;
    assert!(system.at(&system.a).await.is_none());
    system.stop().await;
}
