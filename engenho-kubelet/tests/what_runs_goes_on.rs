//! A daemon that starts again has no record of what it runs. What its spec
//! lacks by then holds back a container that starts, not one that runs.

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::Controller;
use engenho_kubelet::{
    ExecOutcome, FakeBackend, FakeVolumeMaterializer, Kubelet, Readoption, backend::FakeEvent,
};
use engenho_store::{
    InProcessRouter, ResourceKey, StoreMesh,
    command::{Reason, ResourceCommand},
    default_config,
};
use serde_json::{Value, json};

struct Machine {
    store: Arc<StoreMesh>,
    backend: Arc<FakeBackend>,
    kubelet: Kubelet,
}

fn at(kind: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", kind, "default", name)
}

async fn empty_store() -> Arc<StoreMesh> {
    let config = default_config("what-runs").unwrap();
    let router = InProcessRouter::new();
    let store = StoreMesh::start(1, "in-process://1".into(), router, config);
    let store = Arc::new(store.await.unwrap());
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    store
}

fn kubelet_over(store: &Arc<StoreMesh>, backend: &Arc<FakeBackend>) -> Kubelet {
    Kubelet::new(store.clone(), backend.clone(), "node-A")
        .with_volume_materializer(Arc::new(FakeVolumeMaterializer::new()))
}

impl Machine {
    /// One that runs the pod `spec`.
    async fn running(spec: Value) -> Self {
        let store = empty_store().await;
        let backend = Arc::new(FakeBackend::new().with_readoption(Readoption::AdoptsRunning));
        let kubelet = kubelet_over(&store, &backend);
        let machine = Self {
            store,
            backend,
            kubelet,
        };
        let mut spec = spec;
        spec["nodeName"] = json!("node-A");
        machine.put(at("Pod", "web"), json!({ "spec": spec })).await;
        for _ in 0..4 {
            machine.kubelet.tick().await.unwrap();
        }
        assert_eq!(machine.phase().await, "Running", "control");
        machine
    }

    async fn put(&self, key: ResourceKey, value: Value) {
        let put = ResourceCommand::put(key, value, Reason::Operator);
        self.store.propose(put).await.unwrap();
    }

    async fn change(&self, change: impl FnOnce(&mut Value)) {
        let mut pod = self.pod().await;
        change(&mut pod);
        self.put(at("Pod", "web"), pod).await;
    }

    /// A new daemon over the same containers, which looks three times.
    async fn starts_again(&mut self) {
        self.kubelet = kubelet_over(&self.store, &self.backend);
        self.looks().await;
    }

    async fn looks(&self) {
        for _ in 0..3 {
            self.kubelet.tick().await.unwrap();
        }
    }

    async fn pod(&self) -> Value {
        self.store.get(&at("Pod", "web")).await.unwrap()
    }

    async fn phase(&self) -> String {
        let pod = self.pod().await;
        pod["status"]["phase"].as_str().unwrap_or("none").to_owned()
    }

    async fn container(&self) -> Value {
        self.pod().await["status"]["containerStatuses"][0].clone()
    }

    async fn starts(&self) -> usize {
        let events = self.backend.events().await;
        let starts = events.iter().filter(|e| matches!(e, FakeEvent::Start(_)));
        starts.count()
    }

    /// The one container that runs.
    async fn runs(&self) -> String {
        let all = self.backend.containers().await;
        let running = all.into_iter().filter(|(_, status)| status.is_running());
        let ids: Vec<String> = running.map(|(id, _)| id).collect();
        assert_eq!(ids.len(), 1);
        ids[0].clone()
    }

    async fn stopped(&self) -> bool {
        let events = self.backend.events().await;
        events.iter().any(|e| matches!(e, FakeEvent::Stop(_)))
    }

    async fn ends(self) {
        drop(self.kubelet);
        Arc::try_unwrap(self.store)
            .map_err(|_| "somebody still holds the store")
            .unwrap()
            .terminate()
            .await
            .unwrap();
    }
}

fn plain() -> Value {
    json!({ "containers": [{ "name": "main", "image": "img" }] })
}

fn names_a_map_that_is_gone(pod: &mut Value) {
    pod["spec"]["volumes"] = json!([{ "name": "v", "configMap": { "name": "gone" } }]);
    pod["spec"]["containers"][0]["volumeMounts"] = json!([{ "name": "v", "mountPath": "/v" }]);
}

#[tokio::test]
async fn a_pod_that_runs_goes_on_whatever_its_spec_lacks_by_then() {
    let nothing: fn(&mut Value) = |_| {};
    let probe: fn(&mut Value) = |pod| {
        pod["spec"]["containers"][0]["livenessProbe"] = json!({ "exec": { "command": [] } });
    };
    let mount: fn(&mut Value) = |pod| {
        pod["spec"]["containers"][0]["volumeMounts"] = json!([{ "name": "x", "mountPath": "/x" }]);
    };
    let name: fn(&mut Value) = |pod| {
        pod["spec"]["volumes"] = json!([{ "name": "../x", "emptyDir": {} }]);
    };
    let sub_path: fn(&mut Value) = |pod| {
        pod["spec"]["volumes"] = json!([{ "name": "v", "emptyDir": {} }]);
        pod["spec"]["containers"][0]["volumeMounts"] =
            json!([{ "name": "v", "mountPath": "/v", "subPath": "../x" }]);
    };
    for (case, change) in [
        ("the name of a volume leads out", name),
        ("a subPath leads out", sub_path),
        ("nothing is lacking", nothing),
        ("a ConfigMap is gone", names_a_map_that_is_gone),
        ("a probe cannot be read", probe),
        ("a mount names no volume", mount),
    ] {
        let mut machine = Machine::running(plain()).await;
        let before = machine.container().await;
        machine.change(change).await;
        machine.starts_again().await;
        assert_eq!(machine.phase().await, "Running", "{case}");
        let after = machine.container().await;
        for field in ["containerID", "restartCount", "ready"] {
            assert_eq!(after[field], before[field], "{case}: {field}");
        }
        assert_eq!(machine.starts().await, 1, "{case}");
        assert!(!machine.stopped().await, "{case}");
        machine.ends().await;
    }
}

#[tokio::test]
async fn a_pod_whose_init_containers_are_over_does_not_run_them_again() {
    let mut spec = plain();
    spec["initContainers"] = json!([{ "name": "first", "image": "img" }]);
    for change in [|_: &mut Value| {}, names_a_map_that_is_gone] {
        let store = empty_store().await;
        let backend = Arc::new(FakeBackend::new().with_readoption(Readoption::AdoptsRunning));
        let kubelet = kubelet_over(&store, &backend);
        let mut machine = Machine {
            store,
            backend,
            kubelet,
        };
        let mut bound = spec.clone();
        bound["nodeName"] = json!("node-A");
        machine
            .put(at("Pod", "web"), json!({ "spec": bound }))
            .await;
        machine.kubelet.tick().await.unwrap();
        let init = machine.pod().await["status"]["initContainerStatuses"][0]["containerID"].clone();
        let init = init
            .as_str()
            .unwrap()
            .rsplit('/')
            .next()
            .unwrap()
            .to_owned();
        machine.backend.set_exit(&init, 0).await;
        machine.looks().await;
        assert_eq!(machine.phase().await, "Running", "control");
        let started = machine.starts().await;
        machine.change(change).await;
        machine.starts_again().await;
        assert_eq!(machine.phase().await, "Running");
        assert_eq!(machine.starts().await, started, "nothing is started again");
        machine.ends().await;
    }
}

/// The runtime's own record decides, whatever a status says.
#[tokio::test]
async fn only_a_container_the_runtime_recorded_for_this_pod_is_kept() {
    let nothing: fn(&mut Value) = |_| {};
    let another_pod: fn(&mut Value) = |pod| {
        pod["metadata"] = json!({ "uid": "another" });
    };
    let another_image: fn(&mut Value) = |pod| {
        pod["spec"]["containers"][0]["image"] = json!("img:2");
    };
    let another_name: fn(&mut Value) = |pod| {
        pod["spec"]["containers"][0]["name"] = json!("other");
        pod["status"]["containerStatuses"][0]["name"] = json!("other");
    };
    for (case, change, phase) in [
        ("the pod itself", nothing, "Running"),
        ("another pod of the name", another_pod, "Pending"),
        ("another image", another_image, "Pending"),
        ("another container", another_name, "Pending"),
    ] {
        let machine = Machine::running(plain()).await;
        let mut pod = machine.pod().await;
        let id = pod["status"]["containerStatuses"][0]["containerID"].clone();
        names_a_map_that_is_gone(&mut pod);
        change(&mut pod);
        // The same containers under a store that never saw the pod before.
        let backend = machine.backend.clone();
        machine.ends().await;
        let store = empty_store().await;
        let kubelet = kubelet_over(&store, &backend);
        let mut machine = Machine {
            store,
            backend,
            kubelet,
        };
        let wants = pod["metadata"]["uid"].clone();
        machine.put(at("Pod", "web"), pod).await;
        assert_eq!(machine.pod().await["metadata"]["uid"], wants, "{case}");
        assert!(id.is_string());
        assert_eq!(
            machine.container().await["containerID"],
            id,
            "{case}: its status says so"
        );
        machine.starts_again().await;
        assert_eq!(machine.phase().await, phase, "{case}");
        machine.ends().await;
    }
}

#[tokio::test]
async fn a_pod_that_is_being_deleted_goes_its_usual_way() {
    let mut machine = Machine::running(plain()).await;
    machine
        .change(|pod| {
            names_a_map_that_is_gone(pod);
            pod["metadata"]["deletionTimestamp"] = json!("2026-12-31T00:00:00Z");
        })
        .await;
    machine.starts_again().await;
    assert!(machine.stopped().await);
    machine.ends().await;
}

/// Readiness is what the probe says now, not what the status said.
#[tokio::test]
async fn a_pod_that_is_kept_is_ready_when_its_probe_says_so() {
    let mut spec = plain();
    spec["containers"][0]["readinessProbe"] =
        json!({ "exec": { "command": ["ok"] }, "periodSeconds": 1, "failureThreshold": 1 });
    let mut machine = Machine::running(spec).await;
    assert_eq!(machine.container().await["ready"], true, "control");
    machine.change(names_a_map_that_is_gone).await;
    machine
        .backend
        .set_default_exec(ExecOutcome::failure(1))
        .await;
    machine.starts_again().await;
    assert_eq!(machine.phase().await, "Running");
    assert_eq!(
        machine.container().await["ready"],
        false,
        "it was ready before"
    );
    machine
        .backend
        .set_default_exec(ExecOutcome::success())
        .await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    machine.looks().await;
    assert_eq!(machine.container().await["ready"], true);
    machine.ends().await;
}

/// What held the pod back holds for a new container, and only for one.
#[tokio::test]
async fn a_container_that_was_kept_reads_its_volumes_before_it_starts_anew() {
    let mut machine = Machine::running(plain()).await;
    machine.change(names_a_map_that_is_gone).await;
    machine.starts_again().await;
    let id = machine.runs().await;
    machine.backend.set_exit(&id, 1).await;
    machine.looks().await;
    assert_eq!(machine.starts().await, 1, "its volume cannot be read yet");

    machine
        .put(at("ConfigMap", "gone"), json!({ "data": { "k": "v" } }))
        .await;
    let until = tokio::time::Instant::now() + Duration::from_secs(30);
    while machine.starts().await == 1 && tokio::time::Instant::now() < until {
        machine.looks().await;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(machine.starts().await, 2);
    let id = machine.runs().await;
    let spec = machine.backend.spec_of(&id).await.unwrap();
    assert_eq!(spec.mounts.len(), 1);
    assert_eq!(spec.mounts[0].mount_path, "/v");
    machine.ends().await;
}
