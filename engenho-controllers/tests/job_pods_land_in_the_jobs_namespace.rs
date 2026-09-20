//! A Job's pods are born in the JOB's namespace, not the controller's.
//!
//! The owned-children blanket gathers a parent's children from the
//! PARENT's namespace. A writer that keys its children off its own scope
//! namespace instead therefore writes them where its next gather will not
//! look — and an all-namespaces controller (`scope` = `None`) has no scope,
//! so every Job's pods went to `default`.
//!
//! That is not a cosmetic misfiling. The gather finds nothing, so the Job
//! reads as having zero active pods, so the writer creates the pod again —
//! a `Put { expected: None }` of the template body over whatever the
//! scheduler and the kubelet had since written on it. The pod loses its
//! `spec.nodeName` on every tick, forever, at one Raft entry a tick.
//!
//! Measured here where it shows: the key the pod is stored under, the
//! namespace its own body claims, the absence of a twin in `default`, and
//! a second tick that changes nothing and leaves the scheduler's write
//! standing.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use engenho_controllers::meta::ObjectMeta;
use engenho_controllers::{Controller, JobController};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};

async fn boot(tag: &str) -> Arc<StoreMesh> {
    let router = InProcessRouter::new();
    let cfg = default_config(tag).unwrap();
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .unwrap(),
    );
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    store
}

async fn put(store: &StoreMesh, key: &ResourceKey, value: Value) -> Value {
    store
        .propose(ResourceCommand::put(key.clone(), value, Reason::Operator))
        .await
        .unwrap();
    store.get(key).await.expect("stored")
}

fn pod(ns: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", ns, name)
}

fn job_key(ns: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced("batch", "v1", "Job", ns, name)
}

fn job(ns: &str, name: &str) -> Value {
    json!({
        "kind": "Job", "apiVersion": "batch/v1",
        "metadata": {"name": name, "namespace": ns},
        "spec": {
            "completions": 1,
            "parallelism": 1,
            "template": {
                "metadata": {"labels": {"job-name": name}},
                "spec": {"containers": [{"name": "c", "image": "img"}]}
            }
        }
    })
}

/// An all-namespaces JobController running a Job in `work`: its pod is
/// keyed under `work`, claims `work` in its own body, and no pod of that
/// name exists in `default`.
#[tokio::test]
async fn an_all_namespaces_job_controller_creates_its_pod_in_the_jobs_namespace() {
    let store = boot("job-ns-create").await;
    let c = JobController::new(store.clone(), None);

    put(&store, &job_key("work", "pi"), job("work", "pi")).await;
    c.tick().await.unwrap();

    let created = store
        .get(&pod("work", "pi-0"))
        .await
        .expect("the pod is keyed under the Job's namespace");
    assert_eq!(
        created.namespace(),
        Some("work"),
        "the pod's body claims the namespace it is stored in: {created}"
    );
    assert!(
        store.get(&pod("default", "pi-0")).await.is_none(),
        "no twin was written into the controller's fallback namespace"
    );
}

/// The pod the gather finds is the pod the writer counts, so a settled
/// Job is a FIXPOINT: further ticks write nothing, propose nothing, and
/// leave the scheduler's `spec.nodeName` standing.
///
/// This is the half that costs something in production, and it is
/// measured without reference to where the pod landed: a writer that
/// cannot find the pod it made re-`Put`s it on every tick — one Raft
/// entry a tick, forever — from a template body that carries no
/// `nodeName`, so the binding is torn off each time.
#[tokio::test]
async fn a_settled_job_writes_nothing_and_keeps_the_schedulers_binding() {
    let store = boot("job-ns-steady").await;
    let c = JobController::new(store.clone(), None);

    put(&store, &job_key("work", "pi"), job("work", "pi")).await;
    c.tick().await.unwrap();
    // A second tick to settle the Job's status, so what follows is
    // measured against a steady state rather than a status write.
    c.tick().await.unwrap();

    // The fixpoint, independent of the pod's address: nothing changed and
    // nothing reached the log.
    //
    // The LOG is the assertion that sees this one. The store answers a
    // re-`Put` of bytes it already holds with no change, so the tick's
    // own `objects_changed()` stays 0 and the churn is invisible to it —
    // measured: under the defect the counter read 0 for all three ticks
    // while `last_applied_index` went 5 → 8. Both are asserted; only the
    // second discriminates.
    let before = store.last_applied_index().await;
    for _ in 0..3 {
        let out = c.tick().await.unwrap();
        assert_eq!(
            out.objects_changed(),
            0,
            "a settled Job reported a change: it is re-creating a pod it cannot find"
        );
    }
    assert_eq!(
        store.last_applied_index().await,
        before,
        "a settled Job proposed a write: it is re-creating a pod it cannot find"
    );

    // And the binding survives: the scheduler writes a node onto the pod,
    // and the next tick leaves it there.
    let key = pod("work", "pi-0");
    assert!(
        store.get(&key).await.is_some(),
        "the Job's pod is in the Job's namespace, where the scheduler looks for it"
    );
    store
        .propose(ResourceCommand::patch(
            key.clone(),
            json!({"spec": {"nodeName": "node-a"}}),
            Reason::Operator,
        ))
        .await
        .unwrap();
    assert_eq!(store.get(&key).await.unwrap()["spec"]["nodeName"], "node-a");

    c.tick().await.unwrap();
    let after = store.get(&key).await.expect("still there");
    assert_eq!(
        after["spec"]["nodeName"], "node-a",
        "the scheduler's write survived the tick: {after}"
    );
}

/// A namespace-scoped controller is unaffected: its Job's namespace and
/// its own scope agree, and the pod lands there.
#[tokio::test]
async fn a_scoped_job_controller_still_creates_its_pod_in_that_scope() {
    let store = boot("job-ns-scoped").await;
    let c = JobController::new(store.clone(), Some("work".into()));

    put(&store, &job_key("work", "pi"), job("work", "pi")).await;
    c.tick().await.unwrap();

    assert!(store.get(&pod("work", "pi-0")).await.is_some());
    assert!(store.get(&pod("default", "pi-0")).await.is_none());
}
