//! What becomes of what an object made when the object is deleted over HTTP:
//! it goes behind it, goes first, or stays, whatever its kind.

use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::{ApiServer, ResourceHandler, StoreBackedHandler};
use engenho_controllers::gc::Collects;
use engenho_controllers::{Controller, GcController};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};
use serde_json::{Value, json};

struct World {
    store: Arc<StoreMesh>,
    server: ApiServer,
    client: reqwest::Client,
}

fn key(group: &str, kind: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced(group, "v1", kind, "ns", name)
}

fn cron() -> ResourceKey {
    key("batch", "CronJob", "nightly")
}

fn job() -> ResourceKey {
    key("batch", "Job", "nightly-1")
}

fn note() -> ResourceKey {
    key("", "ConfigMap", "nightly-1-note")
}

impl World {
    async fn new() -> Self {
        let store = Arc::new(
            StoreMesh::start(
                1,
                "in-process://1".into(),
                InProcessRouter::new(),
                default_config("owner-gone").unwrap(),
            )
            .await
            .unwrap(),
        );
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        let handler: Arc<dyn ResourceHandler> =
            Arc::new(StoreBackedHandler::for_kind(store.clone(), "CronJob").unwrap());
        let server = ApiServer::start("127.0.0.1:0".parse().unwrap(), vec![handler], None)
            .await
            .unwrap();
        let world = Self {
            store,
            server,
            client: reqwest::Client::new(),
        };
        let cron_uid = world.put(&cron(), None).await;
        let job_uid = world.put(&job(), Some((&cron(), &cron_uid))).await;
        world.put(&note(), Some((&job(), &job_uid))).await;
        world
    }

    async fn put(&self, at: &ResourceKey, owner: Option<(&ResourceKey, &str)>) -> String {
        let api = |k: &ResourceKey| {
            if k.group.is_empty() {
                k.version.clone()
            } else {
                [k.group.as_str(), "/", &k.version].concat()
            }
        };
        let mut metadata = json!({"name": at.name, "namespace": "ns"});
        if let Some((owner, uid)) = owner {
            metadata["ownerReferences"] = json!([{
                "apiVersion": api(owner), "kind": owner.kind, "name": owner.name,
                "uid": uid, "controller": true, "blockOwnerDeletion": true,
            }]);
        }
        let object = json!({"apiVersion": api(at), "kind": at.kind, "metadata": metadata});
        self.store
            .propose(ResourceCommand::put(at.clone(), object, Reason::Operator))
            .await
            .unwrap();
        self.get(at).await.unwrap()["metadata"]["uid"]
            .as_str()
            .unwrap()
            .to_string()
    }

    async fn get(&self, at: &ResourceKey) -> Option<Value> {
        self.store.get(at).await
    }

    async fn there(&self) -> [bool; 3] {
        [
            self.get(&cron()).await.is_some(),
            self.get(&job()).await.is_some(),
            self.get(&note()).await.is_some(),
        ]
    }

    async fn delete(&self, options: &Value) -> reqwest::StatusCode {
        let url = [
            "http://",
            &self.server.local_addr().to_string(),
            "/apis/batch/v1/namespaces/ns/cronjobs/nightly",
        ]
        .concat();
        self.client
            .delete(url)
            .json(options)
            .send()
            .await
            .unwrap()
            .status()
    }

    async fn collect(&self, collects: Collects) {
        for _ in 0..8 {
            GcController::new(self.store.clone(), None)
                .with_collects(collects)
                .tick()
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn what_an_owner_made_goes_when_the_owner_goes_whatever_its_kind() {
    let w = World::new().await;
    w.collect(Collects::Every).await;
    assert_eq!(
        w.there().await,
        [true; 3],
        "nothing goes while all is there"
    );
    assert!(w.delete(&json!({})).await.is_success());
    assert_eq!(w.there().await, [false, true, true]);
    w.collect(Collects::Every).await;
    assert_eq!(w.there().await, [false; 3]);
}

#[tokio::test]
async fn what_an_orphaning_owner_made_stays_and_names_it_no_more() {
    let w = World::new().await;
    assert!(
        w.delete(&json!({"propagationPolicy": "Orphan"}))
            .await
            .is_success()
    );
    assert_eq!(w.there().await, [true; 3], "it waits to be let go of");
    w.collect(Collects::Every).await;
    assert_eq!(w.there().await, [false, true, true]);
    let kept = w.get(&job()).await.unwrap();
    assert_eq!(kept["metadata"]["ownerReferences"], json!([]), "{kept}");
}

#[tokio::test]
async fn a_foreground_delete_ends_with_the_owner() {
    let w = World::new().await;
    assert!(
        w.delete(&json!({"propagationPolicy": "Foreground"}))
            .await
            .is_success()
    );
    let mut seen = vec![w.there().await];
    for _ in 0..8 {
        GcController::new(w.store.clone(), None)
            .tick()
            .await
            .unwrap();
        seen.push(w.there().await);
    }
    assert_eq!(seen.last(), Some(&[false; 3]), "{seen:?}");
    for [cron, job, note] in seen {
        assert!(cron || !job, "the owner outlives what it made");
        assert!(job || !note, "at every step of the chain");
    }
}

#[tokio::test]
async fn an_audit_takes_pods_and_leaves_the_rest() {
    for collects in [Collects::Audit, Collects::PodsAndReplicaSets] {
        let w = World::new().await;
        let pod = key("", "Pod", "nightly-1-x");
        let uid = w.get(&cron()).await.unwrap()["metadata"]["uid"]
            .as_str()
            .unwrap()
            .to_string();
        w.put(&pod, Some((&cron(), &uid))).await;
        assert!(w.delete(&json!({})).await.is_success());
        w.collect(collects).await;
        assert_eq!(w.there().await, [false, true, true], "{collects:?}");
        assert!(w.get(&pod).await.is_none(), "{collects:?}");
    }
}

#[tokio::test]
async fn a_delete_is_held_to_the_object_it_names() {
    let w = World::new().await;
    let elsewhere = json!({"propagationPolicy": "Orphan", "preconditions": {"uid": "another"}});
    assert_eq!(w.delete(&elsewhere).await, reqwest::StatusCode::CONFLICT);
    let old = json!({"propagationPolicy": "Orphan", "preconditions": {"resourceVersion": "999"}});
    assert_eq!(w.delete(&old).await, reqwest::StatusCode::CONFLICT);
    assert_eq!(
        w.delete(&json!({"propagationPolicy": "Sideways"})).await,
        reqwest::StatusCode::UNPROCESSABLE_ENTITY
    );
    let live = w.get(&cron()).await.unwrap();
    assert!(live["metadata"].get("finalizers").is_none(), "{live}");
    assert!(
        live["metadata"].get("deletionTimestamp").is_none(),
        "{live}"
    );
}
