use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::{ApiServer, ResourceHandler, StoreBackedHandler};
use engenho_store::{InProcessRouter, StoreMesh, default_config};
use serde_json::{Value, json};

async fn boot() -> (Arc<StoreMesh>, ApiServer) {
    let router = InProcessRouter::new();
    let cfg = default_config("apiserver-uid").unwrap();
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .unwrap(),
    );
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    let deploy: Arc<dyn ResourceHandler> = Arc::new(
        StoreBackedHandler::for_kind(store.clone(), "Deployment")
            .expect("Deployment is a cataloged kind"),
    );
    let server = ApiServer::start("127.0.0.1:0".parse().unwrap(), vec![deploy], None)
        .await
        .unwrap();
    (store, server)
}

fn deployment(name: &str, uid: Option<&str>) -> Value {
    let mut metadata = json!({ "name": name, "namespace": "default" });
    if let Some(uid) = uid {
        metadata["uid"] = json!(uid);
    }
    json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": metadata,
        "spec": {
            "replicas": 1,
            "selector": { "matchLabels": { "app": name } },
            "template": {
                "metadata": { "labels": { "app": name } },
                "spec": { "containers": [{ "name": "c", "image": "nginx:1.27" }] }
            }
        }
    })
}

async fn create(addr: &str, client: &reqwest::Client, body: &Value) -> Value {
    let resp = client
        .post(format!(
            "http://{addr}/apis/apps/v1/namespaces/default/deployments"
        ))
        .json(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    resp.json().await.unwrap()
}

async fn get(addr: &str, client: &reqwest::Client, name: &str) -> Value {
    client
        .get(format!(
            "http://{addr}/apis/apps/v1/namespaces/default/deployments/{name}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

fn uid_of(v: &Value) -> &str {
    v["metadata"]["uid"].as_str().unwrap_or("")
}

#[tokio::test]
async fn a_create_whose_body_carries_an_empty_uid_is_given_one() {
    let (_s, server) = boot().await;
    let addr = server.local_addr().to_string();
    let client = reqwest::Client::new();
    let created = create(&addr, &client, &deployment("empty", Some(""))).await;
    assert!(!uid_of(&created).is_empty(), "{}", created["metadata"]);
    assert_eq!(
        uid_of(&get(&addr, &client, "empty").await),
        uid_of(&created)
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_create_never_keeps_a_uid_the_client_chose() {
    let (_s, server) = boot().await;
    let addr = server.local_addr().to_string();
    let client = reqwest::Client::new();
    let a = create(&addr, &client, &deployment("a", Some("chosen"))).await;
    let b = create(&addr, &client, &deployment("b", Some("chosen"))).await;
    assert_ne!(uid_of(&a), "chosen");
    assert_ne!(uid_of(&a), uid_of(&b));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_update_whose_body_carries_an_empty_uid_keeps_the_stored_one() {
    let (_s, server) = boot().await;
    let addr = server.local_addr().to_string();
    let client = reqwest::Client::new();
    let created = create(&addr, &client, &deployment("web", None)).await;
    let mut body = deployment("web", Some(""));
    body["metadata"]["resourceVersion"] = created["metadata"]["resourceVersion"].clone();
    body["spec"]["replicas"] = json!(2);
    let resp = client
        .put(format!(
            "http://{addr}/apis/apps/v1/namespaces/default/deployments/web"
        ))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let got = get(&addr, &client, "web").await;
    assert_eq!(got["spec"]["replicas"], 2);
    assert_eq!(uid_of(&got), uid_of(&created));
    server.shutdown().await.unwrap();
}

/// Whatever verb makes it, a new object is as the server says it is: its
/// status is empty, and a pod's names no container.
#[tokio::test]
async fn no_write_that_creates_brings_a_status_or_a_deletion() {
    let (store, server) = boot().await;
    let pods: Arc<dyn ResourceHandler> =
        Arc::new(StoreBackedHandler::for_kind(store.clone(), "Pod").expect("a cataloged kind"));
    let addr = server.local_addr().to_string();
    let pod_server = ApiServer::start("127.0.0.1:0".parse().unwrap(), vec![pods], None)
        .await
        .unwrap();
    let pod_addr = pod_server.local_addr().to_string();
    let client = reqwest::Client::new();
    let forged = |mut body: Value| {
        for (field, value) in [
            ("uid", json!("chosen")),
            ("generation", json!(9)),
            ("creationTimestamp", json!("2001-01-01T00:00:00Z")),
            ("deletionTimestamp", json!("2001-01-01T00:00:00Z")),
            ("deletionGracePeriodSeconds", json!(0)),
        ] {
            body["metadata"][field] = value;
        }
        body
    };
    let set = |name: &str| {
        let mut body = forged(deployment(name, None));
        body["status"] = json!({ "readyReplicas": 9 });
        (
            format!("http://{addr}/apis/apps/v1/namespaces/default/deployments"),
            body,
        )
    };
    let pod = |name: &str| {
        let body = forged(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": { "name": name, "namespace": "default" },
            "spec": { "containers": [{ "name": "c", "image": "i" }] },
            "status": {
                "phase": "Running", "podIP": "169.254.169.254",
                "containerStatuses": [{ "name": "c", "containerID": "another's" }]
            }
        }));
        (
            format!("http://{pod_addr}/api/v1/namespaces/default/pods"),
            body,
        )
    };
    for (kind, of) in [
        ("Deployment", &set as &dyn Fn(&str) -> (String, Value)),
        ("Pod", &pod),
    ] {
        for verb in ["post", "put", "apply"] {
            let (url, body) = of(verb);
            let one = format!("{url}/{verb}");
            let asked = match verb {
                "post" => client.post(&url).json(&body),
                "put" => client.put(&one).json(&body),
                _ => client
                    .patch(format!("{one}?fieldManager=t"))
                    .header("content-type", "application/apply-patch+yaml")
                    .body(body.to_string()),
            };
            let answer = asked.send().await.unwrap();
            if verb == "put" && !answer.status().is_success() {
                continue;
            }
            assert!(
                answer.status().is_success(),
                "{kind} {verb}: {}",
                answer.text().await.unwrap()
            );
            let made: Value = client.get(&one).send().await.unwrap().json().await.unwrap();
            let meta = &made["metadata"];
            assert_ne!(meta["uid"], "chosen", "{kind} {verb}");
            assert_eq!(meta["generation"], 1, "{kind} {verb}");
            assert_ne!(
                meta["creationTimestamp"], "2001-01-01T00:00:00Z",
                "{kind} {verb}"
            );
            assert!(meta["deletionTimestamp"].is_null(), "{kind} {verb}");
            assert!(
                meta["deletionGracePeriodSeconds"].is_null(),
                "{kind} {verb}"
            );
            for field in ["readyReplicas", "containerStatuses", "podIP"] {
                assert!(
                    made["status"][field].is_null(),
                    "{kind} {verb} {field}: {made}"
                );
            }
            if kind == "Pod" {
                assert_eq!(made["status"]["phase"], "Pending", "{verb}");
            }
        }
    }
    pod_server.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_create_that_says_how_its_name_begins_is_given_the_rest() {
    let (_s, server) = boot().await;
    let addr = server.local_addr().to_string();
    let client = reqwest::Client::new();
    let mut body = deployment("x", None);
    body["metadata"] = json!({ "generateName": "web-", "namespace": "default" });
    let one = create(&addr, &client, &body).await;
    let other = create(&addr, &client, &body).await;
    let name = |of: &Value| of["metadata"]["name"].as_str().unwrap().to_owned();
    assert!(name(&one).starts_with("web-") && name(&one).len() == 9);
    assert_ne!(name(&one), name(&other));
    server.shutdown().await.unwrap();
}
