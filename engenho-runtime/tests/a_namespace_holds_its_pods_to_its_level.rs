#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use engenho_config::{AdmissionWebhooks, EngenhoConfig, KubeletBackendKind};
use engenho_kubelet::FakeBackend;
use engenho_runtime::Runtime;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use shikumi::TieredConfig;

const ENFORCE: &str = "pod-security.kubernetes.io/enforce";
const NAMESPACES: &str = "/api/v1/namespaces";

struct Api {
    client: reqwest::Client,
    at: SocketAddr,
    token: String,
}

struct Answer {
    status: StatusCode,
    warnings: Vec<String>,
    body: Value,
}

impl Answer {
    fn says(&self, what: &str) -> bool {
        self.body["message"]
            .as_str()
            .is_some_and(|said| said.contains(what))
    }

    fn warned(&self, of: &str) -> bool {
        self.warnings.iter().any(|said| said.contains(of))
    }
}

impl Api {
    async fn send(&self, method: Method, path: &str, kind: &str, body: &Value) -> Answer {
        let answer = self
            .client
            .request(method, ["http://", &self.at.to_string(), path].concat())
            .bearer_auth(&self.token)
            .header("content-type", kind)
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        Answer {
            status: answer.status(),
            warnings: answer
                .headers()
                .get_all("warning")
                .iter()
                .map(|said| said.to_str().unwrap().replace("\\\"", "\""))
                .collect(),
            body: answer.json().await.unwrap_or(Value::Null),
        }
    }

    async fn post(&self, path: &str, body: &Value) -> Answer {
        self.send(Method::POST, path, "application/json", body)
            .await
    }

    async fn merge(&self, path: &str, body: &Value) -> Answer {
        self.send(Method::PATCH, path, "application/merge-patch+json", body)
            .await
    }

    async fn namespace(&self, name: &str, labels: Value) -> Answer {
        self.post(
            NAMESPACES,
            &json!({
                "apiVersion": "v1", "kind": "Namespace",
                "metadata": { "name": name, "labels": labels }
            }),
        )
        .await
    }

    async fn pod(&self, namespace: &str, name: &str, spec: &Value) -> Answer {
        self.post(
            &[NAMESPACES, "/", namespace, "/pods"].concat(),
            &json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": { "name": name }, "spec": spec
            }),
        )
        .await
    }

    async fn pods(&self, namespace: &str) -> usize {
        let path = [NAMESPACES, "/", namespace, "/pods"].concat();
        let answer = self
            .send(Method::GET, &path, "application/json", &Value::Null)
            .await;
        answer.body["items"].as_array().unwrap().len()
    }
}

async fn boot(dir: &Path, asks: AdmissionWebhooks) -> (Runtime, Api) {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    support::place(&mut cfg, dir);
    cfg.runtime.node_name = "node-A".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 10;
    cfg.runtime.tls.enabled = false;
    cfg.runtime.pod_security = asks;
    cfg.controllers.enable.deployment = true;
    cfg.controllers.enable.replicaset = true;
    cfg.controllers.fallback_interval_seconds = 1;
    cfg.controllers.debounce_milliseconds = 20;
    let rt = Runtime::start_with_backend(cfg, Arc::new(FakeBackend::new()))
        .await
        .unwrap();
    let api = Api {
        client: reqwest::Client::new(),
        at: rt.local_addr(),
        token: std::fs::read_to_string(dir.join("pki/admin.token"))
            .unwrap()
            .trim()
            .to_string(),
    };
    (rt, api)
}

fn bare() -> Value {
    json!({ "containers": [{ "name": "main", "image": "podinfo:6" }] })
}

fn sound() -> Value {
    json!({
        "securityContext": {
            "runAsNonRoot": true, "seccompProfile": { "type": "RuntimeDefault" }
        },
        "containers": [{
            "name": "main", "image": "podinfo:6",
            "securityContext": {
                "allowPrivilegeEscalation": false, "capabilities": { "drop": ["ALL"] }
            }
        }]
    })
}

fn deployment(spec: &Value) -> Value {
    json!({
        "apiVersion": "apps/v1", "kind": "Deployment", "metadata": { "name": "web" },
        "spec": {
            "replicas": 1, "selector": { "matchLabels": { "app": "web" } },
            "template": { "metadata": { "labels": { "app": "web" } }, "spec": spec }
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_that_asks_for_more_than_its_namespace_allows_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), AdmissionWebhooks::Enforce).await;
    let made = api
        .namespace("tight", json!({ ENFORCE: "restricted" }))
        .await;
    assert_eq!(made.status, StatusCode::CREATED, "{}", made.body);
    assert_eq!(
        api.namespace("open", json!({})).await.status,
        StatusCode::CREATED
    );

    let refused = api.pod("tight", "bare", &bare()).await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN, "{}", refused.body);
    assert!(
        refused.says(
            "pods \"bare\" is forbidden: violates PodSecurity \"restricted:latest\": \
             allowPrivilegeEscalation != false (container \"main\" must set \
             securityContext.allowPrivilegeEscalation=false)"
        ),
        "{}",
        refused.body
    );
    let let_in = api.pod("tight", "sound", &sound()).await;
    assert_eq!(let_in.status, StatusCode::CREATED, "{}", let_in.body);
    let elsewhere = api.pod("open", "bare", &bare()).await;
    assert_eq!(elsewhere.status, StatusCode::CREATED, "{}", elsewhere.body);
    assert!(elsewhere.warnings.is_empty(), "{:?}", elsewhere.warnings);

    let pod = [NAMESPACES, "/open/pods/bare"].concat();
    let tightened = api
        .merge(
            &[NAMESPACES, "/open"].concat(),
            &json!({ "metadata": { "labels": { ENFORCE: "restricted" } } }),
        )
        .await;
    assert_eq!(tightened.status, StatusCode::OK, "{}", tightened.body);
    assert!(
        tightened.warned("existing pods in namespace") && tightened.warned("bare: "),
        "{:?}",
        tightened.warnings
    );
    let labelled = api
        .merge(&pod, &json!({ "metadata": { "labels": { "a": "b" } } }))
        .await;
    assert_eq!(labelled.status, StatusCode::OK, "{}", labelled.body);
    let another_image = api
        .merge(
            &pod,
            &json!({ "spec": { "containers": [{ "name": "main", "image": "podinfo:7" }] } }),
        )
        .await;
    assert_eq!(another_image.status, StatusCode::FORBIDDEN);

    let misspelt = api.namespace("typo", json!({ ENFORCE: "tight" })).await;
    assert_eq!(misspelt.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        misspelt.says("must be one of privileged, baseline, restricted"),
        "{}",
        misspelt.body
    );
    rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deployment_whose_pods_would_be_refused_is_told_and_makes_none() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), AdmissionWebhooks::Enforce).await;
    api.namespace("tight", json!({ ENFORCE: "restricted" }))
        .await;
    let deployments = "/apis/apps/v1/namespaces/tight/deployments";
    let told = api.post(deployments, &deployment(&bare())).await;
    assert_eq!(told.status, StatusCode::CREATED, "{}", told.body);
    assert!(
        told.warned("would violate PodSecurity \"restricted:latest\""),
        "{:?}",
        told.warnings
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        api.pods("tight").await,
        0,
        "its controller is held to it too"
    );

    let mended = api
        .merge(
            &[deployments, "/web"].concat(),
            &json!({ "spec": { "template": { "spec": sound() } } }),
        )
        .await;
    assert_eq!(mended.status, StatusCode::OK, "{}", mended.body);
    assert!(mended.warnings.is_empty(), "{:?}", mended.warnings);
    for _ in 0..200 {
        if api.pods("tight").await > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(api.pods("tight").await, 1, "a sound template makes its pod");
    rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn under_audit_and_off_a_pod_security_label_refuses_nobody() {
    for asks in [AdmissionWebhooks::Audit, AdmissionWebhooks::Off] {
        let dir = tempfile::tempdir().unwrap();
        let (rt, api) = boot(dir.path(), asks).await;
        api.namespace("tight", json!({ ENFORCE: "restricted" }))
            .await;
        let let_in = api.pod("tight", "bare", &bare()).await;
        assert_eq!(let_in.status, StatusCode::CREATED, "{asks:?}");
        let typo = api.namespace("typo", json!({ ENFORCE: "tight" })).await;
        assert_eq!(typo.status, StatusCode::CREATED, "{asks:?}");
        rt.shutdown().await.unwrap();
    }
}
