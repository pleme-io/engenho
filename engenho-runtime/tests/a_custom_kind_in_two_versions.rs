#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use base64::Engine as _;
use engenho_apiserver::{ApiServer, ServerSanInputs, issue_server_material, load_or_generate_ca};
use engenho_config::{EngenhoConfig, KubeletBackendKind};
use engenho_kubelet::FakeBackend;
use engenho_runtime::Runtime;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use shikumi::TieredConfig;

const CRDS: &str = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
const CRD: &str = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions/widgets.example.com";

/// `v1beta1` has `size: "3x4"`; `v1` has `width: 3, height: 4`.
async fn convert(State(refuses): State<Arc<AtomicBool>>, Json(review): Json<Value>) -> Json<Value> {
    let asked = &review["request"];
    let to = asked["desiredAPIVersion"].as_str().unwrap();
    let objects: Vec<Value> = asked["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|object| {
            let mut object = object.clone();
            object["apiVersion"] = json!(to);
            object["spec"] = if to.ends_with("/v1") {
                let (width, height) = object["spec"]["size"]
                    .as_str()
                    .unwrap()
                    .split_once('x')
                    .unwrap();
                json!({
                    "width": width.parse::<i64>().unwrap(),
                    "height": height.parse::<i64>().unwrap()
                })
            } else {
                let spec = &object["spec"];
                let size = [spec["width"].to_string(), spec["height"].to_string()].join("x");
                json!({ "size": size })
            };
            object
        })
        .collect();
    let result = if refuses.load(Ordering::SeqCst) {
        json!({ "status": "Failed", "message": "not today" })
    } else {
        json!({ "status": "Success" })
    };
    Json(json!({
        "apiVersion": "apiextensions.k8s.io/v1", "kind": "ConversionReview",
        "response": { "uid": asked["uid"], "result": result, "convertedObjects": objects }
    }))
}

struct Api {
    client: reqwest::Client,
    at: SocketAddr,
    token: String,
}

impl Api {
    fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, ["http://", &self.at.to_string(), path].concat())
            .bearer_auth(&self.token)
    }

    async fn send(&self, method: Method, path: &str, body: Option<&Value>) -> (StatusCode, Value) {
        let mut request = self.request(method.clone(), path);
        if let Some(body) = body {
            request = if method == Method::PATCH {
                request
                    .header("content-type", "application/merge-patch+json")
                    .body(body.to_string())
            } else {
                request.json(body)
            };
        }
        let answer = request.send().await.unwrap();
        (answer.status(), answer.json().await.unwrap_or(Value::Null))
    }

    async fn make(&self, path: &str, body: &Value) -> Value {
        let (status, said) = self.send(Method::POST, path, Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{path}: {said}");
        said
    }

    async fn read(&self, path: &str) -> Value {
        let (status, said) = self.send(Method::GET, path, None).await;
        assert_eq!(status, StatusCode::OK, "{path}: {said}");
        said
    }

    /// Wait until `path` is served as `seen` wants it.
    async fn until(&self, path: &str, seen: impl Fn(&Value) -> bool) -> Value {
        let mut last = Value::Null;
        for _ in 0..200 {
            let (status, said) = self.send(Method::GET, path, None).await;
            if status == StatusCode::OK && seen(&said) {
                return said;
            }
            last = said;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{path} never came to what was waited for: {last}");
    }
}

async fn boot(dir: &Path) -> (Runtime, Api) {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    support::place(&mut cfg, dir);
    cfg.runtime.node_name = "node-A".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 10;
    cfg.runtime.tls.enabled = false;
    cfg.controllers.enable.crd = true;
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

fn widgets(version: &str) -> String {
    ["/apis/example.com/", version, "/namespaces/default/widgets"].concat()
}

fn one(version: &str, name: &str) -> String {
    [&widgets(version), "/", name].concat()
}

fn version(name: &str, storage: bool, spec: Value) -> Value {
    json!({
        "name": name, "served": true, "storage": storage,
        "subresources": { "status": {} },
        "schema": { "openAPIV3Schema": {
            "type": "object",
            "properties": {
                "spec": { "type": "object", "properties": spec },
                "status": { "type": "object", "x-kubernetes-preserve-unknown-fields": true }
            }
        } }
    })
}

fn beta(storage: bool) -> Value {
    version("v1beta1", storage, json!({ "size": { "type": "string" } }))
}

fn stable(storage: bool) -> Value {
    let number = json!({ "type": "integer" });
    version("v1", storage, json!({ "width": number, "height": number }))
}

fn crd(versions: Value) -> Value {
    json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": { "name": "widgets.example.com" },
        "spec": {
            "group": "example.com", "scope": "Namespaced",
            "names": { "plural": "widgets", "singular": "widget", "kind": "Widget" },
            "versions": versions
        }
    })
}

struct Scene {
    rt: Runtime,
    api: Api,
    hook: ApiServer,
    refuses: Arc<AtomicBool>,
    authority: String,
    _dirs: [tempfile::TempDir; 2],
}

impl Scene {
    /// engenho, and beside it the server that converts and guards widgets.
    async fn set() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let hook_dir = tempfile::tempdir().unwrap();
        let ca = load_or_generate_ca(hook_dir.path()).unwrap();
        let refuses = Arc::new(AtomicBool::new(false));
        let hook = ApiServer::serve_over_tls(
            "127.0.0.1:0".parse().unwrap(),
            axum::Router::new()
                .route("/guard", axum::routing::post(guard))
                .fallback(axum::routing::post(convert))
                .with_state(refuses.clone()),
            issue_server_material(
                &ca,
                &ServerSanInputs {
                    node_name: "convert",
                    listen_ip: None,
                    extra_sans: &["convert.default.svc".parse().unwrap()],
                },
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let (rt, api) = boot(dir.path()).await;
        api.make(
            "/api/v1/namespaces/default/services",
            &json!({
                "apiVersion": "v1", "kind": "Service", "metadata": { "name": "convert" },
                "spec": { "ports": [{ "name": "https", "port": 443 }] }
            }),
        )
        .await;
        api.make(
            "/api/v1/namespaces/default/endpoints",
            &json!({
                "apiVersion": "v1", "kind": "Endpoints", "metadata": { "name": "convert" },
                "subsets": [{
                    "addresses": [{ "ip": "127.0.0.1" }],
                    "ports": [{ "name": "https", "port": hook.local_addr().port() }]
                }]
            }),
        )
        .await;
        Self {
            rt,
            api,
            hook,
            refuses,
            authority: base64::engine::general_purpose::STANDARD.encode(ca.cert_pem()),
            _dirs: [dir, hook_dir],
        }
    }
}

fn converted_by(authority: &str) -> Value {
    json!({ "strategy": "Webhook", "webhook": {
        "conversionReviewVersions": ["v1"],
        "clientConfig": {
            "service": { "namespace": "default", "name": "convert" },
            "caBundle": authority
        }
    } })
}

/// Knows `v1` alone: no widget is wider than 100, and none is 13 high.
async fn guard(Json(review): Json<Value>) -> Json<Value> {
    let asked = &review["request"];
    let spec = &asked["object"]["spec"];
    let mut response = json!({ "uid": asked["uid"], "allowed": spec["height"] != 13 });
    if spec["width"].as_i64().unwrap() > 100 {
        let ops = json!([{ "op": "replace", "path": "/spec/width", "value": 100 }]).to_string();
        response["patchType"] = json!("JSONPatch");
        response["patch"] = json!(base64::engine::general_purpose::STANDARD.encode(ops));
    }
    Json(json!({
        "apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview", "response": response
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_custom_kind_is_converted_by_its_own_webhook() {
    let Scene {
        rt,
        api,
        hook,
        refuses,
        authority,
        ..
    } = Scene::set().await;

    // The kind begins with one version, and an object is written in it.
    api.make(CRDS, &crd(json!([beta(true)]))).await;
    api.until(&widgets("v1beta1"), |_| true).await;
    let first = api
        .make(
            &widgets("v1beta1"),
            &json!({
                "apiVersion": "example.com/v1beta1", "kind": "Widget",
                "metadata": { "name": "first" }, "spec": { "size": "3x4" }
            }),
        )
        .await;

    // It gains a second, which is the one kept from now on.
    let grown = json!({ "spec": {
        "versions": [beta(false), stable(true)],
        "conversion": converted_by(&authority)
    } });
    let (status, said) = api.send(Method::PATCH, CRD, Some(&grown)).await;
    assert_eq!(status, StatusCode::OK, "{said}");

    let shown = api
        .until(&one("v1", "first"), |o| o["spec"]["width"] == 3)
        .await;
    assert_eq!(shown["apiVersion"], "example.com/v1");
    assert_eq!(shown["spec"], json!({ "width": 3, "height": 4 }));
    assert_eq!(shown["metadata"]["uid"], first["metadata"]["uid"]);

    // Each version has its own schema, which `kubectl explain` reads.
    let index = api.read("/openapi/v3").await;
    for (version, field) in [("v1beta1", "size"), ("v1", "width")] {
        let key = ["apis/example.com/", version].concat();
        let at = index["paths"][&key]["serverRelativeURL"].as_str().unwrap();
        let said = api.read(at).await;
        let kind = ["com.example.", version, ".Widget"].concat();
        let spec = &said["components"]["schemas"][&kind]["properties"]["spec"];
        assert!(spec["properties"][field].is_object(), "{version}: {spec}");
    }

    // What is written through one is read through the other.
    api.make(
        &widgets("v1"),
        &json!({
            "apiVersion": "example.com/v1", "kind": "Widget",
            "metadata": { "name": "second" }, "spec": { "width": 5, "height": 6 }
        }),
    )
    .await;
    let listed = api.read(&widgets("v1beta1")).await;
    let sizes: Vec<_> = listed["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["spec"]["size"].clone())
        .collect();
    assert_eq!(sizes, ["3x4", "5x6"], "{listed}");

    // A patch is of the version it is sent to, and a status leaves the spec.
    let (status, said) = api
        .send(
            Method::PATCH,
            &one("v1beta1", "second"),
            Some(&json!({ "spec": { "size": "7x8" } })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{said}");
    assert_eq!(said["spec"], json!({ "size": "7x8" }));
    let (status, said) = api
        .send(
            Method::PATCH,
            &[&one("v1beta1", "first"), "/status"].concat(),
            Some(&json!({ "status": { "ready": true } })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{said}");
    let first = api.read(&one("v1", "first")).await;
    assert_eq!(first["status"], json!({ "ready": true }));
    assert_eq!(first["spec"], json!({ "width": 3, "height": 4 }));
    assert_eq!(
        api.read(&one("v1", "second")).await["spec"],
        json!({ "width": 7, "height": 8 })
    );

    // A watch is told in the version it was opened on, from the other's write.
    let since = api.read(&widgets("v1beta1")).await["metadata"]["resourceVersion"]
        .as_str()
        .unwrap()
        .to_string();
    let mut watch = api
        .request(
            Method::GET,
            &[
                &widgets("v1beta1"),
                "?watch=1&timeoutSeconds=20&resourceVersion=",
                &since,
            ]
            .concat(),
        )
        .send()
        .await
        .unwrap();
    let (status, said) = api
        .send(
            Method::PATCH,
            &one("v1", "second"),
            Some(&json!({ "spec": { "height": 9 } })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{said}");
    let line = tokio::time::timeout(Duration::from_secs(15), watch.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let event: Value = serde_json::from_slice(line.trim_ascii()).unwrap();
    assert_eq!(event["type"], "MODIFIED", "{event}");
    assert_eq!(event["object"]["apiVersion"], "example.com/v1beta1");
    assert_eq!(event["object"]["spec"], json!({ "size": "7x9" }));

    // A webhook that will not convert is an error, and never a relabel.
    refuses.store(true, Ordering::SeqCst);
    let (status, said) = api.send(Method::GET, &one("v1beta1", "second"), None).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        said["message"].as_str().unwrap().contains("not today"),
        "{said}"
    );
    assert_eq!(
        api.read(&one("v1", "second")).await["spec"]["height"],
        9,
        "what needs no conversion asks for none"
    );
    refuses.store(false, Ordering::SeqCst);

    let (status, said) = api
        .send(Method::DELETE, &one("v1beta1", "second"), None)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(said["spec"], json!({ "size": "7x9" }), "{said}");
    assert_eq!(
        api.send(Method::GET, &one("v1", "second"), None).await.0,
        StatusCode::NOT_FOUND
    );

    rt.shutdown().await.unwrap();
    hook.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_webhook_knows_a_custom_kind_by_its_other_versions() {
    let scene = Scene::set().await;
    let mut kind = crd(json!([beta(false), stable(true)]));
    kind["spec"]["conversion"] = converted_by(&scene.authority);
    scene.api.make(CRDS, &kind).await;
    scene.api.until(&widgets("v1beta1"), |_| true).await;
    scene.api.until(&widgets("v1"), |_| true).await;
    scene
        .api
        .make(
            "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations",
            &json!({
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "MutatingWebhookConfiguration",
                "metadata": { "name": "guard" },
                "webhooks": [{
                    "name": "guard.example.io",
                    "clientConfig": {
                        "service": {
                            "namespace": "default", "name": "convert", "path": "/guard"
                        },
                        "caBundle": scene.authority
                    },
                    "rules": [{
                        "operations": ["CREATE"], "apiGroups": ["example.com"],
                        "apiVersions": ["v1"], "resources": ["widgets"]
                    }],
                    "sideEffects": "None",
                    "admissionReviewVersions": ["v1"]
                }]
            }),
        )
        .await;
    let widget = |name: &str, size: &str| {
        json!({
            "apiVersion": "example.com/v1beta1", "kind": "Widget",
            "metadata": { "name": name }, "spec": { "size": size }
        })
    };

    let made = scene
        .api
        .make(&widgets("v1beta1"), &widget("wide", "500x4"))
        .await;
    assert_eq!(made["apiVersion"], "example.com/v1beta1");
    assert_eq!(made["spec"], json!({ "size": "100x4" }), "{made}");
    assert_eq!(
        scene.api.read(&one("v1", "wide")).await["spec"],
        json!({ "width": 100, "height": 4 })
    );
    let (status, said) = scene
        .api
        .send(
            Method::POST,
            &widgets("v1beta1"),
            Some(&widget("unlucky", "1x13")),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{said}");

    scene.rt.shutdown().await.unwrap();
    scene.hook.shutdown().await.unwrap();
}
