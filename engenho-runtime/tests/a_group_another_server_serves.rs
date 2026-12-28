#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Json;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use engenho_apiserver::{
    ApiServer, ServerSanInputs, VerifiedClientCert, client_verifier_of, issue_server_material,
    load_or_generate_ca,
};
use engenho_config::{EngenhoConfig, KubeletBackendKind};
use engenho_kubelet::FakeBackend;
use engenho_runtime::Runtime;
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use shikumi::TieredConfig;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

const VERSION: &str = "/apis/m.example/v1";
const THINGS: &str = "/apis/m.example/v1/namespaces/default/things";
const API_SERVICE: &str = "/apis/apiregistration.k8s.io/v1/apiservices/v1.m.example";

/// Says what it serves, and of any other request what reached it.
async fn elsewhere(State(asked): State<Arc<AtomicUsize>>, request: Request) -> Response {
    let (mut parts, body) = request.into_parts();
    let Some(shown) = parts.extensions.get::<VerifiedClientCert>() else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    if parts.uri.path() == VERSION {
        return Json(json!({
            "kind": "APIResourceList", "apiVersion": "v1", "groupVersion": "m.example/v1",
            "resources": [
                { "name": "things", "singularName": "thing", "namespaced": true,
                  "kind": "Thing", "verbs": ["get", "list", "create"] },
                { "name": "things/status", "singularName": "", "namespaced": true,
                  "kind": "Thing", "verbs": ["get"] }
            ]
        }))
        .into_response();
    }
    if let Some(shown) = schemas_of(parts.uri.path()) {
        return Json(shown).into_response();
    }
    asked.fetch_add(1, Ordering::SeqCst);
    if parts.uri.path().ends_with("/exec") {
        let said = |name: &str| parts.headers[name].to_str().unwrap().to_string();
        let greeting = [&said("x-remote-user"), "\n"].concat();
        let answer = Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header("connection", "Upgrade")
            .header("upgrade", said("upgrade"))
            .header("sec-websocket-protocol", said("sec-websocket-protocol"))
            .body(Body::empty())
            .unwrap();
        let ours = parts.extensions.remove::<OnUpgrade>().unwrap();
        tokio::spawn(async move {
            let mut line = TokioIo::new(ours.await.unwrap());
            line.write_all(greeting.as_bytes()).await.unwrap();
            let (mut hears, mut speaks) = tokio::io::split(line);
            tokio::io::copy(&mut hears, &mut speaks).await.unwrap();
            speaks.shutdown().await.unwrap();
        });
        return answer;
    }
    if parts.uri.query().unwrap_or_default().contains("watch") {
        let (told, telling) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(1);
        tokio::spawn(async move {
            told.send(Ok("{\"type\":\"ADDED\"}\n".into())).await.ok();
            told.closed().await;
        });
        return Body::from_stream(futures_of(telling)).into_response();
    }
    let all = |name: &str| -> Vec<String> {
        parts
            .headers
            .get_all(name)
            .iter()
            .map(|v| v.to_str().unwrap().to_string())
            .collect()
    };
    let said = json!({
        "method": parts.method.as_str(),
        "path": parts.uri.path(),
        "query": parts.uri.query(),
        "shown": shown.common_name,
        "user": all("x-remote-user"),
        "groups": all("x-remote-group"),
        "authorization": all("authorization"),
        "body": String::from_utf8(
            axum::body::to_bytes(body, 1024).await.unwrap().to_vec()
        ).unwrap(),
    });
    (StatusCode::ACCEPTED, Json(said)).into_response()
}

/// The `OpenAPI` documents of `m.example`.
fn schemas_of(path: &str) -> Option<Value> {
    let gvk = json!({ "group": "m.example", "version": "v1", "kind": "Thing" });
    let thing = json!({
        "type": "object", "description": "A thing.",
        "x-kubernetes-group-version-kind": [gvk]
    });
    match path {
        "/openapi/v3" => Some(json!({ "paths": {
            "version": { "serverRelativeURL": "/openapi/v3/version?hash=1" },
            "apis/m.example/v1": {
                "serverRelativeURL": "/openapi/v3/apis/m.example/v1?hash=ABC"
            }
        } })),
        "/openapi/v3/apis/m.example/v1" => Some(json!({
            "openapi": "3.0.0", "components": { "schemas": { "example.m.v1.Thing": thing } }
        })),
        "/openapi/v2" => Some(json!({
            "swagger": "2.0",
            "definitions": {
                "example.m.v1.Thing": thing,
                "io.k8s.api.core.v1.Pod": { "description": "Not theirs to say." }
            }
        })),
        _ => None,
    }
}

fn futures_of(
    telling: tokio::sync::mpsc::Receiver<Result<String, std::io::Error>>,
) -> tokio_stream::wrappers::ReceiverStream<Result<String, std::io::Error>> {
    tokio_stream::wrappers::ReceiverStream::new(telling)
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
        for _ in 0..600 {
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

/// Whether the cluster says that `API_SERVICE` can be reached.
fn available(object: &Value) -> Option<bool> {
    let conditions = object["status"]["conditions"].as_array()?;
    let one = conditions.iter().find(|c| c["type"] == "Available")?;
    Some(one["status"] == "True")
}

/// engenho, and a server it was told serves `m.example`.
async fn joined(dir: &Path, its_dir: &Path) -> (Runtime, Api, ApiServer, Arc<AtomicUsize>) {
    let (rt, api) = boot(dir).await;

    // It learns who may speak for callers from the cluster, as upstream's do.
    let published = api
        .read("/api/v1/namespaces/kube-system/configmaps/extension-apiserver-authentication")
        .await;
    let trusted = published["data"]["requestheader-client-ca-file"]
        .as_str()
        .unwrap();
    assert_ne!(trusted, published["data"]["client-ca-file"]);
    let ca = load_or_generate_ca(its_dir).unwrap();
    let asked = Arc::new(AtomicUsize::new(0));
    let its = ApiServer::serve_over_tls(
        "127.0.0.1:0".parse().unwrap(),
        axum::Router::new()
            .fallback(elsewhere)
            .with_state(asked.clone()),
        issue_server_material(
            &ca,
            &ServerSanInputs {
                node_name: "things",
                listen_ip: None,
                extra_sans: &["things.default.svc".parse().unwrap()],
            },
        )
        .unwrap()
        .with_client_verifier(client_verifier_of(trusted).unwrap()),
    )
    .await
    .unwrap();

    api.make(
        "/apis/apiregistration.k8s.io/v1/apiservices",
        &json!({
            "apiVersion": "apiregistration.k8s.io/v1", "kind": "APIService",
            "metadata": { "name": "v1.m.example" },
            "spec": {
                "group": "m.example", "version": "v1",
                "groupPriorityMinimum": 100, "versionPriority": 10,
                "service": { "namespace": "default", "name": "things" },
                "caBundle": base64::engine::general_purpose::STANDARD.encode(ca.cert_pem())
            }
        }),
    )
    .await;
    api.until(API_SERVICE, |o| available(o) == Some(false))
        .await;
    let (status, said) = api.send(Method::GET, THINGS, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{said}");

    api.make(
        "/api/v1/namespaces/default/services",
        &json!({
            "apiVersion": "v1", "kind": "Service", "metadata": { "name": "things" },
            "spec": { "ports": [{ "name": "https", "port": 443 }] }
        }),
    )
    .await;
    api.make(
        "/api/v1/namespaces/default/endpoints",
        &json!({
            "apiVersion": "v1", "kind": "Endpoints", "metadata": { "name": "things" },
            "subsets": [{
                "addresses": [{ "ip": "127.0.0.1" }],
                "ports": [{ "name": "https", "port": its.local_addr().port() }]
            }]
        }),
    )
    .await;
    api.until(API_SERVICE, |o| available(o) == Some(true)).await;
    (rt, api, its, asked)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_served_by_another_server_is_reached_through_engenho() {
    let dir = tempfile::tempdir().unwrap();
    let its_dir = tempfile::tempdir().unwrap();
    let (rt, api, its, asked) = joined(dir.path(), its_dir.path()).await;

    // It is told who asks by engenho, whatever the caller says of itself.
    let answer = api
        .request(Method::POST, &[THINGS, "?fieldManager=me"].concat())
        .header("x-remote-user", "somebody")
        .body("what is sent")
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), StatusCode::ACCEPTED);
    let said: Value = answer.json().await.unwrap();
    assert_eq!(
        said,
        json!({
            "method": "POST", "path": THINGS, "query": "fieldManager=me",
            "shown": "front-proxy-client",
            "user": ["engenho-admin"], "groups": ["system:masters", "system:authenticated"],
            "authorization": [], "body": "what is sent"
        })
    );

    // What it serves is listed with what engenho serves.
    let groups = api.read("/apis").await;
    let listed = |name: &str| {
        groups["groups"]
            .as_array()
            .unwrap()
            .iter()
            .any(|g| g["name"] == name)
    };
    assert!(listed("m.example") && listed("apps"), "{groups}");
    assert_eq!(api.read(VERSION).await["resources"][0]["name"], "things");
    let whole: Value = api
        .request(Method::GET, "/apis")
        .header(
            "accept",
            "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList",
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let group = whole["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["metadata"]["name"] == "m.example")
        .unwrap();
    let thing = &group["versions"][0]["resources"][0];
    assert_eq!(thing["resource"], "things");
    assert_eq!(thing["subresources"][0]["subresource"], "status");

    // A watch is heard while it is still open.
    let mut watch = api
        .request(Method::GET, &[THINGS, "?watch=1"].concat())
        .send()
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(10), watch.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.as_ref(), b"{\"type\":\"ADDED\"}\n");
    drop(watch);

    // Who may not ask is stopped here.
    let reached = asked.load(Ordering::SeqCst);
    let nobody = |path: String| {
        api.client
            .get(["http://", &api.at.to_string(), &path].concat())
            .send()
    };
    let refused = nobody(THINGS.to_string()).await.unwrap().status();
    assert_eq!(refused, StatusCode::FORBIDDEN);
    let deeper = nobody([THINGS, "/one/two/three"].concat()).await.unwrap();
    assert_eq!(deeper.status(), StatusCode::NOT_FOUND);
    assert_eq!(asked.load(Ordering::SeqCst), reached);

    // It asks engenho whose a token is.
    api.make(
        "/api/v1/namespaces/default/serviceaccounts",
        &json!({ "apiVersion": "v1", "kind": "ServiceAccount", "metadata": { "name": "ana" } }),
    )
    .await;
    let made = api
        .make(
            "/api/v1/namespaces/default/serviceaccounts/ana/token",
            &json!({
                "apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest",
                "spec": { "audiences": ["things"] }
            }),
        )
        .await;
    let token = made["status"]["token"].as_str().unwrap();
    for (token, audiences, whose) in [
        (
            token,
            json!(["things", "others"]),
            Some("system:serviceaccount:default:ana"),
        ),
        (token, json!(["others"]), None),
        (token, json!([]), None),
        (api.token.as_str(), json!([]), Some("engenho-admin")),
        ("made-up", json!([]), None),
    ] {
        let status = api
            .make(
                "/apis/authentication.k8s.io/v1/tokenreviews",
                &json!({
                    "apiVersion": "authentication.k8s.io/v1", "kind": "TokenReview",
                    "spec": { "token": token, "audiences": audiences }
                }),
            )
            .await["status"]
            .take();
        assert_eq!(
            status["authenticated"],
            whose.is_some(),
            "{audiences}: {status}"
        );
        assert_eq!(status["user"]["username"].as_str(), whose, "{status}");
    }

    its.shutdown().await.unwrap();
    api.until(API_SERVICE, |o| available(o) == Some(false))
        .await;
    let (status, said) = api.send(Method::GET, THINGS, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{said}");
    rt.shutdown().await.unwrap();
}

/// Bytes go both ways over a connection that is taken over, and a server
/// that does not agree to it gives its answer instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exec_on_a_group_served_by_another_server_is_carried() {
    let dir = tempfile::tempdir().unwrap();
    let its_dir = tempfile::tempdir().unwrap();
    let (rt, api, its, _) = joined(dir.path(), its_dir.path()).await;
    let take_over = |path: &str| {
        api.request(Method::GET, &[THINGS, path].concat())
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header(
                "sec-websocket-protocol",
                "v5.channel.k8s.io, base64url.bearer.authorization.k8s.io.c2VjcmV0",
            )
            .send()
    };
    let agreed = take_over("/one/exec?command=sh").await.unwrap();
    assert_eq!(agreed.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert_eq!(agreed.headers()["upgrade"], "websocket");
    assert_eq!(
        agreed.headers()["sec-websocket-protocol"],
        "v5.channel.k8s.io",
        "the caller's token is not passed on"
    );
    let mut line = agreed.upgrade().await.unwrap();
    let mut heard = vec![0; "engenho-admin\n".len()];
    line.read_exact(&mut heard).await.unwrap();
    assert_eq!(heard, b"engenho-admin\n");
    let sent: Vec<u8> = (0..200_000_u32).map(|n| n.to_le_bytes()[0]).collect();
    let (mut hears, mut speaks) = tokio::io::split(line);
    let speaking = async {
        speaks.write_all(&sent).await.unwrap();
        speaks.shutdown().await.unwrap();
    };
    let mut back = Vec::new();
    let hearing = async { hears.read_to_end(&mut back).await.unwrap() };
    tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(speaking, hearing)
    })
    .await
    .unwrap();
    assert!(back == sent, "{} of {} came back", back.len(), sent.len());

    let declined = take_over("/one/status").await.unwrap();
    assert_eq!(declined.status(), StatusCode::ACCEPTED);
    let said: Value = declined.json().await.unwrap();
    assert_eq!(said["path"], [THINGS, "/one/status"].concat());

    rt.shutdown().await.unwrap();
    its.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_schemas_of_a_group_served_by_another_server_are_shown() {
    let dir = tempfile::tempdir().unwrap();
    let its_dir = tempfile::tempdir().unwrap();
    let (rt, api, its, _) = joined(dir.path(), its_dir.path()).await;

    let index = api.read("/openapi/v3").await;
    let at = &index["paths"]["apis/m.example/v1"]["serverRelativeURL"];
    assert_eq!(at, "/openapi/v3/apis/m.example/v1?hash=ABC", "{index}");
    assert!(index["paths"]["apis/apps/v1"].is_object());
    assert!(index["paths"]["version"].is_null());
    let theirs = api.read(at.as_str().unwrap()).await;
    let thing = &theirs["components"]["schemas"]["example.m.v1.Thing"];
    assert_eq!(thing["description"], "A thing.");

    let whole = api.read("/openapi/v2").await;
    let definitions = &whole["definitions"];
    assert_eq!(definitions["example.m.v1.Thing"]["description"], "A thing.");
    assert_ne!(
        definitions["io.k8s.api.core.v1.Pod"]["description"],
        "Not theirs to say."
    );

    rt.shutdown().await.unwrap();
    its.shutdown().await.unwrap();
}
