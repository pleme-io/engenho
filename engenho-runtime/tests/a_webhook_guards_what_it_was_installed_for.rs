#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::Uri;
use base64::Engine as _;
use engenho_apiserver::{ApiServer, ServerSanInputs, issue_server_material, load_or_generate_ca};
use engenho_config::{AdmissionWebhooks, EngenhoConfig, KubeletBackendKind};
use engenho_kubelet::FakeBackend;
use engenho_runtime::Runtime;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use shikumi::TieredConfig;

type Seen = Arc<Mutex<Vec<Value>>>;

/// Labels a pod `touched`; refuses one labelled `forbidden`, and the removal
/// of one labelled `kept`.
async fn answer(State(seen): State<Seen>, uri: Uri, Json(review): Json<Value>) -> Json<Value> {
    let asked = &review["request"];
    seen.lock().unwrap().push(asked.clone());
    let label = |object: &str, name: &str| {
        asked[object]["metadata"]["labels"][name].as_str() == Some("yes")
    };
    let mut response = json!({ "uid": asked["uid"], "allowed": true });
    if uri.path() == "/touch" {
        if asked["operation"] != "DELETE" {
            let labels = &asked["object"]["metadata"]["labels"];
            let ops = if labels.is_object() {
                json!([{ "op": "add", "path": "/metadata/labels/touched", "value": "yes" }])
            } else {
                json!([{ "op": "add", "path": "/metadata/labels", "value": { "touched": "yes" } }])
            };
            response["patchType"] = json!("JSONPatch");
            response["patch"] =
                json!(base64::engine::general_purpose::STANDARD.encode(ops.to_string()));
        }
    } else if uri.path() == "/mend" {
        if asked["object"]["spec"]["owner"].is_null() {
            let ops = json!([{ "op": "add", "path": "/spec/owner", "value": "guard" }]);
            response["patchType"] = json!("JSONPatch");
            response["patch"] =
                json!(base64::engine::general_purpose::STANDARD.encode(ops.to_string()));
        }
    } else if uri.path() == "/slow" {
        tokio::time::sleep(Duration::from_millis(100)).await;
    } else if uri.path() == "/parts" {
        let object = &asked["object"];
        if object["spec"]["replicas"] == 9 || object.to_string().contains("forbidden") {
            response["allowed"] = json!(false);
            response["status"] = json!({ "message": "the guard says no" });
        }
    } else if label("object", "forbidden")
        || (asked["operation"] == "DELETE" && label("oldObject", "kept"))
    {
        response["allowed"] = json!(false);
        response["status"] = json!({ "message": "the guard says no" });
    }
    Json(json!({
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "response": response,
    }))
}

/// Whether engenho itself wrote what was asked about.
fn own(asked: &Value) -> bool {
    asked["userInfo"]["username"]
        .as_str()
        .is_some_and(|who| who.starts_with("system:node:") || who.starts_with("system:kube-"))
}

struct Guard {
    server: ApiServer,
    seen: Seen,
    authority: String,
    _dir: tempfile::TempDir,
}

impl Guard {
    /// A server only `authority` vouches for, as `guard.default.svc`.
    async fn stand() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ca = load_or_generate_ca(dir.path()).unwrap();
        let material = issue_server_material(
            &ca,
            &ServerSanInputs {
                node_name: "guard",
                listen_ip: None,
                extra_sans: &["guard.default.svc".parse().unwrap()],
            },
        )
        .unwrap();
        let seen = Seen::default();
        let app = axum::Router::new()
            .fallback(axum::routing::post(answer))
            .with_state(seen.clone());
        let server = ApiServer::serve_over_tls("127.0.0.1:0".parse().unwrap(), app, material)
            .await
            .unwrap();
        Self {
            server,
            seen,
            authority: base64::engine::general_purpose::STANDARD.encode(ca.cert_pem()),
            _dir: dir,
        }
    }

    fn configuration(&self, kind: &str, path: &str, service: &str, trusted: bool) -> Value {
        let mut client = json!({
            "service": { "namespace": "default", "name": service, "path": path }
        });
        if trusted {
            client["caBundle"] = json!(self.authority);
        }
        json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": kind,
            "metadata": { "name": "guard" },
            "webhooks": [{
                "name": "guard.example.io",
                "clientConfig": client,
                "rules": [{
                    "operations": ["CREATE", "DELETE"],
                    "apiGroups": [""], "apiVersions": ["v1"], "resources": ["pods"]
                }],
                "failurePolicy": "Fail",
                "sideEffects": "None",
                "admissionReviewVersions": ["v1"]
            }]
        })
    }
}

struct Api {
    client: reqwest::Client,
    at: SocketAddr,
    token: String,
}

impl Api {
    async fn send(&self, method: Method, path: &str, body: Option<&Value>) -> (StatusCode, Value) {
        let mut request = self
            .client
            .request(method, ["http://", &self.at.to_string(), path].concat())
            .bearer_auth(&self.token);
        if let Some(body) = body {
            request = request.json(body);
        }
        let answer = request.send().await.unwrap();
        (answer.status(), answer.json().await.unwrap_or(Value::Null))
    }

    /// The same server as an account of `default` sees it.
    async fn account(&self, name: &str) -> Arc<Self> {
        let accounts = "/api/v1/namespaces/default/serviceaccounts";
        self.make(
            accounts,
            &json!({ "apiVersion": "v1", "kind": "ServiceAccount", "metadata": { "name": name } }),
        )
        .await;
        let (status, made) = self
            .send(
                Method::POST,
                &[accounts, "/", name, "/token"].concat(),
                Some(&json!({
                    "apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "spec": {}
                })),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{made}");
        Arc::new(Self {
            client: self.client.clone(),
            at: self.at,
            token: made["status"]["token"].as_str().unwrap().to_string(),
        })
    }

    async fn make(&self, path: &str, body: &Value) {
        let (status, said) = self.send(Method::POST, path, Some(body)).await;
        assert_eq!(status, StatusCode::CREATED, "{path}: {said}");
    }

    async fn make_pod(&self, name: &str, labels: Value) -> (StatusCode, Value) {
        let pod = json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": { "name": name, "labels": labels },
            "spec": { "containers": [{ "name": "main", "image": "podinfo:6" }] }
        });
        self.send(Method::POST, PODS, Some(&pod)).await
    }
}

const PODS: &str = "/api/v1/namespaces/default/pods";
const HOOKS: &str = "/apis/admissionregistration.k8s.io/v1";

async fn boot(dir: &Path, webhooks: AdmissionWebhooks) -> (Runtime, Api) {
    boot_with(dir, |cfg| cfg.runtime.admission_webhooks = webhooks).await
}

async fn boot_with(dir: &Path, edit: impl FnOnce(&mut EngenhoConfig)) -> (Runtime, Api) {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    support::place(&mut cfg, dir);
    cfg.runtime.node_name = "node-A".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 10;
    cfg.runtime.tls.enabled = false;
    edit(&mut cfg);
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

/// A Service of `name` whose one endpoint is the guard.
async fn publish(api: &Api, name: &str, at: SocketAddr) {
    api.make(
        "/api/v1/namespaces/default/services",
        &json!({
            "apiVersion": "v1", "kind": "Service",
            "metadata": { "name": name },
            "spec": { "ports": [{ "name": "https", "port": 443 }] }
        }),
    )
    .await;
    api.make(
        "/api/v1/namespaces/default/endpoints",
        &json!({
            "apiVersion": "v1", "kind": "Endpoints",
            "metadata": { "name": name },
            "subsets": [{
                "addresses": [{ "ip": at.ip().to_string() }],
                "ports": [{ "name": "https", "port": at.port() }]
            }]
        }),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_admission_webhook_is_called_and_its_authority_is_checked() {
    let dir = tempfile::tempdir().unwrap();
    let guard = Guard::stand().await;
    let (rt, api) = boot(dir.path(), AdmissionWebhooks::Enforce).await;
    publish(&api, "guard", guard.server.local_addr()).await;
    publish(&api, "stranger", guard.server.local_addr()).await;
    let validating = "ValidatingWebhookConfiguration";
    let validatings = [HOOKS, "/validatingwebhookconfigurations"].concat();
    api.make(
        &[HOOKS, "/mutatingwebhookconfigurations"].concat(),
        &guard.configuration("MutatingWebhookConfiguration", "/touch", "guard", true),
    )
    .await;
    api.make(
        &validatings,
        &guard.configuration(validating, "/judge", "guard", true),
    )
    .await;

    let (status, pod) = api.make_pod("plain", json!({ "kept": "yes" })).await;
    assert_eq!(status, StatusCode::CREATED, "{pod}");
    assert_eq!(pod["metadata"]["labels"]["touched"], "yes", "{pod}");

    let (status, said) = api.make_pod("bad", json!({ "forbidden": "yes" })).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(
        said["message"]
            .as_str()
            .unwrap()
            .contains("the guard says no"),
        "{said}"
    );

    let plain = [PODS, "/plain"].concat();
    let (status, _) = api.send(Method::DELETE, &plain, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "a delete is asked about too");
    assert_eq!(api.send(Method::GET, &plain, None).await.0, StatusCode::OK);

    api.make(
        "/apis/apps/v1/namespaces/default/deployments",
        &json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": { "name": "web" },
            "spec": {
                "replicas": 1,
                "selector": { "matchLabels": { "app": "web" } },
                "template": {
                    "metadata": { "labels": { "app": "web" } },
                    "spec": { "containers": [{ "name": "main", "image": "podinfo:6" }] }
                }
            }
        }),
    )
    .await;
    let mut made = Value::Null;
    for _ in 0..200 {
        let (_, pods) = api
            .send(
                Method::GET,
                &[PODS, "?labelSelector=app%3Dweb"].concat(),
                None,
            )
            .await;
        if let Some(pod) = pods["items"].get(0) {
            made = pod.clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        made["metadata"]["labels"]["touched"], "yes",
        "what a controller makes is asked about too: {made}"
    );
    assert!(guard.seen.lock().unwrap().iter().any(|asked| {
        asked["userInfo"]["username"] == "system:serviceaccount:kube-system:replicaset-controller"
            && asked["name"] == made["metadata"]["name"]
    }));

    for (service, trusted, says) in [
        ("guard", false, "certificate"),
        ("stranger", true, "certificate"),
    ] {
        let one = [validatings.as_str(), "/guard"].concat();
        let (status, said) = api.send(Method::DELETE, &one, None).await;
        assert_eq!(status, StatusCode::OK, "it cannot guard itself: {said}");
        api.make(
            &validatings,
            &guard.configuration(validating, "/judge", service, trusted),
        )
        .await;
        let before = guard.seen.lock().unwrap().len();
        let (status, said) = api.make_pod("untold", json!({})).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{said}");
        let why = said["message"].as_str().unwrap();
        assert!(
            why.contains("failed calling webhook") && why.contains(says),
            "{service}, trusted {trusted}: {why}"
        );
        assert!(
            guard.seen.lock().unwrap()[before..]
                .iter()
                .all(|asked| asked["object"]["metadata"]["labels"]["touched"].is_null()),
            "a server that is not the webhook is told nothing"
        );
    }

    rt.shutdown().await.unwrap();
    guard.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_webhook_is_asked_about_a_status_and_an_exec() {
    let dir = tempfile::tempdir().unwrap();
    let guard = Guard::stand().await;
    let (rt, api) = boot(dir.path(), AdmissionWebhooks::Enforce).await;
    publish(&api, "guard", guard.server.local_addr()).await;
    let mut parts = guard.configuration("ValidatingWebhookConfiguration", "/parts", "guard", true);
    parts["webhooks"][0]["rules"] = json!([{
        "operations": ["*"], "apiGroups": ["", "apps"], "apiVersions": ["v1"],
        "resources": [
            "pods/status", "pods/exec", "pods/eviction",
            "serviceaccounts/token", "deployments/scale"
        ]
    }]);
    api.make(
        &[HOOKS, "/validatingwebhookconfigurations"].concat(),
        &parts,
    )
    .await;
    let (status, said) = api.make_pod("plain", json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    api.make(
        "/apis/apps/v1/namespaces/default/deployments",
        &json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": { "name": "web" },
            "spec": {
                "replicas": 0,
                "selector": { "matchLabels": { "app": "web" } },
                "template": {
                    "metadata": { "labels": { "app": "web" } },
                    "spec": { "containers": [{ "name": "main", "image": "podinfo:6" }] }
                }
            }
        }),
    )
    .await;
    api.make(
        "/api/v1/namespaces/default/serviceaccounts",
        &json!({
            "apiVersion": "v1", "kind": "ServiceAccount", "metadata": { "name": "bot" }
        }),
    )
    .await;
    assert!(
        guard.seen.lock().unwrap().iter().all(own),
        "a rule for a part does not name the object"
    );
    let last = || {
        let seen = guard.seen.lock().unwrap();
        seen.iter().rfind(|asked| !own(asked)).cloned().unwrap()
    };
    let merge = |path: &str, body: Value| {
        api.client
            .patch(["http://", &api.at.to_string(), path].concat())
            .bearer_auth(&api.token)
            .header("content-type", "application/merge-patch+json")
            .body(body.to_string())
            .send()
    };

    let pod_status = [PODS, "/plain/status"].concat();
    let refused = merge(&pod_status, json!({ "status": { "message": "forbidden" } }))
        .await
        .unwrap();
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);
    let asked = last();
    assert_eq!(asked["operation"], "UPDATE");
    assert_eq!(asked["subResource"], "status");
    assert_eq!(asked["resource"]["resource"], "pods");
    assert_eq!(asked["object"]["kind"], "Pod");
    assert_eq!(asked["oldObject"]["metadata"]["name"], "plain");
    let taken = merge(&pod_status, json!({ "status": { "message": "fine" } }))
        .await
        .unwrap();
    assert_eq!(taken.status(), StatusCode::OK);

    let scale = "/apis/apps/v1/namespaces/default/deployments/web/scale";
    let refused = merge(scale, json!({ "spec": { "replicas": 9 } }))
        .await
        .unwrap();
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);
    let asked = last();
    assert_eq!(
        asked["kind"],
        json!({ "group": "autoscaling", "version": "v1", "kind": "Scale" })
    );
    assert_eq!(asked["resource"]["group"], "apps");
    assert_eq!(asked["oldObject"]["spec"]["replicas"], 0);
    let dry = [scale, "?dryRun=All"].concat();
    let taken = merge(&dry, json!({ "spec": { "replicas": 2 } }))
        .await
        .unwrap();
    assert_eq!(taken.status(), StatusCode::OK);
    assert_eq!(last()["dryRun"], true);
    let (_, now) = api.send(Method::GET, scale, None).await;
    assert_eq!(
        now["spec"]["replicas"].as_i64().unwrap_or(0),
        0,
        "neither the refused scale nor the dry one is written: {now}"
    );

    let exec = |command: &str| {
        let path = [PODS, "/plain/exec?stdout=true&command=", command].concat();
        api.client
            .get(["http://", &api.at.to_string(), &path].concat())
            .bearer_auth(&api.token)
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
            .header("sec-websocket-protocol", "v5.channel.k8s.io")
            .send()
    };
    assert_eq!(
        exec("forbidden").await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let asked = last();
    assert_eq!(asked["operation"], "CONNECT");
    assert_eq!(asked["subResource"], "exec");
    assert_eq!(asked["name"], "plain");
    assert_eq!(asked["options"], Value::Null);
    assert_eq!(
        asked["object"],
        json!({
            "apiVersion": "v1", "kind": "PodExecOptions",
            "command": ["forbidden"], "stdout": true
        })
    );
    assert_ne!(
        exec("true").await.unwrap().status(),
        StatusCode::FORBIDDEN,
        "one it lets through goes on"
    );

    let (status, said) = api
        .send(
            Method::POST,
            "/api/v1/namespaces/default/serviceaccounts/bot/token",
            Some(&json!({
                "apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest",
                "spec": { "audiences": ["forbidden"] }
            })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{said}");
    assert_eq!(last()["kind"]["kind"], "TokenRequest");

    let (status, said) = api
        .send(
            Method::POST,
            &[PODS, "/plain/eviction"].concat(),
            Some(&json!({
                "apiVersion": "policy/v1", "kind": "Eviction",
                "metadata": { "name": "plain", "labels": { "forbidden": "yes" } }
            })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{said}");
    let (status, _) = api
        .send(Method::GET, &[PODS, "/plain"].concat(), None)
        .await;
    assert_eq!(status, StatusCode::OK, "it was not evicted");

    rt.shutdown().await.unwrap();
    guard.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audited_webhook_is_asked_and_holds_nothing_back() {
    let dir = tempfile::tempdir().unwrap();
    let guard = Guard::stand().await;
    let (rt, api) = boot(dir.path(), AdmissionWebhooks::Audit).await;
    publish(&api, "guard", guard.server.local_addr()).await;
    api.make(
        &[HOOKS, "/validatingwebhookconfigurations"].concat(),
        &guard.configuration("ValidatingWebhookConfiguration", "/judge", "guard", true),
    )
    .await;
    let (status, said) = api.make_pod("bad", json!({ "forbidden": "yes" })).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    for _ in 0..100 {
        if !guard.seen.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(guard.seen.lock().unwrap()[0]["dryRun"], true);
    rt.shutdown().await.unwrap();
    guard.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_policy_written_as_expressions_is_enforced() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), AdmissionWebhooks::Enforce).await;
    let policies = [HOOKS, "/validatingadmissionpolicies"].concat();
    let bindings = [HOOKS, "/validatingadmissionpolicybindings"].concat();
    let policy = |validations: Value| {
        json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": { "name": "images" },
            "spec": {
                "paramKind": { "apiVersion": "v1", "kind": "ConfigMap" },
                "matchConstraints": { "resourceRules": [{
                    "operations": ["CREATE"],
                    "apiGroups": [""], "apiVersions": ["v1"], "resources": ["pods"]
                }] },
                "variables": [
                    { "name": "images", "expression": "object.spec.containers.map(c, c.image)" }
                ],
                "validations": validations
            }
        })
    };
    let bound = |name: &str, actions: Value, labels: Value| {
        json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": { "name": name },
            "spec": {
                "policyName": "images",
                "paramRef": { "name": "allowed", "parameterNotFoundAction": "Deny" },
                "matchResources": { "objectSelector": { "matchLabels": labels } },
                "validationActions": actions
            }
        })
    };

    let (status, said) = api
        .send(
            Method::POST,
            &policies,
            Some(&policy(json!([{ "expression": "object.(" }]))),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{said}");
    api.make(
        &policies,
        &policy(json!([{
            "expression": "variables.images.all(i, i.startsWith(params.data.prefix))",
            "messageExpression": "'an image must start with ' + params.data.prefix",
            "reason": "Forbidden"
        }])),
    )
    .await;
    let (status, _) = api.make_pod("unbound", json!({ "tier": "deny" })).await;
    assert_eq!(status, StatusCode::CREATED, "a policy nobody bound");

    api.make(
        &bindings,
        &bound("deny", json!(["Deny"]), json!({ "tier": "deny" })),
    )
    .await;
    api.make(
        &bindings,
        &bound("warn", json!(["Warn"]), json!({ "tier": "warn" })),
    )
    .await;

    let (status, said) = api.make_pod("early", json!({ "tier": "deny" })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{said}");
    assert!(
        said["message"]
            .as_str()
            .unwrap()
            .contains("no params found"),
        "{said}"
    );
    let maps = "/api/v1/namespaces/default/configmaps";
    let map = |prefix: &str| {
        json!({
            "apiVersion": "v1", "kind": "ConfigMap",
            "metadata": { "name": "allowed" }, "data": { "prefix": prefix }
        })
    };
    api.make(maps, &map("example.com/")).await;
    let (status, said) = api.make_pod("foreign", json!({ "tier": "deny" })).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{said}");
    assert_eq!(
        said["message"],
        "pods \"foreign\" is forbidden: ValidatingAdmissionPolicy 'images' with binding 'deny' \
         denied request: an image must start with example.com/"
    );
    let (status, _) = api.make_pod("other", json!({})).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "its binding is not about this one"
    );

    let answer = api
        .client
        .post(["http://", &api.at.to_string(), PODS].concat())
        .bearer_auth(&api.token)
        .json(&json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": { "name": "warned", "labels": { "tier": "warn" } },
            "spec": { "containers": [{ "name": "main", "image": "podinfo:6" }] }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), StatusCode::CREATED);
    let warning = answer.headers()["warning"].to_str().unwrap();
    assert!(
        warning.contains("an image must start with example.com/"),
        "{warning}"
    );

    let (status, _) = api
        .send(Method::PUT, &[maps, "/allowed"].concat(), Some(&map("pod")))
        .await;
    assert_eq!(status, StatusCode::OK);
    let (status, said) = api.make_pod("now", json!({ "tier": "deny" })).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");

    rt.shutdown().await.unwrap();
}

const QUOTAS: &str = "/api/v1/namespaces/default/resourcequotas";

fn quota(hard: Value) -> Value {
    json!({
        "apiVersion": "v1", "kind": "ResourceQuota",
        "metadata": { "name": "share" }, "spec": { "hard": hard }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_given_a_share_is_refused_past_it() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), AdmissionWebhooks::Enforce).await;
    api.make(QUOTAS, &quota(json!({ "pods": "3", "requests.cpu": "1" })))
        .await;

    let (status, said) = api.make_pod("silent", json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{said}");
    assert_eq!(
        said["message"],
        "pods \"silent\" is forbidden: failed quota: share: must specify requests.cpu for: main"
    );
    api.make(
        "/api/v1/namespaces/default/limitranges",
        &json!({
            "apiVersion": "v1", "kind": "LimitRange", "metadata": { "name": "sizes" },
            "spec": { "limits": [{
                "type": "Container",
                "defaultRequest": { "cpu": "100m" }, "max": { "cpu": "500m" }
            }] }
        }),
    )
    .await;

    let api = Arc::new(api);
    let mut writers = tokio::task::JoinSet::new();
    for n in 0..8 {
        let api = api.clone();
        writers.spawn(async move {
            let name = ["pod-", &n.to_string()].concat();
            api.make_pod(&name, json!({})).await
        });
    }
    let answers = writers.join_all().await;
    let (made, refused): (Vec<_>, Vec<_>) = answers
        .iter()
        .partition(|(status, _)| *status == StatusCode::CREATED);
    assert_eq!(made.len(), 3, "{answers:?}");
    let resources = &made[0].1["spec"]["containers"][0]["resources"];
    assert_eq!(resources["requests"]["cpu"], "100m");
    assert_eq!(resources["limits"]["cpu"], "500m");
    for (status, said) in &refused {
        assert_eq!(*status, StatusCode::FORBIDDEN, "{said}");
        let said = said["message"].as_str().unwrap();
        assert!(
            said.ends_with(
                "exceeded quota: share, requested: pods=1, used: pods=3, limited: pods=3"
            ),
            "{said}"
        );
    }
    let share = [QUOTAS, "/share"].concat();
    let (_, seen) = api.send(Method::GET, &share, None).await;
    assert_eq!(
        seen["status"]["used"],
        json!({ "pods": "3", "requests.cpu": "300m" })
    );

    let one = [PODS, "/", made[0].1["metadata"]["name"].as_str().unwrap()].concat();
    let now = json!({ "gracePeriodSeconds": 0 });
    let (status, _) = api.send(Method::DELETE, &one, Some(&now)).await;
    assert_eq!(status, StatusCode::OK);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let (status, said) = api.make_pod("again", json!({})).await;
        if status == StatusCode::CREATED {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "room that came free is never given: {said}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let mut big = json!({
        "apiVersion": "v1", "kind": "Pod", "metadata": { "name": "big" },
        "spec": { "containers": [{
            "name": "main", "image": "podinfo:6", "resources": { "limits": { "cpu": "2" } }
        }] }
    });
    let (status, said) = api.send(Method::POST, PODS, Some(&big)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        said["message"],
        "pods \"big\" is forbidden: maximum cpu usage per Container is 500m, but limit is more"
    );
    big["metadata"]["namespace"] = json!("kube-system");
    let elsewhere = "/api/v1/namespaces/kube-system/pods";
    let (status, said) = api.send(Method::POST, elsewhere, Some(&big)).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    assert_eq!(
        said["spec"]["containers"][0]["resources"]["requests"]["cpu"],
        "2"
    );
    rt.shutdown().await.unwrap();
}

const MAPS: &str = "/api/v1/namespaces/default/configmaps";

/// `many` configmaps written at once by `who`; each counts itself in `done`.
fn flood(
    who: &Arc<Api>,
    round: &'static str,
    many: usize,
    done: &Arc<AtomicUsize>,
) -> tokio::task::JoinSet<reqwest::Response> {
    let mut writers = tokio::task::JoinSet::new();
    for n in 0..many {
        let (who, done) = (who.clone(), done.clone());
        writers.spawn(async move {
            let name = [round, "-", &n.to_string()].concat();
            let map = json!({
                "apiVersion": "v1", "kind": "ConfigMap",
                "metadata": { "name": name }
            });
            let answer = who
                .client
                .post(["http://", &who.at.to_string(), MAPS].concat())
                .bearer_auth(&who.token)
                .json(&map)
                .send()
                .await
                .unwrap();
            done.fetch_add(1, Ordering::SeqCst);
            answer
        });
    }
    writers
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_busy_caller_cannot_starve_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let guard = Guard::stand().await;
    let (rt, api) = boot_with(dir.path(), |cfg| cfg.runtime.requests_at_once = 8).await;
    publish(&api, "guard", guard.server.local_addr()).await;
    api.make(
        "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings",
        &json!({
            "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
            "metadata": { "name": "accounts" },
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole",
                "name": "cluster-admin"
            },
            "subjects": [{
                "apiGroup": "rbac.authorization.k8s.io", "kind": "Group",
                "name": "system:serviceaccounts:default"
            }]
        }),
    )
    .await;
    let busy = api.account("busy").await;
    let quiet = api.account("quiet").await;
    let mut slow = guard.configuration("ValidatingWebhookConfiguration", "/slow", "guard", true);
    slow["webhooks"][0]["rules"][0]["resources"] = json!(["configmaps"]);
    api.make(&[HOOKS, "/validatingwebhookconfigurations"].concat(), &slow)
        .await;

    let done = Arc::new(AtomicUsize::new(0));
    let mut writers = flood(&busy, "first", 80, &done);
    while done.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let lease = json!({
        "apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
        "metadata": { "name": "busy" }, "spec": { "holderIdentity": "busy" }
    });
    busy.make(
        "/apis/coordination.k8s.io/v1/namespaces/default/leases",
        &lease,
    )
    .await;
    let at_lease = done.load(Ordering::SeqCst);
    for _ in 0..4 {
        let (status, _) = quiet.send(Method::GET, PODS, None).await;
        assert_eq!(status, StatusCode::OK);
    }
    let at_quiet = done.load(Ordering::SeqCst);
    assert!(at_lease < 20, "a lease waited for {at_lease} of 80");
    assert!(at_quiet < 60, "another caller waited for {at_quiet} of 80");
    while let Some(answer) = writers.join_next().await {
        let answer = answer.unwrap();
        assert_eq!(answer.status(), StatusCode::CREATED);
        assert!(
            answer
                .headers()
                .contains_key("x-kubernetes-pf-flowschema-uid")
        );
    }

    let flow = "/apis/flowcontrol.apiserver.k8s.io/v1";
    let low = [flow, "/prioritylevelconfigurations/workload-low"].concat();
    let (_, mut level) = api.send(Method::GET, &low, None).await;
    level["spec"]["limited"]["limitResponse"] = json!({ "type": "Reject" });
    let (status, said) = api.send(Method::PUT, &low, Some(&level)).await;
    assert_eq!(status, StatusCode::OK, "{said}");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let mut turned_away = 0;
    for answer in flood(&busy, "second", 30, &done).join_all().await {
        if answer.status() == StatusCode::CREATED {
            continue;
        }
        assert_eq!(answer.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(answer.headers()["retry-after"], "1");
        let said: Value = answer.json().await.unwrap();
        assert_eq!(said["reason"], "TooManyRequests");
        turned_away += 1;
    }
    assert!((1..30).contains(&turned_away), "{turned_away} of 30");

    let schema = [flow, "/flowschemas/service-accounts"].concat();
    let mut says = Value::Null;
    for _ in 0..100 {
        (_, says) = api.send(Method::GET, &schema, None).await;
        if says["status"]["conditions"][0]["type"] == "Dangling" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(says["status"]["conditions"][0]["status"], "False", "{says}");

    rt.shutdown().await.unwrap();
    guard.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_webhook_may_mend_an_object_before_it_is_judged() {
    const GADGETS: &str = "/apis/example.com/v1/gadgets";
    let dir = tempfile::tempdir().unwrap();
    let guard = Guard::stand().await;
    let (rt, api) = boot_with(dir.path(), |cfg| cfg.controllers.enable.crd = true).await;
    publish(&api, "guard", guard.server.local_addr()).await;
    api.make(
        "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
        &json!({
            "apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
            "metadata": { "name": "gadgets.example.com" },
            "spec": {
                "group": "example.com", "scope": "Cluster",
                "names": { "plural": "gadgets", "singular": "gadget", "kind": "Gadget" },
                "versions": [{
                    "name": "v1", "served": true, "storage": true,
                    "schema": { "openAPIV3Schema": {
                        "type": "object",
                        "properties": { "spec": {
                            "type": "object", "required": ["owner"],
                            "properties": {
                                "owner": { "type": "string" }, "size": { "type": "integer" }
                            }
                        } }
                    } }
                }]
            }
        }),
    )
    .await;
    for _ in 0..200 {
        if api.send(Method::GET, GADGETS, None).await.0 == StatusCode::OK {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let gadget = |name: &str, spec: Value| {
        json!({
            "apiVersion": "example.com/v1", "kind": "Gadget",
            "metadata": { "name": name }, "spec": spec
        })
    };
    let lacking = gadget("lacking", json!({}));
    let (status, said) = api.send(Method::POST, GADGETS, Some(&lacking)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{said}");

    for (kind, path) in [
        ("MutatingWebhookConfiguration", "/mend"),
        ("ValidatingWebhookConfiguration", "/judge"),
    ] {
        let mut config = guard.configuration(kind, path, "guard", true);
        config["webhooks"][0]["rules"][0] = json!({
            "operations": ["CREATE"], "apiGroups": ["example.com"],
            "apiVersions": ["v1"], "resources": ["gadgets"]
        });
        let plural = [HOOKS, "/", &kind.to_lowercase(), "s"].concat();
        api.make(&plural, &config).await;
    }
    let (status, said) = api.send(Method::POST, GADGETS, Some(&lacking)).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    assert_eq!(said["spec"]["owner"], "guard");
    let owners: Vec<Value> = guard
        .seen
        .lock()
        .unwrap()
        .drain(..)
        .map(|asked| asked["object"]["spec"]["owner"].clone())
        .collect();
    assert_eq!(owners, [Value::Null, json!("guard")], "mended, then judged");

    // What is still wrong after it was mended is refused, and no webhook
    // that judges is asked about it.
    let wrong = gadget("wrong", json!({ "size": "big" }));
    let (status, said) = api.send(Method::POST, GADGETS, Some(&wrong)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{said}");
    assert!(said.to_string().contains("spec.size"), "{said}");
    assert!(!said.to_string().contains("owner"), "{said}");
    assert_eq!(guard.seen.lock().unwrap().len(), 1);

    rt.shutdown().await.unwrap();
    guard.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_policy_written_as_expressions_may_change_an_object() {
    const BETA: &str = "/apis/admissionregistration.k8s.io/v1beta1";
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), AdmissionWebhooks::Enforce).await;
    let policies = [BETA, "/mutatingadmissionpolicies"].concat();
    let policy = |name: &str, again: &str, mutations: Value| {
        json!({
            "apiVersion": "admissionregistration.k8s.io/v1beta1",
            "kind": "MutatingAdmissionPolicy",
            "metadata": { "name": name },
            "spec": {
                "matchConstraints": { "resourceRules": [{
                    "operations": ["CREATE"],
                    "apiGroups": [""], "apiVersions": ["v1"], "resources": ["pods"]
                }] },
                "reinvocationPolicy": again,
                "mutations": mutations
            }
        })
    };
    let wrong = policy(
        "wrong",
        "Never",
        json!([{ "patchType": "ApplyConfiguration",
                 "applyConfiguration": { "expression": "Nothing{ spec: 1 }" } }]),
    );
    let (status, said) = api.send(Method::POST, &policies, Some(&wrong)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{said}");

    // The first sees what the second did, because it asks to.
    api.make(
        &policies,
        &policy(
            "a-counts",
            "IfNeeded",
            json!([{ "patchType": "JSONPatch", "jsonPatch": { "expression":
                "[JSONPatch{ op: 'add', path: '/metadata/annotations', \
                   value: {'containers': string(object.spec.containers.size())} }]" } }]),
        ),
    )
    .await;
    api.make(
        &policies,
        &policy(
            "b-sidecar",
            "Never",
            json!([{ "patchType": "ApplyConfiguration", "applyConfiguration": { "expression":
                "Object{ spec: Object.spec{ containers: [Object.spec.containers{ \
                   name: 'beside', image: object.spec.containers[0].image }] } }" } }]),
        ),
    )
    .await;
    let (status, said) = api.make_pod("before", json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    assert_eq!(
        said["spec"]["containers"].as_array().unwrap().len(),
        1,
        "nobody bound them"
    );
    for name in ["a-counts", "b-sidecar"] {
        api.make(
            &[BETA, "/mutatingadmissionpolicybindings"].concat(),
            &json!({
                "apiVersion": "admissionregistration.k8s.io/v1beta1",
                "kind": "MutatingAdmissionPolicyBinding",
                "metadata": { "name": name },
                "spec": { "policyName": name }
            }),
        )
        .await;
    }
    let (status, said) = api.make_pod("after", json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    let containers = said["spec"]["containers"].as_array().unwrap();
    assert_eq!(containers.len(), 2, "{said}");
    assert_eq!(containers[1]["name"], "beside");
    assert_eq!(containers[1]["image"], containers[0]["image"]);
    assert_eq!(said["metadata"]["annotations"]["containers"], "2");

    rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_webhook_is_asked_about_a_status_engenho_writes_itself() {
    let dir = tempfile::tempdir().unwrap();
    let guard = Guard::stand().await;
    let (rt, api) = boot(dir.path(), AdmissionWebhooks::Enforce).await;
    publish(&api, "guard", guard.server.local_addr()).await;
    let mut parts = guard.configuration("ValidatingWebhookConfiguration", "/parts", "guard", true);
    parts["webhooks"][0]["rules"] = json!([{
        "operations": ["UPDATE"], "apiGroups": [""], "apiVersions": ["v1"],
        "resources": ["pods/status"]
    }]);
    api.make(
        &[HOOKS, "/validatingwebhookconfigurations"].concat(),
        &parts,
    )
    .await;
    // The guard refuses whatever says "forbidden", as this pod's name does.
    for name in ["plain", "forbidden"] {
        let (status, said) = api.make_pod(name, json!({})).await;
        assert_eq!(status, StatusCode::CREATED, "{said}");
    }
    let asked = |name: &str| {
        let seen = guard.seen.lock().unwrap();
        seen.iter()
            .find(|asked| own(asked) && asked["name"] == name)
            .cloned()
    };
    let read = async |name: &str| {
        let path = [PODS, "/", name].concat();
        api.send(Method::GET, &path, None).await.1
    };
    for _ in 0..400 {
        if read("plain").await["status"]["phase"] == "Running" && asked("forbidden").is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(read("plain").await["status"]["phase"], "Running");
    let shown = asked("plain").expect("engenho's own write is put to it");
    assert_eq!(shown["subResource"], "status");
    assert_eq!(shown["object"]["kind"], "Pod");
    assert_ne!(shown["object"]["status"], shown["oldObject"]["status"]);
    asked("forbidden").expect("and so is the one it refuses");
    let kept = read("forbidden").await;
    assert_ne!(
        kept["status"]["phase"], "Running",
        "it is not written: {kept}"
    );

    rt.shutdown().await.unwrap();
    guard.server.shutdown().await.unwrap();
}
