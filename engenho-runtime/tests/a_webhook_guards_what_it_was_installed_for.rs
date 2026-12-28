#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::net::SocketAddr;
use std::path::Path;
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
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    support::place(&mut cfg, dir);
    cfg.runtime.node_name = "node-A".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 10;
    cfg.runtime.tls.enabled = false;
    cfg.runtime.admission_webhooks = webhooks;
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
        guard.seen.lock().unwrap().is_empty(),
        "a rule for a part does not name the object"
    );
    let last = || guard.seen.lock().unwrap().last().cloned().unwrap();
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
