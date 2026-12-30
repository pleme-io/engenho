#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

#[path = "support/api.rs"]
mod api;
mod support;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use api::Api;
use engenho_config::{AdmissionWebhooks, EngenhoConfig, Impersonation, KubeletBackendKind};
use engenho_kubelet::FakeBackend;
use engenho_runtime::Runtime;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use shikumi::TieredConfig;

const RBAC: &str = "/apis/rbac.authorization.k8s.io/v1";
const MAPS: &str = "/api/v1/namespaces/default/configmaps";

async fn boot(dir: &Path, edit: impl FnOnce(&mut EngenhoConfig)) -> (Runtime, Api) {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    support::place(&mut cfg, dir);
    cfg.runtime.node_name = "node-A".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 10;
    cfg.runtime.tls.enabled = false;
    edit(&mut cfg);
    let rt = Runtime::start_with_backend(cfg, Arc::new(FakeBackend::new()))
        .await
        .unwrap();
    let api = Api::of(rt.local_addr(), dir);
    (rt, api)
}

impl Api {
    async fn as_whom(
        &self,
        whom: &[(&str, &str)],
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> (StatusCode, Value) {
        let mut request = self.request(method, path);
        for (name, value) in whom {
            request = request.header(*name, *value);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let answer = request.send().await.unwrap();
        (answer.status(), answer.json().await.unwrap_or(Value::Null))
    }
}

fn role(kind: &str, name: &str, rules: Value) -> Value {
    json!({ "apiVersion": "rbac.authorization.k8s.io/v1", "kind": kind,
            "metadata": { "name": name }, "rules": rules })
}

fn binding(name: &str, role: &str, user: &str) -> Value {
    json!({ "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
            "metadata": { "name": name },
            "roleRef": { "apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": role },
            "subjects": [{ "apiGroup": "rbac.authorization.k8s.io", "kind": "User", "name": user }] })
}

fn map(name: &str) -> Value {
    json!({ "apiVersion": "v1", "kind": "ConfigMap", "metadata": { "name": name } })
}

const JANE: [(&str, &str); 1] = [("Impersonate-User", "jane")];

async fn grant(api: &Api, name: &str, user: &str, rules: Value) {
    let roles = [RBAC, "/clusterroles"].concat();
    let bindings = [RBAC, "/clusterrolebindings"].concat();
    api.make(&roles, &role("ClusterRole", name, rules)).await;
    api.make(&bindings, &binding(name, name, user)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn who_acts_as_somebody_has_the_rights_of_that_person_and_both_are_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), |_| {}).await;
    let (status, said) = api.as_whom(&JANE, Method::GET, MAPS, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{said}");
    assert!(
        said["message"].as_str().unwrap().contains("User \"jane\""),
        "{said}"
    );

    let read =
        json!([{ "verbs": ["list", "create"], "apiGroups": [""], "resources": ["configmaps"] }]);
    grant(&api, "maps", "jane", read).await;
    let (status, said) = api
        .as_whom(&JANE, Method::POST, MAPS, Some(&map("hers")))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{said}");

    let masters = [
        ("Impersonate-User", "jane"),
        ("Impersonate-Group", "system:masters"),
    ];
    let secrets = "/api/v1/namespaces/default/secrets";
    let (status, _) = api.as_whom(&masters, Method::GET, secrets, None).await;
    assert_eq!(status, StatusCode::OK, "a group is acted as too");
    let account = [("Impersonate-User", "system:serviceaccount:default:web")];
    let review = "/apis/authentication.k8s.io/v1/selfsubjectreviews";
    let ask = json!({ "apiVersion": "authentication.k8s.io/v1", "kind": "SelfSubjectReview" });
    let (_, said) = api
        .as_whom(&account, Method::POST, review, Some(&ask))
        .await;
    assert_eq!(
        said["status"]["userInfo"]["username"], account[0].1,
        "{said}"
    );
    let groups = &said["status"]["userInfo"]["groups"];
    assert!(
        groups
            .to_string()
            .contains("system:serviceaccounts:default"),
        "{said}"
    );
    let alone = [("Impersonate-Group", "system:masters")];
    let (status, _) = api.as_whom(&alone, Method::GET, secrets, None).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

    let log = dir.path().join("audit/audit.log");
    for _ in 0..200 {
        let lines = std::fs::read_to_string(&log).unwrap_or_default();
        let both = lines
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .any(|e| {
                e["impersonatedUser"]["username"] == "jane"
                    && e["verb"] == "create"
                    && e["user"]["username"] == "engenho-admin"
            });
        if both {
            rt.shutdown().await.unwrap();
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the record does not name both");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_acts_as_somebody_without_the_right_to() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), |_| {}).await;
    let answer = api
        .client
        .get(["http://", &api.at.to_string(), MAPS].concat())
        .header("Impersonate-User", "engenho-admin")
        .header("Impersonate-Group", "system:masters")
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), StatusCode::FORBIDDEN);
    let said: Value = answer.json().await.unwrap();
    assert!(
        said["message"]
            .as_str()
            .unwrap()
            .contains("cannot impersonate resource \"users\""),
        "{said}"
    );
    rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn impersonation_that_is_refused_is_never_passed_over() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), |cfg| {
        cfg.runtime.impersonation = Impersonation::Refused
    })
    .await;
    let (status, said) = api.as_whom(&JANE, Method::GET, MAPS, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{said}");
    assert_eq!(api.send(Method::GET, MAPS, None).await.0, StatusCode::OK);
    rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_hands_out_rights_it_does_not_hold() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), |_| {}).await;
    let writes = json!([
        { "verbs": ["create", "update", "patch"], "apiGroups": ["rbac.authorization.k8s.io"],
          "resources": ["clusterroles", "clusterrolebindings"] },
        { "verbs": ["get"], "apiGroups": [""], "resources": ["pods"] }
    ]);
    grant(&api, "writes-roles", "jane", writes).await;
    let everything = json!([{ "verbs": ["*"], "apiGroups": ["*"], "resources": ["*"] }]);
    api.make(
        &[RBAC, "/clusterroles"].concat(),
        &role("ClusterRole", "everything", everything.clone()),
    )
    .await;
    let roles = [RBAC, "/clusterroles"].concat();
    let bindings = [RBAC, "/clusterrolebindings"].concat();
    let post = |path: String, body: Value| {
        let api = &api;
        async move { api.as_whom(&JANE, Method::POST, &path, Some(&body)).await }
    };

    let (status, said) = post(
        roles.clone(),
        role("ClusterRole", "mine", everything.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{said}");
    assert!(
        said["message"].as_str().unwrap().contains(
            "is attempting to grant RBAC permissions not currently held:\n\
             {APIGroups:[\"*\"], Resources:[\"*\"], Verbs:[\"*\"]}"
        ),
        "{said}"
    );
    let (status, said) = post(bindings.clone(), binding("mine", "everything", "jane")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{said}");

    let held = json!([{ "verbs": ["get"], "apiGroups": [""], "resources": ["pods"] }]);
    let (status, said) = post(roles.clone(), role("ClusterRole", "less", held)).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    let (status, said) = post(bindings.clone(), binding("less", "less", "joe")).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");

    let may = json!([
        { "verbs": ["escalate"], "apiGroups": ["rbac.authorization.k8s.io"], "resources": ["clusterroles"], "resourceNames": ["mine"] },
        { "verbs": ["bind"], "apiGroups": ["rbac.authorization.k8s.io"], "resources": ["clusterroles"], "resourceNames": ["everything"] }
    ]);
    grant(&api, "may-escalate", "jane", may).await;
    let (status, said) = post(roles, role("ClusterRole", "mine", everything)).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    let (status, said) = post(bindings, binding("mine", "everything", "joe")).await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_escalation_under_audit_is_let_through() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), |cfg| {
        cfg.runtime.rbac_escalation = AdmissionWebhooks::Audit;
    })
    .await;
    let writes = json!([{ "verbs": ["create"], "apiGroups": ["rbac.authorization.k8s.io"], "resources": ["clusterroles"] }]);
    grant(&api, "writes-roles", "jane", writes).await;
    let all = json!([{ "verbs": ["*"], "apiGroups": ["*"], "resources": ["*"] }]);
    let (status, said) = api
        .as_whom(
            &JANE,
            Method::POST,
            &[RBAC, "/clusterroles"].concat(),
            Some(&role("ClusterRole", "mine", all)),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_policy_audits_is_in_the_record_of_the_api() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), |_| {}).await;
    let group = "/apis/admissionregistration.k8s.io/v1";
    api.make(
        &[group, "/validatingadmissionpolicies"].concat(),
        &json!({ "apiVersion": "admissionregistration.k8s.io/v1", "kind": "ValidatingAdmissionPolicy",
            "metadata": { "name": "named" },
            "spec": {
                "matchConstraints": { "resourceRules": [{ "operations": ["CREATE"], "apiGroups": [""],
                    "apiVersions": ["v1"], "resources": ["configmaps"] }] },
                "auditAnnotations": [{ "key": "who", "valueExpression": "request.userInfo.username" }],
                "validations": [{ "expression": "true" },
                    { "expression": "object.metadata.name.startsWith('ok')", "message": "say ok" }] } }),
    )
    .await;
    api.make(
        &[group, "/validatingadmissionpolicybindings"].concat(),
        &json!({ "apiVersion": "admissionregistration.k8s.io/v1", "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": { "name": "tells" },
            "spec": { "policyName": "named", "validationActions": ["Warn", "Audit"] } }),
    )
    .await;
    let answer = api
        .request(Method::POST, MAPS)
        .json(&map("bad"))
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), StatusCode::CREATED);
    assert!(
        answer.headers()["warning"]
            .to_str()
            .unwrap()
            .contains("say ok")
    );
    let log = dir.path().join("audit/audit.log");
    let mut last = Value::Null;
    for _ in 0..200 {
        let lines = std::fs::read_to_string(&log).unwrap_or_default();
        let made = lines
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .find(|e| {
                e["verb"] == "create"
                    && e["objectRef"]["resource"] == "configmaps"
                    && e["requestURI"] == MAPS
            });
        if let Some(event) = made {
            last = event;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let notes = &last["annotations"];
    let found: Value = serde_json::from_str(
        notes["validation.policy.admission.k8s.io/validation_failure"]
            .as_str()
            .unwrap_or("null"),
    )
    .unwrap();
    assert_eq!(
        found,
        json!([{ "message": "say ok", "policy": "named", "binding": "tells",
                 "expressionIndex": 1, "validationActions": ["Warn", "Audit"] }]),
        "{last}"
    );
    assert_eq!(notes["named/who"], "engenho-admin", "{last}");
    rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_holds_its_pods_to_the_level_it_names() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), |_| {}).await;
    api.make(
        "/api/v1/namespaces",
        &json!({ "apiVersion": "v1", "kind": "Namespace", "metadata": { "name": "strict", "labels": {
            "pod-security.kubernetes.io/enforce": "restricted" } } }),
    )
    .await;
    let pod = |context: Value| {
        json!({ "securityContext": { "runAsNonRoot": true, "seccompProfile": { "type": "RuntimeDefault" } },
                "containers": [{ "name": "c", "image": "x", "securityContext": context }] })
    };
    let open = pod(json!({ "privileged": true }));
    let closed =
        pod(json!({ "allowPrivilegeEscalation": false, "capabilities": { "drop": ["ALL"] } }));
    let make = |name: &str, spec: &Value| json!({ "apiVersion": "v1", "kind": "Pod", "metadata": { "name": name }, "spec": spec });
    let pods = "/api/v1/namespaces/strict/pods";
    let (status, said) = api
        .send(Method::POST, pods, Some(&make("open", &open)))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{said}");
    let message = said["message"].as_str().unwrap();
    assert!(
        message.starts_with(
            "pods \"open\" is forbidden: violates PodSecurity \"restricted:latest\": privileged"
        ),
        "{message}"
    );
    let (status, said) = api
        .send(Method::POST, pods, Some(&make("closed", &closed)))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    let elsewhere = "/api/v1/namespaces/default/pods";
    let (status, said) = api
        .send(
            Method::POST,
            elsewhere,
            Some(&make(
                "plain",
                &json!({ "containers": [{ "name": "c", "image": "x" }] }),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{said}");
    let deployment = json!({ "apiVersion": "apps/v1", "kind": "Deployment", "metadata": { "name": "open" },
        "spec": { "selector": { "matchLabels": { "a": "b" } },
                  "template": { "metadata": { "labels": { "a": "b" } }, "spec": open } } });
    let answer = api
        .request(Method::POST, "/apis/apps/v1/namespaces/strict/deployments")
        .json(&deployment)
        .send()
        .await
        .unwrap();
    assert_eq!(answer.status(), StatusCode::CREATED);
    assert!(
        answer.headers()["warning"]
            .to_str()
            .unwrap()
            .contains("would violate PodSecurity")
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    let made = api.read(pods).await;
    assert_eq!(made["items"].as_array().unwrap().len(), 1, "{made}");
    rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_container_is_added_to_a_running_pod_once_and_a_policy_may_refuse_it() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, api) = boot(dir.path(), |_| {}).await;
    let pods = "/api/v1/namespaces/default/pods";
    api.make(
        pods,
        &json!({ "apiVersion": "v1", "kind": "Pod", "metadata": { "name": "web" },
                 "spec": { "nodeName": "node-A", "containers": [{ "name": "app", "image": "x" }] } }),
    )
    .await;
    let web = [pods, "/web"].concat();
    api.until(&web, |p| p["status"]["phase"] == "Running").await;
    let door = [web.as_str(), "/ephemeralcontainers"].concat();
    let add = json!({ "spec": { "ephemeralContainers": [{ "name": "debug", "image": "y" }] } });
    let (status, said) = api.send(Method::PATCH, &door, Some(&add)).await;
    assert_eq!(status, StatusCode::OK, "{said}");
    let seen = api
        .until(&web, |p| {
            p["status"]["ephemeralContainerStatuses"][0]["state"]["running"].is_object()
        })
        .await;
    assert_eq!(
        seen["status"]["ephemeralContainerStatuses"][0]["name"],
        "debug"
    );
    assert_eq!(
        seen["status"]["containerStatuses"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(seen["spec"]["containers"].as_array().unwrap().len(), 1);
    let other = json!({ "spec": { "ephemeralContainers": [{ "name": "app", "image": "y" }] } });
    let (status, said) = api.send(Method::PATCH, &door, Some(&other)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{said}");

    let group = "/apis/admissionregistration.k8s.io/v1";
    api.make(
        &[group, "/validatingadmissionpolicies"].concat(),
        &json!({ "apiVersion": "admissionregistration.k8s.io/v1", "kind": "ValidatingAdmissionPolicy",
            "metadata": { "name": "entry" },
            "spec": { "matchConstraints": { "resourceRules": [{ "operations": ["UPDATE"], "apiGroups": [""],
                "apiVersions": ["v1"], "resources": ["pods/ephemeralcontainers"] }] },
                "validations": [{ "expression": "false", "message": "nobody enters" }] } }),
    )
    .await;
    api.make(
        &[group, "/validatingadmissionpolicybindings"].concat(),
        &json!({ "apiVersion": "admissionregistration.k8s.io/v1", "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": { "name": "entry" },
            "spec": { "policyName": "entry", "validationActions": ["Deny"] } }),
    )
    .await;
    let more = json!({ "spec": { "ephemeralContainers": [
        { "name": "debug", "image": "y" }, { "name": "more", "image": "y" }] } });
    let (_, now) = api.send(Method::GET, &web, None).await;
    let mut more = more;
    more["spec"]["ephemeralContainers"][0] = now["spec"]["ephemeralContainers"][0].clone();
    let (status, said) = api.send(Method::PATCH, &door, Some(&more)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{said}");
    assert!(
        said["message"].as_str().unwrap().contains("nobody enters"),
        "{said}"
    );
    rt.shutdown().await.unwrap();
}
