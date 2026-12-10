use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use engenho_apiserver::{ApiServer, ResourceHandler, StoreBackedHandler};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};
use serde_json::{Value, json};

const KUBE_APISERVER: &str = "ENGENHO_KUBE_APISERVER";
const ETCD: &str = "ENGENHO_ETCD";
const TOKEN: &str = "engenho-oracle-token";
const TEMPLATE_CRD: &str = include_str!("fixtures/pangea-infrastructuretemplate-v1alpha1.json");
const TEMPLATE_LIVE: &str = include_str!("fixtures/pangea-template-live.json");

struct Kind {
    group: String,
    version: String,
    kind: String,
    plural: String,
    schema: Value,
}

impl Kind {
    fn crd(&self) -> Value {
        json!({
            "apiVersion": "apiextensions.k8s.io/v1",
            "kind": "CustomResourceDefinition",
            "metadata": {"name": format!("{}.{}", self.plural, self.group)},
            "spec": {
                "group": self.group,
                "scope": "Namespaced",
                "names": {
                    "kind": self.kind,
                    "plural": self.plural,
                    "singular": self.kind.to_lowercase(),
                    "listKind": format!("{}List", self.kind)
                },
                "versions": [{
                    "name": self.version,
                    "served": true,
                    "storage": true,
                    "schema": {"openAPIV3Schema": self.schema}
                }]
            }
        })
    }

    fn collection(&self) -> String {
        format!(
            "/apis/{}/{}/namespaces/default/{}",
            self.group, self.version, self.plural
        )
    }

    fn object(&self, name: &str, spec: Value) -> Value {
        json!({
            "apiVersion": format!("{}/{}", self.group, self.version),
            "kind": self.kind,
            "metadata": {"name": name, "namespace": "default"},
            "spec": spec
        })
    }
}

fn probe() -> Kind {
    Kind {
        group: "oracle.engenho.io".into(),
        version: "v1".into(),
        kind: "Probe".into(),
        plural: "probes".into(),
        schema: json!({
            "type": "object",
            "properties": {
                "spec": {
                    "type": "object",
                    "required": ["size"],
                    "properties": {
                        "size": {"type": "integer", "minimum": 1, "maximum": 10},
                        "ratio": {"type": "number", "minimum": 0, "exclusiveMinimum": true, "maximum": 1, "exclusiveMaximum": true},
                        "step": {"type": "integer", "multipleOf": 5},
                        "mode": {"type": "string", "enum": ["fast", "slow"], "default": "fast"},
                        "name": {"type": "string", "pattern": "^[a-z]+$", "minLength": 2, "maxLength": 8},
                        "tags": {"type": "array", "maxItems": 3, "minItems": 1, "items": {"type": "string"}},
                        "refs": {
                            "type": "object",
                            "additionalProperties": {
                                "type": "object",
                                "required": ["name"],
                                "properties": {
                                    "name": {"type": "string"},
                                    "ns": {"type": "string", "nullable": true}
                                }
                            }
                        },
                        "labels": {"type": "object", "maxProperties": 2, "additionalProperties": {"type": "string"}},
                        "free": {"type": "object", "x-kubernetes-preserve-unknown-fields": true},
                        "port": {"x-kubernetes-int-or-string": true},
                        "opt": {"type": "string", "nullable": true},
                        "plain": {"type": "string"},
                        "nested": {
                            "type": "object",
                            "default": {},
                            "properties": {"depth": {"type": "integer", "default": 2}}
                        },
                        "items": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "required": ["id"],
                                "properties": {"id": {"type": "string"}, "weight": {"type": "integer", "default": 1}}
                            }
                        }
                    }
                },
                "status": {"type": "object", "x-kubernetes-preserve-unknown-fields": true}
            }
        }),
    }
}

fn template() -> (Kind, Value) {
    let crd: Value = serde_json::from_str(TEMPLATE_CRD).expect("CRD fixture");
    let text = |k: &str| crd[k].as_str().expect("string").to_string();
    (
        Kind {
            group: text("group"),
            version: text("version"),
            kind: text("kind"),
            plural: text("plural"),
            schema: crd["openAPIV3Schema"].clone(),
        },
        serde_json::from_str(TEMPLATE_LIVE).expect("live fixture"),
    )
}

fn cases() -> Vec<(&'static str, Value)> {
    vec![
        ("minimal", json!({"size": 1})),
        ("size-wrong-type", json!({"size": "x"})),
        ("size-missing", json!({})),
        ("size-below-minimum", json!({"size": 0})),
        ("size-above-maximum", json!({"size": 11})),
        ("ratio-exclusive-minimum", json!({"size": 1, "ratio": 0})),
        ("ratio-exclusive-maximum", json!({"size": 1, "ratio": 1})),
        ("ratio-inside", json!({"size": 1, "ratio": 0.5})),
        ("step-not-a-multiple", json!({"size": 1, "step": 7})),
        ("mode-not-in-enum", json!({"size": 1, "mode": "medium"})),
        ("name-pattern", json!({"size": 1, "name": "AB"})),
        ("name-too-short", json!({"size": 1, "name": "a"})),
        ("name-too-long", json!({"size": 1, "name": "abcdefghi"})),
        (
            "tags-too-many",
            json!({"size": 1, "tags": ["a", "b", "c", "d"]}),
        ),
        ("tags-too-few", json!({"size": 1, "tags": []})),
        ("tags-item-type", json!({"size": 1, "tags": ["a", 7]})),
        (
            "refs-entry-without-name",
            json!({"size": 1, "refs": {"a": {}}}),
        ),
        (
            "refs-entry-unknown-field",
            json!({"size": 1, "refs": {"a": {"name": "x", "bogus": 1}}}),
        ),
        (
            "refs-entry-nullable-null",
            json!({"size": 1, "refs": {"a": {"name": "x", "ns": null}}}),
        ),
        (
            "labels-too-many",
            json!({"size": 1, "labels": {"a": "1", "b": "2", "c": "3"}}),
        ),
        ("labels-value-type", json!({"size": 1, "labels": {"a": 1}})),
        ("unknown-field", json!({"size": 1, "extra": {"deep": true}})),
        (
            "free-is-kept",
            json!({"size": 1, "free": {"anything": [1, "two"]}}),
        ),
        ("port-integer", json!({"size": 1, "port": 80})),
        ("port-string", json!({"size": 1, "port": "http"})),
        ("port-boolean", json!({"size": 1, "port": true})),
        ("opt-null-kept", json!({"size": 1, "opt": null})),
        ("plain-null-dropped", json!({"size": 1, "plain": null})),
        ("mode-null-defaulted", json!({"size": 1, "mode": null})),
        (
            "items-defaulted-and-required",
            json!({"size": 1, "items": [{"id": "a"}, {"weight": 3}]}),
        ),
        (
            "many-at-once",
            json!({"size": "x", "mode": "medium", "name": "A"}),
        ),
    ]
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Upstream {
    etcd: Child,
    apiserver: Child,
    base: String,
    client: reqwest::Client,
    _dir: tempfile::TempDir,
}

impl Drop for Upstream {
    fn drop(&mut self) {
        let _ = self.apiserver.kill();
        let _ = self.etcd.kill();
        let _ = self.apiserver.wait();
        let _ = self.etcd.wait();
    }
}

fn binary(var: &str) -> PathBuf {
    let path = std::env::var_os(var)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("{var} must name the upstream binary this oracle runs"));
    assert!(path.is_file(), "{var} is {path:?}, which is not a file");
    path
}

fn log(dir: &Path, name: &str) -> Stdio {
    Stdio::from(std::fs::File::create(dir.join(name)).unwrap())
}

impl Upstream {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let client_port = free_port();
        let peer_port = free_port();
        let secure_port = free_port();
        let etcd = Command::new(binary(ETCD))
            .args([
                "--name=oracle".to_string(),
                format!("--data-dir={}", root.join("etcd").display()),
                format!("--listen-client-urls=http://127.0.0.1:{client_port}"),
                format!("--advertise-client-urls=http://127.0.0.1:{client_port}"),
                format!("--listen-peer-urls=http://127.0.0.1:{peer_port}"),
                format!("--initial-advertise-peer-urls=http://127.0.0.1:{peer_port}"),
                format!("--initial-cluster=oracle=http://127.0.0.1:{peer_port}"),
            ])
            .stdout(log(root, "etcd.out"))
            .stderr(log(root, "etcd.err"))
            .spawn()
            .expect("etcd starts");
        let key = rcgen::KeyPair::generate().unwrap();
        std::fs::write(root.join("sa.key"), key.serialize_pem()).unwrap();
        std::fs::write(root.join("sa.pub"), key.public_key_pem()).unwrap();
        std::fs::write(
            root.join("tokens.csv"),
            format!("{TOKEN},oracle,oracle,\"system:masters\"\n"),
        )
        .unwrap();
        let apiserver = Command::new(binary(KUBE_APISERVER))
            .args([
                format!("--etcd-servers=http://127.0.0.1:{client_port}"),
                format!("--secure-port={secure_port}"),
                "--bind-address=127.0.0.1".to_string(),
                "--advertise-address=127.0.0.1".to_string(),
                format!("--cert-dir={}", root.join("certs").display()),
                format!("--token-auth-file={}", root.join("tokens.csv").display()),
                "--authorization-mode=AlwaysAllow".to_string(),
                "--service-account-issuer=https://kubernetes.default.svc".to_string(),
                format!(
                    "--service-account-key-file={}",
                    root.join("sa.pub").display()
                ),
                format!(
                    "--service-account-signing-key-file={}",
                    root.join("sa.key").display()
                ),
                "--service-cluster-ip-range=10.0.0.0/24".to_string(),
                "--disable-admission-plugins=ServiceAccount".to_string(),
            ])
            .stdout(log(root, "apiserver.out"))
            .stderr(log(root, "apiserver.err"))
            .spawn()
            .expect("kube-apiserver starts");
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap();
        let upstream = Self {
            etcd,
            apiserver,
            base: format!("https://127.0.0.1:{secure_port}"),
            client,
            _dir: dir,
        };
        upstream.wait_ready().await;
        upstream
    }

    async fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(180);
        loop {
            let ready = self
                .client
                .get(format!("{}/readyz", self.base))
                .bearer_auth(TOKEN)
                .send()
                .await
                .is_ok_and(|r| r.status().is_success());
            let namespace = self
                .client
                .get(format!("{}/api/v1/namespaces/default", self.base))
                .bearer_auth(TOKEN)
                .send()
                .await
                .is_ok_and(|r| r.status().is_success());
            if ready && namespace {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the upstream apiserver did not become ready: {}",
                std::fs::read_to_string(self._dir.path().join("apiserver.err")).unwrap_or_default()
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn send(&self, path: &str, body: &Value) -> (u16, Value) {
        let response = self
            .client
            .post(format!("{}{path}", self.base))
            .bearer_auth(TOKEN)
            .json(body)
            .send()
            .await
            .unwrap();
        let code = response.status().as_u16();
        (code, response.json().await.unwrap_or(Value::Null))
    }

    async fn apply(&self, path: &str, body: &Value) -> (u16, Value) {
        let name = body["metadata"]["name"].as_str().unwrap();
        let response = self
            .client
            .patch(format!(
                "{}{path}/{name}?fieldManager=oracle&force=true",
                self.base
            ))
            .bearer_auth(TOKEN)
            .header("Content-Type", "application/apply-patch+yaml")
            .body(serde_json::to_vec(body).unwrap())
            .send()
            .await
            .unwrap();
        let code = response.status().as_u16();
        (code, response.json().await.unwrap_or(Value::Null))
    }

    async fn install(&self, kind: &Kind) {
        let (code, body) = self
            .send(
                "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
                &kind.crd(),
            )
            .await;
        assert_eq!(code, 201, "upstream refused the CRD: {body}");
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let probe = self
                .client
                .get(format!("{}{}", self.base, kind.collection()))
                .bearer_auth(TOKEN)
                .send()
                .await
                .is_ok_and(|r| r.status().is_success());
            if probe {
                return;
            }
            assert!(Instant::now() < deadline, "{} was never served", kind.kind);
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

struct Engenho {
    _store: Arc<StoreMesh>,
    server: ApiServer,
    client: reqwest::Client,
}

impl Engenho {
    async fn start(kinds: &[&Kind]) -> Self {
        let store = Arc::new(
            StoreMesh::start(
                1,
                "in-process://1".into(),
                InProcessRouter::new(),
                default_config("crd-oracle").unwrap(),
            )
            .await
            .unwrap(),
        );
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        store
            .propose(ResourceCommand::put(
                ResourceKey::cluster_scoped("", "v1", "Namespace", "default".to_string()),
                json!({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "default"}}),
                Reason::Operator,
            ))
            .await
            .unwrap();
        let handlers: Vec<Arc<dyn ResourceHandler>> = kinds
            .iter()
            .map(|k| {
                Arc::new(
                    StoreBackedHandler::new(
                        store.clone(),
                        k.group.clone(),
                        k.version.clone(),
                        k.kind.clone(),
                        k.plural.clone(),
                        true,
                    )
                    .with_crd_schema(k.schema.clone())
                    .with_namespace_lifecycle(),
                ) as Arc<dyn ResourceHandler>
            })
            .collect();
        let server = ApiServer::start("127.0.0.1:0".parse().unwrap(), handlers, None)
            .await
            .unwrap();
        Self {
            _store: store,
            server,
            client: reqwest::Client::new(),
        }
    }

    async fn send(&self, path: &str, body: &Value) -> (u16, Value) {
        let response = self
            .client
            .post(format!("http://{}{path}", self.server.local_addr()))
            .json(body)
            .send()
            .await
            .unwrap();
        let code = response.status().as_u16();
        (code, response.json().await.unwrap_or(Value::Null))
    }
}

impl Engenho {
    async fn apply(&self, path: &str, body: &Value) -> (u16, Value) {
        let name = body["metadata"]["name"].as_str().unwrap();
        let response = self
            .client
            .patch(format!(
                "http://{}{path}/{name}?fieldManager=oracle&force=true",
                self.server.local_addr()
            ))
            .header("Content-Type", "application/apply-patch+yaml")
            .body(serde_json::to_vec(body).unwrap())
            .send()
            .await
            .unwrap();
        let code = response.status().as_u16();
        (code, response.json().await.unwrap_or(Value::Null))
    }
}

fn applied(code: u16, body: &Value) -> Value {
    if code == 200 || code == 201 {
        json!({"code": "applied", "variableRefs": body["spec"]["variableRefs"]})
    } else {
        answer(code, body)
    }
}

fn answer(code: u16, body: &Value) -> Value {
    if code == 201 {
        return json!({"code": code, "spec": body["spec"]});
    }
    let causes: BTreeMap<String, Vec<(String, String)>> = body["details"]["causes"]
        .as_array()
        .unwrap_or(&Vec::new())
        .iter()
        .fold(BTreeMap::new(), |mut acc, c| {
            acc.entry(c["field"].as_str().unwrap_or_default().to_string())
                .or_default()
                .push((
                    c["reason"].as_str().unwrap_or_default().to_string(),
                    c["message"].as_str().unwrap_or_default().to_string(),
                ));
            acc
        });
    let causes: BTreeMap<String, Vec<(String, String)>> = causes
        .into_iter()
        .map(|(k, mut v)| {
            v.sort();
            (k, v)
        })
        .collect();
    let single = causes.values().map(Vec::len).sum::<usize>() == 1;
    json!({
        "code": code,
        "reason": body["reason"],
        "details": {"name": body["details"]["name"], "group": body["details"]["group"], "kind": body["details"]["kind"]},
        "causes": causes,
        "message": if single { body["message"].clone() } else { Value::Null },
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn structural_schema_agrees_with_an_upstream_apiserver() {
    let upstream = Upstream::start().await;
    let probe = probe();
    let (template, live) = template();
    upstream.install(&probe).await;
    upstream.install(&template).await;
    let engenho = Engenho::start(&[&probe, &template]).await;

    let mut rows: Vec<(String, String, Value)> = cases()
        .into_iter()
        .map(|(name, spec)| {
            (
                name.to_string(),
                probe.collection(),
                probe.object(name, spec),
            )
        })
        .collect();
    let mut residue = live.clone();
    residue["metadata"]["name"] = json!("estate-eks-access-residue");
    residue["spec"]["variableRefs"]["cluster_endpoint"] = json!({"templateRef": {}});
    rows.push(("estate-residue".into(), template.collection(), residue));
    rows.push(("estate-live".into(), template.collection(), live.clone()));

    let mut dropped = live.clone();
    dropped["metadata"]["name"] = json!("estate-eks-access-dropped");
    let mut narrowed = dropped.clone();
    narrowed["spec"]["variableRefs"]
        .as_object_mut()
        .unwrap()
        .remove("cluster_endpoint");
    let mut disagreements = Vec::new();
    for (name, path, object) in &rows {
        let (up_code, up_body) = upstream.send(path, object).await;
        let (en_code, en_body) = engenho.send(path, object).await;
        let up = answer(up_code, &up_body);
        let en = answer(en_code, &en_body);
        println!("{name}: upstream {up}");
        if up != en {
            disagreements.push(format!("{name}\n  upstream {up}\n  engenho  {en}"));
        }
    }
    for (step, object) in [("ssa-full", &dropped), ("ssa-drops-a-map-entry", &narrowed)] {
        let (up_code, up_body) = upstream.apply(&template.collection(), object).await;
        let (en_code, en_body) = engenho.apply(&template.collection(), object).await;
        let up = applied(up_code, &up_body);
        let en = applied(en_code, &en_body);
        println!("{step}: upstream {up}");
        if up != en {
            disagreements.push(format!("{step}\n  upstream {up}\n  engenho  {en}"));
        }
    }
    assert!(
        disagreements.is_empty(),
        "{} of {} rows disagree with kube-apiserver:\n{}",
        disagreements.len(),
        rows.len(),
        disagreements.join("\n")
    );
}
