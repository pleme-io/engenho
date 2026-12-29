#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

#[path = "support/api.rs"]
mod api;
mod support;

use std::time::Duration;

use api::Api;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use ed25519_dalek::pkcs8::EncodePublicKey as _;
use ed25519_dalek::{Signer as _, SigningKey};
use engenho_config::{EngenhoConfig, KubeletBackendKind};
use engenho_runtime::Runtime;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use shikumi::TieredConfig;

const BOUND: Duration = Duration::from_secs(30);
const SYSTEMS: &str = "/apis/engenho.io/v1/systems";
const THIS: &str = "/apis/engenho.io/v1/systems/this";
/// The public half of the key in RFC 8410, section 10.1.
const FOUNDING: &str = "MCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE=";
const ANOTHER: &str = "MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo=";

async fn made(api: &Api, body: &Value) {
    let served = async {
        loop {
            let (status, said) = api.send(Method::POST, SYSTEMS, Some(body)).await;
            if status != StatusCode::NOT_FOUND {
                assert_eq!(status, StatusCode::CREATED, "{said}");
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(BOUND, served)
        .await
        .expect("the kind is served");
}

async fn id(api: &Api) -> String {
    let this = api
        .until(THIS, |this| this["status"]["id"].is_string())
        .await;
    this["status"]["id"].as_str().unwrap().to_owned()
}

fn system(name: &str, founding_key: &str, kind: &str) -> Value {
    json!({
        "apiVersion": "engenho.io/v1", "kind": "System",
        "metadata": {"name": name},
        "spec": {"foundingKey": founding_key, "type": kind},
    })
}

async fn started(dir: &std::path::Path) -> (Runtime, Api) {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.cluster.name = "engenho-known-as".into();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.kubelet_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = "127.0.0.1:0".into();
    support::place(&mut cfg, dir);
    cfg.runtime.durable = false;
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.tls.enabled = false;
    let rt = Runtime::start(cfg).await.unwrap();
    let api = Api::of(rt.local_addr(), dir);
    (rt, api)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_system_is_known_by_an_id_made_from_its_founding_key_and_a_type_it_declares() {
    let homes = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let mut ids = Vec::new();
    for (home, (key, kind)) in homes.iter().zip([
        (FOUNDING, "site"),
        (FOUNDING, "a-word-nobody-knows"),
        (ANOTHER, "site"),
    ]) {
        let (rt, api) = started(home.path()).await;
        made(&api, &system("this", key, kind)).await;
        ids.push(id(&api).await);

        let refused = async |method: Method, path: &str, body: Value| {
            let (status, said) = api.send(method, path, Some(&body)).await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{said}");
            said["message"].as_str().unwrap().to_owned()
        };
        let other = if key == FOUNDING { ANOTHER } else { FOUNDING };
        let why = refused(Method::PATCH, THIS, json!({"spec": {"foundingKey": other}})).await;
        assert!(why.contains("is another system"), "{why}");
        refused(Method::POST, SYSTEMS, system("second", key, "site")).await;
        refused(Method::POST, SYSTEMS, system("this", "no key", "site")).await;

        let (status, said) = api
            .send(
                Method::PATCH,
                THIS,
                Some(&json!({"spec": {"type": "edge"}})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{said}");
        assert_eq!(
            Some(&id(&api).await),
            ids.last(),
            "another type, one system"
        );
        rt.shutdown().await.unwrap();
    }
    assert_eq!(ids[0], ids[1], "the id is made from the key alone");
    assert_ne!(ids[0], ids[2]);
}

fn line(key: &SigningKey) -> String {
    B64.encode(key.verifying_key().to_public_key_der().unwrap().as_bytes())
}

/// What a person makes with `openssl`, away from every machine.
fn granted(founding: &SigningKey, id: &str, key: &str, until: &str) -> Value {
    let said = ["engenho.io/v1 signer", id, key, until, ""].join("\n");
    let proof = B64.encode(founding.sign(said.as_bytes()).to_bytes());
    json!({"key": key, "until": until, "proof": proof})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_system_changes_its_signing_key_and_keeps_its_id() {
    const UNTIL: &str = "2999-01-01T00:00:00Z";
    let home = tempfile::tempdir().unwrap();
    let founding = SigningKey::from_bytes(&[7; 32]);
    let (rt, api) = started(home.path()).await;
    made(&api, &system("this", &line(&founding), "site")).await;
    let known_by = id(&api).await;
    let declare = async |signer: &Value| {
        let grant = json!({"spec": {"signer": signer}});
        let (status, said) = api.send(Method::PATCH, THIS, Some(&grant)).await;
        assert_eq!(status, StatusCode::OK, "{said}");
    };

    let mut before = Value::Null;
    for _ in 0..2 {
        let told = api
            .until(THIS, |this| {
                let next = &this["status"]["next"];
                next.is_string() && *next != before["key"]
            })
            .await;
        let next = told["status"]["next"].as_str().unwrap();
        let grant = granted(&founding, &known_by, next, UNTIL);
        declare(&grant).await;
        let told = api
            .until(THIS, |this| this["status"]["signer"] == grant)
            .await;
        assert_eq!(told["status"]["id"], *known_by, "another key, one system");
        assert_ne!(told["status"]["next"], *next, "another waits already");
        assert_eq!(told["status"]["signerRefused"], Value::Null);
        let kept = api
            .read("/api/v1/namespaces/kube-system/secrets/system-signer")
            .await;
        let seed = B64.decode(kept["data"]["current"].as_str().unwrap());
        let holds = SigningKey::from_bytes(&seed.unwrap().try_into().unwrap());
        assert_eq!(line(&holds), next, "it can sign with what was granted");

        let stranger = SigningKey::from_bytes(&[8; 32]);
        let waits = told["status"]["next"].as_str().unwrap();
        for bad in [
            granted(&stranger, &known_by, waits, UNTIL),
            granted(&founding, "another system", waits, UNTIL),
            granted(&founding, &known_by, waits, "2001-01-01T00:00:00Z"),
            granted(&founding, &known_by, &line(&stranger), UNTIL),
        ] {
            declare(&bad).await;
            let told = api
                .until(THIS, |this| this["status"]["signerRefused"].is_string())
                .await;
            assert_eq!(told["status"]["signer"], grant, "the good one stays");
            declare(&grant).await;
            api.until(THIS, |this| this["status"]["signerRefused"].is_null())
                .await;
        }
        before = json!({"key": next});
    }
    rt.shutdown().await.unwrap();
}
