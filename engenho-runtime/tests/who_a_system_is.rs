#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

#[path = "support/api.rs"]
mod api;
mod support;

use std::time::Duration;

use api::Api;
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
