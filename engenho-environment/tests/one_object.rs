#![allow(missing_docs, clippy::unwrap_used)]

#[path = "../../engenho-runtime/tests/support/api.rs"]
mod api;

use std::time::{Duration, SystemTime};

use api::Api;
use engenho_config::{EngenhoConfig, KubeletBackendKind};
use engenho_environment::{MARK, Maker, Rules};
use engenho_kube_client::{Connection, ReqwestKubeClient};
use engenho_runtime::Runtime;
use engenho_types::auth::{KubeAuth, TokenSource};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use shikumi::TieredConfig;

const CRDS: &str = "/apis/apiextensions.k8s.io/v1/customresourcedefinitions";
const ALL: &str = "/apis/engenho.io/v1/environments";
const ONE: &str = "/apis/engenho.io/v1/environments/try";

fn alone(data_dir: &std::path::Path) -> EngenhoConfig {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.durable = false;
    cfg.runtime.node_name = "node-a".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 5;
    cfg.runtime.tls.enabled = false;
    cfg.runtime.data_dir = data_dir.to_path_buf();
    cfg.runtime.node_manifests_dir = data_dir.join("manifests.d");
    cfg.controllers.fallback_interval_seconds = 1;
    cfg.controllers.debounce_milliseconds = 20;
    cfg
}

fn maker(api: &Api, rules: Rules) -> Maker<ReqwestKubeClient> {
    let token = TokenSource::Inline {
        token: api.token.clone(),
    };
    let server = ["http://", &api.at.to_string()].concat();
    let connection = Connection::new(&server, KubeAuth::BearerToken(token), None).unwrap();
    Maker::new(ReqwestKubeClient::new(connection), rules)
}

/// Every object of these kinds that is in the environment's namespace.
async fn inside(api: &Api) -> Vec<Value> {
    let mut all = Vec::new();
    for plural in ["pods", "resourcequotas"] {
        let path = ["/api/v1/namespaces/env-try/", plural].concat();
        all.extend(api.read(&path).await["items"].as_array().unwrap().clone());
    }
    all
}

async fn until_state(maker: &Maker<ReqwestKubeClient>, api: &Api, wanted: &str) -> Value {
    for _ in 0..300 {
        for (name, step) in maker.pass(SystemTime::now()).await.unwrap() {
            step.unwrap_or_else(|why| panic!("{name}: {why}"));
        }
        let environment = api.read(ONE).await;
        if environment["status"]["state"] == wanted {
            return environment;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("it never was {wanted}: {}", api.read(ONE).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_environment_is_one_object_and_all_of_it_is_found_from_it() {
    let dir = tempfile::tempdir().unwrap();
    let engenho = Runtime::start(alone(dir.path())).await.unwrap();
    let api = Api::of(engenho.local_addr(), dir.path());
    let rules = Rules::load().unwrap();
    api.make(CRDS, &rules.definition().await.unwrap()).await;
    api.until(ALL, |_| true).await;

    let not_ours = json!({
        "apiVersion": "v1", "kind": "Namespace", "metadata": { "name": "env-other" }
    });
    api.make("/api/v1/namespaces", &not_ours).await;
    let closure = |name: &str| json!({ "name": name, "path": (["/nix/store/x-", name].concat()) });
    let one = |name: &str| {
        json!({
            "apiVersion": "engenho.io/v1", "kind": "Environment",
            "metadata": { "name": name },
            "spec": { "holds": { "closures": [closure("web"), closure("db")] } }
        })
    };
    let made = api.make(ALL, &one("try")).await;
    assert_eq!(made["spec"]["ends"], "2h", "{made}");
    assert_eq!(made["spec"]["place"], "namespace", "{made}");
    let uid = made["metadata"]["uid"].as_str().unwrap().to_owned();

    let maker = maker(&api, rules);
    let ready = until_state(&maker, &api, "ready").await;

    let marked = |object: &Value| {
        object["metadata"]["labels"][MARK] == *uid
            && object["metadata"]["ownerReferences"][0]["uid"] == *uid
    };
    let namespace = api.read("/api/v1/namespaces/env-try").await;
    assert!(marked(&namespace), "{namespace}");
    let there = inside(&api).await;
    assert!(there.iter().all(marked), "{there:#?}");
    let mut names: Vec<&str> = ["env-try"].into();
    names.extend(there.iter().filter_map(|o| o["metadata"]["name"].as_str()));
    names.sort_unstable();
    assert_eq!(names, ["db", "env-try", "most", "web"]);
    let mut said: Vec<&str> = ready["status"]["made"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|thing| thing["name"].as_str())
        .collect();
    said.sort_unstable();
    assert_eq!(said, names, "{ready}");

    // A namespace of that name stands there and is somebody else's.
    api.make(ALL, &one("other")).await;
    maker.pass(SystemTime::now()).await.unwrap();
    let refused = api.read(&[ALL, "/other"].concat()).await;
    assert!(refused["status"]["trouble"].is_string(), "{refused}");
    let theirs = api.read("/api/v1/namespaces/env-other").await;
    assert_eq!(theirs["metadata"]["labels"][MARK], Value::Null, "{theirs}");

    // The one object goes, and nobody but the server takes the rest with it.
    let (status, said) = api.send(Method::DELETE, ONE, None).await;
    assert_eq!(status, StatusCode::OK, "{said}");
    for _ in 0..600 {
        let (status, _) = api
            .send(Method::GET, "/api/v1/namespaces/env-try", None)
            .await;
        if status == StatusCode::NOT_FOUND {
            assert!(inside(&api).await.is_empty());
            engenho.shutdown().await.unwrap();
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "the namespace outlived its environment: {}",
        api.read("/api/v1/namespaces/env-try").await
    );
}
