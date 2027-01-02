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
    for (group, plural) in [
        ("/api/v1", "pods"),
        ("/api/v1", "resourcequotas"),
        ("/apis/networking.k8s.io/v1", "networkpolicies"),
    ] {
        let path = [group, "/namespaces/env-try/", plural].concat();
        all.extend(api.read(&path).await["items"].as_array().unwrap().clone());
    }
    all
}

async fn until_state(
    maker: &Maker<ReqwestKubeClient>,
    api: &Api,
    ahead: Duration,
    wanted: &str,
) -> Value {
    for _ in 0..300 {
        for (name, step) in maker.pass(SystemTime::now() + ahead).await.unwrap() {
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

/// An engenho that knows the kind, and a maker beside it.
async fn begin(dir: &std::path::Path) -> (Runtime, Api, Maker<ReqwestKubeClient>) {
    let engenho = Runtime::start(alone(dir)).await.unwrap();
    let api = Api::of(engenho.local_addr(), dir);
    let rules = Rules::load().unwrap();
    api.make(CRDS, &rules.definition().await.unwrap()).await;
    api.until(ALL, |_| true).await;
    let maker = maker(&api, rules);
    (engenho, api, maker)
}

fn declared(name: &str, ends: Option<&str>) -> Value {
    let closure = |name: &str| json!({ "name": name, "path": (["/nix/store/x-", name].concat()) });
    let mut environment = json!({
        "apiVersion": "engenho.io/v1", "kind": "Environment",
        "metadata": { "name": name },
        "spec": { "contents": { "closures": [closure("web"), closure("db")] } }
    });
    if let Some(ends) = ends {
        environment["spec"]["ends"] = json!(ends);
    }
    environment
}

async fn until_no_namespace(api: &Api, tries: usize) {
    let path = "/api/v1/namespaces/env-try";
    for _ in 0..tries {
        if api.send(Method::GET, path, None).await.0 == StatusCode::NOT_FOUND {
            assert!(inside(api).await.is_empty());
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the namespace is still there: {}", api.read(path).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_environment_ends_at_its_time_though_its_maker_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let (engenho, api, maker) = begin(dir.path()).await;
    api.make(ALL, &declared("try", Some("1m"))).await;
    until_state(&maker, &api, Duration::ZERO, "proving").await;
    drop(maker);
    assert_eq!(inside(&api).await.len(), 4);
    until_no_namespace(&api, 1_200).await;
    engenho.shutdown().await.unwrap();
}

/// Every object the API serves, of every kind that can be listed.
async fn everything(api: &Api) -> Vec<(String, Value)> {
    let mut groups = vec!["/api/v1".to_owned()];
    for group in api.read("/apis").await["groups"].as_array().unwrap() {
        for version in group["versions"].as_array().unwrap() {
            groups.push(["/apis/", version["groupVersion"].as_str().unwrap()].concat());
        }
    }
    let mut all = Vec::new();
    for group in groups {
        for kind in api.read(&group).await["resources"].as_array().unwrap() {
            let lists = kind["verbs"]
                .as_array()
                .is_some_and(|verbs| verbs.iter().any(|verb| verb == "list"));
            if !lists {
                continue;
            }
            let path = [&group, "/", kind["name"].as_str().unwrap()].concat();
            let (status, said) = api.send(Method::GET, &path, None).await;
            assert_eq!(status, StatusCode::OK, "{path}: {said}");
            for object in said["items"].as_array().into_iter().flatten() {
                all.push((path.clone(), object.clone()));
            }
        }
    }
    all
}

#[tokio::test(flavor = "multi_thread")]
async fn an_environment_that_was_removed_left_nothing_and_says_what_it_looked_for() {
    let dir = tempfile::tempdir().unwrap();
    let (engenho, api, maker) = begin(dir.path()).await;
    let made = api.make(ALL, &declared("try", None)).await;
    let uid = made["metadata"]["uid"].as_str().unwrap();
    until_state(&maker, &api, Duration::ZERO, "ready").await;
    let of_it = |(path, object): &(String, Value)| {
        path != ALL
            && (object["metadata"]["labels"][MARK] == uid
                || object["metadata"]["namespace"] == "env-try"
                || object["metadata"]["name"] == "env-try")
    };
    assert!(everything(&api).await.iter().filter(|o| of_it(o)).count() >= 5);

    let gone = until_state(&maker, &api, Duration::from_secs(3 * 3_600), "gone").await;
    let left: Vec<_> = everything(&api)
        .await
        .into_iter()
        .filter(|o| of_it(o))
        .collect();
    assert!(left.is_empty(), "{left:#?}");
    assert_eq!(gone["status"]["step"], "its time is up", "{gone}");
    assert_eq!(
        gone["status"]["looked"],
        json!({
            "mark": ([MARK, "=", uid].concat()),
            "kinds": ["Namespace", "NetworkPolicy", "ResourceQuota", "Service", "Pod"],
            "left": 0
        })
    );
    engenho.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_environment_is_one_object_and_all_of_it_is_found_from_it() {
    let dir = tempfile::tempdir().unwrap();
    let (engenho, api, maker) = begin(dir.path()).await;

    let not_ours = json!({
        "apiVersion": "v1", "kind": "Namespace", "metadata": { "name": "env-other" }
    });
    api.make("/api/v1/namespaces", &not_ours).await;
    let made = api.make(ALL, &declared("try", None)).await;
    assert_eq!(made["spec"]["ends"], "2h", "{made}");
    assert_eq!(made["spec"]["place"], "namespace", "{made}");
    let uid = made["metadata"]["uid"].as_str().unwrap().to_owned();

    let ready = until_state(&maker, &api, Duration::ZERO, "ready").await;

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
    assert_eq!(names, ["db", "edge", "env-try", "most", "web"]);
    assert_eq!(
        ready["status"]["step"],
        "all it holds is ready, and nothing here holds its edge"
    );
    let mut said: Vec<&str> = ready["status"]["made"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|thing| thing["name"].as_str())
        .collect();
    said.sort_unstable();
    assert_eq!(said, names, "{ready}");

    // A namespace of that name stands there and is somebody else's.
    api.make(ALL, &declared("other", None)).await;
    maker.pass(SystemTime::now()).await.unwrap();
    let refused = api.read(&[ALL, "/other"].concat()).await;
    assert!(refused["status"]["trouble"].is_string(), "{refused}");
    let theirs = api.read("/api/v1/namespaces/env-other").await;
    assert_eq!(theirs["metadata"]["labels"][MARK], Value::Null, "{theirs}");

    // The one object goes, and nobody but the server takes the rest with it.
    let (status, said) = api.send(Method::DELETE, ONE, None).await;
    assert_eq!(status, StatusCode::OK, "{said}");
    until_no_namespace(&api, 300).await;
    engenho.shutdown().await.unwrap();
}
