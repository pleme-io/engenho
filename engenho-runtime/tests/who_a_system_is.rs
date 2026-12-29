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

struct Site {
    rt: Runtime,
    api: Api,
    founding: String,
    id: String,
    _home: tempfile::TempDir,
}

impl Site {
    async fn start(seed: u8) -> Self {
        let home = tempfile::tempdir().unwrap();
        let key = SigningKey::from_bytes(&[seed; 32]);
        let founding = line(&key);
        let (rt, api) = started(home.path()).await;
        made(&api, &system("this", &founding, "site")).await;
        let told = api
            .until(THIS, |this| this["status"]["next"].is_string())
            .await;
        let id = told["status"]["id"].as_str().unwrap().to_owned();
        let next = told["status"]["next"].as_str().unwrap();
        let grant = json!({"spec": {"signer": granted(&key, &id, next, "2999-01-01T00:00:00Z")}});
        let (status, said) = api.send(Method::PATCH, THIS, Some(&grant)).await;
        assert_eq!(status, StatusCode::OK, "{said}");
        Self {
            rt,
            api,
            founding,
            id,
            _home: home,
        }
    }

    async fn name(&self, name: &str, other: &Self) {
        let neighbour = json!({
            "apiVersion": "engenho.io/v1", "kind": "Neighbour",
            "metadata": {"name": name},
            "spec": {
                "foundingKey": other.founding,
                "life": {"proveEvery": 1, "open": 3, "quiet": 2, "closing": 2, "proving": 600}
            },
        });
        self.api.make(NEIGHBOURS, &neighbour).await;
    }

    async fn tie(&self, name: &str) -> Value {
        self.api.read(&[NEIGHBOURS, "/", name].concat()).await["status"]["tie"].clone()
    }

    async fn comes_to(&self, name: &str, state: &str) -> Value {
        let path = [NEIGHBOURS, "/", name].concat();
        self.api
            .until(&path, |held| held["status"]["tie"]["state"] == state)
            .await
    }

    /// As a bus does, with nothing but the API: our word for `other`.
    async fn carry_to(&self, other: &Self) {
        let named = self.api.read(NEIGHBOURS).await;
        for one in named["items"].as_array().unwrap() {
            let hello = &one["status"]["hello"];
            if hello["to"] != *other.id {
                continue;
            }
            let object = json!({
                "apiVersion": "engenho.io/v1", "kind": "Hello",
                "metadata": {"name": self.id}, "spec": hello,
            });
            let at = [HELLOS, "/", &self.id].concat();
            let (status, said) = other.api.send(Method::PATCH, &at, Some(&object)).await;
            if status == StatusCode::NOT_FOUND {
                other.api.make(HELLOS, &object).await;
            } else {
                assert_eq!(status, StatusCode::OK, "{said}");
            }
        }
    }
}

const NEIGHBOURS: &str = "/apis/engenho.io/v1/neighbours";
const HELLOS: &str = "/apis/engenho.io/v1/hellos";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_systems_are_neighbours_only_when_both_say_so() {
    let (here, there) = tokio::join!(Site::start(21), Site::start(22));
    let carrying = async {
        loop {
            here.carry_to(&there).await;
            there.carry_to(&here).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let told = async {
        here.name("our-friend", &there).await;
        there
            .api
            .until(&[HELLOS, "/", &here.id].concat(), |_| true)
            .await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        let alone = here.tie("our-friend").await;
        assert_eq!(alone["state"], "apart", "only one says so: {alone}");
        assert!(alone["why"].is_string(), "{alone}");

        there.name("the-old-house", &here).await;
        here.comes_to("our-friend", "open").await;
        there.comes_to("the-old-house", "open").await;
        let first = here.tie("our-friend").await["provenAt"].clone();
        here.api
            .until(&[NEIGHBOURS, "/our-friend"].concat(), |held| {
                let tie = &held["status"]["tie"];
                assert_eq!(tie["state"], "open", "{tie}");
                tie["provenAt"] != first
            })
            .await;

        let at = [NEIGHBOURS, "/the-old-house"].concat();
        let (status, said) = there.api.send(Method::DELETE, &at, None).await;
        assert_eq!(status, StatusCode::OK, "{said}");
        for state in ["quiet", "closing", "apart"] {
            here.comes_to("our-friend", state).await;
        }
    };
    tokio::select! {
        () = carrying => {}
        () = told => {}
    }
    here.rt.shutdown().await.unwrap();
    there.rt.shutdown().await.unwrap();
}

fn condition<'a>(neighbour: &'a Value, kind: &str) -> &'a Value {
    let held = neighbour["status"]["conditions"].as_array();
    let one = held.into_iter().flatten().find(|one| one["type"] == kind);
    one.unwrap_or(&Value::Null)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tie_tells_how_old_its_proof_is_and_warns_before_it_closes() {
    let (here, there) = tokio::join!(Site::start(23), Site::start(24));
    here.name("the-other", &there).await;
    there.name("the-other", &here).await;
    let at = [NEIGHBOURS, "/the-other"].concat();
    let life = json!({"spec": {"life": {"proveEvery": 1, "warn": 3, "open": 6, "quiet": 60}}});
    let (status, said) = here.api.send(Method::PATCH, &at, Some(&life)).await;
    assert_eq!(status, StatusCode::OK, "{said}");
    let carrying = async {
        loop {
            here.carry_to(&there).await;
            there.carry_to(&here).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let proven = tokio::select! {
        () = carrying => unreachable!(),
        held = here.comes_to("the-other", "open") => held,
    };
    assert_eq!(condition(&proven, "Open")["status"], "True", "{proven}");
    assert_eq!(condition(&proven, "Wears")["status"], "False", "{proven}");

    let worn = here
        .api
        .until(&at, |held| condition(held, "Wears")["status"] == "True")
        .await;
    assert_eq!(worn["status"]["tie"]["state"], "open", "too late: {worn}");
    let says = condition(&worn, "Wears")["message"].as_str().unwrap();
    assert!(says.contains("without another it closes at"), "{says}");

    let (status, counted) = here.api.text("/metrics").await;
    assert_eq!(status, StatusCode::OK);
    let number = |family: &str| -> f64 {
        let starts = [family, "{neighbour=\"the-other\"} "].concat();
        let line = counted.lines().find_map(|line| line.strip_prefix(&starts));
        line.unwrap_or_else(|| panic!("no {family} in {counted}"))
            .parse()
            .unwrap()
    };
    let last = number("engenho_tie_proven_timestamp_seconds");
    let warns = number("engenho_tie_warns_timestamp_seconds");
    let closes = number("engenho_tie_closes_timestamp_seconds");
    assert!((warns - last - 3.0).abs() < 0.5 && (closes - last - 66.0).abs() < 0.5);
    assert!(counted.contains("engenho_tie_state{neighbour=\"the-other\",state=\"open\"} 1"));
    here.rt.shutdown().await.unwrap();
    there.rt.shutdown().await.unwrap();
}
