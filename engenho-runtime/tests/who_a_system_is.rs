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
    let mut asked = 0;
    let served = async {
        loop {
            asked += 1;
            let (status, said) = api.send(Method::POST, SYSTEMS, Some(body)).await;
            if status != StatusCode::NOT_FOUND {
                assert_eq!(status, StatusCode::CREATED, "{said}");
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let served = tokio::time::timeout(BOUND, served).await;
    assert!(served.is_ok(), "not served, asked {asked} times");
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
            put_hello(&other.api, &self.id, &object).await;
            let news = &one["status"]["news"]["says"];
            if news.is_object() {
                put_news(&other.api, &self.id, news).await;
            }
        }
    }
}

async fn put_news(api: &Api, from: &str, spec: &Value) {
    let news = json!({
        "apiVersion": "engenho.io/v1", "kind": "News",
        "metadata": {"name": from}, "spec": spec,
    });
    let at = [NEWS, "/", from].concat();
    let (status, said) = api.send(Method::PATCH, &at, Some(&news)).await;
    if status == StatusCode::NOT_FOUND {
        api.make(NEWS, &news).await;
    } else {
        assert_eq!(status, StatusCode::OK, "{said}");
    }
}

const NEWS: &str = "/apis/engenho.io/v1/news";
const OFFERS: &str = "/apis/engenho.io/v1/offers";

async fn put_hello(api: &Api, from: &str, hello: &Value) {
    let at = [HELLOS, "/", from].concat();
    let (status, said) = api.send(Method::PATCH, &at, Some(hello)).await;
    if status == StatusCode::NOT_FOUND {
        api.make(HELLOS, hello).await;
    } else {
        assert_eq!(status, StatusCode::OK, "{said}");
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

/// Another system, played by the test: it says what it is told to say.
struct Played {
    id: String,
    /// Where `site` holds it, by the name `site` gave it.
    at: String,
    founding: SigningKey,
    signs: SigningKey,
}

impl Played {
    /// Named by `site` as `the-other`, under the id that `site` made.
    async fn named_by(site: &Site, seed: u8, lets: &Value) -> Self {
        Self::named("the-other", site, seed, lets).await
    }

    async fn named(name: &str, site: &Site, seed: u8, lets: &Value) -> Self {
        let founding = SigningKey::from_bytes(&[seed; 32]);
        let mut neighbour = json!({
            "apiVersion": "engenho.io/v1", "kind": "Neighbour",
            "metadata": {"name": name},
            "spec": {
                "foundingKey": line(&founding),
                "life": {"proveEvery": 1, "open": 6, "quiet": 2, "closing": 2, "proving": 600}
            },
        });
        if !lets.is_null() {
            neighbour["spec"]["lets"] = lets.clone();
        }
        site.api.make(NEIGHBOURS, &neighbour).await;
        let at = [NEIGHBOURS, "/", name].concat();
        let named = site
            .api
            .until(&at, |held| held["status"]["hello"].is_object())
            .await;
        Self {
            id: named["status"]["id"].as_str().unwrap().into(),
            at,
            founding,
            signs: SigningKey::from_bytes(&[seed + 1; 32]),
        }
    }

    async fn says(&self, site: &Site, more: &Value) {
        let told = heard(&site.api.read(&self.at).await);
        let grant = granted(
            &self.founding,
            &self.id,
            &line(&self.signs),
            "2999-01-01T00:00:00Z",
        );
        let mut word = json!({
            "from": self.id, "to": site.id, "signer": grant, "reads": [1],
            "question": "how are you", "answers": told["question"],
        });
        for (part, value) in more.as_object().unwrap() {
            word[part] = value.clone();
        }
        let word = word.to_string();
        let signed = self
            .signs
            .sign(["engenho.io/v1 hello\n", &word].concat().as_bytes());
        let hello = json!({
            "apiVersion": "engenho.io/v1", "kind": "Hello", "metadata": {"name": self.id},
            "spec": {
                "from": self.id, "to": site.id, "word": word,
                "proof": B64.encode(signed.to_bytes()),
            },
        });
        put_hello(&site.api, &self.id, &hello).await;
    }

    /// Keeps saying so until `seen` is.
    async fn says_until(&self, site: &Site, more: &Value, seen: impl Fn(&Value) -> bool) -> Value {
        for _ in 0..200 {
            self.says(site, more).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            let held = site.api.read(&self.at).await;
            if seen(&held) {
                return held;
            }
        }
        panic!("never seen: {}", site.api.read(&self.at).await)
    }
}

const OTHER: &str = "/apis/engenho.io/v1/neighbours/the-other";

/// What `held` says to its neighbour.
fn heard(held: &Value) -> Value {
    serde_json::from_str(held["status"]["hello"]["word"].as_str().unwrap()).unwrap()
}

fn fits(held: &Value) -> (&str, &str) {
    let fits = condition(held, "Fits");
    let part = |name: &str| fits[name].as_str().unwrap_or_default();
    (part("reason"), part("message"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hello_that_does_not_fit_is_refused_with_its_reason() {
    let here = Site::start(25).await;
    let other = Played::named_by(&here, 26, &json!({"out": ["services"]})).await;
    for (more, reason) in [
        (
            json!({"from": "somebody else"}),
            "between two other systems",
        ),
        (json!({"to": "somebody else"}), "between two other systems"),
        (json!({"reads": [7, 9]}), "it reads 7, 9, and this system 1"),
        (
            json!({"signer": {"key": "", "until": "2999-01-01T00:00:00Z", "proof": ""}}),
            "the key it signs with",
        ),
        (json!({"question": 5}), "can not be read"),
    ] {
        let held = other
            .says_until(&here, &more, |held| fits(held).1.contains(reason))
            .await;
        assert_eq!(fits(&held).0, "Refused", "{held}");
        assert_eq!(condition(&held, "Fits")["status"], "False");
        assert_eq!(held["status"]["tie"]["state"], "apart", "{held}");
        assert!(held["status"]["terms"].is_null(), "{held}");
        let back = heard(&held);
        assert!(back["refuses"].as_str().unwrap().contains(reason), "{back}");
        assert_eq!(
            back["answers"], "",
            "a word that is refused proves nothing for it"
        );
    }

    let held = other
        .says_until(&here, &json!({"refuses": "we do not like you"}), |held| {
            fits(held).0 == "RefusedThere"
        })
        .await;
    assert!(fits(&held).1.contains("we do not like you"), "{held}");
    assert_eq!(held["status"]["tie"]["state"], "apart", "{held}");
    assert!(heard(&held)["refuses"].is_null(), "its word fits by itself");

    let newer = json!({"a-part-nobody-knows": {"yet": true}});
    let held = other
        .says_until(&here, &newer, |held| fits(held).0 == "NothingToTell")
        .await;
    assert_eq!(held["status"]["tie"]["state"], "open", "{held}");
    assert_eq!(fits(&held).1, "gives nothing; takes nothing");
    here.rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_two_systems_agreed_is_worked_out_again_with_every_proof() {
    let here = Site::start(27).await;
    let lets = json!({"out": ["nodes", "services"], "in": ["events"]});
    let other = Played::named_by(&here, 28, &lets).await;
    let terms = |held: &Value| held["status"]["terms"].clone();
    let open = |held: &Value| {
        let tie = &held["status"]["tie"];
        assert_eq!(tie["state"], "open", "{tie}");
    };

    let wide = json!({"in": ["services", "nodes", "secrets"], "out": ["events", "pods"]});
    let agreed = json!({"shape": 1, "gives": ["nodes", "services"], "takes": ["events"]});
    let held = other
        .says_until(&here, &wide, |held| terms(held) == agreed)
        .await;
    assert_eq!(
        fits(&held),
        ("Agreed", "gives nodes, services; takes events")
    );

    let narrow = json!({"in": ["services"], "reads": [1, 7]});
    let agreed = json!({"shape": 1, "gives": ["services"], "takes": []});
    let held = other
        .says_until(&here, &narrow, |held| {
            open(held);
            terms(held) == agreed
        })
        .await;
    let first = held["status"]["tie"]["provenAt"].clone();
    other
        .says_until(&here, &narrow, |held| {
            open(held);
            held["status"]["tie"]["provenAt"] != first
        })
        .await;

    let mut old = wide.clone();
    old["answers"] = json!("a question of long ago");
    for _ in 0..5 {
        other.says(&here, &old).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            terms(&here.api.read(OTHER).await),
            agreed,
            "an old word changes nothing"
        );
    }

    let less = json!({"spec": {"lets": {"out": []}}});
    let (status, said) = here.api.send(Method::PATCH, OTHER, Some(&less)).await;
    assert_eq!(status, StatusCode::OK, "{said}");
    other
        .says_until(&here, &narrow, |held| {
            open(held);
            terms(held)["gives"] == json!([])
        })
        .await;

    let held = other
        .says_until(&here, &json!({"reads": [7]}), |held| {
            fits(held).0 == "Refused"
        })
        .await;
    open(&held);
    assert!(
        heard(&held)["refuses"]
            .as_str()
            .unwrap()
            .contains("no shape")
    );
    let held = here
        .api
        .until(OTHER, |held| held["status"]["tie"]["state"] == "apart")
        .await;
    let why = held["status"]["tie"]["why"].as_str().unwrap();
    assert!(why.contains("it reads 7"), "{held}");
    here.rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_neighbour_is_withdrawn_and_nothing_inside_stops() {
    const PATIENT: Duration = Duration::from_secs(2);
    let here = Site::start(29).await;
    let lets = json!({"out": ["nodes"], "in": ["events"]});
    let brings = json!({"in": ["nodes"], "out": ["events"]});
    let falls_silent = Played::named("falls-silent", &here, 30, &lets).await;
    let stays = Played::named("stays", &here, 32, &lets).await;
    for other in [&falls_silent, &stays] {
        other
            .says_until(&here, &brings, |held| fits(held).0 == "Agreed")
            .await;
    }

    let work = json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "goes-on"},
        "spec": {
            "replicas": 2, "selector": {"matchLabels": {"app": "goes-on"}},
            "template": {
                "metadata": {"labels": {"app": "goes-on"}},
                "spec": {"containers": [{"name": "c", "image": "busybox"}]}
            }
        }
    });
    let deployments = "/apis/apps/v1/namespaces/default/deployments";
    let (mut states, mut version) = (Vec::<String>::new(), 0);
    for number in 0.. {
        assert!(number < 600, "it never went: {states:?}");
        stays.says(&here, &brings).await;
        let write = json!({
            "apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": (["write-", &number.to_string()].concat())}
        });
        let maps = "/api/v1/namespaces/default/configmaps";
        let written = tokio::time::timeout(PATIENT, here.api.make(maps, &write)).await;
        let written = written.expect("a write waited for a neighbour");
        let next = written["metadata"]["resourceVersion"].as_str().unwrap();
        let next: u64 = next.parse().unwrap();
        assert!(next > version, "one line of numbers");
        version = next;

        let kept = here.api.read(&stays.at).await;
        assert_eq!(kept["status"]["tie"]["state"], "open", "{kept}");
        assert_eq!(fits(&kept).0, "Agreed", "{kept}");
        let held = here.api.read(&falls_silent.at).await;
        let state = held["status"]["tie"]["state"].as_str().unwrap();
        let given = &held["status"]["terms"];
        match state {
            "open" | "quiet" => assert_eq!(given["gives"], json!(["nodes"]), "{held}"),
            _ => assert!(given.is_null(), "it is withdrawn: {held}"),
        }
        if states.last().is_none_or(|last| last != state) {
            states.push(state.to_owned());
            if state == "closing" {
                here.api.make(deployments, &work).await;
            }
        }
        if states.len() > 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(states[..3], ["open", "quiet", "closing"]);
    // Its last word is still there, so it is asked anew the moment it is apart.
    assert!(
        ["apart", "proving"].contains(&states[3].as_str()),
        "{states:?}"
    );
    let placed = [deployments, "/goes-on"].concat();
    here.api
        .until(&placed, |held| held["status"]["readyReplicas"] == 2)
        .await;

    falls_silent
        .says_until(&here, &brings, |held| fits(held).0 == "Agreed")
        .await;
    here.rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_policy_may_name_a_type_and_a_type_nobody_knows_gets_the_default() {
    let here = Site::start(34).await;
    let by_type = json!({"spec": {"lets": [
        {"type": "lab", "out": ["nodes", "services"], "in": ["events"]},
        {"out": ["services"]},
    ]}});
    let (status, said) = here.api.send(Method::PATCH, THIS, Some(&by_type)).await;
    assert_eq!(status, StatusCode::OK, "{said}");

    let hears = json!({"in": ["nodes", "services"], "out": ["events"]});
    let own = json!({"out": ["nodes"]});
    for (seed, kind, lets, gives, takes) in [
        (
            36,
            json!("lab"),
            &Value::Null,
            json!(["nodes", "services"]),
            json!(["events"]),
        ),
        (
            38,
            json!("never-heard-of"),
            &Value::Null,
            json!(["services"]),
            json!([]),
        ),
        (
            40,
            Value::Null,
            &Value::Null,
            json!(["services"]),
            json!([]),
        ),
        (42, json!("lab"), &own, json!(["nodes"]), json!([])),
    ] {
        let name = ["other-", &seed.to_string()].concat();
        let other = Played::named(&name, &here, seed, lets).await;
        let mut says = hears.clone();
        if !kind.is_null() {
            says["type"] = kind.clone();
        }
        let held = other
            .says_until(&here, &says, |held| held["status"]["terms"].is_object())
            .await;
        assert_eq!(held["status"]["terms"]["gives"], gives, "{kind}: {held}");
        assert_eq!(held["status"]["terms"]["takes"], takes, "{kind}: {held}");
        assert_eq!(held["status"]["tie"]["brought"]["type"], kind);
        let held = other
            .says_until(&here, &says, |held| {
                heard(held)["out"]
                    == *match lets {
                        Value::Null if kind == "lab" => &by_type["spec"]["lets"][0]["out"],
                        Value::Null => &by_type["spec"]["lets"][1]["out"],
                        own => &own["out"],
                    }
            })
            .await;
        assert_eq!(heard(&held)["type"], "site", "it says its own type");
    }

    let (status, said) = here
        .api
        .send(Method::PATCH, THIS, Some(&json!({"spec": {"lets": null}})))
        .await;
    assert_eq!(status, StatusCode::OK, "{said}");
    let nothing = |held: &Value| held["status"]["terms"]["gives"] == json!([]);
    let lab = [NEIGHBOURS, "/other-36"].concat();
    here.api.until(&lab, nothing).await;
    here.rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_system_taken_out_leaves_nothing_behind_in_the_others() {
    let here = Site::start(44).await;
    let lets = json!({"out": ["nodes"], "in": ["events"]});
    let brings = json!({"in": ["nodes"], "out": ["events"]});
    let agreed = |held: &Value| fits(held).0 == "Agreed";
    let goes = Played::named("goes", &here, 46, &lets).await;
    let stays = Played::named("stays", &here, 48, &lets).await;
    goes.says_until(&here, &brings, agreed).await;
    stays.says_until(&here, &brings, agreed).await;
    let old = here.api.read(&[HELLOS, "/", &goes.id].concat()).await;

    let twice = json!({
        "apiVersion": "engenho.io/v1", "kind": "Neighbour",
        "metadata": {"name": "goes-again"},
        "spec": {"foundingKey": line(&goes.founding)},
    });
    here.api.make(NEIGHBOURS, &twice).await;
    let second = [NEIGHBOURS, "/goes-again"].concat();
    let refused = here
        .api
        .until(&second, |held| held["status"]["refused"].is_string())
        .await;
    assert!(refused["status"]["hello"].is_null(), "{refused}");
    let (status, said) = here.api.send(Method::DELETE, &second, None).await;
    assert_eq!(status, StatusCode::OK, "{said}");
    stays.says(&here, &brings).await;
    let kept = goes.says_until(&here, &brings, agreed).await;
    assert_eq!(kept["status"]["tie"]["state"], "open", "{kept}");

    let (status, said) = here.api.send(Method::DELETE, &goes.at, None).await;
    assert_eq!(status, StatusCode::OK, "{said}");
    let traces = [goes.id.clone(), line(&goes.founding), line(&goes.signs)];
    let left = async || {
        let mut left = Vec::new();
        for kind in [NEIGHBOURS, HELLOS, SYSTEMS, "/api/v1/secrets", "/metrics"] {
            let (status, all) = here.api.text(kind).await;
            assert_eq!(status, StatusCode::OK, "{kind}: {all}");
            let named = all.contains("neighbour=\"goes\"");
            if named || traces.iter().any(|trace| all.contains(trace)) {
                left.push(kind);
            }
        }
        left
    };
    for _ in 0..100 {
        stays.says(&here, &brings).await;
        if left().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(left().await, Vec::<&str>::new(), "what is left of it");
    let kept = here.api.read(&stays.at).await;
    assert_eq!(kept["status"]["tie"]["state"], "open", "{kept}");

    let back = Played::named("under-another-name", &here, 46, &lets).await;
    assert_eq!(back.id, goes.id, "the same system");
    let mut again = old.clone();
    again["metadata"] = json!({"name": back.id});
    here.api.make(HELLOS, &again).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let held = here.api.read(&back.at).await;
    assert_ne!(
        held["status"]["tie"]["state"], "open",
        "an old word: {held}"
    );
    back.says_until(&here, &brings, agreed).await;
    here.rt.shutdown().await.unwrap();
}

/// Two systems with an open tie, where `here` names `there` with `out` and
/// `there` names `here` with `into`.
async fn tied(seeds: (u8, u8), out: &Value, into: &Value) -> (Site, Site) {
    let (here, there) = tokio::join!(Site::start(seeds.0), Site::start(seeds.1));
    here.name("there", &there).await;
    there.name("here", &here).await;
    for (site, name, lets) in [
        (&here, "there", json!({"out": out})),
        (&there, "here", json!({"in": into})),
    ] {
        let at = [NEIGHBOURS, "/", name].concat();
        let life = json!({"proveEvery": 1, "open": 6, "quiet": 4, "closing": 2, "proving": 600});
        let spec = json!({"spec": {"lets": lets, "life": life}});
        let (status, said) = site.api.send(Method::PATCH, &at, Some(&spec)).await;
        assert_eq!(status, StatusCode::OK, "{said}");
    }
    (here, there)
}

async fn carried<T>(here: &Site, there: &Site, told: impl Future<Output = T>) -> T {
    let carrying = async {
        loop {
            here.carry_to(there).await;
            there.carry_to(here).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::select! {
        () = carrying => unreachable!(),
        done = told => done,
    }
}

async fn serves(site: &Site, name: &str, offered: bool) {
    let labels = if offered {
        json!({"engenho.io/offered": "true"})
    } else {
        json!({})
    };
    let service = json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": name, "labels": labels, "annotations": {"note": "of-the-house"}},
        "spec": {"selector": {"app": name}, "ports": [{"name": "web", "port": 80}]},
    });
    site.api
        .make("/api/v1/namespaces/default/services", &service)
        .await;
}

fn names(list: &Value) -> Vec<&str> {
    let items = list["items"].as_array().into_iter().flatten();
    items
        .filter_map(|one| one["metadata"]["name"].as_str())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_system_tells_its_neighbour_only_what_its_policy_lets_out() {
    let (here, there) = tied(
        (31, 32),
        &json!(["services"]),
        &json!(["services", "nodes"]),
    )
    .await;
    serves(&here, "open-door", true).await;
    serves(&here, "own-door", false).await;
    let told = async {
        let one = ["here.services.default.open-door"];
        there.api.until(OFFERS, |all| names(all) == one).await;
        let at = [NEIGHBOURS, "/there"].concat();
        let says = here.api.read(&at).await["status"]["news"]["says"].to_string();
        for kept in ["own-door", "of-the-house", "clusterIP", "selector"] {
            assert!(!says.contains(kept), "{kept} in {says}");
        }

        serves(&here, "second-door", true).await;
        there.api.until(OFFERS, |all| names(all).len() == 2).await;

        let nothing = json!({"spec": {"lets": {"out": []}}});
        let (status, said) = here.api.send(Method::PATCH, &at, Some(&nothing)).await;
        assert_eq!(status, StatusCode::OK, "{said}");
        there.api.until(OFFERS, |all| names(all).is_empty()).await;
    };
    carried(&here, &there, told).await;
    here.rt.shutdown().await.unwrap();
    there.rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offer_from_a_neighbour_is_shown_as_its_own_kind_and_never_as_ours() {
    let (here, there) = tied((33, 34), &json!(["services"]), &json!(["services"])).await;
    serves(&here, "door", true).await;
    let offer = [OFFERS, "/here.services.default.door"].concat();
    let told = async {
        let seen = there
            .api
            .until(&offer, |offer| offer["status"]["state"] == "fresh")
            .await;
        assert_eq!(seen["spec"]["neighbour"], "here", "{seen}");
        assert_eq!(seen["spec"]["from"], *here.id, "{seen}");
        assert_eq!(seen["spec"]["says"]["ports"][0]["port"], 80, "{seen}");
        let ours = there.api.read("/api/v1/services").await;
        assert!(!names(&ours).contains(&"door"), "{ours}");
    };
    carried(&here, &there, told).await;
    // Nobody carries any more: it is old, and then it goes.
    there
        .api
        .until(&offer, |offer| offer["status"]["state"] == "old")
        .await;
    there.api.until(OFFERS, |all| names(all).is_empty()).await;
    here.rt.shutdown().await.unwrap();
    there.rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_secret_never_leaves_by_the_bus() {
    let all = json!(["services", "secrets"]);
    let (here, there) = tied((35, 36), &all, &all).await;
    serves(&here, "door", true).await;
    let secret = json!({
        "apiVersion": "v1", "kind": "Secret",
        "metadata": {"name": "the-safe", "labels": {"engenho.io/offered": "true"}},
        "stringData": {"code": "nobody-may-read-this"},
    });
    here.api
        .make("/api/v1/namespaces/default/secrets", &secret)
        .await;
    let told = async {
        let one = ["here.services.default.door"];
        there.api.until(OFFERS, |all| names(all) == one).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(names(&there.api.read(OFFERS).await), one);
        let code = B64.encode("nobody-may-read-this");
        for (site, at) in [(&here, NEIGHBOURS), (&there, NEWS), (&there, HELLOS)] {
            let carried = site.api.read(at).await.to_string();
            for kept in ["the-safe", "nobody-may-read-this", &code] {
                assert!(!carried.contains(kept), "{kept} in {at}");
            }
        }
    };
    carried(&here, &there, told).await;
    here.rt.shutdown().await.unwrap();
    there.rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn engenho_signs_and_checks_news_and_the_bus_never_holds_the_key() {
    let (here, there) = tied((37, 38), &json!(["services"]), &json!(["services"])).await;
    serves(&here, "door", true).await;
    let at_here = [NEIGHBOURS, "/there"].concat();
    let at_there = [NEIGHBOURS, "/here"].concat();
    let first = carried(&here, &there, async {
        there.api.until(OFFERS, |all| names(all).len() == 1).await;
        let first = here.api.read(&at_here).await["status"]["news"]["says"].clone();
        serves(&here, "second", true).await;
        there.api.until(OFFERS, |all| names(all).len() == 2).await;
        first
    })
    .await;
    let second = here.api.read(&at_here).await["status"]["news"]["says"].clone();
    let refused = async |news: &Value, because: &str| {
        put_news(&there.api, &here.id, news).await;
        let told = there.api.until(&at_there, |held| {
            let why = held["status"]["news"]["refused"].as_str();
            why.is_some_and(|why| why.contains(because))
        });
        told.await;
        assert_eq!(names(&there.api.read(OFFERS).await).len(), 2, "{because}");
    };
    let keep = async {
        // The greetings go on, so the tie stays open while the news is bad.
        loop {
            for (from, to) in [(&here, &there), (&there, &here)] {
                let named = from.api.read(NEIGHBOURS).await;
                let hello = json!({
                    "apiVersion": "engenho.io/v1", "kind": "Hello",
                    "metadata": {"name": from.id},
                    "spec": named["items"][0]["status"]["hello"],
                });
                put_hello(&to.api, &from.id, &hello).await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let told = async {
        refused(&first, "older than what it told before").await;
        let mut changed = second.clone();
        let word = changed["word"]
            .as_str()
            .unwrap()
            .replace("second", "secund");
        changed["word"] = word.into();
        refused(&changed, "was changed on the way").await;
        let mut stranger = second.clone();
        let signer = SigningKey::from_bytes(&[99; 32]);
        let said = ["engenho.io/v1 news\n", second["word"].as_str().unwrap()].concat();
        stranger["proof"] = B64.encode(signer.sign(said.as_bytes()).to_bytes()).into();
        refused(&stranger, "was changed on the way").await;
    };
    tokio::select! {
        () = keep => {}
        () = told => {}
    }
    here.rt.shutdown().await.unwrap();
    there.rt.shutdown().await.unwrap();
}
