//! A restarted operator asks for the same large list on every connection it
//! has, as an administrator. The node it does this to must not notice.
//!
//! The server is a process of its own, this test run again with
//! `ROOM_SERVES`, so that its memory and its worker threads are its own.
//! `ROOM_OBJECTS`, `ROOM_LISTS`, `ROOM_FORM` (`whole` or `metadata`) and
//! `ROOM_SECONDS` change the size, `ROOM_CPUS` names the server's cores; the defaults fit a debug build. The
//! measured night was 1,000 objects, 7.5 MB and 1,900 lists. With
//! `ROOM_MADE_AT_ONCE=0` there is no room for lists, as before there was one,
//! and the test fails.

use std::io::{BufRead as _, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use engenho_apiserver::authn::{Authenticator, AuthnError, ChainAuthenticator, RequestCreds};
use engenho_apiserver::fairness::Fairness;
use engenho_apiserver::health::FixedLiveness;
use engenho_apiserver::room::ListLimits;
use engenho_apiserver::{
    ApiServer, ResourceHandler, RouterState, ServerSanInputs, StoreBackedHandler,
    issue_server_material, load_or_generate_ca,
};
use engenho_store::{InProcessRouter, StoreMesh, default_config};
use engenho_types::auth::UserInfo;
use serde_json::json;

const TEMPLATES: &str = "/apis/lab.io/v1/namespaces/default/templates";
const NODE_LEASE: &str = "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/n";
const LEADER: &str = "/apis/coordination.k8s.io/v1/namespaces/shop/leases/leader";
const STATUS: &str = "/api/v1/nodes/n/status";
const SMALL: &str = "/api/v1/namespaces/default/configmaps/small";

const ADMIN: &str = "engenho-admin|system:masters,system:authenticated";
const NODE: &str = "system:node:n|system:nodes,system:authenticated";
const ELECTED: &str = "system:serviceaccount:shop:web|system:serviceaccounts,system:authenticated";
const OTHER: &str = "somebody|system:authenticated";

struct Named;

impl Authenticator for Named {
    fn authenticate(&self, creds: &RequestCreds) -> Result<Option<UserInfo>, AuthnError> {
        Ok(creds.bearer.as_deref().and_then(|token| {
            let (name, groups) = token.split_once('|')?;
            Some(UserInfo {
                username: name.into(),
                groups: groups.split(',').map(Into::into).collect(),
                ..UserInfo::default()
            })
        }))
    }
}

fn setting(name: &str, otherwise: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|said| said.parse().ok())
        .unwrap_or(otherwise)
}

#[test]
fn serves_for_the_test_beside_it() {
    let Ok(dir) = std::env::var("ROOM_SERVES") else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let config = default_config("room").unwrap();
        let mesh = StoreMesh::start(1, "in-process://1".into(), InProcessRouter::new(), config);
        let store = Arc::new(mesh.await.unwrap());
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(10)).await);
        let ca = load_or_generate_ca(std::path::Path::new(&dir)).unwrap();
        let sans = ServerSanInputs {
            node_name: "n",
            listen_ip: None,
            extra_sans: &[],
        };
        let material = issue_server_material(&ca, &sans).unwrap();
        let mut kinds: Vec<Arc<dyn ResourceHandler>> = vec![Arc::new(StoreBackedHandler::new(
            store.clone(),
            "lab.io",
            "v1",
            "Template",
            "templates",
            true,
        ))];
        for kind in ["Lease", "Node", "ConfigMap"] {
            kinds.push(Arc::new(
                StoreBackedHandler::for_kind(store.clone(), kind).unwrap(),
            ));
        }
        let state = RouterState::new(kinds)
            .with_authenticator(Arc::new(ChainAuthenticator::from_stages(vec![Box::new(
                Named,
            )])))
            .with_fairness(Arc::new(Fairness::new(store.clone(), 600)))
            .with_list_limits(ListLimits {
                made_at_once: setting("ROOM_MADE_AT_ONCE", 2) as u32,
                ..ListLimits::default()
            })
            .with_liveness_source(Arc::new(FixedLiveness::all_alive(&["apiserver"])));
        let at = "127.0.0.1:0".parse().unwrap();
        let server = ApiServer::start_with_state(at, state, Some(material))
            .await
            .unwrap();
        println!("\nSERVES {}", server.local_addr().port());
        server.ended().await;
    });
}

struct Served {
    child: Child,
    base: String,
    ca: reqwest::Certificate,
    _dir: tempfile::TempDir,
}

impl Drop for Served {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Served {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let own = std::env::current_exe().unwrap();
        let mut command = match std::env::var("ROOM_CPUS") {
            Ok(cpus) => {
                let mut bound = Command::new("taskset");
                bound.args(["-c", &cpus]).arg(own);
                bound
            }
            Err(_) => Command::new(own),
        };
        let mut child = command
            .args(["--exact", "serves_for_the_test_beside_it", "--nocapture"])
            .env("ROOM_SERVES", dir.path())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut said = BufReader::new(child.stdout.take().unwrap()).lines();
        let port = said
            .find_map(|line| line.ok()?.strip_prefix("SERVES ").map(str::to_owned))
            .expect("the server says where it is");
        std::thread::spawn(move || said.for_each(drop));
        let pem = load_or_generate_ca(dir.path())
            .unwrap()
            .cert_pem()
            .to_string();
        Self {
            child,
            base: ["https://127.0.0.1:", &port].concat(),
            ca: reqwest::Certificate::from_pem(pem.as_bytes()).unwrap(),
            _dir: dir,
        }
    }

    fn client(&self, kept: bool, patience: Duration) -> reqwest::Client {
        reqwest::Client::builder()
            .http1_only()
            .add_root_certificate(self.ca.clone())
            .pool_max_idle_per_host(if kept { usize::MAX } else { 0 })
            .timeout(patience)
            .build()
            .unwrap()
    }

    /// Resident memory in KiB, as the system counts it.
    fn resident(&self) -> u64 {
        let own = std::path::Path::new("/bin/ps");
        let ps = Command::new(if own.exists() { own } else { "ps".as_ref() })
            .args(["-o", "rss=", "-p", &self.child.id().to_string()])
            .output();
        ps.ok()
            .and_then(|out| String::from_utf8(out.stdout).ok()?.trim().parse().ok())
            .unwrap_or(0)
    }
}

async fn fill(served: &Served, objects: usize) {
    let http = served.client(true, Duration::from_secs(60));
    let post = |path: String, body: serde_json::Value| {
        let request = http.post(path).bearer_auth(ADMIN).json(&body);
        async move {
            let answer = request.send().await.unwrap();
            let status = answer.status();
            assert!(status.is_success(), "{status} {:?}", answer.text().await);
        }
    };
    let base = &served.base;
    for at in 0..objects {
        let steps: Vec<_> = (0..30)
            .map(|n| json!({"name": format!("step-{n}"), "ready": n % 2 == 0, "note": "x".repeat(190)}))
            .collect();
        let workspace = if at % 2 == 0 { "repos" } else { "other" };
        let object = json!({
            "apiVersion": "lab.io/v1", "kind": "Template",
            "metadata": {"name": format!("t-{at:05}"), "namespace": "default",
                         "labels": {"workspace": workspace}},
            "spec": {"steps": steps},
        });
        post([base, TEMPLATES].concat(), object).await;
    }
    for (path, name) in [(NODE_LEASE, "n"), (LEADER, "leader")] {
        let namespace = path.split('/').nth(5).unwrap();
        let body = json!({"apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
            "metadata": {"name": name, "namespace": namespace}, "spec": {"holderIdentity": name}});
        post([base, path.rsplit_once('/').unwrap().0].concat(), body).await;
    }
    let node = json!({"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n"}});
    post([base, "/api/v1/nodes"].concat(), node).await;
    let small = json!({"apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "small", "namespace": "default"}, "data": {"k": "v"}});
    post(
        [base, "/api/v1/namespaces/default/configmaps"].concat(),
        small,
    )
    .await;
}

#[derive(Default, Clone, Debug)]
struct Seen {
    took: Vec<Duration>,
    failed: usize,
}

impl Seen {
    fn say(&mut self, what: &str) -> Duration {
        self.took.sort_unstable();
        let worst = self.took.last().copied().unwrap_or_default();
        let median = self
            .took
            .get(self.took.len() / 2)
            .copied()
            .unwrap_or_default();
        println!(
            "{what:<20} {:>6} asked {:>5} failed  median {median:>10.1?}  worst {worst:>10.1?}",
            self.took.len(),
            self.failed
        );
        worst
    }
}

#[derive(Clone, Copy)]
struct Probe {
    what: &'static str,
    who: &'static str,
    path: &'static str,
    merge: Option<&'static str>,
}

const RENEWED: &str = r#"{"spec":{"leaseDurationSeconds":40}}"#;
const READY: &str = r#"{"status":{"conditions":[{"type":"Ready","status":"True"}]}}"#;
const PROBES: [Probe; 6] = [
    Probe {
        what: "readyz",
        who: NODE,
        path: "/readyz",
        merge: None,
    },
    Probe {
        what: "livez",
        who: NODE,
        path: "/livez",
        merge: None,
    },
    Probe {
        what: "node lease",
        who: NODE,
        path: NODE_LEASE,
        merge: Some(RENEWED),
    },
    Probe {
        what: "node status",
        who: NODE,
        path: STATUS,
        merge: Some(READY),
    },
    Probe {
        what: "leader lease",
        who: ELECTED,
        path: LEADER,
        merge: Some(RENEWED),
    },
    Probe {
        what: "small get",
        who: OTHER,
        path: SMALL,
        merge: None,
    },
];

/// Ask every fifty milliseconds until told to stop, whether or not the last
/// was answered, each time on a new connection, as a health check does. What
/// is not answered in ten seconds has failed.
async fn watch_over(served: &Served, probe: Probe, stop: Arc<AtomicBool>) -> Seen {
    let http = served.client(false, Duration::from_secs(10));
    let url = [&served.base, probe.path].concat();
    let mut asked = tokio::task::JoinSet::new();
    let mut every = tokio::time::interval(Duration::from_millis(50));
    while !stop.load(Relaxed) {
        every.tick().await;
        let request = match probe.merge {
            Some(body) => http
                .patch(&url)
                .header("content-type", "application/merge-patch+json")
                .body(body),
            None => http.get(&url),
        };
        let request = request.bearer_auth(probe.who);
        asked.spawn(async move {
            let began = Instant::now();
            let answer = request.send().await;
            let good = answer.is_ok_and(|answer| answer.status().is_success());
            (began.elapsed(), good)
        });
    }
    let mut seen = Seen::default();
    for (took, good) in asked.join_all().await {
        seen.took.push(took);
        seen.failed += usize::from(!good);
    }
    seen
}

fn all_probes(served: &Served, stop: &Arc<AtomicBool>, during: impl FnOnce()) -> Vec<Seen> {
    std::thread::scope(|threads| {
        let asked = threads.spawn(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(futures::future::join_all(
                PROBES.map(|probe| watch_over(served, probe, stop.clone())),
            ))
        });
        during();
        stop.store(true, Relaxed);
        asked.join().unwrap()
    })
}

#[test]
fn a_node_keeps_its_room_while_an_administrator_asks_for_everything() {
    let served = Served::start();
    let (objects, lists) = (setting("ROOM_OBJECTS", 200), setting("ROOM_LISTS", 300));
    let patience = Duration::from_secs(setting("ROOM_SECONDS", 90) as u64);
    let metadata = std::env::var("ROOM_FORM").is_ok_and(|form| form == "metadata");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(fill(&served, objects));

    let quiet = served.resident();
    for (probe, mut seen) in PROBES.iter().zip(all_probes(
        &served,
        &Arc::new(AtomicBool::new(false)),
        || std::thread::sleep(Duration::from_secs(2)),
    )) {
        seen.say(&["quiet ", probe.what].concat());
        assert_eq!(seen.failed, 0, "{}", probe.what);
    }

    let query = if metadata {
        "?labelSelector=workspace%3Drepos"
    } else {
        ""
    };
    let url = [&served.base, TEMPLATES, query].concat();
    let (bytes, turned_away, wrong) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    let peak = AtomicU64::new(quiet);
    let (stop, over) = (Arc::new(AtomicBool::new(false)), AtomicBool::new(false));
    let mut lists_seen = Seen::default();
    let seen = std::thread::scope(|threads| {
        threads.spawn(|| {
            while !over.load(Relaxed) {
                peak.fetch_max(served.resident(), Relaxed);
                std::thread::sleep(Duration::from_millis(100));
            }
        });
        let seen = all_probes(&served, &stop, || {
            let http = served.client(true, patience);
            lists_seen = runtime.block_on(async {
                let mut seen = Seen::default();
                let all = (0..lists).map(|_| async {
                    let began = Instant::now();
                    let mut request = http.get(&url).bearer_auth(ADMIN);
                    if metadata {
                        request = request.header(
                            "accept",
                            "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1",
                        );
                    }
                    let mut got = false;
                    let answer = request.send().await;
                    if let Err(why) = &answer {
                        println!("no answer after {:?}: {why:?}", began.elapsed());
                    }
                    if let Ok(mut answer) = answer {
                        if answer.status() == 429 {
                            turned_away.fetch_add(1, Relaxed);
                            if answer.headers().get("retry-after").is_none() {
                                wrong.fetch_add(1, Relaxed);
                            }
                        }
                        let good = answer.status().is_success();
                        if !good && answer.status() != 429 {
                            println!("{}", answer.status());
                        }
                        got = loop {
                            match answer.chunk().await {
                                Ok(Some(part)) => {
                                    bytes.fetch_add(part.len() as u64, Relaxed);
                                }
                                Ok(None) => break good,
                                Err(why) => {
                                    println!("cut after {:?}: {why:?}", began.elapsed());
                                    break false;
                                }
                            }
                        };
                    }
                    (began.elapsed(), got)
                });
                for (took, got) in futures::future::join_all(all).await {
                    seen.took.push(took);
                    seen.failed += usize::from(!got);
                }
                seen
            });
        });
        over.store(true, Relaxed);
        seen
    });
    lists_seen.say("admin list");
    println!(
        "answers {} MB, turned away {}, memory {} MiB quiet, {} MiB at most",
        bytes.load(Relaxed) / 1_000_000,
        turned_away.load(Relaxed),
        quiet / 1024,
        peak.load(Relaxed) / 1024
    );
    let mut late = Vec::new();
    for (probe, mut seen) in PROBES.iter().zip(seen) {
        let worst = seen.say(probe.what);
        if seen.failed > 0 || worst > Duration::from_secs(2) {
            late.push((probe.what, worst, seen.failed));
        }
    }
    assert!(late.is_empty(), "the node was kept waiting: {late:?}");
    assert_eq!(wrong.load(Relaxed), 0, "a 429 says when to come again");
    // Darwin runs out of buffers for so much on its loopback (`ENOBUFS`) and
    // ends connections, whatever serves them.
    if cfg!(target_os = "linux") {
        assert_eq!(
            lists_seen.failed as u64,
            turned_away.load(Relaxed),
            "a list is answered or turned away, never dropped"
        );
    }
}
