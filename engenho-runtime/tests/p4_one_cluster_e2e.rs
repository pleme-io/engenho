mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use engenho_apiserver::{MetricsSource, ReconcileResult};
use engenho_config::{EngenhoConfig, Fabric, KubeletBackendKind, SharedCluster};
use engenho_runtime::Runtime;
use engenho_store::{MeshAddr, Reason, ResourceCommand, ResourceKey, Revision};
use shikumi::TieredConfig;

const BOUND: Duration = Duration::from_secs(15);

struct Node {
    runtime: Runtime,
    dir: tempfile::TempDir,
}

impl Node {
    async fn start(ca: &(PathBuf, PathBuf), name: &str, seeds: &[&Node]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let seeds = seeds.iter().map(|n| n.mesh()).collect();
        let runtime = Runtime::start(config(dir.path(), ca, name, seeds))
            .await
            .unwrap();
        Self { runtime, dir }
    }

    fn mesh(&self) -> SocketAddr {
        self.runtime
            .store()
            .listen_addr()
            .parse::<MeshAddr>()
            .unwrap()
            .socket
    }

    fn id(&self) -> u64 {
        self.runtime.store().node_id()
    }

    async fn voter(&self, on: &Node) -> Option<bool> {
        on.runtime
            .store()
            .members()
            .await
            .into_iter()
            .find(|(id, _, _)| *id == self.id())
            .map(|(_, _, voter)| voter)
    }

    async fn standby_ticks(&self, driver: &str) -> u64 {
        self.runtime
            .health()
            .snapshot()
            .await
            .reconciles
            .iter()
            .find(|c| c.controller == driver && c.result == ReconcileResult::RequeueAfter)
            .map_or(0, |c| c.count)
    }

    async fn write(&self, name: &str) -> Revision {
        let store = self.runtime.store();
        store
            .propose(ResourceCommand::put(
                config_map(name),
                serde_json::json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name, "namespace": "default"}, "data": {"written": name}}),
                Reason::Operator,
            ))
            .await
            .unwrap();
        store.current_revision().await
    }

    async fn serves(&self, name: &str, at: Revision) -> bool {
        if !self.runtime.store().wait_for_revision(at, BOUND).await {
            return false;
        }
        let token =
            std::fs::read_to_string(engenho_apiserver::PkiFile::AdminToken.path(self.dir.path()))
                .unwrap();
        let served: serde_json::Value = reqwest::Client::new()
            .get(format!(
                "http://{}/api/v1/namespaces/default/configmaps/{name}",
                self.runtime.local_addr()
            ))
            .bearer_auth(token.trim())
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        served["data"]["written"] == name
    }
}

fn ca(dir: &Path) -> (PathBuf, PathBuf) {
    engenho_apiserver::load_or_generate_ca(dir).unwrap();
    let pki = engenho_apiserver::PkiFile::dir(dir);
    (pki.join("ca.crt"), pki.join("ca.key"))
}

fn config(
    data_dir: &Path,
    ca: &(PathBuf, PathBuf),
    name: &str,
    seeds: Vec<SocketAddr>,
) -> EngenhoConfig {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.cluster.shared = Some(SharedCluster {
        name: "aldeia-e2e".into(),
        ca_cert_path: Some(ca.0.clone()),
        ca_key_path: Some(ca.1.clone()),
        claim_path: None,
        identity_key_path: data_dir.join("mesh").join("node.key"),
        seeds,
        seats: 3,
        replaces: None,
    });
    cfg.fabric = Fabric::Quic {
        bind: "127.0.0.1:0".parse().unwrap(),
    };
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.kubelet_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.kubeconfig_publish_path = String::new();
    support::place(&mut cfg, data_dir);
    cfg.runtime.durable = true;
    cfg.runtime.node_name = name.into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 15;
    cfg.runtime.tls.enabled = false;
    cfg
}

fn config_map(name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "ConfigMap", "default", name)
}

async fn until_votes(on: &Node, who: &Node, votes: bool) {
    let deadline = tokio::time::Instant::now() + BOUND;
    while who.voter(on).await != Some(votes) {
        assert!(tokio::time::Instant::now() < deadline, "never {votes}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn leader_among<'a>(nodes: &[&'a Node]) -> Option<&'a Node> {
    let deadline = tokio::time::Instant::now() + BOUND;
    while tokio::time::Instant::now() < deadline {
        for node in nodes {
            if node.runtime.store().is_leader().await {
                return Some(node);
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_daemons_one_cluster_a_learner_serves_the_leaders_write_and_stays_one() {
    let ca_dir = tempfile::tempdir().unwrap();
    let ca = ca(ca_dir.path());
    let one = Node::start(&ca, "node-one", &[]).await;
    let two = Node::start(&ca, "node-two", &[&one]).await;
    assert_eq!(
        two.voter(&one).await,
        Some(false),
        "node two joined as a learner"
    );

    let at = one.write("one-wrote").await;
    assert!(
        two.serves("one-wrote", at).await,
        "node two serves node one's write"
    );

    one.runtime.store().promote_voter(two.id()).await.unwrap();
    until_votes(&one, &two, false).await;
    let at = one.write("one-votes-again").await;
    assert!(two.serves("one-votes-again", at).await);

    two.runtime.shutdown().await.unwrap();
    one.runtime.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cluster_controller_stands_by_on_a_learner_and_runs_on_the_leader() {
    let ca_dir = tempfile::tempdir().unwrap();
    let ca = ca(ca_dir.path());
    let one = Node::start(&ca, "node-one", &[]).await;
    let two = Node::start(&ca, "node-two", &[&one]).await;
    one.runtime
        .store()
        .propose(ResourceCommand::put(
            ResourceKey::namespaced("apps", "v1", "Deployment", "default", "wakes-every-node"),
            serde_json::json!({
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": "wakes-every-node", "namespace": "default"},
                "spec": {
                    "replicas": 0,
                    "selector": {"matchLabels": {"app": "wakes-every-node"}},
                    "template": {
                        "metadata": {"labels": {"app": "wakes-every-node"}},
                        "spec": {"containers": [{"name": "c", "image": "nix:/nix/store/a-c"}]}
                    }
                }
            }),
            Reason::Operator,
        ))
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + BOUND;
    while two.standby_ticks("deployment").await < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "node two runs its deployment controller instead of standing by"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        one.standby_ticks("deployment").await,
        0,
        "node one leads, yet its deployment controller stood by"
    );

    two.runtime.shutdown().await.unwrap();
    one.runtime.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn three_daemons_one_cluster_survive_the_leader_being_killed() {
    let ca_dir = tempfile::tempdir().unwrap();
    let ca = ca(ca_dir.path());
    let one = Node::start(&ca, "node-one", &[]).await;
    let two = Node::start(&ca, "node-two", &[&one]).await;
    let three = Node::start(&ca, "node-three", &[&two]).await;
    assert_eq!(
        three.voter(&one).await,
        Some(false),
        "node three joined through node two"
    );
    until_votes(&one, &two, true).await;
    until_votes(&one, &three, true).await;
    let at = one.write("three-voters").await;
    assert!(two.serves("three-voters", at).await);
    assert!(three.serves("three-voters", at).await);

    let Node {
        runtime,
        dir: _kept,
    } = one;
    runtime.shutdown().await.unwrap();

    let leader = leader_among(&[&two, &three])
        .await
        .expect("nodes two and three elect a leader without node one");
    let other = if leader.id() == two.id() {
        &three
    } else {
        &two
    };
    let at = leader.write("after-node-one-died").await;
    assert!(other.serves("after-node-one-died", at).await);

    two.runtime.shutdown().await.unwrap();
    three.runtime.shutdown().await.unwrap();
}

/// What one member says of the seats as they change: how many there are, and
/// who led when `leaves` gave its own up.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn who_formed_a_system_comes_back_to_it_while_another_leads() {
    let ca_dir = tempfile::tempdir().unwrap();
    let ca = ca(ca_dir.path());
    let one = Node::start(&ca, "node-one", &[]).await;
    let two = Node::start(&ca, "node-two", &[&one]).await;
    let three = Node::start(&ca, "node-three", &[&one]).await;
    for joined in [&two, &three] {
        until_votes(&one, joined, true).await;
    }
    // Who votes is known to all before one of them goes.
    let at = one.write("three-voters").await;
    for joined in [&two, &three] {
        assert!(joined.serves("three-voters", at).await);
    }
    let (bind, id) = (one.mesh(), one.id());
    let Node { runtime, dir } = one;
    runtime.shutdown().await.unwrap();
    let leads = leader_among(&[&two, &three]).await.expect("another leads");
    let at = leads.write("while-it-was-away").await;

    let mut again = config(dir.path(), &ca, "node-one", vec![]);
    again.fabric = Fabric::Quic { bind };
    let runtime = tokio::time::timeout(4 * BOUND, Runtime::start(again))
        .await
        .expect("it waits to lead")
        .unwrap();
    let one = Node { runtime, dir };
    assert_eq!(one.id(), id);
    assert!(one.serves("while-it-was-away", at).await);
    let at = one.write("through-it").await;
    assert!(leads.serves("through-it", at).await);

    for node in [one, two, three] {
        node.runtime.shutdown().await.unwrap();
    }
}

async fn watched(
    on: std::sync::Arc<engenho_store::StoreMesh>,
    leaves: u64,
) -> (usize, Option<u64>) {
    let mut fewest = usize::MAX;
    loop {
        let voters: Vec<u64> = on
            .members()
            .await
            .into_iter()
            .filter_map(|(id, _, votes)| votes.then_some(id))
            .collect();
        fewest = fewest.min(voters.len());
        if !voters.contains(&leaves) {
            return (fewest, on.metrics().borrow().current_leader);
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_seat_is_handed_over_and_there_is_never_one_too_few() {
    let ca_dir = tempfile::tempdir().unwrap();
    let ca = ca(ca_dir.path());
    let one = Node::start(&ca, "node-one", &[]).await;
    let two = Node::start(&ca, "node-two", &[&one]).await;
    let three = Node::start(&ca, "node-three", &[&one]).await;
    until_votes(&one, &two, true).await;
    until_votes(&one, &three, true).await;
    let four = Node::start(&ca, "node-four", &[&one]).await;
    let at = one.write("before").await;
    assert!(
        four.serves("before", at).await,
        "the newcomer has caught up"
    );
    assert_eq!(four.voter(&two).await, Some(false), "and has no seat yet");
    assert!(one.runtime.store().is_leader().await, "who leaves leads");

    let seen = tokio::spawn(watched(two.runtime.store(), one.id()));
    two.runtime
        .store()
        .propose(ResourceCommand::delete(
            ResourceKey::cluster_scoped("", "v1", "Node", "node-one"),
            Reason::Operator,
        ))
        .await
        .unwrap();
    let (fewest, led_by) = tokio::time::timeout(BOUND * 2, seen)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fewest, 3, "there was one seat too few");
    assert!(
        led_by.is_some_and(|leads| leads != one.id()),
        "the lead moved before the seat did: {led_by:?}"
    );
    until_votes(&two, &four, true).await;
    let at = two.write("after").await;
    for node in [&two, &three, &four] {
        assert!(node.serves("before", at).await && node.serves("after", at).await);
    }
    for node in [four, three, two] {
        node.runtime.shutdown().await.unwrap();
    }
}

fn claimed(data_dir: &Path, seeds: Vec<SocketAddr>) -> EngenhoConfig {
    let nowhere = (PathBuf::from("/nowhere"), PathBuf::from("/nowhere"));
    let mut cfg = config(data_dir, &nowhere, "node-claimed", seeds);
    let shared = cfg.cluster.shared.as_mut().unwrap();
    shared.ca_cert_path = None;
    shared.ca_key_path = None;
    shared.claim_path = Some(data_dir.join("claim"));
    cfg.runtime.tls.enabled = true;
    cfg
}

async fn served_under(runtime: &Runtime, ca: &str, dir: &Path) -> u16 {
    let read = |file: engenho_apiserver::PkiFile| std::fs::read_to_string(file.path(dir)).unwrap();
    let admin = [
        read(engenho_apiserver::PkiFile::AdminCert),
        read(engenho_apiserver::PkiFile::AdminKey),
    ]
    .join("\n");
    reqwest::Client::builder()
        .use_rustls_tls()
        .add_root_certificate(reqwest::Certificate::from_pem(ca.as_bytes()).unwrap())
        .identity(reqwest::Identity::from_pem(admin.as_bytes()).unwrap())
        .build()
        .unwrap()
        .get(format!(
            "https://127.0.0.1:{}/api/v1/namespaces",
            runtime.local_addr().port()
        ))
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_claimed_machine_serves_under_the_systems_ca_and_starts_again_while_no_signer_is_there() {
    let ca_dir = tempfile::tempdir().unwrap();
    let ca = ca(ca_dir.path());
    let authority = std::fs::read_to_string(&ca.0).unwrap();
    let one = Node::start(&ca, "node-one", &[]).await;
    one.runtime
        .store()
        .propose(ResourceCommand::put(
            ResourceKey::namespaced("", "v1", "Secret", "kube-system", "bootstrap-token-abc123"),
            serde_json::json!({
                "apiVersion": "v1", "kind": "Secret",
                "metadata": {"name": "bootstrap-token-abc123", "namespace": "kube-system"},
                "type": "bootstrap.kubernetes.io/token",
                "data": {
                    "token-id": "YWJjMTIz",
                    "token-secret": "MDEyMzQ1Njc4OWFiY2RlZg==",
                    "expiration": "MjA5OS0wMS0wMVQwMDowMDowMFo=",
                    "usage-bootstrap-membership": "dHJ1ZQ==",
                }
            }),
            Reason::Operator,
        ))
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("claim"), "abc123.0123456789abcdef").unwrap();
    let two = Runtime::start(claimed(dir.path(), vec![one.mesh()]))
        .await
        .unwrap();
    assert_eq!(served_under(&two, &authority, dir.path()).await, 200);
    assert!(!engenho_apiserver::PkiFile::CaKey.path(dir.path()).exists());
    two.shutdown().await.unwrap();

    let seed = one.mesh();
    one.runtime.shutdown().await.unwrap();
    let two = Runtime::start(claimed(dir.path(), vec![seed]))
        .await
        .expect("what was signed for it before still holds");
    assert_ne!(served_under(&two, &authority, dir.path()).await, 0);
    two.shutdown().await.unwrap();
}
