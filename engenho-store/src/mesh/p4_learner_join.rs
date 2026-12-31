use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use engenho_control_types::pin::KeyMaterial;
use serde_json::json;

use crate::command::{Reason, ResourceCommand};
use crate::mesh::StoreMesh;
use crate::mesh_join::JoinGate;
use crate::peer_table::PeerTable;
use crate::quic_network::{MeshAddr, QuicRouter};
use crate::resource::ResourceKey;
use crate::testing::fast_config;
use crate::type_config::RaftNodeId;

const CLUSTER: &str = "p4-join";
const BOUND: Duration = Duration::from_secs(10);

struct Member {
    mesh: StoreMesh,
    router: QuicRouter,
    addr: SocketAddr,
    dir: tempfile::TempDir,
}

fn gate(ca_key: &[u8]) -> JoinGate {
    JoinGate::of_system(CLUSTER, ca_key)
}

impl Member {
    async fn start(gate: JoinGate) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let key = KeyMaterial::generate().unwrap();
        let id = key.spki().mesh_node_id();
        let table = Arc::new(PeerTable::open(dir.path().join(PeerTable::FILE)).unwrap());
        let router =
            QuicRouter::bind_joinable(([127, 0, 0, 1], 0).into(), key, table, gate).unwrap();
        let addr = router.local_addr().unwrap();
        let mesh = StoreMesh::start(
            id,
            MeshAddr::pinned(addr, router.spki()).to_string(),
            router.clone(),
            fast_config(CLUSTER).unwrap(),
        )
        .await
        .unwrap();
        router.follow(mesh.metrics()).await;
        Self {
            mesh,
            router,
            addr,
            dir,
        }
    }

    async fn form(gate: JoinGate) -> Self {
        let member = Self::start(gate).await;
        member.mesh.initialize_singleton().await.unwrap();
        assert!(member.mesh.wait_for_leadership(BOUND).await);
        member
    }

    async fn join(&self, seeds: &[&Member]) {
        let seeds: Vec<SocketAddr> = seeds.iter().map(|m| m.addr).collect();
        self.router.join(&seeds, self.addr, BOUND).await.unwrap();
    }

    fn id(&self) -> RaftNodeId {
        self.mesh.node_id()
    }

    async fn role_of(&self, node: RaftNodeId) -> Option<bool> {
        self.mesh
            .members()
            .await
            .into_iter()
            .find(|(id, _, _)| *id == node)
            .map(|(_, _, voter)| voter)
    }
}

fn config_map(name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "ConfigMap", "default", name)
}

async fn write(on: &Member, name: &str) -> crate::revision::Revision {
    on.mesh
        .propose(ResourceCommand::put(
            config_map(name),
            json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name, "namespace": "default"}}),
            Reason::Operator,
        ))
        .await
        .unwrap();
    on.mesh.current_revision().await
}

async fn reads(on: &Member, name: &str, at: crate::revision::Revision) -> bool {
    on.mesh.wait_for_revision(at, BOUND).await && on.mesh.get(&config_map(name)).await.is_some()
}

async fn leader_among(members: &[&Member]) -> Option<usize> {
    let deadline = tokio::time::Instant::now() + BOUND;
    while tokio::time::Instant::now() < deadline {
        for (i, m) in members.iter().enumerate() {
            if m.mesh.is_leader().await {
                return Some(i);
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    None
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_joins_replicates_as_a_learner_and_votes_only_once_promoted() {
    let ca_key = b"the shared cluster CA key";
    let a = Member::form(gate(ca_key)).await;
    let b = Member::start(gate(ca_key)).await;
    b.join(&[&a]).await;

    assert_eq!(
        a.role_of(b.id()).await,
        Some(false),
        "b joined as a learner"
    );
    let at = write(&a, "before-promotion").await;
    assert!(reads(&b, "before-promotion", at).await);
    let at = write(&b, "from-the-learner").await;
    assert!(
        reads(&a, "from-the-learner", at).await,
        "a learner's write was not forwarded to the leader"
    );
    assert!(!b.mesh.is_leader().await);
    assert!(b.mesh.is_member(b.id()).await);
    let recorded = PeerTable::open(b.dir.path().join(PeerTable::FILE)).unwrap();
    assert_eq!(recorded.get(a.id()).map(|p| p.spki), Some(a.router.spki()));

    let deadline = tokio::time::Instant::now() + BOUND;
    let leaders_table = a.dir.path().join(PeerTable::FILE);
    while PeerTable::open(&leaders_table)
        .unwrap()
        .get(b.id())
        .is_none()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the leader never learned the learner from the membership"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    a.mesh.promote_voter(b.id()).await.unwrap();
    assert_eq!(a.role_of(b.id()).await, Some(true), "b votes once promoted");
    let at = write(&a, "after-promotion").await;
    assert!(reads(&b, "after-promotion", at).await);

    b.mesh.terminate().await.unwrap();
    a.mesh.terminate().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_through_a_follower_reaches_the_leader_and_the_cluster_survives_losing_it() {
    let ca_key = b"the shared cluster CA key";
    let a = Member::form(gate(ca_key)).await;
    let b = Member::start(gate(ca_key)).await;
    b.join(&[&a]).await;
    a.mesh.promote_voter(b.id()).await.unwrap();
    let c = Member::start(gate(ca_key)).await;
    c.join(&[&b]).await;
    assert_eq!(a.role_of(c.id()).await, Some(false), "c joined through b");
    a.mesh.promote_voter(c.id()).await.unwrap();
    let at = write(&a, "three-voters").await;
    assert!(reads(&c, "three-voters", at).await);

    a.mesh.terminate().await.unwrap();
    let survivors = [&b, &c];
    let leader = leader_among(&survivors)
        .await
        .expect("b and c elect a leader");
    let other = survivors[1 - leader];
    let at = write(survivors[leader], "after-the-leader-died").await;
    assert!(reads(other, "after-the-leader-died", at).await);

    b.mesh.terminate().await.unwrap();
    c.mesh.terminate().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whoever_can_judge_a_machine_lets_it_in_though_the_leader_cannot() {
    let ca_key = b"the shared cluster CA key";
    let a = Member::form(gate(ca_key)).await;
    let b = Member::start(gate(b"it was let in by a claim and holds no key")).await;
    let as_peer = |m: &Member| crate::peer_table::Peer {
        node_id: m.id(),
        address: m.addr,
        spki: m.router.spki(),
    };
    a.router.learn(as_peer(&b)).unwrap();
    b.router.learn(as_peer(&a)).unwrap();
    let at_b = MeshAddr::pinned(b.addr, b.router.spki()).to_string();
    a.mesh.admit(b.id(), at_b).await.unwrap();
    let at = write(&a, "before").await;
    assert!(reads(&b, "before", at).await);
    a.mesh.promote_voter(b.id()).await.unwrap();
    a.mesh.hand_over(b.id()).await.unwrap();
    assert!(b.mesh.wait_for_leadership(BOUND).await);

    let c = Member::start(gate(ca_key)).await;
    c.join(&[&a]).await;
    assert_eq!(b.role_of(c.id()).await, Some(false), "c follows b now");
    let at = write(&b, "after").await;
    assert!(reads(&c, "after", at).await);
    for member in [c, b, a] {
        member.mesh.terminate().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_without_the_cluster_key_or_name_is_refused_and_never_becomes_a_member() {
    let a = Member::form(gate(b"the shared cluster CA key")).await;
    let stranger = Member::start(gate(b"some other CA key")).await;
    let refused = stranger
        .router
        .join(&[a.addr], stranger.addr, Duration::from_secs(1))
        .await;
    assert!(refused.is_err(), "{refused:?}");
    let mut renamed = gate(b"the shared cluster CA key");
    renamed.cluster = "another-cluster".into();
    let misnamed = Member::start(renamed).await;
    let refused = misnamed
        .router
        .join(&[a.addr], misnamed.addr, Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("refused"), "{refused}");
    for outsider in [stranger.id(), misnamed.id()] {
        assert_eq!(a.role_of(outsider).await, None);
    }
    stranger.mesh.terminate().await.unwrap();
    misnamed.mesh.terminate().await.unwrap();
    a.mesh.terminate().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_machine_that_was_let_go_learns_it_and_its_key_opens_nothing() {
    let ca_key = b"the shared cluster CA key";
    let a = Member::form(gate(ca_key)).await;
    let b = Member::start(gate(ca_key)).await;
    b.join(&[&a]).await;
    let c = Member::start(gate(ca_key)).await;
    c.join(&[&b]).await;
    let at = write(&a, "three-members").await;
    for member in [&b, &c] {
        assert!(reads(member, "three-members", at).await);
        assert!(!member.mesh.was_let_go().await);
    }
    assert!(!a.mesh.was_let_go().await);

    a.mesh.let_go(c.id()).await.unwrap();
    let deadline = tokio::time::Instant::now() + BOUND;
    let forgot = |member: &Member| {
        PeerTable::open(member.dir.path().join(PeerTable::FILE))
            .unwrap()
            .get(c.id())
            .is_none()
    };
    while !(forgot(&a) && forgot(&b) && c.mesh.was_let_go().await) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a forgot: {}, b forgot: {}",
            forgot(&a),
            forgot(&b)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!a.mesh.was_let_go().await && !b.mesh.was_let_go().await);

    let refused = tokio::time::timeout(
        Duration::from_secs(3),
        c.mesh.propose(ResourceCommand::put(
            config_map("from-who-left"),
            json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "from-who-left", "namespace": "default"}}),
            Reason::Operator,
        )),
    )
    .await;
    assert!(!matches!(refused, Ok(Ok(_))), "{refused:?}");
    assert!(a.mesh.get(&config_map("from-who-left")).await.is_none());

    for member in [c, b, a] {
        member.mesh.terminate().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_nobody_answers_was_not_let_go() {
    let ca_key = b"the shared cluster CA key";
    let a = Member::form(gate(ca_key)).await;
    let b = Member::start(gate(ca_key)).await;
    b.join(&[&a]).await;
    let at = write(&a, "both").await;
    assert!(reads(&b, "both", at).await);
    a.mesh.terminate().await.unwrap();
    assert!(!b.mesh.was_let_go().await);
    b.mesh.terminate().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_machine_that_is_slow_to_take_the_whole_state_still_comes_in() {
    let net = crate::testing::FaultNet::new();
    let config = Arc::new(openraft::Config {
        max_in_snapshot_log_to_keep: 0,
        ..(*crate::default_config(CLUSTER).unwrap()).clone()
    });
    let start = async |id: RaftNodeId| {
        StoreMesh::start(id, format!("m{id}"), net.node(id), config.clone())
            .await
            .unwrap()
    };
    let (a, b) = (start(1).await, start(2).await);
    a.initialize_singleton().await.unwrap();
    assert!(a.wait_for_leadership(BOUND).await);
    let key = config_map("from-before");
    a.propose(ResourceCommand::put(
        key.clone(),
        serde_json::json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "from-before", "namespace": "default"}}),
        Reason::Operator,
    ))
    .await
    .unwrap();
    a.raft.trigger().snapshot().await.unwrap();
    a.raft
        .wait(Some(BOUND))
        .metrics(|m| m.purged.is_some(), "the log is gone")
        .await
        .unwrap();

    net.slow_snapshots(1, 2, Duration::from_millis(700));
    a.admit(2, "m2".into()).await.unwrap();
    assert!(b.wait_for_revision(a.current_revision().await, BOUND).await);
    assert!(b.get(&key).await.is_some());
    for one in [b, a] {
        one.terminate().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lead_is_handed_over_also_where_an_answer_takes_its_time() {
    let net = crate::testing::FaultNet::new();
    let config = Arc::new(openraft::Config {
        heartbeat_interval: 200,
        election_timeout_min: 600,
        election_timeout_max: 700,
        ..(*fast_config(CLUSTER).unwrap()).clone()
    });
    let mut all = Vec::new();
    for id in 1..=3 {
        let at = format!("m{id}");
        all.push(
            StoreMesh::start(id, at, net.node(id), config.clone())
                .await
                .unwrap(),
        );
    }
    all[0].initialize_singleton().await.unwrap();
    assert!(all[0].wait_for_leadership(BOUND).await);
    for id in 2..=3 {
        all[0].admit(id, format!("m{id}")).await.unwrap();
        all[0].promote_voter(id).await.unwrap();
    }
    for other in [1, 3] {
        net.delay(2, other, Duration::from_millis(160));
    }
    all[0].hand_over(2).await.unwrap();
    assert!(all[1].is_leader().await, "the one it was handed to leads");
    net.heal();
    for one in all {
        one.terminate().await.unwrap();
    }
}

/// Nobody told this member that the lead moved, and nobody will: it hears it
/// from the one that led.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_goes_to_the_leader_that_the_one_before_it_names() {
    let net = crate::testing::FaultNet::new();
    let mut all = Vec::new();
    for id in 1..=3 {
        let at = format!("m{id}");
        let config = fast_config(CLUSTER).unwrap();
        all.push(
            StoreMesh::start(id, at, net.node(id), config)
                .await
                .unwrap(),
        );
    }
    all[0].initialize_singleton().await.unwrap();
    assert!(all[0].wait_for_leadership(BOUND).await);
    for id in 2..=3 {
        all[0].admit(id, format!("m{id}")).await.unwrap();
    }
    all[0].promote_voter(2).await.unwrap();
    let at = all[0].current_revision().await;
    assert!(all[2].wait_for_revision(at, BOUND).await);
    assert!(all[2].wait_for_a_known_leader(BOUND).await);

    net.cut(2, 3);
    all[0].hand_over(2).await.unwrap();
    assert_eq!(all[2].leader_known().0, Some(1), "it did not hear");
    let key = config_map("told");
    let value = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "told", "namespace": "default"}});
    all[2]
        .propose(ResourceCommand::put(key.clone(), value, Reason::Operator))
        .await
        .unwrap();
    assert!(all[1].get(&key).await.is_some(), "the leader has it");
    net.heal();
    for one in all {
        one.terminate().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_machine_that_answers_late_or_only_when_asked_again_is_not_taken_for_an_old_one() {
    let net = crate::testing::FaultNet::new();
    let config = fast_config(CLUSTER).unwrap();
    let a = StoreMesh::start(1, "m1".into(), net.node(1), config.clone())
        .await
        .unwrap();
    let late = StoreMesh::start(2, "m2".into(), net.node(2), config)
        .await
        .unwrap();
    a.initialize_singleton().await.unwrap();
    assert!(a.wait_for_leadership(BOUND).await);
    net.drop_next(1, 2, 1);
    net.delay(1, 2, Duration::from_millis(600));
    a.admit(2, "m2".into()).await.unwrap();
    net.heal();
    for one in [a, late] {
        one.terminate().await.unwrap();
    }
}

/// How long the lead goes on moving: shorter than a write follows it.
const MOVES_FOR: Duration = Duration::from_secs(5);

/// One write can meet any number of changes of the lead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_waits_for_a_leader_as_often_as_the_lead_moves() {
    let ca_key = b"the shared cluster CA key";
    let a = Member::form(gate(ca_key)).await;
    let b = Member::start(gate(ca_key)).await;
    let c = Member::start(gate(ca_key)).await;
    b.join(&[&a]).await;
    c.join(&[&a]).await;
    a.mesh.seat([a.id(), b.id(), c.id()].into()).await.unwrap();

    let enough = std::sync::atomic::AtomicBool::new(false);
    let writes = async |on: &Member, by: String| {
        let mut made = 0;
        while !enough.load(std::sync::atomic::Ordering::Relaxed) {
            write(on, &format!("{by}-{made}")).await;
            made += 1;
        }
    };
    let moves = async {
        let all = [&a, &b, &c];
        let until = tokio::time::Instant::now() + MOVES_FOR;
        let mut moved = 0;
        while tokio::time::Instant::now() < until {
            let leads = leader_among(&all).await.expect("somebody leads");
            let heir = all[(leads + 1) % all.len()];
            if all[leads].mesh.hand_over(heir.id()).await.is_ok() {
                moved += 1;
            }
        }
        enough.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(moved > 3, "the lead moved {moved} times");
    };
    let many = futures::future::join_all((0..24).map(|n| {
        let on = [&a, &b, &c][n % 3];
        writes(on, format!("w{n}"))
    }));
    tokio::join!(many, moves);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lead_is_handed_over_while_every_member_takes_writes() {
    let ca_key = b"the shared cluster CA key";
    let a = Member::form(gate(ca_key)).await;
    let b = Member::start(gate(ca_key)).await;
    let c = Member::start(gate(ca_key)).await;
    b.join(&[&a]).await;
    c.join(&[&a]).await;
    a.mesh.seat([a.id(), b.id(), c.id()].into()).await.unwrap();

    let enough = std::sync::atomic::AtomicBool::new(false);
    let writes = async |on: &Member, by: &str| {
        let mut made = 0;
        while !enough.load(std::sync::atomic::Ordering::Relaxed) {
            write(on, &format!("{by}-{made}")).await;
            made += 1;
        }
        made
    };
    let hands_over = async {
        for (leads, heir) in [(&a, &b), (&b, &c), (&c, &a), (&a, &c), (&c, &b)] {
            tokio::time::sleep(Duration::from_millis(100)).await;
            leads.mesh.hand_over(heir.id()).await.unwrap();
            assert!(heir.mesh.wait_for_leadership(BOUND).await);
        }
        enough.store(true, std::sync::atomic::Ordering::Relaxed);
    };
    let (by_a, by_b, by_c, ()) = tokio::join!(
        writes(&a, "a"),
        writes(&b, "b"),
        writes(&c, "c"),
        hands_over
    );
    let mut last = crate::revision::Revision(0);
    for on in [&a, &b, &c] {
        last = last.max(write(on, "the-last").await);
    }
    for (by, made) in [("a", by_a), ("b", by_b), ("c", by_c)] {
        assert!(made > 5, "{by} was served all the while: {made}");
        for n in 0..made {
            assert!(reads(&c, &format!("{by}-{n}"), last).await);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lead_goes_to_the_member_it_is_handed_to() {
    let ca_key = b"the shared cluster CA key";
    let a = Member::form(gate(ca_key)).await;
    let b = Member::start(gate(ca_key)).await;
    let c = Member::start(gate(ca_key)).await;
    b.join(&[&a]).await;
    c.join(&[&a]).await;
    a.mesh.seat([a.id(), b.id(), c.id()].into()).await.unwrap();
    let before = write(&a, "under-a").await;

    let mut leads = a;
    for heir in [c, b] {
        leads.mesh.hand_over(heir.id()).await.unwrap();
        assert!(
            heir.mesh.wait_for_leadership(BOUND).await,
            "the one it was handed to leads"
        );
        assert!(!leads.mesh.is_leader().await);
        assert!(reads(&heir, "under-a", before).await);
        let at = write(&leads, "after").await;
        assert!(reads(&heir, "after", at).await, "who led before follows on");
        assert!(
            leads.mesh.hand_over(heir.id()).await.is_err(),
            "who does not lead has nothing to hand over"
        );
        leads = heir;
    }
}
