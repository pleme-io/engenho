//! store-06 — `StoreMesh::linearizable_read` is a REAL read fence.
//!
//! What is being pinned is not "the method exists": it is that the fence
//! DISTINGUISHES the two nodes a local state-machine read cannot tell
//! apart. A follower and a partitioned leader are both up, both answering,
//! and both hold a revision that may already be behind the group's. Reading
//! `current_revision()` on either returns a stale number dressed as a
//! current one; the fence has to refuse instead, and has to refuse in
//! bounded time rather than hang.
//!
//! The 3-node setup is the one in `r6_three_node_resource_replication.rs`,
//! plus `InProcessRouter::deregister` to cut a leader off from its peers.

use std::sync::Arc;
use std::time::Duration;

use engenho_store::{
    InProcessRouter, NotFenced, Reason, ResourceCommand, ResourceKey, StoreMesh, default_config,
};

fn pod_key(name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", name)
}

fn put(name: &str) -> ResourceCommand {
    ResourceCommand::Put {
        key: pod_key(name),
        value: serde_json::json!({"spec": {"image": "img"}}),
        expected: None,
        reason: Reason::Operator,
    }
}

/// A leader that IS its own quorum fences instantly and hands back the
/// revision its own state machine is at — the fence must not cost a
/// single-voter store its answer.
#[tokio::test]
async fn a_sole_voter_fences_and_returns_its_own_revision() {
    let router = InProcessRouter::new();
    let cfg = default_config("engenho-store-store06-single").unwrap();
    let mesh = StoreMesh::start(1, "in-process://1".into(), router, cfg)
        .await
        .unwrap();
    mesh.initialize_singleton().await.unwrap();
    assert!(mesh.wait_for_leadership(Duration::from_secs(3)).await);

    mesh.propose(put("podinfo")).await.unwrap();

    let fenced = tokio::time::timeout(Duration::from_secs(2), mesh.linearizable_read())
        .await
        .expect("the fence must answer, not hang")
        .expect("a sole voter is its own quorum, so the fence holds");
    assert_eq!(fenced, mesh.current_revision().await);
    assert_eq!(fenced.get(), 1, "the one Put is the linearization point");

    mesh.terminate().await.unwrap();
}

/// Bring up the 3-voter group used by R6 and return it with the index of
/// whichever node won the election.
async fn three_voters(cluster: &str) -> (Vec<Arc<StoreMesh>>, usize, InProcessRouter) {
    let router = InProcessRouter::new();
    let cfg = default_config(cluster).unwrap();
    let mut meshes = Vec::new();
    for id in 1..=3u64 {
        meshes.push(Arc::new(
            StoreMesh::start(
                id,
                format!("in-process://{id}"),
                router.clone(),
                cfg.clone(),
            )
            .await
            .unwrap(),
        ));
    }
    meshes[0]
        .initialize_with_voters(vec![
            (1, "in-process://1".into()),
            (2, "in-process://2".into()),
            (3, "in-process://3".into()),
        ])
        .await
        .unwrap();

    for _ in 0..50 {
        for (i, mesh) in meshes.iter().enumerate() {
            if mesh.is_leader().await {
                return (meshes, i, router);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no leader was elected");
}

async fn shut_down(meshes: Vec<Arc<StoreMesh>>) {
    for mesh in meshes {
        if let Ok(mesh) = Arc::try_unwrap(mesh) {
            let _ = mesh.terminate().await;
        }
    }
}

/// A follower holds every byte the leader holds — `get` on it succeeds, and
/// that is exactly why an unfenced read of it is dangerous. The fence names
/// the node to ask instead rather than answering from the local copy.
#[tokio::test]
async fn a_follower_refuses_and_says_who_leads() {
    let (meshes, leader, _router) = three_voters("engenho-store-store06-follower").await;
    meshes[leader].propose(put("a")).await.unwrap();
    for mesh in &meshes {
        assert!(mesh.wait_for_applied(2, Duration::from_secs(5)).await);
    }

    let leader_id = meshes[leader].node_id();
    let follower = &meshes[(leader + 1) % 3];
    // The follower really does hold the data: this is a replica that a
    // local read would answer from.
    assert!(follower.get(&pod_key("a")).await.is_some());

    let refused = tokio::time::timeout(Duration::from_secs(2), follower.linearizable_read())
        .await
        .expect("the fence must answer, not hang")
        .expect_err("a follower cannot fence a read");
    assert_eq!(
        refused,
        NotFenced::NotLeader {
            leader: Some(leader_id)
        },
        "the refusal must carry the node to ask instead"
    );
    assert_eq!(refused.kind(), "not_leader");

    shut_down(meshes).await;
}

/// The case a local read gets WRONG rather than merely unproven: a leader
/// whose peers have gone away still believes it leads and still has a
/// revision to hand out. The fence heartbeats, gets no quorum, and refuses
/// — inside the heartbeat interval, never hanging on the dead peers.
#[tokio::test]
async fn a_partitioned_leader_refuses_instead_of_answering_from_its_own_copy() {
    let (meshes, leader, router) = three_voters("engenho-store-store06-partition").await;
    meshes[leader].propose(put("a")).await.unwrap();
    for mesh in &meshes {
        assert!(mesh.wait_for_applied(2, Duration::from_secs(5)).await);
    }

    // Cut the leader off: its peers' in-process routes go away, so every
    // heartbeat it sends is Unreachable.
    for (i, mesh) in meshes.iter().enumerate() {
        if i != leader {
            router.deregister(mesh.node_id()).await;
        }
    }

    // It still has a revision to hand out — that is the trap.
    assert_eq!(meshes[leader].current_revision().await.get(), 1);

    let refused = tokio::time::timeout(Duration::from_secs(2), meshes[leader].linearizable_read())
        .await
        .expect("the fence must answer inside the heartbeat interval, not hang on dead peers")
        .expect_err("a leader that cannot reach a quorum must not answer");
    // Either it could not confirm leadership, or a peer already deposed it.
    // Both are refusals; neither is a revision.
    assert!(
        matches!(
            refused,
            NotFenced::NoQuorum { .. } | NotFenced::NotLeader { .. }
        ),
        "{refused}"
    );

    shut_down(meshes).await;
}
