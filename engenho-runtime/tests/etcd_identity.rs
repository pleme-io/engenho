//! rt-18 — what an etcd client READS off the façade tells it which cluster
//! and which member answered.
//!
//! These drive the real `Maintenance` service over a stub store, so the
//! assertions are on the bytes a client gets back — the response header and
//! `Status.leader` — not on the derivation that produced them.
//!
//! The defect: the runtime served `ServerIdentity::default()`, one constant
//! pair, on every node of every cluster. `etcdctl endpoint status` against
//! two different engenho clusters returned the same `cluster_id`, so a
//! client that had recorded the ids to notice it had been repointed —
//! a stale `--endpoints`, a moved DNS record, a backup restored at the
//! wrong target — was told nothing had changed.

use engenho_etcd::pb::etcdserverpb::StatusRequest;
use engenho_etcd::pb::etcdserverpb::maintenance_server::Maintenance;
use engenho_etcd::server::{EtcdRevision, EtcdStatusStore, MaintenanceSvc, StoreGone};
use engenho_runtime::NodeEtcdIdentity;

/// A store that answers, so `Status` reaches the identity rather than
/// refusing first. The numbers are fixed and irrelevant to these tests.
struct AnsweringStore;

#[tonic::async_trait]
impl EtcdRevision for AnsweringStore {
    async fn revision(&self) -> Result<i64, StoreGone> {
        Ok(42)
    }
}

#[tonic::async_trait]
impl EtcdStatusStore for AnsweringStore {
    async fn applied_index(&self) -> Result<u64, StoreGone> {
        Ok(42)
    }

    async fn db_size(&self) -> Result<Option<i64>, StoreGone> {
        Ok(Some(4096))
    }
}

/// `etcdctl endpoint status` against the node named by `cluster`/`node`:
/// the `(cluster_id, member_id, leader)` a client reads.
async fn endpoint_status(cluster: &str, node: &str) -> (u64, u64, u64) {
    let svc = MaintenanceSvc {
        store: AnsweringStore,
        identity: NodeEtcdIdentity::derive(cluster, node).server_identity(),
    };
    let status = svc
        .status(tonic::Request::new(StatusRequest {}))
        .await
        .expect("a store that answers gives a Status")
        .into_inner();
    let header = status.header.expect("every etcd response carries a header");
    (header.cluster_id, header.member_id, status.leader)
}

/// ★ The regression. Two engenho clusters must not look like one.
#[tokio::test]
async fn a_client_can_tell_two_clusters_apart() {
    let (alpha, _, _) = endpoint_status("alpha", "node-a").await;
    let (beta, _, _) = endpoint_status("beta", "node-a").await;

    assert_ne!(
        alpha, beta,
        "two engenho clusters answer with one cluster_id, so a client \
         repointed from one to the other reads the id it recorded and \
         concludes nothing moved"
    );
}

/// Within one cluster: one `cluster_id`, one `member_id` per member.
#[tokio::test]
async fn a_client_can_tell_two_members_of_one_cluster_apart() {
    let (cluster_a, member_a, _) = endpoint_status("alpha", "node-a").await;
    let (cluster_b, member_b, _) = endpoint_status("alpha", "node-b").await;

    assert_eq!(
        cluster_a, cluster_b,
        "two members of one cluster report different clusters"
    );
    assert_ne!(
        member_a, member_b,
        "two members of one cluster report one member_id, so a client \
         cannot tell which member answered"
    );
}

/// A client records the ids, reconnects, and finds them unchanged.
#[tokio::test]
async fn the_ids_are_stable_across_calls() {
    let first = endpoint_status("alpha", "node-a").await;
    let second = endpoint_status("alpha", "node-a").await;

    assert_eq!(
        first, second,
        "the same node answered two calls with two identities"
    );
}

/// `0` is etcd's "unset" on both fields: no cluster, and no known leader.
#[tokio::test]
async fn neither_id_is_the_unset_sentinel() {
    for (cluster, node) in [("alpha", "node-a"), ("", ""), ("b", "c"), ("bc", "")] {
        let (cluster_id, member_id, leader) = endpoint_status(cluster, node).await;
        assert_ne!(cluster_id, 0, "cluster_id 0 reads as no cluster at all");
        assert_ne!(member_id, 0, "member_id 0 reads as an unidentified member");
        assert_ne!(leader, 0, "leader 0 reads as `this member knows no leader`");
    }
}

/// The façade is a single voter, so the member answering IS the leader.
/// This is true, and it stays true now the ids are per-node.
#[tokio::test]
async fn status_names_the_answering_member_as_the_leader() {
    let (_, member_id, leader) = endpoint_status("alpha", "node-a").await;

    assert_eq!(
        leader, member_id,
        "the single voter answering a Status does not name itself the leader"
    );
}
