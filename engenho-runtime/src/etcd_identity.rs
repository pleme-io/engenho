//! The etcd identity ONE engenho node serves on its :2379 façade.
//!
//! ★ WHY THE SHARED CONSTANT IS NOT AN OPTION. `cluster_id` and `member_id`
//! are the only fields in an etcd response header that say *which* cluster
//! and *which* member answered. `ServerIdentity::default()` is one pair of
//! constants, so with it every engenho node of every engenho cluster
//! answered with the same two numbers: a client repointed from one cluster
//! to another — a stale `--endpoints`, a DNS record that moved, a restored
//! backup aimed at the wrong place — read the ids it had recorded, found
//! them unchanged, and concluded it was still talking to the cluster it
//! meant. That is a wrong answer served confidently, not an error.
//!
//! The names that distinguish a node are `cluster.name` and
//! `runtime.node_name`, and they are known here, in the runtime, and
//! nowhere inside `engenho-etcd`. So the derivation lives here.
//!
//! ★ THE FLEET-WIDE CONSTANT CANNOT REACH THE FAÇADE. [`NodeEtcdIdentity`]
//! has private fields and exactly one constructor, [`NodeEtcdIdentity::derive`],
//! which takes both names; there is no `Default` and no literal form outside
//! this module. `serve_etcd_facade` takes one, so handing the façade
//! `ServerIdentity::default()` does not compile (E0451) rather than serving
//! an identity nobody can tell apart.

use engenho_etcd::server::ServerIdentity;
use engenho_substrate::fingerprint_blake3;

/// Domain separator for the cluster half of the derivation.
///
/// The two halves are separated so that a cluster and a member can never
/// collide on one hash input — `("x", "y")` as a member of cluster `x` and
/// as a cluster named `x, y` would otherwise be the same bytes.
const CLUSTER_DOMAIN: &str = "engenho-etcd-cluster";

/// Domain separator for the member half. See [`CLUSTER_DOMAIN`].
const MEMBER_DOMAIN: &str = "engenho-etcd-member";

/// The `cluster_id`/`member_id` pair one node serves on the etcd façade,
/// derived from the cluster and node names that distinguish it.
///
/// Stable: the same pair of names always derives the same ids, across
/// restarts and across processes, because the derivation is a BLAKE3 hash
/// of the names and nothing else. A client that records the ids and
/// reconnects sees the cluster and member it recorded.
///
/// Distinct: two cluster names derive different `cluster_id`s, and two node
/// names in one cluster derive different `member_id`s under a shared
/// `cluster_id` — which is exactly the shape etcd's own ids have.
#[derive(Debug, Clone, Copy)]
pub struct NodeEtcdIdentity {
    /// Private: see the module's ★ — the only way in is [`Self::derive`].
    cluster_id: u64,
    member_id: u64,
}

impl NodeEtcdIdentity {
    /// Derive the ids this node serves from the two names that identify it.
    ///
    /// `cluster` is `cluster.name`, `node` is `runtime.node_name`.
    #[must_use]
    pub fn derive(cluster: &str, node: &str) -> Self {
        Self {
            cluster_id: head_u64(fingerprint_blake3(&(CLUSTER_DOMAIN, cluster))),
            member_id: head_u64(fingerprint_blake3(&(MEMBER_DOMAIN, cluster, node))),
        }
    }

    /// The cluster half, as a client reads it in every response header.
    #[must_use]
    pub const fn cluster_id(self) -> u64 {
        self.cluster_id
    }

    /// The member half, which `Status` also reports as `leader`: engenho's
    /// façade is a single voter, so the member answering IS the leader.
    #[must_use]
    pub const fn member_id(self) -> u64 {
        self.member_id
    }

    /// The pair, in the shape `engenho-etcd`'s services take.
    #[must_use]
    pub const fn server_identity(self) -> ServerIdentity {
        ServerIdentity {
            cluster_id: self.cluster_id,
            member_id: self.member_id,
        }
    }
}

/// The first eight bytes of `hash`, little-endian, never zero.
///
/// ★ NEVER ZERO. etcd reads `0` on these fields as "unset": a `member_id`
/// of 0 in `Status.leader` is how a client is told the member knows of no
/// leader, and a `cluster_id` of 0 is no cluster at all. A hash whose head
/// happens to be zero would turn a derived identity into that sentinel, so
/// it is mapped to 1 — collapsing one hash value onto another, which is
/// what a hash already does, rather than emitting a value that means
/// something else.
///
/// Indexing is by constant into a `[u8; 32]`, so this has no panicking path.
const fn head_u64(hash: [u8; 32]) -> u64 {
    let head = u64::from_le_bytes([
        hash[0], hash[1], hash[2], hash[3], hash[4], hash[5], hash[6], hash[7],
    ]);
    if head == 0 { 1 } else { head }
}

#[cfg(test)]
mod tests {
    use super::NodeEtcdIdentity;

    /// The defect this module exists for: two clusters served one
    /// `cluster_id`, so a client could not tell them apart.
    #[test]
    fn two_cluster_names_derive_different_cluster_ids() {
        let alpha = NodeEtcdIdentity::derive("alpha", "node-a");
        let beta = NodeEtcdIdentity::derive("beta", "node-a");
        assert_ne!(
            alpha.cluster_id(),
            beta.cluster_id(),
            "two engenho clusters serve one cluster_id, so a client repointed \
             from one to the other cannot notice"
        );
    }

    /// Two members of ONE cluster: same cluster, different members.
    #[test]
    fn two_node_names_share_a_cluster_id_and_differ_by_member() {
        let a = NodeEtcdIdentity::derive("alpha", "node-a");
        let b = NodeEtcdIdentity::derive("alpha", "node-b");
        assert_eq!(
            a.cluster_id(),
            b.cluster_id(),
            "two members of one cluster report different clusters"
        );
        assert_ne!(
            a.member_id(),
            b.member_id(),
            "two members of one cluster report one member_id, so a client \
             cannot tell which member answered"
        );
    }

    /// A client records the ids and reconnects: it must find them unchanged.
    #[test]
    fn the_same_names_always_derive_the_same_ids() {
        let once = NodeEtcdIdentity::derive("alpha", "node-a");
        let again = NodeEtcdIdentity::derive("alpha", "node-a");
        assert_eq!(once.cluster_id(), again.cluster_id());
        assert_eq!(once.member_id(), again.member_id());
    }

    /// `0` is etcd's "unset" on both fields; a derived identity never is.
    #[test]
    fn neither_id_is_ever_the_unset_sentinel() {
        for (cluster, node) in [("alpha", "node-a"), ("", ""), ("b", "c"), ("bc", "")] {
            let id = NodeEtcdIdentity::derive(cluster, node);
            assert_ne!(id.cluster_id(), 0, "cluster_id 0 means no cluster");
            assert_ne!(id.member_id(), 0, "member_id 0 means no leader");
        }
    }

    /// The two halves are domain-separated, so a cluster named `x` and a
    /// member `x` of some cluster cannot hash to the same number.
    #[test]
    fn the_cluster_and_member_halves_do_not_collide() {
        let id = NodeEtcdIdentity::derive("alpha", "alpha");
        assert_ne!(
            id.cluster_id(),
            id.member_id(),
            "the cluster and member halves share a hash input"
        );
    }

    /// A node never serves the fleet-wide constant.
    #[test]
    fn a_derived_identity_is_not_the_shared_default() {
        let default = engenho_etcd::server::ServerIdentity::default();
        let id = NodeEtcdIdentity::derive("alpha", "node-a");
        assert_ne!(id.cluster_id(), default.cluster_id);
        assert_ne!(id.member_id(), default.member_id);
    }
}
