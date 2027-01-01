//! One voter is made the whole system, when the others are gone for good.
//!
//! Nothing here can know whether they are gone: a person says so. What this
//! holds is the rest: the list that names only this member is newer than any
//! the others can have made, so one that comes back is told it was let go.

use std::collections::{BTreeMap, BTreeSet};

use openraft::storage::{RaftLogReader as _, RaftLogStorage as _, RaftStateMachine as _};
use openraft::{
    BasicNode, CommittedLeaderId, Entry, EntryPayload, LogId, Membership, SnapshotMeta,
    StoredMembership, Vote,
};

use crate::fjall_store::FjallStore;
use crate::mesh::StoreError;
use crate::revision::Revision;
use crate::state::ResourceCatalog;
use crate::type_config::{RaftNodeId, TypeConfig};

/// How far the term goes up: past any the others can reach among themselves.
pub(crate) const LEAP: u64 = 1 << 20;

/// What one voter holds, and who it shares the system with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Alone {
    /// The other voters, and where they were.
    pub voters: BTreeMap<RaftNodeId, String>,
    /// Members that follow and do not vote.
    pub followers: BTreeMap<RaftNodeId, String>,
    /// The newest state it holds.
    pub revision: Revision,
    /// Changes it holds and never heard were agreed on.
    pub unsure: u64,
    last: LogId<RaftNodeId>,
    vote: Vote<RaftNodeId>,
    addr: String,
}

fn failed(what: impl std::fmt::Display) -> StoreError {
    StoreError::Fatal(what.to_string())
}

impl FjallStore {
    /// The newest list of members the log holds, applied or not: the one a
    /// member goes by. It reads only what was not applied: a log keeps the
    /// places of all it let go, and a read from its beginning goes past each.
    pub(crate) async fn newest_members(
        &self,
    ) -> Result<Membership<RaftNodeId, BasicNode>, StoreError> {
        let applied = self.membership().await;
        let from = self.last_applied().await.map_or(0, |at| at.index + 1);
        let newer = self.clone().try_get_log_entries(from..).await;
        let newest = newer.map_err(failed)?.into_iter().rev().find_map(|entry| {
            let EntryPayload::Membership(members) = entry.payload else {
                return None;
            };
            Some(members)
        });
        Ok(newest.unwrap_or_else(|| applied.membership().clone()))
    }

    /// # Errors
    ///
    /// The store holds no system, `me` does not vote in it, or it cannot be
    /// read.
    pub async fn alone(&self, me: RaftNodeId) -> Result<Alone, StoreError> {
        let mut store = self.clone();
        let last = store
            .get_log_state()
            .await
            .map_err(failed)?
            .last_log_id
            .ok_or_else(|| failed("this store holds no system"))?;
        let vote = store.read_vote().await.map_err(failed)?.unwrap_or_default();
        let agreed = store.read_committed().await.map_err(failed)?;
        let agreed = agreed.max(self.last_applied().await);
        let members = self.newest_members().await?;
        let voters: BTreeSet<RaftNodeId> = members.voter_ids().collect();
        if !voters.contains(&me) {
            return Err(failed(format!(
                "member {me} has no vote in this system, so it cannot be made the whole of it"
            )));
        }
        let addr = members
            .get_node(&me)
            .map(|node| node.addr.clone())
            .ok_or_else(|| failed(format!("member {me} has no address")))?;
        let (voters, followers) = members
            .nodes()
            .filter(|(id, _)| **id != me)
            .map(|(id, node)| (*id, node.addr.clone()))
            .partition(|(id, _)| voters.contains(id));
        Ok(Alone {
            voters,
            followers,
            revision: self.current_revision().await,
            unsure: last.index - agreed.map_or(0, |at| at.index).min(last.index),
            last,
            vote,
            addr,
        })
    }

    /// Write that `me` is the only member. All it holds stays, also what it
    /// never heard was agreed on.
    ///
    /// # Errors
    ///
    /// As [`Self::alone`], or the disk refuses the write.
    pub async fn stand_alone(&self, me: RaftNodeId) -> Result<Alone, StoreError> {
        let held = self.alone(me).await?;
        let term = held.vote.leader_id.term.max(held.last.leader_id.term) + LEAP;
        let vote = Vote::new(term, me);
        let only: BTreeSet<RaftNodeId> = [me].into();
        let node = BasicNode {
            addr: held.addr.clone(),
        };
        let mut store = self.clone();
        store.save_vote(&vote).await.map_err(failed)?;
        self.append_entries_durable([Entry::<TypeConfig> {
            log_id: LogId::new(CommittedLeaderId::new(term, me), held.last.index + 1),
            payload: EntryPayload::Membership(Membership::new(
                vec![only],
                BTreeMap::from([(me, node)]),
            )),
        }])
        .map_err(failed)?;
        Ok(held)
    }

    /// Fill this empty store with `catalog`, as a system whose only member is
    /// `me`.
    pub(crate) async fn begin_as(
        &self,
        catalog: ResourceCatalog,
        (me, addr): (RaftNodeId, String),
    ) -> Result<(), StoreError> {
        let term = catalog.last_applied_term;
        let at = LogId::new(CommittedLeaderId::new(term, me), catalog.last_applied_index);
        let only: BTreeSet<RaftNodeId> = [me].into();
        let nodes = BTreeMap::from([(me, BasicNode { addr })]);
        let meta = SnapshotMeta {
            last_log_id: Some(at),
            last_membership: StoredMembership::new(Some(at), Membership::new(vec![only], nodes)),
            snapshot_id: format!("came-back-{at}"),
        };
        let bytes = serde_json::to_vec(&catalog).map_err(failed)?;
        let mut store = self.clone();
        store
            .install_snapshot(&meta, Box::new(std::io::Cursor::new(bytes)))
            .await
            .map_err(failed)?;
        store
            .save_vote(&Vote::new(term, me))
            .await
            .map_err(failed)?;
        store.purge(at).await.map_err(failed)
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use serde_json::json;

    use super::*;
    use crate::testing::fast_config;
    use crate::{InProcessRouter, Reason, ResourceCommand, ResourceKey, StoreMesh};

    const BOUND: Duration = Duration::from_secs(20);

    fn map(name: &str) -> ResourceKey {
        ResourceKey::namespaced("", "v1", "ConfigMap", "default", name)
    }

    async fn start(id: RaftNodeId, router: &InProcessRouter, dir: &Path) -> StoreMesh {
        StoreMesh::start_durable(
            id,
            format!("m{id}"),
            router.clone(),
            fast_config("alone").unwrap(),
            dir.join(id.to_string()),
        )
        .await
        .unwrap()
    }

    async fn write(on: &StoreMesh, name: &str) {
        on.propose(ResourceCommand::put(
            map(name),
            json!({"apiVersion": "v1", "kind": "ConfigMap",
                   "metadata": {"name": name, "namespace": "default"}}),
            Reason::Operator,
        ))
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_voter_that_is_left_goes_on_alone_and_the_others_are_told_they_were_let_go() {
        let (router, dir) = (InProcessRouter::new(), tempfile::tempdir().unwrap());
        let mut all = Vec::new();
        for id in 1..=3 {
            all.push(start(id, &router, dir.path()).await);
        }
        all[0]
            .initialize_with_voters((1..=3).map(|id| (id, format!("m{id}"))).collect())
            .await
            .unwrap();
        let until = tokio::time::Instant::now() + BOUND;
        while !(all[0].is_leader().await || all[1].is_leader().await || all[2].is_leader().await) {
            assert!(tokio::time::Instant::now() < until, "nobody leads");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        write(&all[0], "before").await;
        let at = all[0].current_revision().await;
        for one in &all {
            assert!(one.wait_for_revision(at, BOUND).await);
        }
        for one in all {
            one.terminate().await.unwrap();
        }

        let store = FjallStore::open(dir.path().join("1")).unwrap();
        assert!(store.alone(9).await.is_err(), "nine has no vote");
        let held = store.stand_alone(1).await.unwrap();
        assert_eq!(held.voters.keys().copied().collect::<Vec<_>>(), [2, 3]);
        assert!(held.followers.is_empty());
        assert!(held.revision >= at);
        assert!(store.alone(1).await.unwrap().voters.is_empty());
        drop(store);

        let one = start(1, &router, dir.path()).await;
        assert!(
            one.came_back(Duration::ZERO).await,
            "it asks nobody that is gone"
        );
        assert!(one.wait_for_leadership(BOUND).await, "it needs nobody");
        assert!(one.get(&map("before")).await.is_some());
        write(&one, "alone").await;
        assert!(!one.was_let_go().await);

        let two = start(2, &router, dir.path()).await;
        let three = start(3, &router, dir.path()).await;
        assert!(two.was_let_go().await && three.was_let_go().await);
        assert!(one.get(&map("alone")).await.is_some());
        for one in [one, two, three] {
            one.terminate().await.unwrap();
        }
    }
}
