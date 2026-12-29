//! How long a leader may still believe that it is the only one.
//!
//! A follower refuses its vote until the leader's lease has run out, counted
//! from the last append it took. The leader counts from the moment it sent that
//! append, so its own count ends first. Asked to vote itself, it counts anew.
//!
//! A clock may err only toward the end of a lease. The leader counts on a clock
//! that goes on while the machine sleeps. A member that started again counts
//! its silence on one that does not.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use openraft::error::{InstallSnapshotError, RPCError, RaftError};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::{BasicNode, RaftMetrics};

use crate::clock::Clock;
use crate::type_config::{RaftNodeId, TypeConfig};

/// Clocks of two machines may run at speeds that differ, by far less than this.
const SURE_PART: (u32, u32) = (9, 10);

#[derive(Debug)]
struct Counted {
    since: Duration,
    answered: BTreeMap<RaftNodeId, (u64, Duration)>,
    /// The newest term somebody's silence was asked about in, and when first.
    judged: (u64, Duration),
}

#[derive(Debug)]
pub(crate) struct Lease {
    /// How long a follower keeps its vote from others.
    promised: Duration,
    clock: Clock,
    started: Instant,
    counted: Mutex<Counted>,
}

impl Lease {
    pub(crate) fn new(promised: Duration) -> Self {
        let clock = Clock::new();
        let since = clock.now();
        Self {
            promised,
            clock,
            started: Instant::now(),
            counted: Mutex::new(Counted {
                since,
                answered: BTreeMap::new(),
                judged: (0, since),
            }),
        }
    }

    fn counted(&self) -> MutexGuard<'_, Counted> {
        self.counted.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn bend_clock(&self, ahead: Duration, percent: u32) {
        self.clock.bend(ahead, percent);
    }

    fn answered(&self, peer: RaftNodeId, term: u64, sent: Duration) {
        let mut counted = self.counted();
        if sent < counted.since {
            return;
        }
        let last = counted.answered.entry(peer).or_insert((term, sent));
        *last = (*last).max((term, sent));
    }

    /// How long a member that heard a leader votes for nobody else.
    pub(crate) const fn lasts(&self) -> Duration {
        self.promised
    }

    /// Someone asks this member for its vote.
    pub(crate) fn count_anew(&self) {
        let mut counted = self.counted();
        counted.since = self.clock.now();
        counted.answered.clear();
    }

    /// Whether a member that just started may still owe its silence to a leader
    /// it followed before it stopped.
    pub(crate) fn may_owe_silence(&self) -> bool {
        self.started.elapsed() <= self.promised
    }

    fn holds(&self, me: RaftNodeId, term: u64, voters: &[BTreeSet<RaftNodeId>]) -> bool {
        let sure = self.promised * SURE_PART.0 / SURE_PART.1;
        let counted = self.counted();
        let now = self.clock.now();
        let stands = |voter: &RaftNodeId| {
            *voter == me
                || counted
                    .answered
                    .get(voter)
                    .is_some_and(|(at, sent)| *at == term && now.saturating_sub(*sent) < sure)
        };
        voters
            .iter()
            .all(|config| config.iter().filter(|v| stands(v)).count() > config.len() / 2)
    }

    /// How long ago `peer` was last sent what it answered in `term`, counted at
    /// most from when this was first asked in that term.
    pub(crate) fn silent_for(&self, peer: RaftNodeId, term: u64) -> Duration {
        let mut counted = self.counted();
        let now = self.clock.now();
        if counted.judged.0 != term {
            counted.judged = (term, now);
        }
        let answered = counted.answered.get(&peer).filter(|(at, _)| *at == term);
        let last = answered.map_or(counted.judged.1, |(_, sent)| *sent);
        now.saturating_sub(last.max(counted.judged.1))
    }

    /// Whether `me` leads, and no other member can have been chosen since.
    pub(crate) fn held_by(
        &self,
        me: RaftNodeId,
        metrics: &RaftMetrics<RaftNodeId, BasicNode>,
    ) -> bool {
        let voters = metrics.membership_config.membership().get_joint_config();
        metrics.current_leader == Some(me) && self.holds(me, metrics.current_term, voters)
    }
}

/// A network that notes in the lease which append each peer answered.
#[derive(Clone)]
pub(crate) struct Noting<N> {
    pub(crate) inner: N,
    pub(crate) lease: std::sync::Arc<Lease>,
}

impl<N: RaftNetworkFactory<TypeConfig>> RaftNetworkFactory<TypeConfig> for Noting<N> {
    type Network = NotingLink<N::Network>;

    async fn new_client(&mut self, target: RaftNodeId, node: &BasicNode) -> Self::Network {
        NotingLink {
            target,
            inner: self.inner.new_client(target, node).await,
            lease: std::sync::Arc::clone(&self.lease),
        }
    }
}

pub(crate) struct NotingLink<I> {
    target: RaftNodeId,
    inner: I,
    lease: std::sync::Arc<Lease>,
}

impl<I: RaftNetwork<TypeConfig>> RaftNetwork<TypeConfig> for NotingLink<I> {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<
        AppendEntriesResponse<RaftNodeId>,
        RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId>>,
    > {
        let term = rpc.vote.leader_id().term;
        let sent = self.lease.clock.now();
        let answer = self.inner.append_entries(rpc, option).await?;
        if !matches!(answer, AppendEntriesResponse::HigherVote(_)) {
            self.lease.answered(self.target, term, sent);
        }
        Ok(answer)
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<RaftNodeId>,
        RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId, InstallSnapshotError>>,
    > {
        self.inner.install_snapshot(rpc, option).await
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<RaftNodeId>,
        option: RPCOption,
    ) -> Result<VoteResponse<RaftNodeId>, RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId>>>
    {
        self.inner.vote(rpc, option).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONG: Duration = Duration::from_secs(3600);

    fn voters(ids: &[RaftNodeId]) -> BTreeSet<RaftNodeId> {
        ids.iter().copied().collect()
    }

    #[test]
    fn a_lease_needs_a_fresh_answer_from_a_quorum_of_every_set_of_voters() {
        let lease = Lease::new(LONG);
        let now = lease.clock.now();
        assert!(lease.holds(1, 5, &[voters(&[1])]), "alone it is a quorum");
        assert!(!lease.holds(1, 5, &[voters(&[1, 2, 3])]));
        lease.answered(2, 4, now);
        assert!(!lease.holds(1, 5, &[voters(&[1, 2, 3])]), "an older term");
        lease.answered(2, 5, now);
        assert!(lease.holds(1, 5, &[voters(&[1, 2, 3])]));
        assert!(lease.holds(1, 5, &[voters(&[1, 2])]));
        assert!(!lease.holds(1, 5, &[voters(&[1, 2, 3]), voters(&[3, 4, 5])]));
        assert!(
            !lease.holds(1, 5, &[voters(&[2, 3, 4])]),
            "it does not vote"
        );
    }

    #[test]
    fn a_lease_ends_in_time_and_when_a_vote_is_asked_for() {
        let three = [voters(&[1, 2, 3])];
        let lease = Lease::new(Duration::from_millis(1));
        lease.answered(2, 1, lease.clock.now());
        std::thread::sleep(Duration::from_millis(5));
        assert!(!lease.holds(1, 1, &three), "it ran out");
        assert!(!lease.may_owe_silence());

        let lease = Lease::new(LONG);
        assert!(lease.may_owe_silence());
        let sent = lease.clock.now();
        lease.answered(2, 1, sent);
        assert!(lease.holds(1, 1, &three));
        std::thread::sleep(Duration::from_millis(1));
        lease.count_anew();
        assert!(!lease.holds(1, 1, &three));
        lease.answered(3, 1, sent);
        assert!(!lease.holds(1, 1, &three), "sent before the vote was asked");
        lease.answered(3, 1, lease.clock.now());
        assert!(lease.holds(1, 1, &three));
    }

    #[test]
    fn silence_is_counted_anew_in_every_term() {
        let lease = Lease::new(LONG);
        assert_eq!(lease.silent_for(2, 1), Duration::ZERO, "nobody listened");
        lease.bend_clock(LONG, 100);
        assert!(lease.silent_for(2, 1) >= LONG);
        lease.answered(2, 1, lease.clock.now());
        assert!(lease.silent_for(2, 1) < LONG);
        lease.bend_clock(LONG * 2, 100);
        assert!(lease.silent_for(2, 1) >= LONG);
        assert!(lease.silent_for(2, 2) < LONG, "another term");
    }

    #[test]
    fn a_leader_that_slept_past_its_lease_no_longer_holds_it() {
        let three = [voters(&[1, 2, 3])];
        let lease = Lease::new(LONG);
        lease.answered(2, 1, lease.clock.now());
        assert!(lease.holds(1, 1, &three));
        lease.bend_clock(LONG, 100);
        assert!(!lease.holds(1, 1, &three));
    }
}
