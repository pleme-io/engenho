//! How a member that stopped comes back.
//!
//! Its disk may hold less than it once said it held: it lied, tore or was
//! emptied. So a member that starts again asks the others whom they follow,
//! hears no leader older than any of them named, and votes for nobody until
//! that leader has filled it again.
//!
//! When too few answer, a member with a disk it can read trusts the disk after
//! a while: a system that lost its power has nobody else to ask. A member that
//! lost its disk never does.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future::join_all;
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::VoteRequest;
use openraft::{BasicNode, LogId, Raft, Vote};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::type_config::{RaftNodeId, TypeConfig};

type Others = BTreeMap<RaftNodeId, String>;

const ASK_AGAIN: Duration = Duration::from_millis(20);
const ANSWER_WITHIN: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, PartialEq)]
enum Phase {
    Asking {
        heard: BTreeMap<RaftNodeId, Vote<RaftNodeId>>,
    },
    Filling {
        floor: Vote<RaftNodeId>,
        until: Option<u64>,
    },
    Back,
}

/// What a member that comes back may hear and say.
#[derive(Debug)]
pub(crate) struct Comeback {
    phase: Mutex<Phase>,
    back: watch::Sender<bool>,
    others: Others,
    need: usize,
    lost: bool,
}

/// Whether this is the question a member asks as it comes back. No member
/// ever stands for election in term 0.
pub(crate) fn asks_whom_we_follow(rpc: &VoteRequest<RaftNodeId>) -> bool {
    rpc.vote.leader_id.term == 0
}

fn later(a: Vote<RaftNodeId>, b: Vote<RaftNodeId>) -> Vote<RaftNodeId> {
    if b > a { b } else { a }
}

impl Comeback {
    pub(crate) fn not_needed() -> Self {
        Self {
            phase: Mutex::new(Phase::Back),
            back: watch::channel(true).0,
            others: Others::new(),
            need: 0,
            lost: false,
        }
    }

    /// `others` are the voters beside this one.
    pub(crate) fn among(others: Others, lost: bool) -> Self {
        if others.is_empty() {
            return Self::not_needed();
        }
        let all = others.len() + 1;
        Self {
            phase: Mutex::new(Phase::Asking {
                heard: BTreeMap::new(),
            }),
            back: watch::channel(false).0,
            // Any quorum that chose a leader has a member among these.
            need: all - all / 2,
            others,
            lost,
        }
    }

    fn phase(&self) -> MutexGuard<'_, Phase> {
        self.phase.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn is_back(&self) -> bool {
        *self.back.borrow()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.back.subscribe()
    }

    fn heard(&self, from: RaftNodeId, vote: Vote<RaftNodeId>) {
        let mut phase = self.phase();
        let Phase::Asking { heard } = &mut *phase else {
            return;
        };
        heard.insert(from, vote);
        if heard.len() < self.need {
            return;
        }
        let floor = heard.values().copied().reduce(later).unwrap_or_default();
        *phase = Phase::Filling { floor, until: None };
    }

    /// Whether a leader with this vote may be heard. The first that shows it
    /// committed something of its own says how far the member must be filled.
    pub(crate) fn hears(
        &self,
        vote: &Vote<RaftNodeId>,
        committed: Option<&LogId<RaftNodeId>>,
    ) -> bool {
        match &mut *self.phase() {
            Phase::Back => true,
            Phase::Asking { .. } => false,
            Phase::Filling { floor, until } => {
                if !(*vote >= *floor) {
                    return false;
                }
                if until.is_none() {
                    *until = committed
                        .filter(|at| at.leader_id == vote.leader_id)
                        .map(|at| at.index);
                }
                true
            }
        }
    }

    /// The vote this member names when asked, or nothing when it cannot know.
    pub(crate) fn names(&self, own: Vote<RaftNodeId>) -> Option<Vote<RaftNodeId>> {
        match &*self.phase() {
            Phase::Back => Some(own),
            Phase::Asking { .. } => (!self.lost).then_some(own),
            Phase::Filling { floor, .. } => Some(later(own, *floor)),
        }
    }

    fn filled(&self, applied: Option<u64>) -> bool {
        matches!(&*self.phase(), Phase::Filling { until: Some(until), .. } if applied >= Some(*until))
    }

    fn unheard(&self) -> Vec<(RaftNodeId, String)> {
        let phase = self.phase();
        let Phase::Asking { heard } = &*phase else {
            return Vec::new();
        };
        self.others
            .iter()
            .filter(|(id, _)| !heard.contains_key(id))
            .map(|(id, addr)| (*id, addr.clone()))
            .collect()
    }

    /// Ask, be filled, and vote again.
    pub(crate) async fn run<N: RaftNetworkFactory<TypeConfig> + Clone>(
        self: Arc<Self>,
        network: N,
        raft: Raft<TypeConfig>,
        trust_after: Duration,
        elect: bool,
        mark: Option<PathBuf>,
    ) {
        let trusted_at = Instant::now() + trust_after;
        loop {
            let unheard = self.unheard();
            join_all(unheard.into_iter().map(|(id, addr)| {
                let mut network = network.clone();
                let own = &self;
                async move {
                    let mut link = network.new_client(id, &BasicNode { addr }).await;
                    let question = VoteRequest::new(Vote::new(0, 0), None);
                    let asked = link.vote(question, RPCOption::new(ANSWER_WITHIN));
                    if let Ok(Ok(answer)) = tokio::time::timeout(ANSWER_WITHIN, asked).await {
                        own.heard(id, answer.vote);
                    }
                }
            }))
            .await;
            let applied = raft.metrics().borrow().last_applied.map(|at| at.index);
            if self.filled(applied) {
                break;
            }
            if !self.lost && Instant::now() >= trusted_at {
                tracing::warn!("too few others answered; this member trusts its own disk");
                break;
            }
            tokio::time::sleep(ASK_AGAIN).await;
        }
        if let Some(mark) = mark
            && let Err(error) = std::fs::remove_file(&mark)
        {
            tracing::warn!(%error, mark = %mark.display(), "filled, but the mark that says otherwise stays");
        }
        *self.phase() = Phase::Back;
        self.back.send_replace(true);
        raft.runtime_config().elect(elect);
    }
}

fn beside(store: &Path, suffix: &str) -> PathBuf {
    let mut name = store.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

/// The mark beside a store that is being filled again. It names the others.
pub(crate) fn mark_of(store: &Path) -> PathBuf {
    beside(store, ".filling")
}

/// Whether the store at this path lost what it held and waits to be filled.
#[must_use]
pub fn is_being_filled(store: &Path) -> bool {
    mark_of(store).exists()
}

pub(crate) fn read_mark(store: &Path) -> std::io::Result<Option<Others>> {
    match std::fs::read(mark_of(store)) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub(crate) fn write_mark(store: &Path, others: &Others) -> std::io::Result<()> {
    use std::io::Write as _;
    if let Some(parent) = store.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = std::fs::File::create(mark_of(store))?;
    file.write_all(&serde_json::to_vec(others)?)?;
    file.sync_all()
}

/// Move a damaged store out of the way. Nothing is deleted.
pub(crate) fn set_aside(store: &Path) -> std::io::Result<PathBuf> {
    const KEPT: usize = 9;
    for n in 1..=KEPT {
        let to = beside(store, &format!(".damaged-{n}"));
        if !to.exists() {
            std::fs::rename(store, &to)?;
            return Ok(to);
        }
    }
    Err(std::io::Error::other(format!(
        "{KEPT} damaged stores lie beside {}; look at the disk",
        store.display()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::CommittedLeaderId;

    fn others(ids: &[RaftNodeId]) -> Others {
        ids.iter().map(|id| (*id, String::new())).collect()
    }

    fn at(term: u64, node: RaftNodeId, index: u64) -> LogId<RaftNodeId> {
        LogId::new(CommittedLeaderId::new(term, node), index)
    }

    #[test]
    fn enough_answers_meet_every_quorum_the_member_was_not_alone_in() {
        for all in 2..=9 {
            let ids: Vec<RaftNodeId> = (2..=all).collect();
            let need = Comeback::among(others(&ids), true).need;
            let all = usize::try_from(all).unwrap();
            let quorum_without_me = all / 2;
            assert!(need + quorum_without_me > all - 1, "{all}");
            assert!(need <= all - 1, "{all}");
        }
    }

    #[test]
    fn a_member_that_lost_its_disk_hears_no_leader_older_than_the_others_named() {
        let own = Vote::new(0, 0);
        let one = Comeback::among(others(&[2, 3]), true);
        assert!(!one.hears(&Vote::new_committed(9, 2), None), "still asking");
        assert_eq!(one.names(own), None, "it cannot know");
        one.heard(2, Vote::new_committed(3, 2));
        assert!(!one.hears(&Vote::new_committed(3, 2), None), "one of two");
        one.heard(3, Vote::new(4, 3));
        assert_eq!(one.names(own), Some(Vote::new(4, 3)));
        assert!(!one.hears(&Vote::new_committed(3, 2), Some(&at(3, 2, 7))));
        assert!(!one.filled(Some(100)));

        let new = Vote::new_committed(4, 3);
        assert!(one.hears(&new, Some(&at(3, 2, 7))));
        assert!(
            !one.filled(Some(100)),
            "it has committed nothing of its own"
        );
        assert!(one.hears(&new, Some(&at(4, 3, 8))));
        assert!(one.hears(&new, Some(&at(4, 3, 20))));
        assert!(!one.filled(Some(7)));
        assert!(one.filled(Some(8)));
        assert!(!one.is_back());
    }

    #[test]
    fn a_member_with_its_disk_names_its_own_vote_and_one_alone_asks_nobody() {
        let one = Comeback::among(others(&[2, 3]), false);
        assert_eq!(one.names(Vote::new(5, 1)), Some(Vote::new(5, 1)));
        assert!(Comeback::among(others(&[]), true).is_back());
    }

    #[test]
    fn a_damaged_store_is_moved_and_never_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store");
        for n in 1..=9 {
            std::fs::create_dir(&store).unwrap();
            std::fs::write(store.join("x"), n.to_string()).unwrap();
            let to = set_aside(&store).unwrap();
            assert_eq!(
                std::fs::read_to_string(to.join("x")).unwrap(),
                n.to_string()
            );
        }
        std::fs::create_dir(&store).unwrap();
        assert!(set_aside(&store).is_err());
        assert!(store.exists());

        assert_eq!(read_mark(&store).unwrap(), None);
        write_mark(&store, &others(&[2, 3])).unwrap();
        assert_eq!(read_mark(&store).unwrap(), Some(others(&[2, 3])));
    }

    #[tokio::test]
    async fn a_member_that_knows_of_no_voter_answers_no_read_of_the_latest() {
        use crate::{InProcessRouter, ReadConsistency, ResourceKey, StoreMesh};
        let config = crate::default_config("knows-nobody").unwrap();
        let mesh = StoreMesh::start(1, "m1".into(), InProcessRouter::new(), config)
            .await
            .unwrap();
        let key = ResourceKey::namespaced("", "v1", "ConfigMap", "default", "a");
        let wait = Duration::from_millis(200);
        let read = |consistency| mesh.get_consistent(&key, consistency, wait);
        assert!(
            read(ReadConsistency::Latest).await.is_err(),
            "it said there is no such object, and knows nothing"
        );
        mesh.initialize_singleton().await.unwrap();
        assert!(mesh.wait_for_leadership(Duration::from_secs(20)).await);
        assert_eq!(read(ReadConsistency::Latest).await.unwrap(), None);
    }

    /// Three members with one log each. Entries are named by who led when they
    /// were written.
    mod in_every_order {
        use super::*;
        use crate::testing::walk::{Walk, every_state};
        use openraft::LeaderId;

        type Entry = CommittedLeaderId<RaftNodeId>;

        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Rule {
            Ours,
            /// It goes by the first answer.
            OneAnswer,
            /// It votes although it is not filled.
            VotesAtOnce,
            /// It hears any leader.
            HearsAll,
        }

        #[derive(Clone, Debug)]
        struct Member {
            vote: Vote<RaftNodeId>,
            log: Vec<Entry>,
            /// How much of its log it knows to be committed.
            sure: usize,
        }

        #[derive(Clone, Debug)]
        struct World {
            members: BTreeMap<RaftNodeId, Member>,
            /// What was ever committed.
            kept: Vec<Entry>,
            phase: Phase,
            lost_once: bool,
            /// Answers that are under way.
            mail: BTreeMap<RaftNodeId, Vote<RaftNodeId>>,
            broken: Option<&'static str>,
        }

        const ME: RaftNodeId = 1;
        const TERMS: u64 = 3;
        const ENTRIES: usize = 3;

        fn healthy() -> World {
            let led = Member {
                vote: Vote::new_committed(1, 2),
                log: vec![CommittedLeaderId::new(1, 2)],
                sure: 0,
            };
            let new = |vote| Member {
                vote,
                log: Vec::new(),
                sure: 0,
            };
            // It leads because this member voted for it.
            let (me, third) = (new(Vote::new(1, 2)), new(Vote::default()));
            World {
                members: [(1, me), (2, led), (3, third)].into(),
                kept: Vec::new(),
                phase: Phase::Back,
                lost_once: false,
                mail: BTreeMap::new(),
                broken: None,
            }
        }

        fn comeback(world: &World, rule: Rule) -> Comeback {
            let mut one = Comeback::among(others(&[2, 3]), true);
            if rule == Rule::OneAnswer {
                one.need = 1;
            }
            *one.phase() = world.phase.clone();
            one
        }

        fn leads(world: &World, id: RaftNodeId) -> bool {
            let vote = world.members[&id].vote;
            vote.committed && vote.leader_id.node_id == id
        }

        /// `from` sends all it has to `to`, which answers at once.
        fn sent(mut world: World, from: RaftNodeId, to: RaftNodeId, rule: Rule) -> Option<World> {
            let leader = world.members[&from].clone();
            if to == ME && rule != Rule::HearsAll {
                let one = comeback(&world, rule);
                let committed = leader
                    .sure
                    .checked_sub(1)
                    .map(|last| LogId::new(leader.log[last], last as u64));
                if !one.hears(&leader.vote, committed.as_ref()) {
                    return None;
                }
                world.phase = one.phase().clone();
            }
            let member = world.members.get_mut(&to)?;
            if !(leader.vote >= member.vote) {
                return None;
            }
            *member = leader.clone();
            let own = leader.log.last()? == &leader.vote.leader_id;
            if own && leader.sure < leader.log.len() {
                world.members.get_mut(&from)?.sure = leader.log.len();
                if leader.log.starts_with(&world.kept) {
                    world.kept = leader.log;
                } else if !world.kept.starts_with(&leader.log) {
                    world.broken = Some("what was committed is gone");
                }
            }
            Some(world)
        }

        /// `of` votes for `who`, which then has two of three.
        fn chosen(mut world: World, who: RaftNodeId, of: RaftNodeId, rule: Rule) -> Option<World> {
            let stands = world.members[&who].clone();
            let back = world.phase == Phase::Back || rule == Rule::VotesAtOnce;
            if of == ME && !back {
                return None;
            }
            let voter = world.members.get_mut(&of)?;
            let newer = |log: &[Entry]| (log.last().copied(), log.len());
            if !(stands.vote > voter.vote) || newer(&stands.log) < newer(&voter.log) {
                return None;
            }
            voter.vote = stands.vote;
            let leader = world.members.get_mut(&who)?;
            let term = stands.vote.leader_id.term;
            leader.vote = Vote::new_committed(term, who);
            leader.log.push(CommittedLeaderId::new(term, who));
            if !stands.log.starts_with(&world.kept) {
                world.broken = Some("a leader lacks what was committed");
            }
            Some(world)
        }

        fn after_one(world: &World, rule: Rule) -> Vec<World> {
            let mut all = Vec::new();
            if world.broken.is_some() {
                return all;
            }
            if !world.lost_once {
                let mut next = world.clone();
                next.lost_once = true;
                next.phase = Phase::Asking {
                    heard: BTreeMap::new(),
                };
                let me = next.members.get_mut(&ME).unwrap();
                (me.vote, me.log, me.sure) = (Vote::default(), Vec::new(), 0);
                all.push(next);
            }
            for from in comeback(world, rule)
                .unheard()
                .into_iter()
                .map(|(id, _)| id)
            {
                let mut next = world.clone();
                if let Some(vote) = next.mail.remove(&from) {
                    let one = comeback(world, rule);
                    one.heard(from, vote);
                    next.phase = one.phase().clone();
                    if matches!(next.phase, Phase::Filling { .. }) {
                        next.mail.clear();
                    }
                } else {
                    next.mail.insert(from, world.members[&from].vote);
                }
                all.push(next);
            }
            let me = &world.members[&ME];
            let applied = me.sure.checked_sub(1).map(|last| last as u64);
            if comeback(world, rule).filled(applied) {
                let mut next = world.clone();
                next.phase = Phase::Back;
                all.push(next);
            }
            for who in 1..=3 {
                let may_stand = who != ME || world.phase == Phase::Back;
                let term = world.members[&who].vote.leader_id.term;
                if leads(world, who) {
                    if world.members[&who].log.len() < ENTRIES {
                        let mut next = world.clone();
                        let member = next.members.get_mut(&who).unwrap();
                        member.log.push(CommittedLeaderId::new(term, who));
                        all.push(next);
                    }
                    let to = (1..=3).filter(|to| *to != who);
                    all.extend(to.filter_map(|to| sent(world.clone(), who, to, rule)));
                } else if may_stand && term < TERMS {
                    let mut next = world.clone();
                    next.members.get_mut(&who).unwrap().vote = Vote::new(term + 1, who);
                    all.push(next);
                }
                let vote = world.members[&who].vote;
                let stands = !vote.committed
                    && vote.leader_id == Vote::new(vote.leader_id.term, who).leader_id;
                if may_stand && stands && vote.leader_id.term > 0 {
                    let of = (1..=3).filter(|of| *of != who);
                    all.extend(of.filter_map(|of| chosen(world.clone(), who, of, rule)));
                }
            }
            all
        }

        fn bytes(world: &World) -> Vec<u8> {
            let mut all = Vec::new();
            let small = |n: u64| u8::try_from(n).unwrap();
            let vote = |all: &mut Vec<u8>, vote: &Vote<RaftNodeId>| {
                let LeaderId { term, node_id } = vote.leader_id;
                all.extend([small(term), small(node_id), u8::from(vote.committed)]);
            };
            let log = |all: &mut Vec<u8>, log: &[Entry]| {
                all.push(small(log.len() as u64));
                all.extend(
                    log.iter()
                        .flat_map(|by| [small(by.term), small(by.node_id)]),
                );
            };
            for member in world.members.values() {
                vote(&mut all, &member.vote);
                log(&mut all, &member.log);
                all.push(small(member.sure as u64));
            }
            log(&mut all, &world.kept);
            let votes = |all: &mut Vec<u8>, votes: &BTreeMap<RaftNodeId, Vote<RaftNodeId>>| {
                all.push(small(votes.len() as u64));
                for (from, said) in votes {
                    all.push(small(*from));
                    vote(all, said);
                }
            };
            votes(&mut all, &world.mail);
            match &world.phase {
                Phase::Asking { heard } => {
                    all.push(0);
                    votes(&mut all, heard);
                }
                Phase::Filling { floor, until } => {
                    all.extend([1, until.map_or(u8::MAX, small)]);
                    vote(&mut all, floor);
                }
                Phase::Back => all.push(2),
            }
            all.extend([world.lost_once, world.broken.is_some()].map(u8::from));
            all
        }

        fn walk(rule: Rule) -> Walk<World> {
            every_state(
                healthy(),
                1_000_000,
                bytes,
                |world| after_one(world, rule),
                |world| world.broken.is_some(),
            )
        }

        #[test]
        fn a_member_that_lost_its_disk_comes_back_and_nothing_committed_is_lost() {
            let walk = walk(Rule::Ours);
            let broken = walk.way_to(|world| world.broken.is_some());
            assert!(broken.is_none(), "{broken:#?}");
            let back = |world: &World| world.lost_once && world.phase == Phase::Back;
            assert!(walk.way_to(back).is_some(), "HARNESS: it never came back");
        }

        #[test]
        fn a_member_that_comes_back_any_faster_loses_something() {
            for rule in [Rule::OneAnswer, Rule::VotesAtOnce, Rule::HearsAll] {
                let way = walk(rule)
                    .way_to(|world| world.broken.is_some())
                    .map(|way| way.len());
                assert!(way.is_some(), "{rule:?} loses nothing here");
            }
        }
    }
}
