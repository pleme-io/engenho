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
}
