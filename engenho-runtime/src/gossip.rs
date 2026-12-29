//! What members say of themselves, passed on by any other.
//!
//! Now and then a member asks one other, by chance, for the words that are newer
//! than its own; so each word reaches everyone in a few rounds. A word is never
//! an object, has no version number, and is gone when its engenho stops. Nothing
//! is decided by it: who holds what is in the history.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use engenho_store::{RaftNodeId, StoreMesh};
use serde::{Deserialize, Serialize};

/// What a member says of itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Said {
    /// What its machine is called.
    pub name: String,
    /// The version of the engenho it runs.
    pub engenho: String,
    /// The memory a new program could have there, where the machine can say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_free_bytes: Option<u64>,
}

/// Which word of a member this is. A later one is larger.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Nth {
    /// When its engenho started, in seconds.
    began: u64,
    count: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Word {
    nth: Nth,
    said: Said,
}

/// The newest word of each member that one member knows.
pub(crate) type Known = BTreeMap<RaftNodeId, Nth>;
/// Words, and whose they are.
pub(crate) type Words = BTreeMap<RaftNodeId, Word>;

/// One member of the system, as another knows it.
#[derive(Clone, Debug)]
pub struct Member {
    /// Its number.
    pub id: RaftNodeId,
    /// Where it is reached.
    pub address: String,
    /// Whether it has a seat.
    pub votes: bool,
    /// Whether it leads.
    pub leads: bool,
    /// What it last said, and how long ago that came here.
    pub said: Option<(Said, Duration)>,
}

pub(crate) struct Gossip {
    me: RaftNodeId,
    name: String,
    heard: Mutex<BTreeMap<RaftNodeId, (Word, Instant)>>,
}

impl Gossip {
    pub(crate) fn new(me: RaftNodeId, name: &str) -> Self {
        let began = u64::try_from(crate::cert_renewal::unix_now()).unwrap_or_default();
        let gossip = Self {
            me,
            name: name.to_owned(),
            heard: Mutex::default(),
        };
        gossip.say(Nth { began, count: 0 });
        gossip
    }

    fn heard(&self) -> std::sync::MutexGuard<'_, BTreeMap<RaftNodeId, (Word, Instant)>> {
        self.heard.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn say(&self, nth: Nth) {
        let said = Said {
            name: self.name.clone(),
            engenho: env!("CARGO_PKG_VERSION").to_owned(),
            memory_free_bytes: crate::runtime::free_memory_bytes(),
        };
        self.heard()
            .insert(self.me, (Word { nth, said }, Instant::now()));
    }

    fn known(&self) -> Known {
        self.heard()
            .iter()
            .map(|(id, (word, _))| (*id, word.nth))
            .collect()
    }

    /// The words that `asker` does not know. Only a member is told any.
    pub(crate) async fn tell(
        &self,
        store: &StoreMesh,
        asker: RaftNodeId,
        known: &Known,
    ) -> Result<Words, String> {
        if !members(store).await.contains(&asker) {
            return Err(format!("{asker} is no member of this system"));
        }
        let heard = self.heard();
        let newer = heard
            .iter()
            .filter(|(id, (word, _))| known.get(id).is_none_or(|theirs| word.nth > *theirs));
        Ok(newer.map(|(id, (word, _))| (*id, word.clone())).collect())
    }

    /// Keep what is newer, and only what is of a member.
    fn take(&self, words: Words, members: &BTreeSet<RaftNodeId>) {
        let mut mine = None;
        let mut heard = self.heard();
        heard.retain(|id, _| members.contains(id) || *id == self.me);
        for (id, word) in words {
            if heard.get(&id).is_some_and(|(had, _)| had.nth >= word.nth) {
                continue;
            }
            if id == self.me {
                mine = Some(word.nth);
            } else if members.contains(&id) {
                heard.insert(id, (word, Instant::now()));
            }
        }
        drop(heard);
        // The clock went back since this machine last ran.
        if let Some(before) = mine {
            self.say(Nth {
                began: before.began + 1,
                count: 0,
            });
        }
    }

    /// Say one word more, and ask one other for what it knows.
    pub(crate) async fn round(&self, store: &StoreMesh) -> Result<(), String> {
        let mut nth = self.known().remove(&self.me).unwrap_or_default();
        nth.count += 1;
        self.say(nth);
        let members = members(store).await;
        let others: Vec<RaftNodeId> = members
            .iter()
            .copied()
            .filter(|id| *id != self.me)
            .collect();
        if others.is_empty() {
            self.take(Words::new(), &members);
            return Ok(());
        }
        let chance = crate::entropy::random::<8>().map_err(|e| e.to_string())?;
        let chance = usize::from_le_bytes(chance) % others.len();
        let words = crate::vouch::heard_by(store, others[chance], self.known()).await?;
        self.take(words, &members);
        Ok(())
    }

    /// Go on for as long as the store is there.
    pub(crate) async fn go_on(self: Arc<Self>, store: Weak<StoreMesh>, every: Duration) {
        while let Some(store) = store.upgrade() {
            if let Err(why) = self.round(&store).await {
                tracing::debug!(%why, "nobody told a word");
            }
            drop(store);
            tokio::time::sleep(every).await;
        }
    }

    /// Every member there is, with what it said of itself.
    pub(crate) async fn members(&self, store: &StoreMesh) -> Vec<Member> {
        let leader = store.metrics().borrow().current_leader;
        let members = store.members().await;
        let heard = self.heard();
        let said = |id| {
            let (word, at) = heard.get(&id)?;
            Some((word.said.clone(), at.elapsed()))
        };
        members
            .into_iter()
            .map(|(id, address, votes)| Member {
                id,
                address,
                votes,
                leads: leader == Some(id),
                said: said(id),
            })
            .collect()
    }
}

async fn members(store: &StoreMesh) -> BTreeSet<RaftNodeId> {
    let members = store.members().await;
    members.into_iter().map(|(id, ..)| id).collect()
}

#[cfg(test)]
mod tests {
    use engenho_store::Answers;

    use super::*;
    use crate::leader_only::tests::{BOUND, Counting, leader, three};
    use crate::on_duty::{Duties, OnDuty};
    use engenho_controllers::Controller as _;

    struct Talks(Arc<Gossip>, Weak<StoreMesh>);

    #[async_trait::async_trait]
    impl Answers for Talks {
        async fn answer(&self, asker: RaftNodeId, question: String) -> Result<String, String> {
            let store = self.1.upgrade().ok_or("closed")?;
            let known = crate::vouch::heard_question(&question)?;
            let words = self.0.tell(&store, asker, &known).await?;
            serde_json::to_string(&words).map_err(|e| e.to_string())
        }
    }

    fn talks(node: &Arc<StoreMesh>) -> Arc<Gossip> {
        let id = node.node_id();
        let gossip = Arc::new(Gossip::new(id, &format!("m-{id}")));
        assert!(node.answered_by(Arc::new(Talks(gossip.clone(), Arc::downgrade(node)))));
        gossip
    }

    async fn names(gossip: &Gossip, store: &StoreMesh) -> Vec<Option<String>> {
        let members = gossip.members(store).await.into_iter();
        members.map(|m| m.said.map(|(said, _)| said.name)).collect()
    }

    async fn rounds(all: &[(Arc<Gossip>, Arc<StoreMesh>)], many: usize) {
        for _ in 0..many {
            for (gossip, store) in all {
                gossip.round(store).await.unwrap();
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn gossip_is_never_an_object_and_never_has_a_version_number() {
        let nodes = three().await;
        let leads = leader(&nodes).await;
        let all: Vec<_> = nodes.iter().map(|n| (talks(n), n.clone())).collect();
        let before = leads.current_revision().await;
        for node in &nodes {
            node.wait_for_revision(before, BOUND).await;
        }
        let deadline = tokio::time::Instant::now() + BOUND;
        for (gossip, store) in &all {
            while names(gossip, store).await.contains(&None) {
                assert!(tokio::time::Instant::now() < deadline, "a word is missing");
                rounds(&all, 1).await;
            }
        }
        rounds(&all, 20).await;
        for (gossip, store) in &all {
            let known = gossip.known();
            assert_eq!(known.len(), 3);
            assert!(known.values().all(|nth| nth.count > 0), "{known:?}");
            assert_eq!(store.current_revision().await, before, "it has a number");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn gossip_alone_takes_no_hold_from_anyone() {
        const DUTY: &str = "counts";
        const QUIET: Duration = Duration::from_millis(300);
        let nodes = three().await;
        let leads = leader(&nodes).await;
        let all: Vec<_> = nodes.iter().map(|n| (talks(n), n.clone())).collect();
        let on = |node: &Arc<StoreMesh>| {
            let duties = Duties {
                here: format!("m-{}", node.node_id()),
                quiet: QUIET,
            };
            OnDuty::new(Counting::default(), node.clone(), DUTY, duties)
        };
        let first = on(&leads);
        first.tick().await.unwrap();
        let had = leads.duty(DUTY).await.unwrap();
        assert!(leads.give_duty(DUTY, Some(had), None).await.unwrap());
        let holder = nodes.iter().find(|n| n.node_id() != leads.node_id());
        let holder = holder.expect("three nodes");
        let seen = leads.current_revision().await;
        holder.wait_for_revision(seen, BOUND).await;
        on(holder).tick().await.unwrap();
        let has = holder.duty(DUTY).await.unwrap();
        assert_eq!(has.holder, Some(holder.node_id()));

        rounds(&all, 20).await;
        let others = all
            .iter()
            .filter(|(gossip, _)| gossip.me != holder.node_id());
        let talking: Vec<_> = others.cloned().collect();
        let until = tokio::time::Instant::now() + QUIET * 5;
        while tokio::time::Instant::now() < until {
            rounds(&talking, 1).await;
            for (_, store) in &talking {
                on(store).tick().await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for (gossip, store) in &talking {
            let known = gossip.members(store).await;
            let quiet = known.iter().find(|m| m.id == holder.node_id()).unwrap();
            assert!(quiet.said.as_ref().unwrap().1 > QUIET, "{quiet:?}");
        }
        assert_eq!(leads.duty(DUTY).await, Some(has), "it is still its own");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stranger_is_told_nothing_and_nobody_passes_on_its_word() {
        let nodes = three().await;
        leader(&nodes).await;
        let (here, store) = (talks(&nodes[0]), &nodes[0]);
        let stranger = Gossip::new(99, "stranger");
        let refused = here.tell(store, 99, &Known::new()).await.unwrap_err();
        assert!(refused.contains("no member"), "{refused}");

        let everyone = members(store).await;
        let word = stranger.heard()[&99].0.clone();
        here.take(Words::from([(99, word)]), &everyone);
        assert!(!here.known().contains_key(&99));
    }

    #[tokio::test]
    async fn an_older_word_changes_nothing_and_a_clock_that_went_back_is_no_silence() {
        let everyone = BTreeSet::from([1, 2]);
        let (one, two) = (Gossip::new(1, "one"), Gossip::new(2, "two"));
        let first = two.heard()[&2].0.clone();
        two.say(Nth {
            began: first.nth.began + 9,
            count: 4,
        });
        let newer = two.heard()[&2].0.clone();
        one.take(Words::from([(2, newer.clone())]), &everyone);
        one.take(Words::from([(2, first)]), &everyone);
        assert_eq!(one.known()[&2], newer.nth);

        let again = Gossip::new(2, "two");
        assert!(again.known()[&2] < newer.nth);
        again.take(Words::from([(2, newer.clone())]), &everyone);
        assert!(again.known()[&2] > newer.nth, "its next word is newer");
    }
}
