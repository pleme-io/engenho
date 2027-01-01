//! What a member can read, and what a leader therefore writes.
//!
//! Members of one system run two versions of engenho while it is upgraded. An
//! older one cannot decode what a newer one invented, so a leader writes only
//! what every member can read: it asks each of them, and whoever does not
//! answer is taken to be old. Once all can read the newer form it is written,
//! and from then on a machine that cannot read it is refused a place.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use openraft::{BasicNode, Entry, EntryPayload, LogId, Raft};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio::task::JoinSet;

use crate::command::ApplySemantics;
use crate::light_road::members_but;
use crate::mesh::{Registration, StoreBackend};
use crate::state::ResourceCatalog;
use crate::type_config::{RaftNodeId, TypeConfig};

const ANSWER_WITHIN: Duration = Duration::from_millis(250);
/// How long a machine that is let in has to say what it reads. It is no member
/// yet, so what it is asked over may be closed under the question.
const GUEST_ANSWERS_WITHIN: Duration = Duration::from_secs(5);
const ASK_AGAIN: Duration = Duration::from_secs(1);

/// How much of the history's form a member can read. Each number reads all that
/// the numbers under it read: the first four are the rules of
/// [`ApplySemantics`], [`Self::LIGHT`] adds the entries light writes need, and
/// [`Self::HELD`] the rule that a machine holds its pods, [`Self::KEYS`]
/// that the keys tokens are accepted under stand in the history,
/// [`Self::HOLDS`] that a write under a number that is not the newest is
/// refused, and [`Self::NAMED`] that a uid is made of the system's own key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Format(u32);

impl Format {
    /// What a member reads that does not say.
    pub const UNSAID: Self = Self(3);
    pub const LIGHT: Self = Self(4);
    pub const HELD: Self = Self(5);
    pub const KEYS: Self = Self(6);
    pub const HOLDS: Self = Self(7);
    pub const NAMED: Self = Self(8);
    /// What this engenho reads.
    pub const NEWEST: Self = Self::NAMED;

    #[must_use]
    pub const fn numbered(number: u32) -> Self {
        Self(number)
    }

    /// The rules a write follows when every member reads this much.
    #[must_use]
    pub const fn rules(self) -> ApplySemantics {
        match self.0 {
            0 => ApplySemantics::V0,
            1 => ApplySemantics::V1,
            2 => ApplySemantics::V2,
            3 | 4 => ApplySemantics::V3,
            _ => ApplySemantics::V4,
        }
    }
}

impl std::fmt::Display for Format {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "format {}", self.0)
    }
}

impl Default for Format {
    fn default() -> Self {
        Self::UNSAID
    }
}

pub(crate) struct Readers {
    own: AtomicU32,
    me: RaftNodeId,
    router: Arc<dyn Registration>,
    known: Arc<Mutex<Option<Known>>>,
    asking: std::sync::Mutex<JoinSet<()>>,
}

impl std::fmt::Debug for Readers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Readers")
            .field("own", &self.own())
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug)]
struct Known {
    all_read: Format,
    asked: Instant,
    /// The membership the answers are about.
    of: Option<LogId<RaftNodeId>>,
}

impl Readers {
    pub(crate) fn new(me: RaftNodeId, router: Arc<dyn Registration>) -> Self {
        Self {
            own: AtomicU32::new(Format::NEWEST.0),
            me,
            router,
            known: Arc::default(),
            asking: std::sync::Mutex::default(),
        }
    }

    pub(crate) fn own(&self) -> Format {
        Format(self.own.load(Ordering::Relaxed))
    }

    /// Whether this member can decode all of `entries`. An engenho always reads
    /// its own forms; one that stands for an older one does not.
    pub(crate) fn decodes(&self, entries: &[Entry<TypeConfig>]) -> bool {
        entries.iter().all(|entry| match &entry.payload {
            EntryPayload::Normal(command) => command.needs() <= self.own(),
            EntryPayload::Blank | EntryPayload::Membership(_) => true,
        })
    }

    pub(crate) fn read_only(&self, format: Format) {
        self.own.store(format.0, Ordering::Relaxed);
    }

    /// The most that every member reads, as far as this one knows. A write
    /// waits for the answers only when the members changed; while someone is
    /// old they are asked again on the side. What the history already holds,
    /// every member had to read.
    pub(crate) async fn all_read(&self, raft: &Raft<TypeConfig>, store: &StoreBackend) -> Format {
        let mut known = self.known.lock().await;
        self.look(&mut known, raft, store).await
    }

    async fn look(
        &self,
        known: &mut Option<Known>,
        raft: &Raft<TypeConfig>,
        store: &StoreBackend,
    ) -> Format {
        let of = *raft.metrics().borrow().membership_config.log_id();
        let own = self.own();
        let all_read = match known {
            Some(seen) if seen.of >= of => {
                if seen.all_read < own && seen.asked.elapsed() > ASK_AGAIN {
                    seen.asked = Instant::now();
                    self.ask_on_the_side(own, members_but(raft, self.me), of);
                }
                seen.all_read
            }
            _ => {
                let members = members_but(raft, self.me);
                let all_read = least_read(&self.router, own, members).await;
                *known = Some(Known {
                    all_read,
                    asked: Instant::now(),
                    of,
                });
                all_read
            }
        };
        if all_read < Format::LIGHT && store.read(ResourceCatalog::had_light).await {
            return Format::LIGHT;
        }
        all_read.min(own)
    }

    fn ask_on_the_side(
        &self,
        own: Format,
        members: BTreeMap<RaftNodeId, String>,
        of: Option<LogId<RaftNodeId>>,
    ) {
        let (router, known) = (Arc::clone(&self.router), Arc::clone(&self.known));
        let mut asking = self
            .asking
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while asking.try_join_next().is_some() {}
        asking.spawn(async move {
            let heard = least_read(&router, own, members).await;
            if let Some(known) = &mut *known.lock().await
                && known.of == of
            {
                known.all_read = heard;
            }
        });
    }

    /// Let someone who reads `guest` follow. One that cannot read what is
    /// written here is refused, and nothing newer is written until the place
    /// is given.
    pub(crate) async fn admit(
        &self,
        raft: &Raft<TypeConfig>,
        store: &StoreBackend,
        node: RaftNodeId,
        addr: String,
        guest: Format,
    ) -> Result<(), Refusal> {
        let mut known = self.known.lock().await;
        raft.ensure_linearizable()
            .await
            .map_err(|e| Refusal::Failed(e.to_string()))?;
        let written = self.look(&mut known, raft, store).await;
        if guest < written {
            return Err(Refusal::ReadsTooLittle { written, guest });
        }
        let given = raft
            .add_learner(node, BasicNode { addr }, false)
            .await
            .map_err(|e| Refusal::Failed(e.to_string()))?;
        if let Some(known) = &mut *known {
            known.of = Some(given.log_id);
        }
        Ok(())
    }

    /// What `node` says it reads.
    pub(crate) async fn read_by(&self, node: RaftNodeId, addr: String) -> Format {
        let until = Instant::now() + GUEST_ANSWERS_WITHIN;
        while let Some(left) = until.checked_duration_since(Instant::now()) {
            let asked = self.router.reads(node, addr.clone());
            match tokio::time::timeout(left, asked).await {
                Ok(Ok(format)) => return format,
                Ok(Err(why)) => {
                    tracing::debug!(%why, node, "a machine that is let in did not say what it reads");
                    tokio::time::sleep(ANSWER_WITHIN).await;
                }
                Err(_) => break,
            }
        }
        Format::UNSAID
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Refusal {
    #[error(
        "this system writes format {} and the machine that asked reads up to {}: start a newer engenho on it",
        written.0, guest.0
    )]
    ReadsTooLittle { written: Format, guest: Format },
    #[error("{0}")]
    Failed(String),
}

async fn reads(router: &Arc<dyn Registration>, node: RaftNodeId, addr: String) -> Format {
    match tokio::time::timeout(ANSWER_WITHIN, router.reads(node, addr)).await {
        Ok(Ok(format)) => format,
        Ok(Err(_)) | Err(_) => Format::UNSAID,
    }
}

async fn least_read(
    router: &Arc<dyn Registration>,
    own: Format,
    members: BTreeMap<RaftNodeId, String>,
) -> Format {
    let answers = members
        .into_iter()
        .map(|(node, addr)| reads(router, node, addr));
    let answers = futures::future::join_all(answers).await;
    answers.into_iter().fold(own, Format::min)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_member_that_does_not_say_reads_neither_light_entries_nor_newer_rules() {
        assert_eq!(Format::default().rules(), ApplySemantics::V3);
        assert!(Format::default() < Format::LIGHT);
        assert_eq!(Format::LIGHT.rules(), ApplySemantics::V3);
        assert_eq!(Format::NEWEST.rules(), ApplySemantics::CURRENT);
    }
}
