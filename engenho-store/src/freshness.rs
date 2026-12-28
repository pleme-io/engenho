//! How old what a member holds may be.
//!
//! A member cannot see that it fell behind: from inside, no news and no
//! changes look the same, and a leader that was cut off goes on sending its
//! heartbeats to whoever was cut off with it. What it can know is when the
//! majority last told it where the newest change is. Everything it holds is at
//! least as new as that moment, so the time since then bounds its age.
//!
//! Asking is a round between the leader and the majority. Whoever arrives
//! while one runs shares the next one, so many readers cost at most two.

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

/// An answer younger than this is not asked about again.
const YOUNG: Duration = Duration::from_secs(1);
/// After a majority that did not answer, how long nobody waits for it again
/// only to learn an age.
const LEFT_ALONE: Duration = Duration::from_secs(1);

/// The age of what a member holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeldAge {
    /// Nobody can hold anything newer.
    Newest,
    /// Everything committed before this long ago is held.
    AtMost(Duration),
    /// The majority has told this member nothing since it started.
    Unknown,
}

#[derive(Clone, Copy, Debug, Default)]
struct Asked {
    told: Option<Instant>,
    in_vain: Option<Instant>,
}

#[derive(Debug, Default)]
pub(crate) struct Freshness {
    asked: Mutex<Asked>,
    pub(crate) round: tokio::sync::Mutex<()>,
}

impl Freshness {
    fn asked(&self) -> std::sync::MutexGuard<'_, Asked> {
        self.asked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What was committed when a round began at `began` is held.
    pub(crate) fn told(&self, began: Instant) {
        let mut asked = self.asked();
        asked.told = asked.told.max(Some(began));
        asked.in_vain = None;
    }

    pub(crate) fn in_vain(&self) {
        self.asked().in_vain = Some(Instant::now());
    }

    pub(crate) fn told_since(&self, moment: Instant) -> bool {
        self.asked().told.is_some_and(|told| told >= moment)
    }

    pub(crate) fn worth_asking(&self) -> bool {
        let asked = *self.asked();
        let within = |at: Option<Instant>, span| at.is_some_and(|at| at.elapsed() < span);
        !within(asked.told, YOUNG) && !within(asked.in_vain, LEFT_ALONE)
    }

    pub(crate) fn age(&self) -> HeldAge {
        self.asked()
            .told
            .map_or(HeldAge::Unknown, |told| HeldAge::AtMost(told.elapsed()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn an_age_counts_from_when_the_majority_was_asked() {
        let freshness = Freshness::default();
        assert_eq!(freshness.age(), HeldAge::Unknown);
        assert!(freshness.worth_asking());
        let began = Instant::now();
        tokio::time::advance(Duration::from_millis(300)).await;
        freshness.told(began);
        assert_eq!(freshness.age(), HeldAge::AtMost(Duration::from_millis(300)));
        assert!(!freshness.worth_asking());
        assert!(freshness.told_since(began));
        assert!(!freshness.told_since(Instant::now()));
        tokio::time::advance(YOUNG).await;
        assert!(freshness.worth_asking());
        freshness.in_vain();
        assert!(!freshness.worth_asking());
        tokio::time::advance(LEFT_ALONE).await;
        assert!(freshness.worth_asking());
        freshness.told(began);
        assert_eq!(freshness.age(), HeldAge::AtMost(began.elapsed()));
    }
}
