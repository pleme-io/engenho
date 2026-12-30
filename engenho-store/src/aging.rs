//! How long a moment of the past can be asked for. The ring of changes holds
//! as many as it has room for; on a quiet system that is days, and a client
//! that goes on with an old page or watch reads things nobody has any more.
//! Upstream ends the past every five minutes, by the clock.

use std::collections::VecDeque;
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::revision::Revision;

#[derive(Default)]
pub(crate) struct Aging {
    kept: OnceLock<Duration>,
    marks: Mutex<VecDeque<(Instant, Revision)>>,
}

impl Aging {
    /// Keep `kept` of the past. The first given stays; none is all there is
    /// room for.
    pub(crate) fn keep(&self, kept: Duration) -> bool {
        !kept.is_zero() && self.kept.set(kept).is_ok()
    }

    /// Whether it is time to mark where things stand.
    pub(crate) fn is_due(&self, now: Instant) -> bool {
        let Some(kept) = self.kept.get() else {
            return false;
        };
        let marks = self.marks.lock().unwrap_or_else(PoisonError::into_inner);
        marks
            .back()
            .is_none_or(|(at, _)| now.saturating_duration_since(*at) >= *kept / 10)
    }

    /// Mark that `head` is where things stand now. Answers up to where the
    /// past is over.
    pub(crate) fn mark(&self, now: Instant, head: Revision) -> Option<Revision> {
        let kept = self.kept.get()?;
        let mut marks = self.marks.lock().unwrap_or_else(PoisonError::into_inner);
        marks.push_back((now, head));
        let mut over = None;
        while let Some((at, revision)) = marks.front().copied()
            && now.saturating_duration_since(at) >= *kept
        {
            over = Some(revision);
            marks.pop_front();
        }
        over
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_past_is_over_when_it_is_as_old_as_it_may_be() {
        let aging = Aging::default();
        let start = Instant::now();
        let after = |seconds: u64| start + Duration::from_secs(seconds);
        assert!(!aging.is_due(start), "nobody said how long");
        assert!(!aging.keep(Duration::ZERO) && aging.keep(Duration::from_secs(300)));
        assert!(aging.is_due(start));
        assert_eq!(aging.mark(start, Revision(5)), None);
        assert!(!aging.is_due(after(29)) && aging.is_due(after(30)));
        assert_eq!(aging.mark(after(200), Revision(8)), None);
        assert_eq!(aging.mark(after(300), Revision(9)), Some(Revision(5)));
        assert_eq!(aging.mark(after(600), Revision(9)), Some(Revision(9)));
    }
}
