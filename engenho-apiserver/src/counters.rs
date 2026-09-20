//! The router's own counters: what a scrape can learn about decisions the
//! apiserver made that nothing else records.
//!
//! ★ WHY THESE TWO. Both were decided, acted on, and then forgotten. A
//! watch that ends because history was compacted, one that resumes itself
//! over filtered history, and one the store refuses at its resume point are
//! three different costs to a client — a relist, nothing at all, and a
//! relist — and until now the only trace any of them left was the wire line
//! the client received. A response that negotiated protobuf and was answered
//! in JSON left a `tracing::debug` that no dashboard reads. Neither could be
//! charted, alerted on, or used to tell "no watch ended badly" from "nobody
//! watched".
//!
//! ★ THE LABEL VALUES COME ONLY FROM CODE. Each label is a closed enum with
//! an `ALL` const, so the series set of both families is fixed at compile
//! time and a scrape's cardinality cannot grow with traffic. That rules out
//! the obvious next ask — per-client or per-kind labels — deliberately:
//! those values are request-derived and unbounded, which is how a metrics
//! endpoint becomes the thing that falls over.
//!
//! ★ EVERY ROW IS RENDERED, INCLUDING THE ZEROS. A counter this process
//! owns and never incremented is a measurement (`nothing happened`), not an
//! absence of one, so a zero here is honest where the source-derived
//! families' zeros would not be — those come from a source that may not be
//! installed. Rendering the whole set from the start is also what lets a
//! Prometheus `rate()` and an alert on it work from the first scrape rather
//! than from whenever the first bad thing happened.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::watch_end::{AfterGone, WatchEnd};

/// How a streaming watch stopped, as one label value.
///
/// One per arm of [`AfterGone`] over [`WatchEnd`], plus the start refusals
/// that never reach a [`WatchEnd`] at all ([`Self::Refused`] carries both).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchEndLabel {
    /// History the watcher still needed was compacted: an in-band 410 and
    /// the client relists — the most expensive recovery there is.
    Compacted,
    /// Overflowed past where the client stood: a bookmark (when asked for)
    /// and a clean close. The client re-watches and relists nothing.
    Progressed,
    /// Overflowed over history the client cannot be told about, so the
    /// router re-opened the store watch itself. The client saw nothing.
    Resumed,
    /// Overflowed with nothing newer than the stream's opening revision: an
    /// in-band 429 with `retryAfterSeconds`.
    NoProgress,
    /// The store would not serve the resume point — at the start of the
    /// watch, or when the router tried to resume it.
    Refused,
}

impl WatchEndLabel {
    /// Every value, which is the family's whole series set.
    pub const ALL: [Self; 5] = [
        Self::Compacted,
        Self::Progressed,
        Self::Resumed,
        Self::NoProgress,
        Self::Refused,
    ];

    /// The `end` label value.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Compacted => "compacted",
            Self::Progressed => "progressed",
            Self::Resumed => "resumed",
            Self::NoProgress => "no_progress",
            Self::Refused => "refused",
        }
    }

    /// This value's slot. A match, so a new variant is a compile error here
    /// rather than a row that silently never renders.
    const fn index(self) -> usize {
        match self {
            Self::Compacted => 0,
            Self::Progressed => 1,
            Self::Resumed => 2,
            Self::NoProgress => 3,
            Self::Refused => 4,
        }
    }
}

/// Read the label off what the router decided, rather than at the five
/// places it acts on it. The match is exhaustive over both enums, so a new
/// way for a watch to end cannot be added without giving it a label.
impl From<&AfterGone> for WatchEndLabel {
    fn from(after: &AfterGone) -> Self {
        match after {
            AfterGone::Resume(_) => Self::Resumed,
            AfterGone::End(end) => match end {
                WatchEnd::Compacted(_) => Self::Compacted,
                WatchEnd::Progressed(_) => Self::Progressed,
                WatchEnd::NoProgress(_) => Self::NoProgress,
                WatchEnd::Refused(_) => Self::Refused,
            },
        }
    }
}

/// Which side of the exchange a content type was chosen for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// The request body's `Content-Type`, as the decoder read it.
    Request,
    /// The response body's encoding, as `Accept` negotiated it.
    Response,
}

impl Direction {
    /// Every value.
    pub const ALL: [Self; 2] = [Self::Request, Self::Response];

    /// The `direction` label value.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Response => "response",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Request => 0,
            Self::Response => 1,
        }
    }
}

/// What a content-type decision resolved to.
///
/// Named `Negotiated` and not `Served` because [`crate::accept::Served`] is
/// the ranking's answer — what this server *can* produce — while this is
/// what one request actually got, refusals included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Negotiated {
    /// JSON, including the JSON-carried Table and `PartialObjectMetadata`
    /// projections: a client selects its decoder from the response
    /// `Content-Type`, and for all three that is `application/json`.
    Json,
    /// The Kubernetes protobuf wire form.
    Protobuf,
    /// Protobuf was preferred and JSON was sent instead, because the kind
    /// has no vendored message or its value has no exact protobuf form.
    /// Counted at RENDER time, so a request appears once here and once as
    /// [`Self::Protobuf`] — the second decision, not a second request.
    JsonFallback,
    /// A request body in a media type this server cannot decode: HTTP 415.
    UnsupportedMediaType,
    /// An `Accept` that named nothing this server can produce: HTTP 406.
    NotAcceptable,
}

impl Negotiated {
    /// Every value.
    pub const ALL: [Self; 5] = [
        Self::Json,
        Self::Protobuf,
        Self::JsonFallback,
        Self::UnsupportedMediaType,
        Self::NotAcceptable,
    ];

    /// The `served` label value.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Protobuf => "protobuf",
            Self::JsonFallback => "json_fallback",
            Self::UnsupportedMediaType => "unsupported_media_type",
            Self::NotAcceptable => "not_acceptable",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Json => 0,
            Self::Protobuf => 1,
            Self::JsonFallback => 2,
            Self::UnsupportedMediaType => 3,
            Self::NotAcceptable => 4,
        }
    }
}

/// The apiserver's own counters, held by
/// [`crate::router::RouterState::counters`] and rendered by
/// [`crate::metrics::render_state`].
///
/// Every counter is `Relaxed`: each is independent, nothing is ordered
/// against another, and a scrape reads whatever has landed. A stricter
/// ordering would buy an exactness no Prometheus scrape can observe.
#[derive(Debug, Default)]
pub struct ApiCounters {
    watch_ends: [AtomicU64; WatchEndLabel::ALL.len()],
    negotiation: [[AtomicU64; Negotiated::ALL.len()]; Direction::ALL.len()],
}

impl ApiCounters {
    /// Count one watch that stopped streaming the way `end` says.
    pub fn watch_ended(&self, end: WatchEndLabel) {
        self.watch_ends[end.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// Count one content-type decision.
    pub fn negotiated(&self, direction: Direction, served: Negotiated) {
        self.negotiation[direction.index()][served.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// Every watch-end count, in [`WatchEndLabel::ALL`] order.
    #[must_use]
    pub fn watch_ends(&self) -> [(WatchEndLabel, u64); WatchEndLabel::ALL.len()] {
        WatchEndLabel::ALL.map(|end| (end, self.watch_ends[end.index()].load(Ordering::Relaxed)))
    }

    /// Every negotiation count, `direction`-major then `served`, both in
    /// their `ALL` order — which is the order the samples render in.
    #[must_use]
    pub fn negotiations(&self) -> Vec<(Direction, Negotiated, u64)> {
        Direction::ALL
            .into_iter()
            .flat_map(|direction| {
                Negotiated::ALL.into_iter().map(move |served| {
                    (
                        direction,
                        served,
                        self.negotiation[direction.index()][served.index()].load(Ordering::Relaxed),
                    )
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use engenho_store::{Revision, WatchGone};

    use super::*;
    use crate::watch_end::WatchProgress;

    /// Every slot is reachable from `ALL` and no two labels collide — which
    /// is what makes the arrays above a complete, unambiguous series set.
    #[test]
    fn every_label_has_its_own_slot_and_its_own_name() {
        for (i, end) in WatchEndLabel::ALL.into_iter().enumerate() {
            assert_eq!(end.index(), i, "{end:?}");
        }
        for (i, served) in Negotiated::ALL.into_iter().enumerate() {
            assert_eq!(served.index(), i, "{served:?}");
        }
        for (i, direction) in Direction::ALL.into_iter().enumerate() {
            assert_eq!(direction.index(), i, "{direction:?}");
        }
        let mut names: Vec<&str> = WatchEndLabel::ALL.iter().map(|e| e.label()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), WatchEndLabel::ALL.len());
        let mut names: Vec<&str> = Negotiated::ALL.iter().map(|s| s.label()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), Negotiated::ALL.len());
    }

    /// The compaction a client pays a relist for is labelled as itself, not
    /// folded into the refusals. This is the one watch end the apiserver's
    /// own harness cannot drive over HTTP — only `engenho-store` can arm a
    /// mid-stream `CompactedTooOld` — so the decision is pinned here,
    /// through the same public `after` the router calls.
    #[test]
    fn a_mid_stream_compaction_is_labelled_compacted() {
        let progress = WatchProgress::new(Revision(10), true);
        let after = progress.after(&WatchGone::CompactedTooOld {
            requested: Revision(10),
            compacted: Revision(14),
        });
        assert_eq!(WatchEndLabel::from(&after), WatchEndLabel::Compacted);
        assert_eq!(WatchEndLabel::from(&after).label(), "compacted");
    }

    /// An overflow the client can resume past is not a compaction: it costs
    /// a re-watch, not a relist, and the two must not chart as one.
    #[test]
    fn an_overflow_past_the_client_is_labelled_progressed() {
        let mut progress = WatchProgress::new(Revision(10), true);
        progress.delivered(Revision(12));
        let after = progress.after(&WatchGone::Overflow {
            capacity: 2,
            last_seen: Revision(12),
        });
        assert_eq!(WatchEndLabel::from(&after), WatchEndLabel::Progressed);
    }

    #[test]
    fn counts_start_at_zero_and_add_only_to_their_own_slot() {
        let counters = ApiCounters::default();
        assert!(counters.watch_ends().iter().all(|(_, n)| *n == 0));
        counters.watch_ended(WatchEndLabel::Refused);
        counters.watch_ended(WatchEndLabel::Refused);
        counters.watch_ended(WatchEndLabel::Resumed);
        let ends = counters.watch_ends();
        assert_eq!(
            ends.iter()
                .filter(|(_, n)| *n > 0)
                .map(|(e, n)| (e.label(), *n))
                .collect::<Vec<_>>(),
            [("resumed", 1), ("refused", 2)]
        );
    }

    #[test]
    fn a_direction_never_counts_into_the_other() {
        let counters = ApiCounters::default();
        counters.negotiated(Direction::Request, Negotiated::Protobuf);
        counters.negotiated(Direction::Response, Negotiated::JsonFallback);
        let rows: Vec<(&str, &str, u64)> = counters
            .negotiations()
            .into_iter()
            .filter(|(_, _, n)| *n > 0)
            .map(|(d, s, n)| (d.label(), s.label(), n))
            .collect();
        assert_eq!(
            rows,
            [("request", "protobuf", 1), ("response", "json_fallback", 1),]
        );
    }
}
