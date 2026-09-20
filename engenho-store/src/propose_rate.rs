//! The propose-rate detector — which object a controller keeps rewriting.
//!
//! A controller that reconciles correctly writes an object once and then
//! finds nothing to change, so its landed writes to that object stop. A
//! controller with a comparison bug writes an equal-but-not-identical
//! object every tick: the write LANDS, a revision is consumed, a watch
//! event fires, and every watcher of that object wakes up. The controller
//! itself cannot see this — it reports the sweep as changed-nothing,
//! because its own `objects_changed` is exactly the counter the bug is in.
//!
//! The store can see it, because the store is where the writes arrive. This
//! counts the writes that LANDED, keyed by the object and by the
//! [`crate::scope`] the writing future ran in, and names the pairs over
//! budget. It is the outside view of a claim the controller makes about
//! itself, which is the only kind of view worth having of that claim.
//!
//! ## What a row is, exactly
//!
//! More than [`WINDOW_BUDGET`] landed writes to ONE object by ONE
//! controller within the last [`WINDOW`]. It is a COUNT IN A WINDOW and it
//! is not a proof of a sustained rate: 61 writes inside one second trips it
//! exactly as 61 spread over the minute does. That is deliberate — both
//! shapes are the same symptom, and a detector that demanded even spacing
//! would miss the per-tick burst that a fast reconcile loop produces.
//!
//! ## What a row is NOT
//!
//! Not a verdict, and not a failure. A row says an object is being written
//! far more often than a settled reconciler writes it; a legitimately hot
//! object (a Lease, a status subresource under load) produces one too. It
//! is a lead: read the object's revisions and decide.
//!
//! ## Absence is not innocence
//!
//! The table is bounded ([`TRACKED_PAIRS`]), so a cluster can write more
//! distinct objects than it holds. When it is full and cannot make room, a
//! landed write is COUNTED AS UNSEEN rather than dropped:
//! [`ProposeRates::untracked_writes`] carries the number, so an empty
//! `rows` with a non-zero `untracked_writes` reads as "the detector ran out
//! of room", never as "nothing is churning". That is why the read returns
//! [`ProposeRates`] rather than a bare `Vec` — a `Vec` has no way to say
//! it stopped looking.
//!
//! ## What is live, and what is not (read before quoting a row)
//!
//! Counting is live: every [`crate::StoreMesh::propose`] is classified and
//! counted, and [`crate::StoreMesh::propose_rates`] reads the table.
//!
//! ATTRIBUTION is not, yet. No controller enters a [`crate::scoped`] block
//! at the time of writing, so every row a running cluster produces today
//! names [`crate::UNSCOPED`] — correctly, since nothing claimed the write,
//! but that is the store being honest about an unwired caller and not a
//! finding about the controllers. Two pieces remain, both outside this
//! crate: each controller's tick runs inside `scoped(<name>, ..)`, and the
//! apiserver renders the rows as a metric. Until the first lands, read a
//! row as "this OBJECT is being rewritten", never as "this controller is".

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::command::ResourceOp;
use crate::resource::ResourceKey;

/// How far back a row counts.
pub const WINDOW: Duration = Duration::from_secs(60);

/// One counting bucket. [`WINDOW`] is this many buckets wide, so the window
/// slides a bucket at a time rather than resetting: a write is forgotten
/// somewhere between [`WINDOW`] and `WINDOW + BUCKET` after it happened.
const BUCKET: Duration = Duration::from_secs(1);

/// Buckets per entry — a fixed 240 bytes of counters per tracked pair, so
/// an entry's cost does not depend on how hard it is being written.
const BUCKETS: usize = 60;

/// Landed writes to ONE object by ONE controller inside [`WINDOW`] that are
/// NOT reported. Strictly more than this is a row — one write per second,
/// sustained for the whole window, is the last quiet value.
pub const WINDOW_BUDGET: u32 = 60;

/// How many (object, controller) pairs are counted at once.
///
/// A ceiling, not a target: pairs whose window has emptied are dropped to
/// make room first, and only a table still full after that starts counting
/// [`ProposeRates::untracked_writes`].
pub const TRACKED_PAIRS: usize = 1024;

/// One object a controller is writing far more often than a settled
/// reconciler would.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProposeRate {
    /// The object being rewritten — the point of the row. A rate with no
    /// object names a suspect and no evidence.
    pub key: ResourceKey,
    /// The [`crate::scope`] the writing future ran in, or
    /// [`crate::UNSCOPED`] for a write made outside one.
    pub controller: &'static str,
    /// Landed writes counted in the last [`WINDOW`].
    pub landed_writes: u32,
}

/// What the detector saw, AND what it could not see.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProposeRates {
    /// The pairs over [`WINDOW_BUDGET`], most-written first.
    pub rows: Vec<ProposeRate>,
    /// Pairs being counted right now.
    pub tracked: usize,
    /// Landed writes the table had no room to count, since the process
    /// started. Non-zero means `rows` is a floor rather than the whole
    /// truth — see the module docs.
    pub untracked_writes: u64,
}

/// A sliding count of landed writes per (object, controller).
///
/// Shared by `&self`: the counters live behind one mutex that is never held
/// across an `.await`, so a write path takes it, bumps a `u32` and drops
/// it.
#[derive(Debug, Default)]
pub struct ProposeRateDetector {
    table: Mutex<BTreeMap<(ResourceKey, &'static str), Entry>>,
    /// Landed writes seen while [`TRACKED_PAIRS`] was full.
    untracked: Mutex<u64>,
}

impl ProposeRateDetector {
    /// An empty detector.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Count one proposal's outcome.
    ///
    /// `op` decides whether it counts at all: only a landed change does
    /// (see [`ResourceOp::is_landed_change`]). A refused or unchanged write
    /// is the reconciler working, and counting it would make the detector
    /// fire on exactly the controllers it exists to exonerate.
    ///
    /// `now` is the caller's clock read, so the window is testable without
    /// one.
    pub fn observe(
        &self,
        key: &ResourceKey,
        controller: &'static str,
        op: ResourceOp,
        now: Instant,
    ) {
        if !op.is_landed_change() {
            return;
        }
        let mut table = lock(&self.table);
        if let Some(entry) = table.get_mut(&(key.clone(), controller)) {
            entry.record(now);
            return;
        }
        if table.len() >= TRACKED_PAIRS {
            table.retain(|_, entry| !entry.is_empty_at(now));
        }
        if table.len() >= TRACKED_PAIRS {
            drop(table);
            let mut untracked = lock(&self.untracked);
            *untracked = untracked.saturating_add(1);
            return;
        }
        table.insert((key.clone(), controller), Entry::first_at(now));
    }

    /// Every pair over [`WINDOW_BUDGET`] as of `now`, plus what was missed.
    ///
    /// Also the detector's only compaction point: pairs whose window has
    /// emptied are dropped here, so a cluster that stops churning stops
    /// paying for the pairs that were churning.
    #[must_use]
    pub fn rates(&self, now: Instant) -> ProposeRates {
        let mut table = lock(&self.table);
        table.retain(|_, entry| !entry.is_empty_at(now));
        let mut rows: Vec<ProposeRate> = table
            .iter()
            .filter(|(_, entry)| entry.total > WINDOW_BUDGET)
            .map(|((key, controller), entry)| ProposeRate {
                key: key.clone(),
                controller,
                landed_writes: entry.total,
            })
            .collect();
        let tracked = table.len();
        drop(table);
        // Loudest first, then by key so the order is total rather than
        // whatever the map's iteration happened to be.
        rows.sort_by(|a, b| {
            b.landed_writes
                .cmp(&a.landed_writes)
                .then_with(|| a.key.cmp(&b.key))
                .then_with(|| a.controller.cmp(b.controller))
        });
        ProposeRates {
            rows,
            tracked,
            untracked_writes: *lock(&self.untracked),
        }
    }
}

/// Take a lock, recovering a poisoned one rather than propagating the
/// panic.
///
/// These are counters. A thread that panicked while holding one can have
/// left an entry's buckets and its `total` out of step, which is worth a
/// wrong count and is not worth taking a store write path down — and the
/// alternative to recovering here is that ONE panic anywhere turns every
/// later `propose` into a panic of its own.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One pair's counters: a ring of per-second buckets and their sum.
#[derive(Debug)]
struct Entry {
    buckets: [u32; BUCKETS],
    /// Index of the bucket `head_at` names.
    head: usize,
    /// Start of the head bucket. Advances in whole [`BUCKET`]s from the
    /// entry's first write, so bucket boundaries never drift.
    head_at: Instant,
    /// Sum of `buckets`, maintained on every advance so a read is O(1).
    total: u32,
}

impl Entry {
    /// A new entry whose first write is at `now`.
    fn first_at(now: Instant) -> Self {
        let mut buckets = [0u32; BUCKETS];
        buckets[0] = 1;
        Self {
            buckets,
            head: 0,
            head_at: now,
            total: 1,
        }
    }

    /// Slide the window up to `now`, clearing the buckets that fell out.
    fn advance(&mut self, now: Instant) {
        let steps = now.saturating_duration_since(self.head_at).as_secs();
        if steps == 0 {
            return;
        }
        if steps >= BUCKETS as u64 {
            // Every bucket in the ring is older than the window. Restart the
            // alignment at `now` rather than walking a span that may not be
            // representable.
            self.buckets = [0; BUCKETS];
            self.head = 0;
            self.total = 0;
            self.head_at = now;
            return;
        }
        // `steps < BUCKETS`, so the cast is exact; `checked_add` rather than
        // `+`, which panics at the end of the monotonic clock's range.
        let whole = BUCKET.saturating_mul(steps as u32);
        self.head_at = self.head_at.checked_add(whole).unwrap_or(now);
        for _ in 0..steps {
            self.head = (self.head + 1) % BUCKETS;
            self.total = self.total.saturating_sub(self.buckets[self.head]);
            self.buckets[self.head] = 0;
        }
    }

    /// Count one landed write at `now`.
    fn record(&mut self, now: Instant) {
        self.advance(now);
        self.buckets[self.head] = self.buckets[self.head].saturating_add(1);
        self.total = self.total.saturating_add(1);
    }

    /// `true` once every write this entry held has aged out of the window.
    fn is_empty_at(&mut self, now: Instant) -> bool {
        self.advance(now);
        self.total == 0
    }
}

#[cfg(test)]
mod tests {
    use super::{Entry, ProposeRateDetector, TRACKED_PAIRS, WINDOW, WINDOW_BUDGET};
    use crate::command::ResourceOp;
    use crate::resource::ResourceKey;
    use std::time::{Duration, Instant};

    fn pod(name: &str) -> ResourceKey {
        ResourceKey::namespaced("", "v1", "Pod", "default", name)
    }

    /// `WINDOW_BUDGET` landed writes is the last quiet value; one more is a
    /// row, and the row names the object.
    #[test]
    fn the_budget_is_the_last_quiet_value() {
        let detector = ProposeRateDetector::new();
        let start = Instant::now();
        for i in 0..WINDOW_BUDGET {
            detector.observe(
                &pod("churner"),
                "ping",
                ResourceOp::Replaced,
                start + Duration::from_millis(u64::from(i) * 10),
            );
        }
        assert!(
            detector.rates(start).rows.is_empty(),
            "the budget itself is not a breach"
        );

        detector.observe(&pod("churner"), "ping", ResourceOp::Replaced, start);
        let rates = detector.rates(start);
        assert_eq!(rates.rows.len(), 1);
        assert_eq!(rates.rows[0].key, pod("churner"));
        assert_eq!(rates.rows[0].controller, "ping");
        assert_eq!(rates.rows[0].landed_writes, WINDOW_BUDGET + 1);
    }

    /// Only a LANDED change counts. An op that left the catalog
    /// byte-identical — a refusal, or the identical write T3.5 answers
    /// `Unchanged` — is the reconciler working, and counting it would make
    /// the detector fire on exactly the controllers it exists to clear.
    #[test]
    fn an_op_that_changed_nothing_is_not_counted() {
        let quiet = [
            ResourceOp::Unchanged,
            ResourceOp::NoOp,
            ResourceOp::Conflict,
            ResourceOp::PatchRejected,
            ResourceOp::ApplyConflict,
        ];
        let detector = ProposeRateDetector::new();
        let start = Instant::now();
        for op in quiet {
            for _ in 0..=WINDOW_BUDGET {
                detector.observe(&pod("settled"), "ping", op, start);
            }
        }
        let rates = detector.rates(start);
        assert!(
            rates.rows.is_empty(),
            "a write that changed nothing must not be counted: {:?}",
            rates.rows
        );
        assert_eq!(
            rates.tracked, 0,
            "and it must not even open an entry: a counter that only ever \
             holds zero still costs one of TRACKED_PAIRS"
        );
    }

    /// The window SLIDES: writes older than it stop counting, so a
    /// controller that churned an hour ago is not reported forever.
    #[test]
    fn writes_older_than_the_window_stop_counting() {
        let detector = ProposeRateDetector::new();
        let start = Instant::now();
        for _ in 0..=WINDOW_BUDGET {
            detector.observe(&pod("churner"), "ping", ResourceOp::Replaced, start);
        }
        assert_eq!(detector.rates(start).rows.len(), 1);

        let later = start + WINDOW + Duration::from_secs(1);
        let rates = detector.rates(later);
        assert!(rates.rows.is_empty(), "the burst has aged out");
        assert_eq!(rates.tracked, 0, "and the entry was compacted away");
    }

    /// A full table says so rather than reporting a quiet cluster.
    #[test]
    fn a_full_table_counts_what_it_could_not_see() {
        let detector = ProposeRateDetector::new();
        let start = Instant::now();
        for i in 0..TRACKED_PAIRS {
            detector.observe(&pod(&i.to_string()), "ping", ResourceOp::Replaced, start);
        }
        detector.observe(&pod("one-too-many"), "ping", ResourceOp::Replaced, start);

        let rates = detector.rates(start);
        assert_eq!(rates.tracked, TRACKED_PAIRS);
        assert_eq!(
            rates.untracked_writes, 1,
            "a write with no room is unseen, never unmade"
        );
    }

    /// Two controllers writing the SAME object are two rows: the point of
    /// the detector is naming which one.
    #[test]
    fn the_same_object_written_by_two_controllers_is_two_rows() {
        let detector = ProposeRateDetector::new();
        let start = Instant::now();
        for _ in 0..=WINDOW_BUDGET {
            detector.observe(&pod("shared"), "a", ResourceOp::Replaced, start);
            detector.observe(&pod("shared"), "b", ResourceOp::Patched, start);
        }
        let rates = detector.rates(start);
        assert_eq!(rates.rows.len(), 2);
        let mut names: Vec<&str> = rates.rows.iter().map(|r| r.controller).collect();
        names.sort_unstable();
        assert_eq!(names, ["a", "b"]);
    }

    /// The bucket ring is a ring: a write a full window after the entry was
    /// created lands in a cleared bucket, not on top of the first write.
    #[test]
    fn a_bucket_reused_a_window_later_is_cleared_first() {
        let start = Instant::now();
        let mut entry = Entry::first_at(start);
        assert_eq!(entry.total, 1);
        entry.record(start + WINDOW);
        assert_eq!(
            entry.total, 1,
            "the reused bucket's old write left the window"
        );
    }
}
