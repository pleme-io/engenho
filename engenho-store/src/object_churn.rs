//! The object-churn detector — which OBJECT a controller keeps rewriting.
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
//! ## There are TWO churn detectors in engenho, and this is the store's
//!
//! `engenho_runtime::ProposeRate` (engenho-runtime, `health.rs`) answers a
//! DIFFERENT question from a different vantage point, and the two are not
//! duplicates:
//!
//! | | this one | `engenho_runtime::ProposeRate` |
//! |---|---|---|
//! | vantage | the store, where writes ARRIVE | the runtime, which drives the ticks |
//! | keyed by | (object, controller) | controller |
//! | names | the OBJECT being rewritten | the controller only |
//! | measures | landed writes in the last [`CHURN_WINDOW`] | seconds-with-a-write out of the last `SPAN` |
//! | threshold | more than [`CHURN_BUDGET`] writes | at least `CONTINUOUS_AFTER` busy seconds |
//!
//! The runtime's is a genuine RATE — a duty cycle, busy seconds over a
//! span, which saturates at one per second and says "this controller never
//! stops". This one is a COUNT and says "THIS OBJECT is being rewritten,
//! by this controller", which is the half an operator can act on and which
//! the runtime, seeing only whether a tick wrote, structurally cannot
//! produce. Neither subsumes the other, and the thresholds differ because
//! the units do.
//!
//! They are named apart deliberately: both crates are public, engenho-runtime
//! depends on this one, and a reader holding two types called `ProposeRate`
//! across that edge has to check imports to know which detector a number
//! came from. The store's is not a rate anyway — see the next section.
//!
//! ## What a row is, exactly
//!
//! More than [`CHURN_BUDGET`] landed writes to ONE object by ONE
//! controller within the last [`CHURN_WINDOW`]. It is a COUNT IN A WINDOW
//! and it is not a proof of a sustained rate: 61 writes inside one second
//! trips it exactly as 61 spread over the minute does. That is deliberate —
//! both shapes are the same symptom, and a detector that demanded even
//! spacing would miss the per-tick burst that a fast reconcile loop
//! produces.
//!
//! ## What a row is NOT
//!
//! Not a verdict, and not a failure. A row says an object is being written
//! far more often than a settled reconciler writes it; a legitimately hot
//! object (a Lease, a status subresource under load) produces one too. It
//! is a lead: read the object's revisions and decide.
//!
//! ## Absence is not innocence — the TWO ways a write goes uncounted
//!
//! An empty `rows` must never be read as a quiet cluster, because two
//! separate things land writes that no row can carry. Both are COUNTED
//! rather than dropped, and [`ObjectChurnReport`] carries each in its own
//! field, so the report always says which kind of silence it is:
//!
//! 1. **The table was full.** It is bounded ([`CHURN_TRACKED_PAIRS`]), so a
//!    cluster can write more distinct objects than it holds.
//!    [`ObjectChurnReport::untracked_writes`] counts a landed write that
//!    found no room.
//! 2. **The write named no single object.** A [`crate::ResourceCommand::Txn`]
//!    is multi-key by construction, so it has no object to key a row by (see
//!    [`crate::WriteTarget::Many`]). Its landed writes are counted in
//!    [`ObjectChurnReport::multi_key_writes`] and appear in no row, ever.
//!
//! That is why the read returns [`ObjectChurnReport`] rather than a bare
//! `Vec` — a `Vec` can say "no rows" but has no way to say whether it
//! stopped looking or never looked.
//!
//! ## What is live, and what is not (read before quoting a row)
//!
//! Counting is live: every [`crate::StoreMesh::propose`] is classified and
//! counted, and [`crate::StoreMesh::object_churn`] reads the table.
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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::command::{ResourceOp, WriteTarget};
use crate::resource::ResourceKey;

/// How far back a row counts.
pub const CHURN_WINDOW: Duration = Duration::from_secs(60);

/// One counting bucket. [`CHURN_WINDOW`] is this many buckets wide, so the
/// window slides a bucket at a time rather than resetting: a write is
/// forgotten somewhere between [`CHURN_WINDOW`] and `CHURN_WINDOW + BUCKET`
/// after it happened.
///
/// Also the compaction interval — see [`Table::sweep_due`].
const BUCKET: Duration = Duration::from_secs(1);

/// Buckets per entry — a fixed 240 bytes of counters per tracked pair, so
/// an entry's cost does not depend on how hard it is being written.
const BUCKETS: usize = 60;

/// Landed writes to ONE object by ONE controller inside [`CHURN_WINDOW`]
/// that are NOT reported. Strictly more than this is a row — one write per
/// second, sustained for the whole window, is the last quiet value.
pub const CHURN_BUDGET: u32 = 60;

/// How many (object, controller) pairs are counted at once.
///
/// A ceiling, not a target: pairs whose window has emptied are dropped to
/// make room first, and only a table still full after that starts counting
/// [`ObjectChurnReport::untracked_writes`].
pub const CHURN_TRACKED_PAIRS: usize = 1024;

/// One object a controller is writing far more often than a settled
/// reconciler would.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectChurn {
    /// The object being rewritten — the point of the row. A row with no
    /// object names a suspect and no evidence.
    pub key: ResourceKey,
    /// The [`crate::scope`] the writing future ran in, or
    /// [`crate::UNSCOPED`] for a write made outside one.
    pub controller: &'static str,
    /// Landed writes counted in the last [`CHURN_WINDOW`].
    pub landed_writes: u32,
}

/// What the detector saw, AND the two ways it could not see.
///
/// Every landed write reaching [`ObjectChurnDetector::observe`] is
/// accounted for in exactly one of `rows`, [`Self::untracked_writes`] and
/// [`Self::multi_key_writes`] — so a report with empty `rows` and zeroes in
/// both counters is a real silence, and one with either counter set is a
/// floor. See the module docs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObjectChurnReport {
    /// The pairs over [`CHURN_BUDGET`], most-written first.
    pub rows: Vec<ObjectChurn>,
    /// Pairs being counted right now.
    pub tracked: usize,
    /// Landed writes the table had no room to count, since the process
    /// started. Non-zero means `rows` is a floor rather than the whole
    /// truth.
    pub untracked_writes: u64,
    /// Landed writes by a command that touches MORE THAN ONE object
    /// ([`crate::WriteTarget::Many`] — today only a `Txn`), since the
    /// process started.
    ///
    /// These can never be a row: there is no single object to key one by.
    /// They are counted here so that empty `rows` from a cluster whose
    /// writes are all transactional reads as "the detector cannot key
    /// these", never as "nothing is churning". One transaction counts once
    /// however many keys its branch wrote, so this is itself a floor.
    pub multi_key_writes: u64,
}

/// A sliding count of landed writes per (object, controller).
///
/// Shared by `&self`: the counters live behind one mutex that is never held
/// across an `.await`, so a write path takes it, bumps a `u32` and drops
/// it. The two miss counters are atomics and take no lock at all, so a
/// transaction never contends for the table it cannot be entered in.
#[derive(Debug, Default)]
pub struct ObjectChurnDetector {
    table: Mutex<Table>,
    /// Landed writes seen while [`CHURN_TRACKED_PAIRS`] was full.
    untracked: AtomicU64,
    /// Landed writes with no single object to key a row by.
    multi_key: AtomicU64,
}

impl ObjectChurnDetector {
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
    /// `target` then decides WHERE it counts, and the match is exhaustive
    /// with no wildcard: a landed write is either keyed to its object or
    /// counted as unkeyable, and there is no third path in which one
    /// disappears.
    ///
    /// `now` is the caller's clock read, so the window is testable without
    /// one.
    pub fn observe(
        &self,
        target: &WriteTarget,
        controller: &'static str,
        op: ResourceOp,
        now: Instant,
    ) {
        if !op.is_landed_change() {
            return;
        }
        match target {
            WriteTarget::One(key) => self.observe_one(key, controller, now),
            WriteTarget::Many => {
                self.multi_key.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Count one landed write to ONE named object.
    fn observe_one(&self, key: &ResourceKey, controller: &'static str, now: Instant) {
        let mut table = lock(&self.table);
        // The hot path — a pair already tracked — BORROWS the key. The map
        // is nested by controller precisely so this lookup needs no owned
        // tuple to compare against.
        if let Some(entry) = table
            .by_controller
            .get_mut(controller)
            .and_then(|objects| objects.get_mut(key))
        {
            entry.record(now);
            return;
        }
        // A full table compacts to make room, but at most once per
        // [`BUCKET`]: without the throttle a cluster writing new keys into
        // a full table walks all CHURN_TRACKED_PAIRS entries on EVERY
        // write, under the mutex, on the Raft write path. The cost of the
        // throttle is that a pair emptied moments ago can be held up to a
        // bucket longer, which shows up only as a slightly larger
        // `untracked_writes` — an honest count of writes not counted.
        if table.tracked >= CHURN_TRACKED_PAIRS && table.sweep_due(now) {
            table.sweep(now);
        }
        if table.tracked >= CHURN_TRACKED_PAIRS {
            drop(table);
            self.untracked.fetch_add(1, Ordering::Relaxed);
            return;
        }
        table
            .by_controller
            .entry(controller)
            .or_default()
            .insert(key.clone(), Entry::first_at(now));
        table.tracked += 1;
    }

    /// Every pair over [`CHURN_BUDGET`] as of `now`, plus what was missed.
    ///
    /// Also a compaction point: pairs whose window has emptied are dropped
    /// here, so a cluster that stops churning stops paying for the pairs
    /// that were churning.
    #[must_use]
    pub fn report(&self, now: Instant) -> ObjectChurnReport {
        let mut table = lock(&self.table);
        table.sweep(now);
        let mut rows: Vec<ObjectChurn> = table
            .by_controller
            .iter()
            .flat_map(|(controller, objects)| {
                objects
                    .iter()
                    .map(move |(key, entry)| (*controller, key, entry))
            })
            .filter(|(_, _, entry)| entry.total > CHURN_BUDGET)
            .map(|(controller, key, entry)| ObjectChurn {
                key: key.clone(),
                controller,
                landed_writes: entry.total,
            })
            .collect();
        let tracked = table.tracked;
        drop(table);
        // Loudest first, then by key so the order is total rather than
        // whatever the map's iteration happened to be.
        rows.sort_by(|a, b| {
            b.landed_writes
                .cmp(&a.landed_writes)
                .then_with(|| a.key.cmp(&b.key))
                .then_with(|| a.controller.cmp(b.controller))
        });
        ObjectChurnReport {
            rows,
            tracked,
            untracked_writes: self.untracked.load(Ordering::Relaxed),
            multi_key_writes: self.multi_key.load(Ordering::Relaxed),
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

/// The tracked pairs, nested by controller so a lookup borrows its key.
#[derive(Debug, Default)]
struct Table {
    by_controller: BTreeMap<&'static str, BTreeMap<ResourceKey, Entry>>,
    /// Pairs held right now. Maintained on insert and recomputed on a
    /// sweep, so the capacity check is O(1) rather than a walk of the map
    /// on every write.
    tracked: usize,
    /// When the last compaction ran; `None` before the first.
    last_sweep: Option<Instant>,
    /// Compactions run. Private, and read only by the test that pins the
    /// throttle — the throttle is invisible in the report by design, so
    /// without this its absence would be unfalsifiable.
    sweeps: u64,
}

impl Table {
    /// Whether a compaction is due at `now`.
    fn sweep_due(&self, now: Instant) -> bool {
        self.last_sweep
            .is_none_or(|last| now.saturating_duration_since(last) >= BUCKET)
    }

    /// Drop every pair whose window has emptied. O(`tracked`).
    fn sweep(&mut self, now: Instant) {
        self.by_controller.retain(|_, objects| {
            objects.retain(|_, entry| !entry.is_empty_at(now));
            !objects.is_empty()
        });
        self.tracked = self.by_controller.values().map(BTreeMap::len).sum();
        self.last_sweep = Some(now);
        self.sweeps = self.sweeps.saturating_add(1);
    }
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
    use super::{
        BUCKET, CHURN_BUDGET, CHURN_TRACKED_PAIRS, CHURN_WINDOW, Entry, ObjectChurnDetector, lock,
    };
    use crate::command::{ResourceOp, WriteTarget};
    use crate::resource::ResourceKey;
    use std::time::{Duration, Instant};

    fn pod(name: &str) -> ResourceKey {
        ResourceKey::namespaced("", "v1", "Pod", "default", name)
    }

    fn one(name: &str) -> WriteTarget {
        WriteTarget::One(pod(name))
    }

    /// `CHURN_BUDGET` landed writes is the last quiet value; one more is a
    /// row, and the row names the object.
    #[test]
    fn the_budget_is_the_last_quiet_value() {
        let detector = ObjectChurnDetector::new();
        let start = Instant::now();
        for i in 0..CHURN_BUDGET {
            detector.observe(
                &one("churner"),
                "ping",
                ResourceOp::Replaced,
                start + Duration::from_millis(u64::from(i) * 10),
            );
        }
        assert!(
            detector.report(start).rows.is_empty(),
            "the budget itself is not a breach"
        );

        detector.observe(&one("churner"), "ping", ResourceOp::Replaced, start);
        let report = detector.report(start);
        assert_eq!(report.rows.len(), 1);
        assert_eq!(report.rows[0].key, pod("churner"));
        assert_eq!(report.rows[0].controller, "ping");
        assert_eq!(report.rows[0].landed_writes, CHURN_BUDGET + 1);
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
        let detector = ObjectChurnDetector::new();
        let start = Instant::now();
        for op in quiet {
            for _ in 0..=CHURN_BUDGET {
                detector.observe(&one("settled"), "ping", op, start);
                detector.observe(&WriteTarget::Many, "ping", op, start);
            }
        }
        let report = detector.report(start);
        assert!(
            report.rows.is_empty(),
            "a write that changed nothing must not be counted: {:?}",
            report.rows
        );
        assert_eq!(
            report.tracked, 0,
            "and it must not even open an entry: a counter that only ever \
             holds zero still costs one of CHURN_TRACKED_PAIRS"
        );
        assert_eq!(
            report.multi_key_writes, 0,
            "a transaction that changed nothing is not an unkeyable write, \
             it is no write"
        );
    }

    /// A landed multi-key write has no object to key a row by, so it is
    /// counted APART rather than dropped. Dropping it would let a cluster
    /// whose writes are all transactional report empty rows and zero
    /// misses, which reads as a quiet cluster and is the exact shape of
    /// absence-rendered-as-a-verdict this report exists to refuse.
    #[test]
    fn a_landed_transaction_is_counted_where_no_row_can_carry_it() {
        let detector = ObjectChurnDetector::new();
        let start = Instant::now();
        for _ in 0..=CHURN_BUDGET {
            detector.observe(
                &WriteTarget::Many,
                "txn-writer",
                ResourceOp::Replaced,
                start,
            );
        }
        let report = detector.report(start);
        assert!(
            report.rows.is_empty(),
            "a transaction names no single object, so it can never be a row"
        );
        assert_eq!(report.tracked, 0, "and it opens no entry");
        assert_eq!(
            report.multi_key_writes,
            u64::from(CHURN_BUDGET) + 1,
            "but every landed one is counted, so the empty rows are not \
             read as silence"
        );
        assert_eq!(
            report.untracked_writes, 0,
            "and it is NOT folded into the full-table counter: the two \
             silences have different fixes"
        );
    }

    /// The window SLIDES: writes older than it stop counting, so a
    /// controller that churned an hour ago is not reported forever.
    #[test]
    fn writes_older_than_the_window_stop_counting() {
        let detector = ObjectChurnDetector::new();
        let start = Instant::now();
        for _ in 0..=CHURN_BUDGET {
            detector.observe(&one("churner"), "ping", ResourceOp::Replaced, start);
        }
        assert_eq!(detector.report(start).rows.len(), 1);

        let later = start + CHURN_WINDOW + Duration::from_secs(1);
        let report = detector.report(later);
        assert!(report.rows.is_empty(), "the burst has aged out");
        assert_eq!(report.tracked, 0, "and the entry was compacted away");
    }

    /// A full table says so rather than reporting a quiet cluster.
    #[test]
    fn a_full_table_counts_what_it_could_not_see() {
        let detector = ObjectChurnDetector::new();
        let start = Instant::now();
        for i in 0..CHURN_TRACKED_PAIRS {
            detector.observe(&one(&i.to_string()), "ping", ResourceOp::Replaced, start);
        }
        detector.observe(&one("one-too-many"), "ping", ResourceOp::Replaced, start);

        let report = detector.report(start);
        assert_eq!(report.tracked, CHURN_TRACKED_PAIRS);
        assert_eq!(
            report.untracked_writes, 1,
            "a write with no room is unseen, never unmade"
        );
        assert_eq!(
            report.multi_key_writes, 0,
            "and a full table is not confused with an unkeyable write"
        );
    }

    /// A full table compacts at most once per bucket. Without the throttle
    /// every new-key write into a full table walks all
    /// `CHURN_TRACKED_PAIRS` entries under the mutex, on the Raft write
    /// path — invisible in the report, which is why it is pinned here.
    #[test]
    fn a_full_table_sweeps_at_most_once_per_bucket() {
        let detector = ObjectChurnDetector::new();
        let start = Instant::now();
        for i in 0..CHURN_TRACKED_PAIRS {
            detector.observe(&one(&i.to_string()), "ping", ResourceOp::Replaced, start);
        }
        assert_eq!(lock(&detector.table).sweeps, 0, "filling it sweeps nothing");

        for i in 0..50 {
            detector.observe(
                &one(&format!("new-{i}")),
                "ping",
                ResourceOp::Replaced,
                start,
            );
        }
        assert_eq!(
            lock(&detector.table).sweeps,
            1,
            "fifty new keys in one instant is ONE compaction, not fifty"
        );

        detector.observe(&one("later"), "ping", ResourceOp::Replaced, start + BUCKET);
        assert_eq!(
            lock(&detector.table).sweeps,
            2,
            "a bucket later it is due again — the throttle delays a \
             compaction, it never cancels one"
        );
    }

    /// Two controllers writing the SAME object are two rows: the point of
    /// the detector is naming which one.
    #[test]
    fn the_same_object_written_by_two_controllers_is_two_rows() {
        let detector = ObjectChurnDetector::new();
        let start = Instant::now();
        for _ in 0..=CHURN_BUDGET {
            detector.observe(&one("shared"), "a", ResourceOp::Replaced, start);
            detector.observe(&one("shared"), "b", ResourceOp::Patched, start);
        }
        let report = detector.report(start);
        assert_eq!(report.rows.len(), 2);
        let mut names: Vec<&str> = report.rows.iter().map(|r| r.controller).collect();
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
        entry.record(start + CHURN_WINDOW);
        assert_eq!(
            entry.total, 1,
            "the reused bucket's old write left the window"
        );
    }
}
