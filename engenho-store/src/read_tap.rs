//! The read TAP — WHICH kinds a unit of work actually read from the store.
//!
//! [`crate::scope`] answers *whose* a store call is; this answers *what* it
//! touched. Both are out-of-band facts about the current future, and for the
//! same reason: threading an answer down every call site would work until one
//! site forgot, and a forgotten site is exactly the case the answer is wanted
//! for.
//!
//! ## The defect this closes
//!
//! A controller declares every kind its tick reads
//! (`engenho_controllers::DeclaresReads`), and its wake filter is derived
//! from that declaration and nothing else — so a kind it reads and did not
//! declare is a kind whose changes it sleeps through until the fallback tick.
//! The check on that declaration is a census that LEXES the controller's
//! source for reads written with a literal kind. That census cannot see a
//! read whose kind is computed at run time, cannot see one made through a
//! helper in another file, and cannot see one made by a library the
//! controller calls. Each of those is a real read and an invisible one.
//!
//! The tap does not read source. It records what the store was actually
//! asked for, so a computed kind is recorded as the kind it computed to.
//!
//! ## Opt-in, and free when nobody opted in
//!
//! A tap exists only for the duration of a [`recording_reads`] future. Every
//! read path calls [`record_kind`] unconditionally, and outside a recording
//! that is one failed task-local lookup: nothing is allocated, nothing is
//! locked, and no [`Gvk`] is built, because the triple is only assembled
//! inside the closure that runs when a recorder is there.
//!
//! ## An unfiltered read is `every`, never nothing
//!
//! A watch and a whole-catalog visit carry no kind to name — they hand over
//! whatever the store holds. Recording them as nothing would make a future
//! that only watches observably read NOTHING, and a "what it read is within
//! what it declared" assertion over that observation would pass without
//! having checked anything. So they are recorded as unbounded
//! ([`ObservedReads::reads_every`]), and [`ObservedReads::kinds`] then
//! answers `None` rather than a subset a caller could mistake for the whole
//! of it. This mirrors how the source census already treats a whole-catalog
//! read.
//!
//! ## A gate, not a type — and an observation, not a bound
//!
//! What comes back is what the recorded future DID read on THAT run, which
//! is not what it COULD read: a branch not taken reads nothing, so an empty
//! observation is evidence about one run and never proof that a declaration
//! is wide enough. It is strictly better evidence than the source census at
//! the same job, and strictly weaker than a type. Nothing here refuses a
//! read; the tap only watches.
//!
//! ## Task-local, therefore future-shaped
//!
//! Like [`crate::scoped`], a recording follows the FUTURE: it survives every
//! `.await`, moves across worker threads with the future, and does NOT leak
//! into a task spawned from inside it — a spawned child outlives the
//! recording, so its reads are not attributed to it.
//!
//! Recordings NEST without hiding anything: an inner recording gets its own
//! observation, and folds it into the enclosing one on the way out, so the
//! outer answer still names every kind read anywhere inside it.

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::patch_apply::Gvk;

/// What the kinds read during one [`recording_reads`] were.
///
/// Two shapes, and the second is why this is not a bare set: either every
/// read named a kind, and [`Self::kinds`] is all of them, or some read was
/// unfiltered and the set of kinds it could have handed over is not
/// enumerable — in which case [`Self::kinds`] answers `None` rather than the
/// part that happened to be named.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObservedReads {
    named: BTreeSet<Gvk>,
    every: bool,
}

impl ObservedReads {
    /// The kinds read, or `None` when an unfiltered read makes them
    /// unbounded.
    ///
    /// `Some(empty)` and `None` are different findings: the first says this
    /// run read no object at all, the second says it read whatever the store
    /// holds.
    #[must_use]
    pub fn kinds(&self) -> Option<&BTreeSet<Gvk>> {
        (!self.every).then_some(&self.named)
    }

    /// Whether a read was made that names no kind — a watch, or a visit over
    /// the whole catalog.
    #[must_use]
    pub const fn reads_every(&self) -> bool {
        self.every
    }

    /// Fold `inner` into this observation, so a nested recording hides
    /// nothing from the one around it.
    fn absorb(&mut self, inner: &Self) {
        self.every |= inner.every;
        self.named.extend(inner.named.iter().cloned());
    }
}

tokio::task_local! {
    /// Private on purpose: [`recording_reads`] is the only way to install a
    /// tap, so a tap's lifetime is exactly one future's and no read can be
    /// recorded into a set nobody is holding.
    static TAP: Arc<Mutex<ObservedReads>>;
}

/// Run `f` with every store read made inside it recorded, and answer what
/// they were alongside `f`'s own output.
///
/// The recording covers reads made through any [`crate::StoreMesh`] handle
/// reachable from `f`, however deep, because the tap is on the future rather
/// than on the handle.
pub async fn recording_reads<F: Future>(f: F) -> (F::Output, ObservedReads) {
    let tap = Arc::new(Mutex::new(ObservedReads::default()));
    let output = TAP.scope(Arc::clone(&tap), f).await;
    let observed = std::mem::take(&mut *held(&tap));
    // Back in the enclosing recording, if there is one: a nested recording
    // answers for itself AND reports up, so the outer observation is never
    // narrower than what was really read inside it.
    let _ = TAP.try_with(|outer| held(outer).absorb(&observed));
    (output, observed)
}

/// Record that a read of `(group, version, kind)` was made, if a recording
/// is in progress.
///
/// The [`Gvk`] is built inside the closure, so a read outside a recording
/// allocates nothing.
pub(crate) fn record_kind(group: &str, version: &str, kind: &str) {
    let _ = TAP.try_with(|tap| {
        held(tap).named.insert(Gvk::new(group, version, kind));
    });
}

/// Record that a read was made that names no kind — an unfiltered watch, or
/// a visit over the whole catalog.
pub(crate) fn record_every() {
    let _ = TAP.try_with(|tap| {
        held(tap).every = true;
    });
}

/// The tap's contents. A poisoned lock is not a reason to lose the
/// observation: the guarded section is one set insert, and the honest
/// recovery from a panic elsewhere is to keep recording rather than to
/// panic again here.
fn held(tap: &Mutex<ObservedReads>) -> MutexGuard<'_, ObservedReads> {
    tap.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::{Gvk, ObservedReads, record_every, record_kind, recording_reads};

    fn pod() -> Gvk {
        Gvk::new("", "v1", "Pod")
    }

    #[tokio::test]
    async fn outside_a_recording_a_read_is_not_kept_anywhere() {
        record_kind("", "v1", "Pod");
        let ((), observed) = recording_reads(async {}).await;
        assert_eq!(observed.kinds(), Some(&std::collections::BTreeSet::new()));
    }

    #[tokio::test]
    async fn an_unfiltered_read_is_unbounded_rather_than_absent() {
        let ((), observed) = recording_reads(async { record_every() }).await;
        assert!(observed.reads_every());
        assert_eq!(
            observed.kinds(),
            None,
            "an unbounded read must not answer with the part that was named"
        );
    }

    #[tokio::test]
    async fn a_nested_recording_reports_up() {
        let ((), outer) = recording_reads(async {
            let ((), inner) = recording_reads(async { record_kind("", "v1", "Pod") }).await;
            assert!(inner.kinds().is_some_and(|k| k.contains(&pod())));
        })
        .await;
        assert!(
            outer.kinds().is_some_and(|k| k.contains(&pod())),
            "the inner recording hid a read from the one around it"
        );
    }

    /// A spawned child outlives the recording that spawned it, so what it
    /// reads is not folded into an answer that had already been given.
    #[tokio::test]
    async fn a_spawned_task_is_not_recorded_into_the_recording_that_spawned_it() {
        let ((), observed) = recording_reads(async {
            tokio::spawn(async { record_kind("", "v1", "Pod") })
                .await
                .expect("the child task runs to completion");
        })
        .await;
        assert_eq!(observed, ObservedReads::default());
    }
}
