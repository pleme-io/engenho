//! In-memory `RaftLogStorage` + `RaftStateMachine` for the
//! engenho-store Raft group.
//!
//! Same shape as engenho-revoada's InMemoryStore — sibling impl
//! that will be unified at R6.5 into a shared
//! `pleme-io/openraft-mem` crate once a third Raft-using site
//! emerges. For now, we copy + adapt to engenho-store's state
//! machine (ResourceCatalog) so engenho-store ships unblocked.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io::Cursor;
use std::ops::RangeBounds;
use std::sync::Arc;

use openraft::storage::{LogFlushed, LogState, RaftLogStorage, RaftStateMachine, Snapshot};
use openraft::{
    Entry, EntryPayload, LogId, OptionalSend, RaftLogReader, RaftSnapshotBuilder, SnapshotMeta,
    StorageError, StorageIOError, StoredMembership, Vote,
};
use tokio::sync::RwLock;

use crate::owned_task::TaskStop;
use crate::state::{ResourceCatalog, Road};
use crate::type_config::{ApplyResult, RaftNodeId, TypeConfig};
use crate::watch_backend::{
    BookmarkTickable, BookmarkTicker, WatchGone, WatchOpts, WatchStream, WatcherRegistry,
};

/// Default per-watcher buffer — same capacity the legacy broadcast
/// path used.
const WATCH_CHANNEL_CAPACITY: usize = crate::watch_backend::WATCH_CHANNEL_CAPACITY;

#[derive(Clone)]
pub struct InMemoryStore {
    inner: Arc<RwLock<Inner>>,
    /// Store-level bookmark ticker — one per store, driving the
    /// per-watcher bookmark cadence under the catalog lock. `Arc` so
    /// every clone of the store shares (and keeps alive) the single
    /// ticker; dropping the last store clone aborts it, and
    /// [`Self::quiesce_bookmarks`] aborts AND awaits it.
    bookmark_ticker: Arc<BookmarkTicker>,
    news_gate: Arc<crate::light_road::NewsGate>,
}

impl Default for InMemoryStore {
    fn default() -> Self {
        let inner = Arc::new(RwLock::new(Inner::default()));
        // The ticker holds a Weak<RwLock<Inner>> so it never keeps the
        // store alive; it exits when the last store clone drops.
        let ticker = BookmarkTicker::spawn(Arc::downgrade(&inner));
        Self {
            inner,
            bookmark_ticker: Arc::new(ticker),
            news_gate: Arc::default(),
        }
    }
}

#[derive(Default)]
struct Inner {
    vote: Option<Vote<RaftNodeId>>,
    committed: Option<LogId<RaftNodeId>>,
    log: BTreeMap<u64, Entry<TypeConfig>>,
    last_purged: Option<LogId<RaftNodeId>>,
    catalog: ResourceCatalog,
    last_applied: Option<LogId<RaftNodeId>>,
    last_membership: StoredMembership<RaftNodeId, openraft::BasicNode>,
    snapshot: Option<Snapshot<TypeConfig>>,
    snapshot_index: u64,
    /// Live watch registry — lives UNDER this catalog lock so
    /// subscription + replay-capture + live fan-out are atomic against
    /// `catalog.apply` (the crux of the gap-free / dup-free handoff).
    watchers: WatcherRegistry,
}

/// The ticker drives bookmarks under the SAME `RwLock<Inner>` the apply
/// path holds — so a bookmark + a concurrent apply can't interleave on
/// the registry. The trait is local, so this impl on the foreign
/// `tokio::sync::RwLock` is allowed by the orphan rule.
impl BookmarkTickable for RwLock<Inner> {
    async fn tick_once(&self) {
        let mut guard = self.write().await;
        let rev = guard.catalog.revision();
        let now = tokio::time::Instant::now();
        guard.watchers.tick_bookmarks(rev, now);
    }
}

impl InMemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) async fn choose_road(
        &self,
        command: crate::command::LoggedCommand,
        term: u64,
        always_kept: &std::collections::BTreeSet<engenho_types::written::LightClass>,
    ) -> Road<ApplyResult> {
        let mut guard = self.inner.write().await;
        let guard = &mut *guard;
        guard
            .catalog
            .choose_road(command, term, always_kept)
            .told(|catalog_outcome| {
                for change in catalog_outcome.changes() {
                    guard.watchers.fan_shared(change);
                }
                crate::light_road::result_of(&guard.catalog, term, &catalog_outcome)
            })
    }

    pub(crate) async fn hear(&self, news: crate::state::News) -> crate::state::Heard {
        let mut guard = self.inner.write().await;
        let hearing = guard.catalog.hear(news);
        let floor = guard.catalog.light_floor();
        guard.watchers.fan_told(&hearing.told, floor);
        hearing.answer
    }

    pub(crate) fn news_gate(&self) -> &crate::light_road::NewsGate {
        &self.news_gate
    }

    /// Stop this store's bookmark ticker and wait until it has ended, so it
    /// holds no reference to the store — see [`BookmarkTicker::quiesce`].
    ///
    /// The ticker is shared by every clone: afterwards no clone's watchers
    /// receive periodic bookmarks (live events still flow). One-way.
    pub async fn quiesce_bookmarks(&self) -> TaskStop {
        self.bookmark_ticker.quiesce().await
    }

    /// Open a resumable, gap-free watch from `opts.from`. See
    /// [`crate::watch_backend`] for the full contract.
    ///
    /// The subscription registers UNDER the catalog lock, so the replay
    /// snapshot + the live-tail attachment are one atomic act — no
    /// change committed during subscription is missed or doubled.
    ///
    /// # Errors
    ///
    /// No channel is allocated for either refusal:
    ///
    /// * [`WatchGone::AheadOfStore`] when `opts.from` is past the catalog's
    ///   current revision, judged under this lock (T3.9a).
    /// * [`WatchGone::CompactedTooOld`] when `opts.from` is below the
    ///   catalog's compaction watermark.
    pub async fn watch_from(&self, opts: WatchOpts) -> Result<WatchStream, WatchGone> {
        // ── under the catalog lock ─────────────────────────────────
        let mut guard = self.inner.write().await;
        // Reborrow the guard once so the catalog (shared) and the registry
        // (mutable) split as two fields of one `&mut Inner`. `register`
        // reads replay + boundary from the catalog, then enqueues the entire
        // replay into the channel IN REVISION ORDER before the handle is
        // reachable by `fan_change` — all under THIS lock, so the
        // replay→live handoff is atomic AND structurally ordered (no feeder
        // task, no second producer racing apply). The ring is NOT cloned;
        // only the replayed changes are.
        let inner = &mut *guard;
        inner.watchers.register(&inner.catalog, &opts)
    }

    /// Run `read` over the catalog under ONE guard and return what it
    /// returns. The only way code outside this file gets a reference to the
    /// catalog.
    ///
    /// `pub(crate)`, and it cannot be otherwise: the catalog is sealed
    /// (T3.2b), so a public signature naming it does not compile. Whatever
    /// `read` clones is all that is cloned; it runs under the lock `apply`
    /// takes, so it should filter and clone, and leave rendering to the
    /// caller after the guard drops.
    pub(crate) async fn read_catalog<R>(&self, read: impl FnOnce(&ResourceCatalog) -> R) -> R {
        read(&self.inner.read().await.catalog)
    }

    /// Forget every change up to `over`.
    pub(crate) async fn compact(&self, over: crate::revision::Revision) {
        self.inner.write().await.catalog.compact(over);
    }

    /// The current MVCC revision, read under the lock WITHOUT cloning.
    ///
    /// ── ★ WHY A SCALAR NEEDS ITS OWN METHOD ──────────────────────────────
    /// The removed `current_catalog().revision()` read one `u64` by
    /// deep-cloning the entire catalog first — every resource AND the 8192-entry
    /// watch-replay ring, whose entries each carry a full post-image and a
    /// full pre-image. Measured on rio: that made establishing a single watch
    /// cost hundreds of megabytes of memcpy, and since a watch is established
    /// under the same lock `apply` needs, it stalled writes for tens of
    /// seconds while burning ~2 cores. Flux opens dozens of watches.
    pub async fn current_revision(&self) -> crate::revision::Revision {
        self.inner.read().await.catalog.revision()
    }

    /// The newest list of members that was committed and applied here.
    pub(crate) async fn membership(&self) -> StoredMembership<RaftNodeId, openraft::BasicNode> {
        self.inner.read().await.last_membership.clone()
    }

    /// List + revision from ONE locked look at the catalog, cloning only the
    /// MATCHED items.
    ///
    /// ── ★ WHY THIS EXISTS RATHER THAN A CATALOG CLONE + `list(…)` ─────────
    /// The catalog derives `Clone` and carries `history: WatchHistory`
    /// — the watch-replay ring, 8192 entries, each holding a full resource body.
    /// Cloning the catalog to serve a LIST therefore copies the entire ring, so
    /// the cost of every read scales with the cluster's AGE and write volume
    /// rather than with the number of objects it holds.
    ///
    /// Measured 2026-09-14: rewriting ONE object, a LIST went 4.4ms → 31.8ms as
    /// the ring filled, then plateaued exactly at the 8192 cap. On rio, where
    /// the ring holds ~100KB Helm release Secrets, the same clone reached
    /// hundreds of megabytes per request: a single Secret write took 12s on a
    /// fresh daemon and 60s+ on one up for hours, against ~50 live objects.
    /// Helm times out at 30s, so Flux could not converge and wedged for 5 days.
    /// A daemon restart "fixed" it only by emptying the ring.
    ///
    /// The atomicity `list_at_revision` promises is preserved and in fact
    /// tightened: items and revision now come from ONE guard rather than from a
    /// clone taken under one.
    pub async fn list_at_revision(
        &self,
        group: &str,
        version: &str,
        kind: &str,
        namespace: Option<&str>,
    ) -> (
        Vec<(crate::resource::ResourceKey, crate::resource::ResourceValue)>,
        crate::revision::Revision,
    ) {
        self.inner
            .read()
            .await
            .catalog
            .list_at_revision(crate::resource::ListScope::new(
                group, version, kind, namespace,
            ))
    }

    /// One page + revision from ONE locked look at the catalog, cloning only
    /// the page's items — the paged sibling of [`Self::list_at_revision`],
    /// whose header carries the measurement. Every informer relist pages
    /// through here, so a page must cost its own size, not the catalog's.
    pub async fn list_page_at_revision(
        &self,
        scope: crate::resource::ListScope<'_>,
        after: Option<&crate::resource::ResourceKey>,
        limit: usize,
    ) -> crate::pagination::PageAtRevision {
        self.inner
            .read()
            .await
            .catalog
            .list_page_at_revision(scope, after, limit)
    }

    /// Direct read — used by RaftStore consumers without going
    /// through Raft (read-after-write callers use `applied_index`).
    pub async fn get_resource(
        &self,
        key: &crate::resource::ResourceKey,
    ) -> Option<crate::resource::ResourceValue> {
        self.inner.read().await.catalog.get(key).cloned()
    }

    /// Subscribe to the LIVE-TAIL watch stream (the compatibility shim
    /// over [`Self::watch_from`]). Attaches from the current revision
    /// forward with NO replay + NO bookmarks — exactly the legacy
    /// `watch_subscribe` semantics, but as a typed [`WatchStream`] that
    /// surfaces overflow as [`WatchGone::Overflow`] instead of a silent
    /// `broadcast::RecvError::Lagged`.
    ///
    /// For resumable, gap-free watches use [`Self::watch_from`].
    ///
    /// The start is read under the SAME guard the registration holds, so a
    /// rewind (a snapshot install) cannot land between the two and leave a
    /// start ahead of the store.
    ///
    /// # Errors
    ///
    /// Never: the live tail starts at the current revision, which is never
    /// ahead of the catalog nor below its compaction watermark. The
    /// `Result` matches `watch_from`'s signature.
    pub async fn watch_subscribe(&self) -> Result<WatchStream, WatchGone> {
        let mut guard = self.inner.write().await;
        let inner = &mut *guard;
        Ok(inner
            .watchers
            .register_live_tail(&inner.catalog, WATCH_CHANNEL_CAPACITY))
    }

    /// Active watch subscriber count (live registry size). Useful for
    /// telemetry + test instrumentation.
    pub async fn watch_subscriber_count(&self) -> usize {
        self.inner.read().await.watchers.len()
    }
}

// =================================================================
// RaftLogReader
// =================================================================

impl RaftLogReader<TypeConfig> for InMemoryStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<TypeConfig>>, StorageError<RaftNodeId>> {
        let guard = self.inner.read().await;
        let entries: Vec<Entry<TypeConfig>> =
            guard.log.range(range).map(|(_, e)| e.clone()).collect();
        Ok(entries)
    }
}

// =================================================================
// RaftLogStorage
// =================================================================

impl RaftLogStorage<TypeConfig> for InMemoryStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<RaftNodeId>> {
        let guard = self.inner.read().await;
        let last_purged_log_id = guard.last_purged;
        let last_log_id = guard
            .log
            .iter()
            .next_back()
            .map(|(_, e)| e.log_id)
            .or(last_purged_log_id);
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<RaftNodeId>) -> Result<(), StorageError<RaftNodeId>> {
        self.inner.write().await.vote = Some(*vote);
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<RaftNodeId>>, StorageError<RaftNodeId>> {
        Ok(self.inner.read().await.vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<RaftNodeId>>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        self.inner.write().await.committed = committed;
        Ok(())
    }

    async fn read_committed(
        &mut self,
    ) -> Result<Option<LogId<RaftNodeId>>, StorageError<RaftNodeId>> {
        Ok(self.inner.read().await.committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<RaftNodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut guard = self.inner.write().await;
        for e in entries {
            let idx = e.log_id.index;
            guard.log.insert(idx, e);
        }
        drop(guard);
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(
        &mut self,
        log_id: LogId<RaftNodeId>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        let mut guard = self.inner.write().await;
        guard.log.retain(|&idx, _| idx < log_id.index);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<RaftNodeId>) -> Result<(), StorageError<RaftNodeId>> {
        let mut guard = self.inner.write().await;
        guard.last_purged = Some(log_id);
        guard.log.retain(|&idx, _| idx > log_id.index);
        Ok(())
    }
}

// =================================================================
// Snapshot builder
// =================================================================

#[derive(Clone)]
pub struct InMemorySnapshotBuilder {
    store: InMemoryStore,
}

impl RaftSnapshotBuilder<TypeConfig> for InMemorySnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<RaftNodeId>> {
        let mut guard = self.store.inner.write().await;
        let last_applied = guard.last_applied;
        let last_membership = guard.last_membership.clone();
        let catalog_bytes = serde_json::to_vec(&guard.catalog).map_err(|e| StorageError::IO {
            source: StorageIOError::read_snapshot(None, &e),
        })?;
        guard.snapshot_index += 1;
        let snapshot_id = format!("snap-{}", guard.snapshot_index);
        let snapshot = Snapshot {
            meta: SnapshotMeta {
                last_log_id: last_applied,
                last_membership,
                snapshot_id,
            },
            snapshot: Box::new(Cursor::new(catalog_bytes)),
        };
        guard.snapshot = Some(clone_snapshot(&snapshot));
        Ok(snapshot)
    }
}

fn clone_snapshot(s: &Snapshot<TypeConfig>) -> Snapshot<TypeConfig> {
    let buf = s.snapshot.get_ref().clone();
    Snapshot {
        meta: s.meta.clone(),
        snapshot: Box::new(Cursor::new(buf)),
    }
}

// =================================================================
// RaftStateMachine
// =================================================================

impl RaftStateMachine<TypeConfig> for InMemoryStore {
    type SnapshotBuilder = InMemorySnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogId<RaftNodeId>>,
            StoredMembership<RaftNodeId, openraft::BasicNode>,
        ),
        StorageError<RaftNodeId>,
    > {
        let guard = self.inner.read().await;
        Ok((guard.last_applied, guard.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<ApplyResult>, StorageError<RaftNodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        if let Some(last) = entries.last() {
            self.news_gate.before(last.log_id.index).await;
        }
        let mut guard = self.inner.write().await;
        let mut results = Vec::new();
        for entry in entries {
            let log_id = entry.log_id;
            let (op, patch_error) = match entry.payload {
                EntryPayload::Blank => (crate::command::ResourceOp::NoOp, None),
                EntryPayload::Normal(ref logged) => {
                    let outcome =
                        guard
                            .catalog
                            .apply_logged(logged, log_id.leader_id.term, log_id.index);
                    // Fan the committed changes to live watchers WHILE
                    // STILL HOLDING the catalog lock — this closes the
                    // replay→live race window entirely (the legacy
                    // post-drop broadcast left a gap/dup window). The
                    // catalog returns every change it committed, each
                    // carrying the REAL prior object, never Null, and
                    // each the one `Arc` the history ring holds too, so
                    // the fan-out copies no object. Every change of the
                    // revision goes out, not just the first: a live
                    // watcher sees what a replaying one does. Non-blocking
                    // try_send (overflow → typed Gone, never a silent
                    // drop, never a block on a slow consumer).
                    let op = outcome.op;
                    let patch_error = outcome.patch_error.clone();
                    let floor = guard.catalog.light_floor();
                    guard.watchers.fan_told(&outcome.told, floor);
                    for change in outcome.changes() {
                        guard.watchers.fan_shared(change);
                    }
                    (op, patch_error)
                }
                EntryPayload::Membership(m) => {
                    guard.last_membership = StoredMembership::new(Some(log_id), m);
                    (crate::command::ResourceOp::NoOp, None)
                }
            };
            guard.last_applied = Some(log_id);
            results.push(ApplyResult {
                applied_index: log_id.index,
                applied_term: log_id.leader_id.term,
                op,
                revision: guard.catalog.revision().get(),
                patch_error,
            });
        }
        Ok(results)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        InMemorySnapshotBuilder {
            store: self.clone(),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<RaftNodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<RaftNodeId, openraft::BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<RaftNodeId>> {
        let bytes = snapshot.into_inner();
        let catalog: ResourceCatalog =
            serde_json::from_slice(&bytes).map_err(|e| StorageError::IO {
                source: StorageIOError::read_snapshot(Some(meta.signature()), &e),
            })?;
        let mut guard = self.inner.write().await;
        guard.catalog = catalog;
        guard.last_applied = meta.last_log_id;
        guard.last_membership = meta.last_membership.clone();
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<RaftNodeId>> {
        let guard = self.inner.read().await;
        Ok(guard.snapshot.as_ref().map(clone_snapshot))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{Reason, ResourceCommand};
    use crate::resource::ResourceKey;
    use openraft::{CommittedLeaderId, EntryPayload, LogId};

    fn put_entry(idx: u64, name: &str) -> Entry<TypeConfig> {
        let cmd = ResourceCommand::Put {
            key: ResourceKey::namespaced("", "v1", "Pod", "default", name),
            value: serde_json::json!({"spec": {"image": "v1"}}),
            expected: None,
            reason: Reason::Operator,
        };
        Entry {
            log_id: LogId {
                leader_id: CommittedLeaderId::new(1, 0),
                index: idx,
            },
            payload: EntryPayload::Normal(crate::command::LoggedCommand::proposed(cmd)),
        }
    }

    #[tokio::test]
    async fn empty_store_reports_no_log_state() {
        let mut s = InMemoryStore::new();
        let state = s.get_log_state().await.unwrap();
        assert!(state.last_log_id.is_none());
    }

    #[tokio::test]
    async fn apply_put_writes_to_catalog() {
        let mut s = InMemoryStore::new();
        let res = s.apply(vec![put_entry(1, "podinfo")]).await.unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].applied_index, 1);
        assert_eq!(res[0].op, crate::command::ResourceOp::Created);
        let key = ResourceKey::namespaced("", "v1", "Pod", "default", "podinfo");
        let (len, held) = s.read_catalog(|c| (c.len(), c.get(&key).is_some())).await;
        assert_eq!(len, 1);
        assert!(held);
    }

    #[tokio::test]
    async fn vote_round_trips() {
        let mut s = InMemoryStore::new();
        assert!(s.read_vote().await.unwrap().is_none());
        let vote = Vote::new(1, 42);
        s.save_vote(&vote).await.unwrap();
        assert_eq!(s.read_vote().await.unwrap(), Some(vote));
    }

    #[tokio::test]
    async fn snapshot_builder_serializes_catalog() {
        let mut s = InMemoryStore::new();
        s.apply(vec![put_entry(1, "podinfo")]).await.unwrap();
        let mut builder = s.get_snapshot_builder().await;
        let snap = builder.build_snapshot().await.unwrap();
        let bytes = snap.snapshot.get_ref();
        // The catalog JSON has the pod's metadata.name
        let s = std::str::from_utf8(bytes).unwrap();
        assert!(s.contains("podinfo"));
    }

    /// Apply `n` Puts at indexes `1..=n`, one revision each.
    async fn apply_puts(s: &mut InMemoryStore, n: u64) {
        for i in 1..=n {
            s.apply(vec![put_entry(i, &format!("pod-{i}"))])
                .await
                .unwrap();
        }
    }

    /// A read waits for a write, and never for another read.
    #[tokio::test]
    async fn reads_do_not_wait_for_each_other() {
        let store = InMemoryStore::new();
        let _slow = store.inner.read().await;
        let key = ResourceKey::namespaced("", "v1", "Pod", "default", "p");
        let read = async {
            store.get_resource(&key).await;
            store.list_at_revision("", "v1", "Pod", None).await;
            store.current_revision().await;
            store.read_catalog(ResourceCatalog::len).await
        };
        let read = tokio::time::timeout(std::time::Duration::from_secs(5), read).await;
        assert_eq!(read.ok(), Some(0));
    }

    /// T3.9a: the live tail reads its start under the guard its registration
    /// holds. A rewind (a snapshot install) queued on the catalog lock right
    /// behind the subscriber lands after the whole subscription, never
    /// between reading the start and attaching at it, where the start would
    /// be ahead of the rewound catalog and the live tail refused.
    #[tokio::test]
    async fn a_rewind_queued_behind_a_live_tail_cannot_split_it() {
        let mut store = InMemoryStore::new();
        apply_puts(&mut store, 5).await;
        let mut src = InMemoryStore::new();
        apply_puts(&mut src, 2).await;
        let snap = src
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();

        let held = store.inner.write().await;
        let for_tail = store.clone();
        let mut for_rewind = store.clone();
        let (tail, install) = crate::watch_backend::run_queued_behind(
            held,
            async move { for_tail.watch_subscribe().await },
            async move { for_rewind.install_snapshot(&snap.meta, snap.snapshot).await },
        )
        .await;
        install.unwrap();
        assert_eq!(
            store.current_revision().await,
            crate::revision::Revision(2),
            "precondition: the install rewound the store"
        );
        assert!(
            tail.is_ok(),
            "a live tail is never refused, whatever queues behind it: {:?}",
            tail.err()
        );
    }

    /// T2.1-store: the store's own ticker, parked mid-tick on the catalog
    /// lock with an upgraded reference, is awaited by `quiesce_bookmarks`
    /// rather than left holding the store.
    #[tokio::test]
    async fn quiesce_bookmarks_releases_a_ticker_parked_on_the_catalog_lock() {
        let store = InMemoryStore::new();
        let apply_in_progress = store.inner.write().await;
        assert!(
            crate::watch_backend::await_strong_count(&store.inner, 2).await,
            "precondition: the ticker upgraded its Weak and is parked on the lock"
        );

        assert_eq!(store.quiesce_bookmarks().await, TaskStop::Cancelled);
        assert_eq!(
            Arc::strong_count(&store.inner),
            1,
            "quiesce_bookmarks returned while the ticker still held the store"
        );
        drop(apply_in_progress);
    }
}
