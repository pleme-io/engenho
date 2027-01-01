//! fjall-backed `RaftLogStorage` + `RaftStateMachine` for the
//! engenho-store Raft group — the durable sibling of
//! [`crate::store::InMemoryStore`].
//!
//! ## Destination (R6.5, item-2 durable persistence)
//!
//! engenho-store has ONE durable storage stack: a fjall keyspace
//! (LSM embedded KV) implementing openraft v2's storage traits so a
//! single-node restart is non-destructive — the Raft log, vote,
//! committed pointer, membership, AND the full
//! [`ResourceCatalog`] (resources + MVCC revision state) all survive
//! a process restart. The three previously-orphaned on-disk formats
//! (journal log / catalog-snapshot file / durable-store wrapper)
//! collapse into this single keyspace. This is the same shape
//! engenho-revoada will later reuse via `pleme-io/openraft-mem`.
//!
//! ## Keyspace layout (one keyspace per store dir)
//!
//!   * `log` partition — Raft log entries. Key = `u64` log index as
//!     8-byte BIG-ENDIAN (so fjall's lexicographic range order ==
//!     numeric index order, required by `try_get_log_entries(range)`
//!     and `get_log_state`'s "last entry"). Value =
//!     `serde_json::to_vec(&Entry<TypeConfig>)`, or for an entry that
//!     touches a sealed kind a [`crate::at_rest`] sealed record whose
//!     log id stays readable.
//!   * `meta` partition — fixed string keys → serde_json bytes:
//!     `vote`, `committed`, `last_purged`, `last_applied`,
//!     `last_membership`, `snapshot_meta`, `snapshot_data`,
//!     `snapshot_index`, `secrets_key_id`, `forms` ([`crate::on_disk`]).
//!   * `catalog` partition — the materialized state machine WITH
//!     revision state, single key `catalog` → `serde_json::to_vec(
//!     &ResourceCatalog)`, with values of a sealed kind as
//!     [`crate::at_rest`] envelopes. The catalog's hand-written Serialize
//!     already carries resources (value + VersionMeta),
//!     last_applied_term/index, current_revision + compacted_revision.
//!     The history ring is not persisted, so on load the compaction
//!     floor is set to current_revision and the stored floor is
//!     ignored (T3.3); the ring refills from the replay above it. One
//!     value = all of item-1's durable revision state. That is
//!     [`StoreShape::Image`], the default. Under [`StoreShape::Records`]
//!     the same key holds only the applied position and the revision.
//!   * `records` partition — [`StoreShape::Records`] only: one value for
//!     each object, `serde_json::to_vec(&(key, (value, meta)))`, sealed as
//!     in the image. `apply` writes the objects it changed, the head and
//!     `last_applied` in one batch, after their log entries in the same
//!     journal, so a crash leaves a state the log goes on from. A snapshot
//!     is made from the applied state when asked for and never stored.
//!
//! ## Durability discipline
//!
//!   * `append` fsyncs (`keyspace.persist(PersistMode::SyncAll)`)
//!     BEFORE calling `callback.log_io_completed(Ok(()))` — the real
//!     durability the in-memory `append`'s synchronous no-fsync path
//!     lacks.
//!   * `apply` persists the APPLIED IMAGE — the catalog blob,
//!     `last_applied` and `last_membership` — as ONE atomic, fsynced
//!     fjall batch, on a count/time cadence (see
//!     `IMAGE_CADENCE`). Watch events are fanned only after
//!     the entry is durable in the log — a watcher never observes an
//!     event that didn't survive to disk.
//!   * [`FjallStore::flush`] writes the same image through the same
//!     batch, whatever the cadence says. A clean stop calls it last, so
//!     the next boot has nothing to replay.
//!   * Both snapshot paths — `build_snapshot` and `install_snapshot` —
//!     write the snapshot AND the applied image in that same one batch,
//!     from the same catalog bytes, so the durable image is never older
//!     than the snapshot (T3.4). A purge removes log entries only up to a
//!     snapshot, so an image older than one could be left with a replay
//!     that no longer exists.
//!   * `open` checks the image it reads and loads the snapshot when it is
//!     newer than the blob, which only an image written before T3.4 can
//!     be. Every disagreement it finds is logged and counted in the
//!     store's [`ImageTripwire`] — Shadow: none of them refuses a boot.
//!   * `apply` skips an entry the image already holds, so a replay that
//!     re-offers one never applies it twice.
//!   * Every disk failure maps to a typed
//!     `StorageError::IO { source: StorageIOError::… }`. NEVER panic
//!     / unwrap on a disk error.

use std::fmt::Debug;
use std::io::Cursor;
use std::ops::RangeBounds;
use std::path::PathBuf;
use std::sync::Arc;

use openraft::storage::{LogFlushed, LogState, RaftLogStorage, RaftStateMachine, Snapshot};
use openraft::{
    Entry, EntryPayload, LogId, OptionalSend, RaftLogReader, RaftSnapshotBuilder, SnapshotMeta,
    StorageError, StorageIOError, StoredMembership, Vote,
};
use tokio::sync::RwLock;

use crate::at_rest::{EntryRefused, SealWrites, SecretSealer, is_envelope, is_sealed_kind};
use crate::command::ResourceCommand;
use crate::copies::{Records, View};
use crate::format::Format;
use crate::image_cadence::ImageCadence;
use crate::kept_history::KeptHistory;
use crate::mesh::StoreError;
use crate::on_disk::FormsUsed;
use crate::owned_task::TaskStop;
use crate::records::{HeadRefused, RecordsHead, StoreOptions, StoreShape, record_key};
use crate::resource::ResourceKey;
use crate::room::{Disk, Room, asks_for_room};
use crate::state::{ResourceCatalog, RestRecord, Road};
use crate::type_config::{ApplyResult, RaftNodeId, TypeConfig};
use crate::watch_backend::{
    BookmarkTickable, BookmarkTicker, WatchGone, WatchOpts, WatchStream, WatcherRegistry,
};

/// Watch buffer capacity — mirrors [`crate::store::InMemoryStore`].
const WATCH_CHANNEL_CAPACITY: usize = crate::watch_backend::WATCH_CHANNEL_CAPACITY;

/// fjall partition names.
const LOG_PARTITION: &str = "log";
const META_PARTITION: &str = "meta";
const CATALOG_PARTITION: &str = "catalog";
const RECORDS_PARTITION: &str = "records";

/// `meta` partition fixed keys.
const META_VOTE: &[u8] = b"vote";
const META_COMMITTED: &[u8] = b"committed";
const META_LAST_PURGED: &[u8] = b"last_purged";
const META_LAST_APPLIED: &[u8] = b"last_applied";
const META_LAST_MEMBERSHIP: &[u8] = b"last_membership";
const META_SNAPSHOT_META: &[u8] = b"snapshot_meta";
const META_SNAPSHOT_DATA: &[u8] = b"snapshot_data";
const META_SNAPSHOT_INDEX: &[u8] = b"snapshot_index";
const META_SECRETS_KEY: &[u8] = b"secrets_key_id";
const META_FORMS: &[u8] = b"forms";

/// `catalog` partition single key.
const CATALOG_KEY: &[u8] = b"catalog";

/// How many applied entries may pass before the catalog blob is rewritten.
///
/// ★ THE CATALOG BLOB IS A CACHE, NOT THE DURABILITY SOURCE. Every log entry
/// is already serialized and **fsynced into the `log` partition before it is
/// applied** (see `append`), so a crash loses nothing: openraft replays from
/// the persisted `last_applied`, and replaying a raft log is deterministic —
/// the same entries against the same starting catalog produce the same
/// resources AND the same MVCC revisions. That determinism is the whole
/// premise of a replicated state machine; it is what makes skipping this
/// write safe rather than merely cheap.
///
/// Rewriting it on EVERY apply is what made writes unusable. Measured on rio
/// 2026-09-15, on an idle box: a single ConfigMap PUT took **4.9–17.3 s** and
/// climbed across consecutive samples, while the `catalog` partition had
/// grown to **578 MB for 42 live objects** — accumulated versions of one hot
/// key that compaction could not keep ahead of. The cost is not the fsync, it
/// is serializing the whole cluster state and handing an LSM a multi-hundred-
/// kilobyte value on every write.
///
/// The consequence was not slowness. Flux's controllers renew a leader-election
/// Lease on a ~10 s deadline; a 17 s write overruns it, controller-runtime logs
/// `leader election lost` and exits by design, so kustomize-controller and
/// helm-controller crash-looped and nothing reconciled.
///
/// ★ THE INVARIANTS THAT MAKE THIS CORRECT.
///
/// 1. The catalog and `last_applied` are written **together or not at all**.
///    Persisting `last_applied` while skipping the catalog would make a
///    restart trust a catalog that is behind it; persisting the catalog
///    without `last_applied` would make the replay apply entries twice.
/// 2. The image is **never older than the snapshot**. A purge removes log
///    entries up to a snapshot, so the replay from an image older than the
///    snapshot can be purged away and the node cannot boot (T3.1 case 2).
///
/// Both hold because every path that writes the pair — `apply` and
/// [`FjallStore::flush`] through `persist_applied_image`, and both snapshot
/// paths — writes it through ONE function, `FjallStore::write_image`, as one
/// atomic fjall batch. A snapshot write lands its snapshot keys in that same
/// batch, from the same catalog bytes, with the image's `last_applied` and
/// `last_membership` taken from the snapshot's own meta. No crash between two
/// inserts can split either invariant.
///
/// Before T3.4 neither held for snapshots: `build_snapshot` wrote the snapshot
/// without the blob or `last_applied`, and `install_snapshot` wrote the pair as
/// separate inserts. Images written then are why `open` still checks both
/// (see [`ImageInconsistency`]).
///
/// `applies` and `interval` say when a write is owed; `rest_per_cost` holds it
/// back until that many times the last one's cost has passed. The image is the
/// whole state, so its cost grows with the store: at 100,000 objects one took
/// about a second and came every 64 writes, which left 61 writes a second
/// (spec/EVIDENCE.md).
const IMAGE_CADENCE: ImageCadence = ImageCadence {
    applies: 64,
    interval: std::time::Duration::from_secs(5),
    rest_per_cost: 19,
};

type RNodeId = RaftNodeId;
type RMembership = StoredMembership<RaftNodeId, openraft::BasicNode>;
type RSnapshotMeta = SnapshotMeta<RaftNodeId, openraft::BasicNode>;

/// The `gate` label the durable-image tripwire reports under: every log line
/// it writes carries it, and it is the label T0.11's
/// `engenho_would_reject_total{gate,reason}` will count it under.
pub const IMAGE_GATE: &str = "store_image";

engenho_substrate::closed_enum! {
    /// One way a durable image was found disagreeing with itself (T3.4).
    ///
    /// ★ SHADOW, NOT FATAL. Each hit is logged at WARN under [`IMAGE_GATE`] and
    /// counted in the store's [`ImageTripwire`]; none refuses a boot. A node that
    /// booted yesterday must still boot, so the check ships watching.
    /// [`Self::ReplayGap`] is the only state neither the snapshot nor the log can
    /// rebuild — the one a later release may make fatal, once a release has run
    /// with zero hits on every node.
    ///
    /// This release cannot WRITE any of them: every writer lands the image and
    /// the snapshot through one batch (see [`IMAGE_CADENCE`]). A hit means
    /// an image an earlier release wrote, or a disk that lost part of a batch.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum ImageInconsistency {
        /// The persisted snapshot is ahead of the catalog blob — what a
        /// `build_snapshot` before T3.4 left, since it wrote neither the blob nor
        /// `last_applied`. `open` boots from the snapshot instead of the blob.
        SnapshotNewerThanBlob,
        /// The snapshot's meta could not be read, or it is ahead of the blob and
        /// its data could not be read or decoded. `open` boots from the blob, as
        /// the previous release did.
        SnapshotUnreadable,
        /// The blob holds commands past the persisted `last_applied` — a split
        /// write (the catalog landed, `last_applied` did not) from the separate
        /// inserts used before one batch. The boot replay re-offers those
        /// commands; `apply` skips them.
        BlobAheadOfLastApplied,
        /// Log entries after the image's applied position were purged, so the
        /// boot replay cannot reach them and no snapshot covers them.
        ReplayGap,
        /// `apply` was handed entries the image already holds, and skipped them
        /// rather than apply them twice. One hit per entry.
        AlreadyApplied,
    }
}

impl ImageInconsistency {
    /// The `reason` label a hit is logged, and will be counted, under.
    #[must_use]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::SnapshotNewerThanBlob => "snapshot_newer_than_blob",
            Self::SnapshotUnreadable => "snapshot_unreadable",
            Self::BlobAheadOfLastApplied => "blob_ahead_of_last_applied",
            Self::ReplayGap => "replay_gap",
            Self::AlreadyApplied => "already_applied",
        }
    }
}

impl std::fmt::Display for ImageInconsistency {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.reason())
    }
}

/// How many times each [`ImageInconsistency`] was hit since the store opened.
///
/// A count, not a verdict: in Shadow the store boots and serves whatever it
/// counts. Read it with [`FjallStore::image_tripwire`], for example against a
/// copy of a node's data directory (T0.10).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImageTripwire {
    hits: std::collections::BTreeMap<ImageInconsistency, u64>,
}

impl ImageTripwire {
    /// Hits of one kind.
    #[must_use]
    pub fn count(&self, kind: ImageInconsistency) -> u64 {
        self.hits.get(&kind).copied().unwrap_or(0)
    }

    /// Hits of every kind together. Zero means the image agreed with itself.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.hits.values().sum()
    }

    fn hit(&mut self, kind: ImageInconsistency, times: u64) {
        let count = self.hits.entry(kind).or_default();
        *count = count.saturating_add(times);
    }
}

/// Count `$times` hits of `$kind` on `$tripwire` and log them at WARN under
/// the gate's labels, with the call site's own fields and message. Shadow:
/// this counts and logs, and never returns an error.
macro_rules! trip {
    ($tripwire:expr, $kind:expr, $times:expr, $($fields:tt)+) => {{
        let kind: ImageInconsistency = $kind;
        let times: u64 = $times;
        $tripwire.hit(kind, times);
        tracing::warn!(
            gate = IMAGE_GATE,
            reason = kind.reason(),
            rollout = "shadow",
            times,
            $($fields)+
        );
    }};
}

/// What one fsynced batch lands. Every variant carries the applied image —
/// the catalog blob, `last_applied` and `last_membership` — so no writer can
/// land one of the pair without the other.
enum ImageWrite<'a> {
    /// The applied state the guarded [`MaterializedState`] holds: `apply`
    /// and [`FjallStore::flush`].
    Applied,
    /// A snapshot and the image it IS: `catalog` is written as both the blob
    /// and the snapshot's data, and the image's `last_applied` and
    /// `last_membership` are the snapshot meta's own — so the image cannot be
    /// older than the snapshot, nor disagree with it.
    Snapshot {
        catalog: &'a [u8],
        meta: &'a RSnapshotMeta,
        /// The snapshot counter to persist when this write mints a snapshot
        /// (`build_snapshot`); `None` when it installs one received from the
        /// leader, which mints nothing.
        minted: Option<u64>,
    },
}

/// Why `open` could not use a snapshot newer than the blob. Diagnostic only:
/// it is logged with an [`ImageInconsistency::SnapshotUnreadable`] hit, and
/// the boot goes on from the blob.
#[derive(Debug, thiserror::Error)]
enum SnapshotUnreadable {
    #[error("read the snapshot meta: {0}")]
    Meta(StoreError),
    #[error("the snapshot meta is ahead of the blob but its data is absent")]
    DataAbsent,
    #[error("read the snapshot data: {0}")]
    Read(#[from] fjall::Error),
    #[error("decode the snapshot data: {0}")]
    Decode(#[from] serde_json::Error),
}

/// What [`FjallStore::flush`] found, and what it did about it.
///
/// On either arm the durable image — the catalog blob, `last_applied` and
/// `last_membership` — equals the applied state as of the call, so a boot
/// from this directory replays nothing that was applied before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Flushed {
    /// Nothing had been applied since the image was last written or loaded,
    /// so it already matched; nothing was written.
    AlreadyDurable {
        /// The applied position the durable image stands at.
        last_applied: Option<LogId<RNodeId>>,
    },
    /// The image was behind the applied state — those entries were waiting
    /// for the next boot to replay them. It was rewritten in one fsynced batch.
    Persisted {
        /// The applied position the durable image now stands at.
        last_applied: Option<LogId<RNodeId>>,
    },
}

/// fjall-backed durable store. Same external shape as
/// [`crate::store::InMemoryStore`] (Clone, the same four openraft
/// traits, the same watch surface). The fjall partitions are the
/// source of truth on disk; an in-RAM [`MaterializedState`] mirrors
/// the working state-machine copy for fast reads + watch.
#[derive(Clone)]
pub struct FjallStore {
    inner: Arc<FjallInner>,
    /// Store-level bookmark ticker — one per store, driving the
    /// per-watcher bookmark cadence under the catalog lock. `Arc` so
    /// every clone of the store shares (and keeps alive) the single
    /// ticker; dropping the last store clone aborts it, and
    /// [`Self::quiesce_bookmarks`] aborts AND awaits it. The difference
    /// matters here more than anywhere: a tick holds an upgraded
    /// `Arc<FjallInner>`, and `FjallInner` owns the data-directory lock.
    bookmark_ticker: Arc<BookmarkTicker>,
}

/// The on-disk handles + the in-RAM working copy.
struct FjallInner {
    /// Exclusive claim on the data directory, held for as long as this store
    /// is open.
    ///
    /// ── ★ DO NOT DROP THIS EARLY, AND DO NOT `_`-PREFIX IT ─────────────
    /// Its Drop releases the directory. fjall does not lock its own
    /// directory (2.11.2 depends on no locking crate and has no
    /// already-open error), so while this is held is exactly the window in
    /// which a second opener is refused. A store was destroyed on
    /// 2026-09-01 by two processes opening one directory: it went
    /// `Poisoned`, then `Storage(Unrecoverable)`, and never opened again.
    /// See `crate::data_dir_lock`.
    _dir_lock: crate::data_dir_lock::DataDirLock,
    disk: Disk,
    keyspace: fjall::Keyspace,
    #[cfg(any(test, feature = "test-support"))]
    full: std::sync::atomic::AtomicBool,
    log: fjall::PartitionHandle,
    meta: fjall::PartitionHandle,
    catalog: fjall::PartitionHandle,
    /// `Some` when this store keeps one record for each object.
    records: Option<fjall::PartitionHandle>,
    history: KeptHistory,
    sealer: SecretSealer,
    forms: std::sync::Mutex<FormsUsed>,
    news_gate: crate::light_road::NewsGate,
    /// In-RAM mirror of the state machine — hydrated on open,
    /// kept in lockstep with the disk partitions under one lock.
    state: RwLock<MaterializedState>,
}

/// The ticker drives bookmarks under the SAME `RwLock<MaterializedState>`
/// the apply path holds — so a bookmark + a concurrent apply can't
/// interleave on the registry. The trait is local, so this impl on the
/// foreign `tokio::sync::RwLock` is allowed by the orphan rule.
impl BookmarkTickable for FjallInner {
    async fn tick_once(&self) {
        let mut state = self.state.write().await;
        let rev = state.catalog.revision();
        let now = tokio::time::Instant::now();
        state.watchers.tick_bookmarks(rev, now);
    }
}

/// In-RAM working copy of the durable state. Mirrors `Inner` from
/// the in-memory store — the cached vote/committed/etc let reads
/// skip a disk round-trip; the catalog carries the live history ring.
#[derive(Default)]
struct MaterializedState {
    vote: Option<Vote<RNodeId>>,
    committed: Option<LogId<RNodeId>>,
    last_purged: Option<LogId<RNodeId>>,
    catalog: ResourceCatalog,
    last_applied: Option<LogId<RNodeId>>,
    last_membership: RMembership,
    snapshot_index: u64,
    /// Live watch registry — lives UNDER this catalog lock so
    /// subscription + replay-capture + live fan-out are atomic against
    /// `catalog.apply`. The crux of the gap-free / dup-free handoff,
    /// identical to the in-memory store.
    watchers: WatcherRegistry,
    /// Applied entries since the catalog blob was last written to disk.
    /// See [`IMAGE_CADENCE`].
    applies_since_catalog_persist: usize,
    /// When the catalog blob was last written. `None` == never this process,
    /// which forces the first apply to persist — so a node that takes one
    /// write and then idles still lands its state.
    last_catalog_persist: Option<std::time::Instant>,
    last_image_cost: std::time::Duration,
    /// An `apply` changed this state and did not land its records.
    records_behind: bool,
    /// Every way the durable image was found disagreeing with itself — at
    /// `open`, and by `apply` skipping entries the image already held.
    tripwire: ImageTripwire,
}

impl MaterializedState {
    /// Whether `entry`'s effect is already in this image, so applying it
    /// again would apply it twice (T3.4).
    ///
    /// Two positions say so, and everything at or below either is held:
    /// entries apply strictly in log order. `last_applied` covers every entry
    /// kind. The catalog's own `last_applied_index` covers commands even when
    /// the persisted `last_applied` lags the blob it was written with, the
    /// split write [`ImageInconsistency::BlobAheadOfLastApplied`] names. It
    /// moves only on a command, and no command has index 0 (openraft's first
    /// entry is the initial membership), so 0 there means "none".
    fn holds(&self, entry: &Entry<TypeConfig>) -> bool {
        let index = entry.log_id.index;
        self.last_applied
            .is_some_and(|applied| index <= applied.index)
            || (matches!(entry.payload, EntryPayload::Normal(_))
                && (1..=self.catalog.last_applied_index).contains(&index))
    }

    /// The durable image now equals this state: nothing is pending for
    /// [`FjallStore::flush`] or the cadence in `apply`.
    fn mark_image_written(&mut self) {
        self.applies_since_catalog_persist = 0;
        self.last_catalog_persist = Some(std::time::Instant::now());
    }

    /// T3.4: if the persisted snapshot is ahead of the image the blob and
    /// `last_applied` describe, hydrate from the snapshot instead.
    ///
    /// The snapshot's data is the whole catalog at its position, and its meta
    /// names that position and the membership there, so loading it is
    /// exactly having applied up to it. The boot replay goes on from there,
    /// over entries a purge never removed: openraft purges only up to a
    /// snapshot. The blob on disk is then behind this state, so the image is
    /// marked unwritten and the next `apply` or [`FjallStore::flush`] lands it.
    ///
    /// Read leniently. A snapshot `open` cannot use is a counted hit, and the
    /// boot goes on from the blob, as the previous release's did.
    fn adopt_newer_snapshot(&mut self, meta: &fjall::PartitionHandle, sealer: &SecretSealer) {
        match read_snapshot_newer_than(meta, self.last_applied, sealer) {
            Ok(None) => {}
            Ok(Some((snapshot, catalog))) => {
                trip!(
                    self.tripwire,
                    ImageInconsistency::SnapshotNewerThanBlob,
                    1,
                    image = ?self.last_applied,
                    snapshot = ?snapshot.last_log_id,
                    "the snapshot is newer than the catalog blob; booting from the snapshot"
                );
                self.catalog = catalog;
                self.last_applied = snapshot.last_log_id;
                self.last_membership = snapshot.last_membership;
                self.applies_since_catalog_persist = 1;
            }
            Err(error) => trip!(
                self.tripwire,
                ImageInconsistency::SnapshotUnreadable,
                1,
                %error,
                image = ?self.last_applied,
                "the snapshot cannot be used; booting from the catalog blob"
            ),
        }
    }

    /// T3.4: count the two ways the image `open` settled on can still
    /// disagree with the log. Neither refuses the boot (Shadow).
    fn check_replay(&mut self) {
        let applied = self.last_applied.map(|l| l.index);
        let in_catalog = self.catalog.last_applied_index;
        if in_catalog > 0 && applied.is_none_or(|a| in_catalog > a) {
            trip!(
                self.tripwire,
                ImageInconsistency::BlobAheadOfLastApplied,
                1,
                last_applied = ?applied,
                catalog_applied = in_catalog,
                "the catalog blob holds commands past the persisted last_applied; \
                 the replay will skip them"
            );
        }
        if let Some(purged) = self.last_purged
            && applied.is_none_or(|a| purged.index > a)
        {
            trip!(
                self.tripwire,
                ImageInconsistency::ReplayGap,
                1,
                last_applied = ?applied,
                last_purged = purged.index,
                "log entries after the image were purged and no snapshot covers them; \
                 the replay cannot rebuild this state"
            );
        }
    }
}

/// The persisted snapshot and its decoded catalog, when it is ahead of
/// `image_at`. `Ok(None)` when there is no snapshot, or it is not ahead.
fn read_snapshot_newer_than(
    meta: &fjall::PartitionHandle,
    image_at: Option<LogId<RNodeId>>,
    sealer: &SecretSealer,
) -> Result<Option<(RSnapshotMeta, ResourceCatalog)>, SnapshotUnreadable> {
    let Some(snapshot) = meta_get_json::<RSnapshotMeta>(meta, META_SNAPSHOT_META)
        .map_err(SnapshotUnreadable::Meta)?
    else {
        return Ok(None);
    };
    if snapshot.last_log_id <= image_at {
        return Ok(None);
    }
    let data = meta
        .get(META_SNAPSHOT_DATA)?
        .ok_or(SnapshotUnreadable::DataAbsent)?;
    let mut catalog: ResourceCatalog = serde_json::from_slice(&data)?;
    catalog.open_sealed(sealer);
    Ok(Some((snapshot, catalog)))
}

fn load_sealer(
    path: &std::path::Path,
    writes: SealWrites,
    keyspace: &fjall::Keyspace,
    meta: &fjall::PartitionHandle,
) -> Result<SecretSealer, StoreError> {
    let pinned = meta_get_json::<String>(meta, META_SECRETS_KEY)?
        .map(|text| {
            crate::at_rest::parse_key_id(&text).ok_or_else(|| {
                StoreError::Fatal(format!("the recorded secrets key id {text:?} is malformed"))
            })
        })
        .transpose()?;
    let sealer = SecretSealer::load(path, writes, pinned);
    if let Some(id) = sealer.pin_to_record() {
        let bytes = serde_json::to_vec(&id.to_string())
            .map_err(|e| StoreError::Fatal(format!("encode the secrets key id: {e}")))?;
        meta.insert(META_SECRETS_KEY, bytes)
            .and_then(|()| keyspace.persist(fjall::PersistMode::SyncAll))
            .map_err(|e| StoreError::Fatal(format!("record the secrets key id: {e}")))?;
    }
    Ok(sealer)
}

fn refuse_unreadable_tail(
    log: &fjall::PartitionHandle,
    sealer: &SecretSealer,
    last_applied: Option<u64>,
) -> Result<(), StoreError> {
    let from = last_applied.map_or(0, |index| index.saturating_add(1));
    for kv in log.range(from.to_be_bytes()..) {
        let (key, value) = kv.map_err(|e| StoreError::Fatal(format!("read the log: {e}")))?;
        if let Some(fault) = sealer.entry_fault(&value) {
            return Err(StoreError::SecretUnreadable {
                subject: format!("the replay's log entry {}", be_bytes_to_u64(&key)),
                fault,
            });
        }
    }
    Ok(())
}

// ── error mapping helpers ─────────────────────────────────────────
// Every fjall failure becomes a typed StorageError::IO. The verb
// (read/write logs/vote/state_machine/snapshot) is chosen by call
// site so operators see WHERE the disk failed.

fn io_to_anyerror(e: &(impl std::error::Error + 'static)) -> std::io::Error {
    std::io::Error::other(e.to_string())
}

fn write_logs_err(e: &(impl std::error::Error + 'static)) -> StorageError<RNodeId> {
    StorageError::IO {
        source: StorageIOError::write_logs(&io_to_anyerror(e)),
    }
}

fn read_logs_err(e: &(impl std::error::Error + 'static)) -> StorageError<RNodeId> {
    StorageError::IO {
        source: StorageIOError::read_logs(&io_to_anyerror(e)),
    }
}

fn write_vote_err(e: &(impl std::error::Error + 'static)) -> StorageError<RNodeId> {
    StorageError::IO {
        source: StorageIOError::write_vote(&io_to_anyerror(e)),
    }
}

fn write_sm_err(e: &(impl std::error::Error + 'static)) -> StorageError<RNodeId> {
    StorageError::IO {
        source: StorageIOError::write_state_machine(&io_to_anyerror(e)),
    }
}

fn write_snapshot_err(
    sig: Option<openraft::storage::SnapshotSignature<RNodeId>>,
    e: &(impl std::error::Error + 'static),
) -> StorageError<RNodeId> {
    StorageError::IO {
        source: StorageIOError::write_snapshot(sig, &io_to_anyerror(e)),
    }
}

fn read_snapshot_err(
    sig: Option<openraft::storage::SnapshotSignature<RNodeId>>,
    e: &(impl std::error::Error + 'static),
) -> StorageError<RNodeId> {
    StorageError::IO {
        source: StorageIOError::read_snapshot(sig, &io_to_anyerror(e)),
    }
}

pub(crate) struct ReleaseWitness(std::sync::Weak<FjallInner>);

impl ReleaseWitness {
    pub(crate) async fn released(&self, within: std::time::Duration) -> bool {
        let deadline = tokio::time::Instant::now() + within;
        while self.0.strong_count() > 0 {
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        true
    }
}

type WriteFailed = Box<dyn std::error::Error + Send + Sync>;

fn open_records(keyspace: &fjall::Keyspace) -> Result<fjall::PartitionHandle, StoreError> {
    keyspace
        .open_partition(RECORDS_PARTITION, fjall::PartitionCreateOptions::default())
        .map_err(|e| StoreError::Fatal(format!("open partition {RECORDS_PARTITION}: {e}")))
}

fn read_records(records: &fjall::PartitionHandle) -> Result<Vec<RestRecord>, StoreError> {
    records
        .iter()
        .map(|kv| {
            let (key, bytes) =
                kv.map_err(|e| StoreError::Fatal(format!("read the records: {e}")))?;
            serde_json::from_slice(&bytes).map_err(|e| {
                StoreError::Fatal(format!(
                    "decode the record {:?}: {e}",
                    String::from_utf8_lossy(&key)
                ))
            })
        })
        .collect()
}

/// The snapshot the records are: the applied state, named by its position.
/// openraft reads only the meta of a snapshot it asks to have built; the one
/// it sends is read by `get_current_snapshot`.
fn snapshot_of_records(state: &MaterializedState) -> RSnapshotMeta {
    SnapshotMeta {
        last_log_id: state.last_applied,
        last_membership: state.last_membership.clone(),
        snapshot_id: state
            .last_applied
            .map_or_else(|| "records".into(), |at| format!("records-{at}")),
    }
}

impl FjallInner {
    /// Bring what `open` found on disk to the form and seals it was asked for.
    fn settle(
        &self,
        state: &mut MaterializedState,
        found: Option<StoreShape>,
        stale_seals: &[ResourceKey],
    ) -> Result<(), StoreError> {
        let failed = |e: WriteFailed| StoreError::Fatal(format!("convert the store: {e}"));
        match (&self.records, found) {
            (Some(records), None | Some(StoreShape::Image))
                if found.is_some() || state.last_applied.is_some() =>
            {
                self.write_records(
                    records,
                    &state.catalog,
                    state.last_applied,
                    &state.last_membership,
                )
                .map_err(failed)?;
                state.mark_image_written();
                tracing::info!(objects = state.catalog.len(), "the store now keeps records");
            }
            (Some(records), Some(StoreShape::Records)) if self.sealer.write_fault().is_none() => {
                self.write_keys(records, state, stale_seals)
                    .map_err(failed)?;
            }
            (None, Some(StoreShape::Records)) => {
                self.write_image_over_records(state).map_err(failed)?;
                state.mark_image_written();
                tracing::info!(
                    objects = state.catalog.len(),
                    "the store now keeps an image"
                );
            }
            _ => {}
        }
        Ok(())
    }

    fn put_head(
        &self,
        batch: &mut fjall::Batch,
        catalog: &ResourceCatalog,
        last_applied: Option<LogId<RNodeId>>,
    ) -> Result<(), serde_json::Error> {
        let head = RecordsHead::new(
            catalog.last_applied_term,
            catalog.last_applied_index,
            catalog.revision(),
            catalog.kept_numbers(),
        );
        batch.insert(&self.catalog, CATALOG_KEY, serde_json::to_vec(&head)?);
        batch.insert(
            &self.meta,
            META_LAST_APPLIED,
            serde_json::to_vec(&last_applied)?,
        );
        Ok(())
    }

    /// Land what one `apply` changed. Not flushed to the device: each entry it
    /// came from was, earlier in the same journal, and a journal is recovered
    /// as a prefix, so what a crash takes the log gives back.
    fn persist_changes(
        &self,
        records: &fjall::PartitionHandle,
        state: &MaterializedState,
        changed: &std::collections::BTreeSet<ResourceKey>,
        changes: &[Arc<crate::revision::Change>],
        membership_changed: bool,
    ) -> Result<(), StorageError<RNodeId>> {
        let mut batch = self
            .keyspace
            .batch()
            .durability(Some(fjall::PersistMode::Buffer));
        for key in changed {
            match state
                .catalog
                .record(key, &self.sealer)
                .map_err(|e| write_sm_err(&e))?
            {
                Some(record) => batch.insert(records, record_key(key), record),
                None => batch.remove(records, record_key(key)),
            }
        }
        self.history
            .add(&mut batch, changes, &state.catalog, &self.sealer)
            .map_err(|e| write_sm_err(&e))?;
        self.put_head(&mut batch, &state.catalog, state.last_applied)
            .map_err(|e| write_sm_err(&e))?;
        if membership_changed {
            batch.insert(
                &self.meta,
                META_LAST_MEMBERSHIP,
                serde_json::to_vec(&state.last_membership).map_err(|e| write_sm_err(&e))?,
            );
        }
        batch.commit().map_err(|e| write_sm_err(&e))
    }

    fn write_keys(
        &self,
        records: &fjall::PartitionHandle,
        state: &MaterializedState,
        keys: &[ResourceKey],
    ) -> Result<(), WriteFailed> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut batch = self
            .keyspace
            .batch()
            .durability(Some(fjall::PersistMode::SyncAll));
        for key in keys {
            if let Some(record) = state.catalog.record(key, &self.sealer)? {
                batch.insert(records, record_key(key), record);
            }
        }
        Ok(batch.commit()?)
    }

    /// Make the records exactly `catalog`, in one batch flushed to the device.
    fn write_records(
        &self,
        records: &fjall::PartitionHandle,
        catalog: &ResourceCatalog,
        last_applied: Option<LogId<RNodeId>>,
        last_membership: &RMembership,
    ) -> Result<(), WriteFailed> {
        let mut batch = self
            .keyspace
            .batch()
            .durability(Some(fjall::PersistMode::SyncAll));
        let kept: std::collections::BTreeSet<_> = catalog.keys().map(record_key).collect();
        for key in records.keys() {
            let key = key?;
            if !kept.contains(key.as_ref()) {
                batch.remove(records, key);
            }
        }
        for key in catalog.keys() {
            if let Some(record) = catalog.record(key, &self.sealer)? {
                batch.insert(records, record_key(key), record);
            }
        }
        self.history.begin_again(&mut batch, catalog)?;
        self.put_head(&mut batch, catalog, last_applied)?;
        batch.insert(
            &self.meta,
            META_LAST_MEMBERSHIP,
            serde_json::to_vec(last_membership)?,
        );
        batch.remove(&self.meta, META_SNAPSHOT_META);
        batch.remove(&self.meta, META_SNAPSHOT_DATA);
        Ok(batch.commit()?)
    }

    /// The way back: the image, the snapshot it is, and no record, in one batch.
    fn write_image_over_records(&self, state: &mut MaterializedState) -> Result<(), WriteFailed> {
        let records = open_records(&self.keyspace)?;
        let image = state.catalog.to_rest_bytes(&self.sealer)?;
        let mut batch = self
            .keyspace
            .batch()
            .durability(Some(fjall::PersistMode::SyncAll));
        for key in records.keys() {
            batch.remove(&records, key?);
        }
        if state.last_applied.is_some() {
            let minted = state.snapshot_index + 1;
            let meta = SnapshotMeta {
                last_log_id: state.last_applied,
                last_membership: state.last_membership.clone(),
                snapshot_id: format!("snap-{minted}"),
            };
            batch.insert(&self.meta, META_SNAPSHOT_META, serde_json::to_vec(&meta)?);
            batch.insert(&self.meta, META_SNAPSHOT_DATA, image.as_slice());
            batch.insert(
                &self.meta,
                META_SNAPSHOT_INDEX,
                serde_json::to_vec(&minted)?,
            );
            state.snapshot_index = minted;
        }
        batch.insert(&self.catalog, CATALOG_KEY, image);
        Ok(batch.commit()?)
    }
}

impl FjallStore {
    pub(crate) fn release_witness(&self) -> ReleaseWitness {
        ReleaseWitness(Arc::downgrade(&self.inner))
    }

    /// Open or create the keyspace at `path`, open all partitions,
    /// then hydrate the in-RAM [`MaterializedState`] from the
    /// persisted `catalog` + `meta` partitions.
    ///
    /// openraft drives recovery itself once `Raft::new` calls
    /// `read_vote` / `get_log_state` / `applied_state` — it sees the
    /// persisted log + applied position + vote and resumes WITHOUT
    /// re-initializing. Callers MUST gate `initialize` on
    /// [`Self::is_initialized`] (see `StoreMesh::initialize_if_fresh`).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Fatal`] if the keyspace / partitions
    /// can't be opened or a persisted value can't be deserialized.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::open_with(path, SealWrites::default())
    }

    /// [`Self::open`] with an explicit write policy for sealed kinds and form
    /// for the applied state. A store kept in the other form is converted, in
    /// one batch, before it is served.
    ///
    /// # Errors
    ///
    /// As [`Self::open`], and [`StoreError::SecretUnreadable`] when the entries
    /// a boot must replay are sealed under a key this node cannot use. Nothing
    /// is written or lost; the boot succeeds once the key is restored.
    pub fn open_with(
        path: impl Into<PathBuf>,
        options: impl Into<StoreOptions>,
    ) -> Result<Self, StoreError> {
        let path = path.into();
        // ── ★ TAKE THE DIRECTORY BEFORE READING A BYTE OF IT ──────────────
        // fjall will happily open a directory a live process is already
        // writing, and the result is an unrecoverable store rather than an
        // error (measured 2026-09-01). The apiserver's port bind used to be
        // the de-facto single-instance guard, but it happens AFTER the store
        // is opened and seeded — far too late. Lock first, so a second opener
        // fails with a typed conflict instead of corrupting the first.
        //
        // The lock is `<path>.lock` — derived from the store's OWN path, so its
        // identity is the store's identity. Locking the parent directory
        // instead makes every store under a shared parent contend for one
        // lock, which is a false conflict (caught by this crate's own tests).
        let dir_lock = crate::data_dir_lock::DataDirLock::acquire(&path)
            .map_err(|e| StoreError::Fatal(e.to_string()))?;
        Self::open_held(path, options.into(), dir_lock)
    }

    /// Whether the store at `path` can be read. A store another process holds
    /// is an error, never damage.
    ///
    /// # Errors
    ///
    /// The directory is held, or a sealed entry needs a key this node lacks.
    pub(crate) fn open_unless_damaged(
        path: &std::path::Path,
        options: StoreOptions,
    ) -> Result<Result<Self, String>, StoreError> {
        let dir_lock = crate::data_dir_lock::DataDirLock::acquire(path)
            .map_err(|e| StoreError::Fatal(e.to_string()))?;
        let open = || Self::open_held(path.to_path_buf(), options, dir_lock);
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(open)) {
            Ok(Ok(store)) => Ok(Ok(store)),
            Ok(Err(StoreError::Fatal(why))) => Ok(Err(why)),
            Ok(Err(other)) => Err(other),
            Err(_) => Ok(Err("reading it panicked".into())),
        }
    }

    fn open_held(
        path: PathBuf,
        StoreOptions {
            writes,
            shape,
            room,
            history,
        }: StoreOptions,
        dir_lock: crate::data_dir_lock::DataDirLock,
    ) -> Result<Self, StoreError> {
        let keyspace = fjall::Config::new(&path)
            .open()
            .map_err(|e| StoreError::Fatal(format!("fjall open {}: {e}", path.display())))?;
        let log = keyspace
            .open_partition(LOG_PARTITION, fjall::PartitionCreateOptions::default())
            .map_err(|e| StoreError::Fatal(format!("open partition {LOG_PARTITION}: {e}")))?;
        let meta = keyspace
            .open_partition(META_PARTITION, fjall::PartitionCreateOptions::default())
            .map_err(|e| StoreError::Fatal(format!("open partition {META_PARTITION}: {e}")))?;
        let catalog = keyspace
            .open_partition(CATALOG_PARTITION, fjall::PartitionCreateOptions::default())
            .map_err(|e| StoreError::Fatal(format!("open partition {CATALOG_PARTITION}: {e}")))?;
        let forms: FormsUsed = meta_get_json(&meta, META_FORMS)?.unwrap_or_default();
        let purged = meta_get_json::<LogId<RNodeId>>(&meta, META_LAST_PURGED)?;
        if let Some(form) = forms.beyond(Format::NEWEST, purged.map(|at| at.index)) {
            return Err(StoreError::Newer {
                by: forms.by(),
                holds: format!(
                    "{form} in its log, and this one reads up to {}",
                    Format::NEWEST
                ),
            });
        }
        let sealer = load_sealer(&path, writes, &keyspace, &meta)?;

        // ── hydrate the in-RAM working copy from disk ──────────────
        let mut state = MaterializedState::default();
        let mut found = None;
        let mut stale_seals = Vec::new();
        if let Some(bytes) = catalog
            .get(CATALOG_KEY)
            .map_err(|e| StoreError::Fatal(format!("read catalog: {e}")))?
        {
            if let Some(head) = RecordsHead::read(&bytes).map_err(|e| match e {
                HeadRefused::Unknown(shape) => StoreError::Newer {
                    by: forms.by(),
                    holds: format!("the shape {shape:?}, which this one does not know"),
                },
                HeadRefused::Decode(_) => StoreError::Fatal(e.to_string()),
            })? {
                found = Some(StoreShape::Records);
                let stored = read_records(&open_records(&keyspace)?)?;
                stale_seals = stored
                    .iter()
                    .filter(|(key, (value, _))| {
                        is_sealed_kind(key) && is_envelope(value) != sealer.seals()
                    })
                    .map(|(key, _)| key.clone())
                    .collect();
                state.catalog = ResourceCatalog::at_rest(
                    stored,
                    head.last_applied_term,
                    head.last_applied_index,
                    head.current_revision,
                    head.numbers,
                );
            } else {
                found = Some(StoreShape::Image);
                state.catalog = serde_json::from_slice(&bytes)
                    .map_err(|e| StoreError::Fatal(format!("decode catalog: {e}")))?;
            }
            state.catalog.open_sealed(&sealer);
        }
        state.vote = meta_get_json(&meta, META_VOTE)?;
        state.committed = meta_get_json(&meta, META_COMMITTED)?;
        state.last_purged = meta_get_json(&meta, META_LAST_PURGED)?;
        state.last_applied = meta_get_json(&meta, META_LAST_APPLIED)?;
        if let Some(m) = meta_get_json::<RMembership>(&meta, META_LAST_MEMBERSHIP)? {
            state.last_membership = m;
        }
        state.snapshot_index = meta_get_json(&meta, META_SNAPSHOT_INDEX)?.unwrap_or(0);
        // ── T3.4: the image must not be older than the snapshot ──────
        // Only an image written before T3.4 can be; boot it from the
        // snapshot, then count whatever still disagrees. Nothing here adds a
        // way for `open` to fail.
        state.adopt_newer_snapshot(&meta, &sealer);
        state.check_replay();
        refuse_unreadable_tail(
            &log,
            &sealer,
            state.last_applied.map(|applied| applied.index),
        )?;

        let records = match shape {
            StoreShape::Records => Some(open_records(&keyspace)?),
            StoreShape::Image => None,
        };
        let history = KeptHistory::open(&keyspace, history)
            .map_err(|e| StoreError::Fatal(format!("open the history: {e}")))?;
        if records.is_some()
            && found == Some(StoreShape::Records)
            && let Some(recalled) = history
                .recall(&keyspace, state.catalog.revision(), &sealer)
                .map_err(|e| StoreError::Fatal(format!("read the history: {e}")))?
        {
            state.catalog.recall(recalled);
        }
        let mut inner = FjallInner {
            _dir_lock: dir_lock,
            disk: Disk::new(&path, room),
            keyspace,
            #[cfg(any(test, feature = "test-support"))]
            full: std::sync::atomic::AtomicBool::new(false),
            log,
            meta,
            catalog,
            records,
            history,
            sealer,
            forms: std::sync::Mutex::new(forms),
            news_gate: crate::light_road::NewsGate::default(),
            state: RwLock::new(MaterializedState::default()),
        };
        inner.settle(&mut state, found, &stale_seals)?;
        inner.state = RwLock::new(state);
        let inner = Arc::new(inner);
        // The ticker holds a Weak<FjallInner> so it never keeps the
        // store alive; it exits when the last store clone drops.
        let ticker = BookmarkTicker::spawn(Arc::downgrade(&inner));
        Ok(Self {
            inner,
            bookmark_ticker: Arc::new(ticker),
        })
    }

    /// `true` if the store already holds Raft state — a vote was
    /// persisted OR a command was applied. On a restart this returns
    /// `true`, so the caller must NOT call `initialize` again (which
    /// errors on an already-initialized cluster).
    ///
    /// # Errors
    ///
    /// This is a pure in-RAM read; it never fails. The `Result` is
    /// kept for symmetry with the openraft storage surface + future
    /// disk-backed variants.
    /// A leader that stopped starts as a follower. Raft would go on leading
    /// with whatever the disk still held.
    pub(crate) async fn no_longer_leads(&self) {
        if let Some(vote) = &mut self.inner.state.write().await.vote {
            vote.committed = false;
        }
    }

    /// The newest list of members that was committed and applied here.
    pub(crate) async fn membership(&self) -> RMembership {
        self.inner.state.read().await.last_membership.clone()
    }

    /// From now on no write reaches this store's disk.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn fill_disk(&self) {
        self.inner
            .full
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) async fn last_applied(&self) -> Option<LogId<RNodeId>> {
        self.inner.state.read().await.last_applied
    }

    pub async fn is_initialized(&self) -> bool {
        let s = self.inner.state.read().await;
        s.vote.is_some() || s.last_applied.is_some()
    }

    pub(crate) async fn choose_road(
        &self,
        command: crate::command::LoggedCommand,
        term: u64,
        always_kept: &std::collections::BTreeSet<engenho_types::written::LightClass>,
    ) -> Road<ApplyResult> {
        let mut guard = self.inner.state.write().await;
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
        let mut guard = self.inner.state.write().await;
        let hearing = guard.catalog.hear(news);
        let floor = guard.catalog.light_floor();
        guard.watchers.fan_told(&hearing.told, floor);
        hearing.answer
    }

    pub(crate) fn news_gate(&self) -> &crate::light_road::NewsGate {
        &self.inner.news_gate
    }

    /// How this store stands on its disk, read now.
    pub(crate) fn room(&self) -> Room {
        self.inner.disk.room()
    }

    /// What refuses this write: it touches a sealed kind this store cannot
    /// seal now or a sealed value it cannot open, or it asks for room there is
    /// not.
    pub(crate) async fn write_refusal(&self, cmd: &ResourceCommand) -> Option<StoreError> {
        let unreadable = |key: &ResourceKey, fault| StoreError::SecretUnreadable {
            subject: key.label(),
            fault,
        };
        if let Some(fault) = self.inner.sealer.write_fault()
            && let Some(key) = cmd.keys().into_iter().find(|key| is_sealed_kind(key))
        {
            return Some(unreadable(key, fault));
        }
        let room = self.room();
        let state = self.inner.state.read().await;
        if let Some((key, fault)) = state.catalog.unreadable_touched_by(cmd) {
            return Some(unreadable(key, fault));
        }
        match room {
            Room::Full { free } if asks_for_room(cmd, |key| state.catalog.get(key)) => {
                Some(StoreError::Full { free })
            }
            _ => None,
        }
    }

    /// How many times each [`ImageInconsistency`] was hit since this store
    /// opened — at `open`, and by `apply` skipping entries the image already
    /// held. Zero in total means the image agreed with itself.
    pub async fn image_tripwire(&self) -> ImageTripwire {
        self.inner.state.read().await.tripwire.clone()
    }

    /// Run `read` over the materialized catalog under ONE guard. Durable
    /// sibling of [`crate::store::InMemoryStore::read_catalog`], whose
    /// header says why it is `pub(crate)` and what `read` should do.
    pub(crate) async fn read_catalog<R>(&self, read: impl FnOnce(&ResourceCatalog) -> R) -> R {
        read(&self.inner.state.read().await.catalog)
    }

    /// Stop this store's bookmark ticker and wait until it has ended, so it
    /// holds no reference to the store — see [`BookmarkTicker::quiesce`].
    ///
    /// For this backend that includes the data-directory lock: after
    /// `quiesce_bookmarks`, dropping the last store clone releases the
    /// directory at once, even if the ticker was parked mid-tick. The
    /// ticker is shared by every clone; afterwards no clone's watchers
    /// receive periodic bookmarks (live events still flow). One-way.
    pub async fn quiesce_bookmarks(&self) -> TaskStop {
        self.bookmark_ticker.quiesce().await
    }

    /// The current MVCC revision, read under the lock WITHOUT cloning.
    ///
    /// Durable sibling of [`crate::store::InMemoryStore::current_revision`];
    /// that method's header carries the measurement. Short version: reading
    /// this scalar through the removed `current_catalog()` deep-cloned the
    /// whole catalog and its 8192-entry replay ring, which is what made
    /// establishing a watch stall every concurrent write.
    pub async fn current_revision(&self) -> crate::revision::Revision {
        self.inner.state.read().await.catalog.revision()
    }

    /// List + revision from ONE locked look, cloning only the MATCHED items.
    ///
    /// The durable sibling of [`crate::store::InMemoryStore::list_at_revision`];
    /// that method's header carries the measurement and the reasoning. Short
    /// version: cloning the whole catalog to serve a LIST also
    /// clones its 8192-entry watch-replay ring, making every read cost scale
    /// with cluster age instead of object count.
    pub async fn list_at_revision(
        &self,
        group: &str,
        version: &str,
        kind: &str,
        namespace: Option<&str>,
    ) -> (
        Vec<(ResourceKey, crate::resource::ResourceValue)>,
        crate::revision::Revision,
    ) {
        self.inner
            .state
            .read()
            .await
            .catalog
            .list_at_revision(crate::resource::ListScope::new(
                group, version, kind, namespace,
            ))
    }

    /// One page + revision from ONE locked look, cloning only the page's
    /// items. Durable sibling of
    /// [`crate::store::InMemoryStore::list_page_at_revision`].
    pub async fn list_page_at_revision(
        &self,
        scope: crate::resource::ListScope<'_>,
        after: Option<&ResourceKey>,
        limit: usize,
    ) -> crate::pagination::PageAtRevision {
        self.inner
            .state
            .read()
            .await
            .catalog
            .list_page_at_revision(scope, after, limit)
    }

    /// Direct catalog read by typed key (skips Raft — the local
    /// replica has the data once apply has caught up).
    pub async fn get_resource(&self, key: &ResourceKey) -> Option<crate::resource::ResourceValue> {
        self.inner.state.read().await.catalog.get(key).cloned()
    }

    /// Open a resumable, gap-free watch from `opts.from`. Same contract
    /// + same single implementation as
    /// [`crate::store::InMemoryStore::watch_from`] — registration under
    /// the catalog lock makes the replay→live handoff atomic. For Fjall,
    /// live events are only fanned AFTER the apply's fsync returns
    /// (durable-before-observable), preserving "a watcher never sees an
    /// event that didn't survive to disk."
    ///
    /// # Errors
    ///
    /// No channel is allocated for either refusal:
    ///
    /// * [`WatchGone::AheadOfStore`] when `opts.from` is past the current
    ///   revision, judged under this lock (T3.9a).
    /// * [`WatchGone::CompactedTooOld`] when `opts.from` is below the
    ///   compaction watermark.
    pub async fn watch_from(&self, opts: WatchOpts) -> Result<WatchStream, WatchGone> {
        // Registration enqueues the replay IN REVISION ORDER before the
        // handle is reachable by `fan_change` — all under THIS lock, so
        // the replay→live handoff is atomic AND structurally ordered (no
        // feeder task, no second producer racing apply).
        let mut guard = self.inner.state.write().await;
        let state = &mut *guard;
        state.watchers.register(&state.catalog, &opts)
    }

    /// Subscribe to the LIVE-TAIL watch stream (compatibility shim over
    /// [`Self::watch_from`]) — attaches from the current revision
    /// forward with NO replay + NO bookmarks, surfacing overflow as a
    /// typed [`WatchGone::Overflow`] instead of a silent
    /// `broadcast::RecvError::Lagged`.
    ///
    /// The start is read under the SAME guard the registration holds, so a
    /// rewind (a snapshot install) cannot land between the two and leave a
    /// start ahead of the store.
    ///
    /// # Errors
    ///
    /// Never: the live tail starts at the current revision. The `Result`
    /// matches `watch_from`.
    pub async fn watch_subscribe(&self) -> Result<WatchStream, WatchGone> {
        let mut guard = self.inner.state.write().await;
        let state = &mut *guard;
        Ok(state
            .watchers
            .register_live_tail(&state.catalog, WATCH_CHANNEL_CAPACITY))
    }

    /// Active watch subscriber count (live registry size).
    pub async fn watch_subscriber_count(&self) -> usize {
        self.inner.state.read().await.watchers.len()
    }

    /// Persist (fsync) the keyspace. Helper centralizing the verb so
    /// every durable write goes through one place.
    fn persist(
        &self,
        map: impl Fn(&fjall::Error) -> StorageError<RNodeId>,
    ) -> Result<(), StorageError<RNodeId>> {
        self.inner
            .keyspace
            .persist(fjall::PersistMode::SyncAll)
            .map_err(|e| map(&e))
    }

    fn purge_span(
        &self,
        last_purged: Option<LogId<RNodeId>>,
        upto: u64,
    ) -> Result<std::ops::RangeInclusive<u64>, StorageError<RNodeId>> {
        let first = match last_purged {
            Some(purged) => purged.index.saturating_add(1),
            None => match self
                .inner
                .log
                .first_key_value()
                .map_err(|e| read_logs_err(&e))?
            {
                Some((key, _)) => be_bytes_to_u64(&key),
                None => upto.saturating_add(1),
            },
        };
        Ok(first..=upto)
    }

    /// Durably write a batch of log entries: serialize each, insert
    /// under its big-endian index key, then fsync ONCE. Shared by the
    /// openraft `append` trait method (which acks the flush callback
    /// after this returns) and unit tests (which can't construct the
    /// crate-private `LogFlushed`).
    pub(crate) fn append_entries_durable(
        &self,
        entries: impl IntoIterator<Item = Entry<TypeConfig>>,
    ) -> Result<(), StorageError<RNodeId>> {
        #[cfg(any(test, feature = "test-support"))]
        if self.inner.full.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(write_logs_err(&std::io::Error::from(
                std::io::ErrorKind::StorageFull,
            )));
        }
        let entries: Vec<_> = entries.into_iter().collect();
        self.say_forms(&entries)?;
        for e in entries {
            let idx = e.log_id.index;
            let bytes = self
                .inner
                .sealer
                .encode_entry(&e)
                .map_err(|e| write_logs_err(&e))?;
            self.inner
                .log
                .insert(idx.to_be_bytes(), bytes)
                .map_err(|e| write_logs_err(&e))?;
        }
        self.persist(write_logs_err)
    }

    /// What this member holds now, to be read while writes go on. The lock is
    /// held for a moment, or as long as one image takes to make.
    pub(crate) async fn view(&self) -> Result<View, StoreError> {
        let state = self.inner.state.read().await;
        let records = match &self.inner.records {
            Some(_) if state.records_behind => {
                return Err(StoreError::Fatal(
                    "the disk does not hold what was applied; the next write settles it".into(),
                ));
            }
            Some(records) => Records::OnDisk(records.snapshot()),
            None => Records::Image(
                state
                    .catalog
                    .to_rest_bytes(&self.inner.sealer)
                    .map_err(|e| StoreError::Fatal(e.to_string()))?,
            ),
        };
        let at = state.last_applied.unwrap_or_default();
        Ok(View {
            term: at.leader_id.term,
            index: at.index,
            revision: state.catalog.revision(),
            secrets_key: self.inner.sealer.sealing_key().map(|key| key.to_string()),
            records,
        })
    }

    /// Before the entries, in the same journal: no entry is on the disk that
    /// the disk does not name.
    fn say_forms(&self, entries: &[Entry<TypeConfig>]) -> Result<(), StorageError<RNodeId>> {
        let mut forms = self
            .inner
            .forms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if forms.add(entries) {
            let bytes = serde_json::to_vec(&*forms).map_err(|e| write_logs_err(&e))?;
            self.inner
                .meta
                .insert(META_FORMS, bytes)
                .map_err(|e| write_logs_err(&e))?;
        }
        Ok(())
    }

    /// Bring the durable image up to the applied state, so the next boot
    /// replays nothing that was applied before this call.
    ///
    /// `apply` batches the image write (see `IMAGE_CADENCE`), so
    /// between writes the image lags the applied state by 63 apply calls or
    /// 5 s, or longer when the image is dear to write. That is correct — the log holds those entries and a boot
    /// replays them — but it means every stop leaves a replay behind, and a
    /// replay is exactly what makes rolling back across a change to apply
    /// semantics unsafe. A clean stop calls this after the writers are gone
    /// and leaves nothing to replay.
    ///
    /// Writes the same triple `apply` writes, through the same single batch
    /// (`persist_applied_image`), under the same state lock — so it
    /// never interleaves with an apply and never splits the pair.
    ///
    /// Not covered: an apply that runs AFTER this returns. openraft's
    /// state-machine worker is not joined by `Raft::shutdown`, so an entry it
    /// applies late is batched as usual — durable through the log, replayed
    /// on the next boot, never lost.
    ///
    /// # Errors
    ///
    /// A typed [`StorageError`] if the batch cannot be serialized, written or
    /// fsynced. The in-RAM copy stays marked unwritten, so a retry writes
    /// again, and the log still holds every applied entry.
    pub async fn flush(&self) -> Result<Flushed, StorageError<RNodeId>> {
        let mut state = self.inner.state.write().await;
        if self.inner.records.is_some() {
            self.persist(write_sm_err)?;
        }
        if state.applies_since_catalog_persist == 0 {
            return Ok(Flushed::AlreadyDurable {
                last_applied: state.last_applied,
            });
        }
        self.persist_applied_image(&mut state)?;
        Ok(Flushed::Persisted {
            last_applied: state.last_applied,
        })
    }

    /// Write the APPLIED IMAGE — the catalog blob, `last_applied` and
    /// `last_membership`, everything `applied_state` and a reopen answer from
    /// — as ONE atomic fjall batch fsynced with `SyncAll`, then mark the
    /// in-RAM copy written.
    ///
    /// The apply side of [`Self::write_image`]: `apply` and [`Self::flush`].
    ///
    /// The caller holds the state lock and passes the guarded state, so the
    /// image written is exactly the applied state no apply can race.
    fn persist_applied_image(
        &self,
        state: &mut MaterializedState,
    ) -> Result<(), StorageError<RNodeId>> {
        let started = std::time::Instant::now();
        self.write_image(state, &ImageWrite::Applied, |e| {
            write_sm_err(&io_to_anyerror_dyn(e))
        })?;
        state.last_image_cost = started.elapsed();
        Ok(())
    }

    /// ★ THE ONE WRITER OF THE DURABLE IMAGE — `apply`, [`Self::flush`],
    /// `build_snapshot` and `install_snapshot` all land it here, as ONE
    /// atomic fjall batch fsynced with `SyncAll`, then mark the in-RAM copy
    /// written.
    ///
    /// Separate inserts followed by one fsync are not atomic: a crash between
    /// them can journal the catalog without `last_applied` (the next boot
    /// replays entries onto a catalog that already holds them) or the
    /// snapshot without the image (the next boot trusts an image older than
    /// a snapshot the log was purged to). One batch per write, and every
    /// [`ImageWrite`] carrying the whole image, make both splits
    /// unrepresentable for every writer in this file.
    ///
    /// The caller holds the state lock across this call, so no apply and no
    /// flush interleaves with it. For [`ImageWrite::Snapshot`] the caller
    /// updates the in-RAM catalog after it returns, if the snapshot is not
    /// already the in-RAM state.
    fn write_image(
        &self,
        state: &mut MaterializedState,
        write: &ImageWrite<'_>,
        map: impl Fn(&dyn std::error::Error) -> StorageError<RNodeId>,
    ) -> Result<(), StorageError<RNodeId>> {
        let applied_catalog;
        let (catalog, last_applied, last_membership) = match write {
            ImageWrite::Applied => {
                applied_catalog = state
                    .catalog
                    .to_rest_bytes(&self.inner.sealer)
                    .map_err(|e| map(&e))?;
                (
                    applied_catalog.as_slice(),
                    serde_json::to_vec(&state.last_applied).map_err(|e| map(&e))?,
                    serde_json::to_vec(&state.last_membership).map_err(|e| map(&e))?,
                )
            }
            ImageWrite::Snapshot { catalog, meta, .. } => (
                *catalog,
                serde_json::to_vec(&meta.last_log_id).map_err(|e| map(&e))?,
                serde_json::to_vec(&meta.last_membership).map_err(|e| map(&e))?,
            ),
        };
        let mut batch = self
            .inner
            .keyspace
            .batch()
            .durability(Some(fjall::PersistMode::SyncAll));
        batch.insert(&self.inner.catalog, CATALOG_KEY, catalog);
        batch.insert(&self.inner.meta, META_LAST_APPLIED, last_applied);
        batch.insert(&self.inner.meta, META_LAST_MEMBERSHIP, last_membership);
        if let ImageWrite::Snapshot {
            catalog,
            meta,
            minted,
        } = write
        {
            batch.insert(&self.inner.meta, META_SNAPSHOT_DATA, *catalog);
            batch.insert(
                &self.inner.meta,
                META_SNAPSHOT_META,
                serde_json::to_vec(meta).map_err(|e| map(&e))?,
            );
            if let Some(index) = minted {
                batch.insert(
                    &self.inner.meta,
                    META_SNAPSHOT_INDEX,
                    serde_json::to_vec(index).map_err(|e| map(&e))?,
                );
            }
        }
        batch.commit().map_err(|e| map(&e))?;
        state.mark_image_written();
        Ok(())
    }
}

/// Read + deserialize a JSON value from the `meta` partition.
fn meta_get_json<T: serde::de::DeserializeOwned>(
    meta: &fjall::PartitionHandle,
    key: &[u8],
) -> Result<Option<T>, StoreError> {
    match meta.get(key).map_err(|e| {
        StoreError::Fatal(format!("read meta {}: {e}", String::from_utf8_lossy(key)))
    })? {
        Some(bytes) => {
            let v = serde_json::from_slice(&bytes).map_err(|e| {
                StoreError::Fatal(format!("decode meta {}: {e}", String::from_utf8_lossy(key)))
            })?;
            Ok(Some(v))
        }
        None => Ok(None),
    }
}

/// Write a JSON value into the `meta` partition (no fsync — caller
/// batches the `persist`).
fn meta_put_json<T: serde::Serialize>(
    meta: &fjall::PartitionHandle,
    key: &[u8],
    value: &T,
    map: impl Fn(&dyn std::error::Error) -> StorageError<RNodeId>,
) -> Result<(), StorageError<RNodeId>> {
    let bytes = serde_json::to_vec(value).map_err(|e| map(&e))?;
    meta.insert(key, bytes).map_err(|e| map(&e))
}

// =================================================================
// RaftLogReader
// =================================================================

impl RaftLogReader<TypeConfig> for FjallStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<TypeConfig>>, StorageError<RNodeId>> {
        // Translate the u64 range into a byte-key range over the
        // big-endian-encoded log partition.
        let byte_range = u64_range_to_be_bytes(&range);
        let mut entries = Vec::new();
        for kv in self.inner.log.range(byte_range) {
            let (_, v) = kv.map_err(|e| read_logs_err(&e))?;
            let entry = self
                .inner
                .sealer
                .decode_entry(&v)
                .map_err(|e| read_logs_err(&e))?;
            entries.push(entry);
        }
        Ok(entries)
    }
}

// =================================================================
// RaftLogStorage
// =================================================================

impl RaftLogStorage<TypeConfig> for FjallStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<RNodeId>> {
        let last_purged_log_id = { self.inner.state.read().await.last_purged };
        // Last log id = the entry under the highest key in the log
        // partition, or last_purged if the log is empty.
        let last_in_log = self
            .inner
            .log
            .last_key_value()
            .map_err(|e| read_logs_err(&e))?;
        let last_log_id = match last_in_log {
            Some((_, v)) => {
                let entry = self
                    .inner
                    .sealer
                    .decode_entry(&v)
                    .map_err(|e| read_logs_err(&e))?;
                Some(entry.log_id)
            }
            None => last_purged_log_id,
        };
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<RNodeId>) -> Result<(), StorageError<RNodeId>> {
        #[cfg(any(test, feature = "test-support"))]
        if self.inner.full.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(write_vote_err(&std::io::Error::from(
                std::io::ErrorKind::StorageFull,
            )));
        }
        meta_put_json(&self.inner.meta, META_VOTE, vote, |e| {
            write_vote_err(&io_to_anyerror_dyn(e))
        })?;
        self.persist(write_vote_err)?;
        self.inner.state.write().await.vote = Some(*vote);
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<RNodeId>>, StorageError<RNodeId>> {
        Ok(self.inner.state.read().await.vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<RNodeId>>,
    ) -> Result<(), StorageError<RNodeId>> {
        meta_put_json(&self.inner.meta, META_COMMITTED, &committed, |e| {
            write_sm_err(&io_to_anyerror_dyn(e))
        })?;
        self.persist(write_sm_err)?;
        self.inner.state.write().await.committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<RNodeId>>, StorageError<RNodeId>> {
        Ok(self.inner.state.read().await.committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<RNodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        // REAL durability: serialize + insert + fsync the log BEFORE
        // acking the flush callback.
        self.append_entries_durable(entries)?;
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<RNodeId>) -> Result<(), StorageError<RNodeId>> {
        // Remove all entries with idx >= log_id.index.
        let from = log_id.index.to_be_bytes();
        let keys: Vec<Vec<u8>> = collect_keys_in_range(&self.inner.log, from..)?;
        for k in keys {
            self.inner.log.remove(k).map_err(|e| write_logs_err(&e))?;
        }
        self.persist(write_logs_err)
    }

    async fn purge(&mut self, log_id: LogId<RNodeId>) -> Result<(), StorageError<RNodeId>> {
        let last_purged = self.inner.state.read().await.last_purged;
        let span = self.purge_span(last_purged, log_id.index)?;
        let mut batch = self
            .inner
            .keyspace
            .batch()
            .durability(Some(fjall::PersistMode::SyncAll));
        for index in span {
            batch.remove(&self.inner.log, index.to_be_bytes());
        }
        batch.insert(
            &self.inner.meta,
            META_LAST_PURGED,
            serde_json::to_vec(&Some(log_id)).map_err(|e| write_logs_err(&e))?,
        );
        batch.commit().map_err(|e| write_logs_err(&e))?;
        self.inner.state.write().await.last_purged = Some(log_id);
        Ok(())
    }
}

/// Translate a `RangeBounds<u64>` into a `RangeBounds<[u8; 8]>` over
/// big-endian keys. We materialize a concrete `(Bound, Bound)` so
/// the lifetime is owned (fjall's `range` keeps the bounds).
fn u64_range_to_be_bytes<RB: RangeBounds<u64>>(
    range: &RB,
) -> (std::ops::Bound<[u8; 8]>, std::ops::Bound<[u8; 8]>) {
    use std::ops::Bound;
    let lo = match range.start_bound() {
        Bound::Included(n) => Bound::Included(n.to_be_bytes()),
        Bound::Excluded(n) => Bound::Excluded(n.to_be_bytes()),
        Bound::Unbounded => Bound::Unbounded,
    };
    let hi = match range.end_bound() {
        Bound::Included(n) => Bound::Included(n.to_be_bytes()),
        Bound::Excluded(n) => Bound::Excluded(n.to_be_bytes()),
        Bound::Unbounded => Bound::Unbounded,
    };
    (lo, hi)
}

fn collect_keys_in_range(
    log: &fjall::PartitionHandle,
    from: impl RangeBounds<[u8; 8]>,
) -> Result<Vec<Vec<u8>>, StorageError<RNodeId>> {
    let mut keys = Vec::new();
    for kv in log.range(from) {
        let (k, _) = kv.map_err(|e| write_logs_err(&e))?;
        keys.push(k.to_vec());
    }
    Ok(keys)
}

/// Decode a big-endian 8-byte log key into its `u64` index.
fn be_bytes_to_u64(bytes: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = bytes.len().min(8);
    buf[8 - n..].copy_from_slice(&bytes[..n]);
    u64::from_be_bytes(buf)
}

/// Bridge a `&dyn std::error::Error` through the `&io::Error`-typed
/// error mappers (which take `impl Error + 'static`).
fn io_to_anyerror_dyn(e: &dyn std::error::Error) -> std::io::Error {
    std::io::Error::other(e.to_string())
}

// =================================================================
// Snapshot builder
// =================================================================

#[derive(Clone)]
pub struct FjallSnapshotBuilder {
    store: FjallStore,
}

impl RaftSnapshotBuilder<TypeConfig> for FjallSnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<RNodeId>> {
        // Held across the write: the snapshot is exactly the applied state,
        // and no apply or flush lands between reading it and writing it.
        let mut state = self.store.inner.state.write().await;
        if self.store.inner.records.is_some() {
            return Ok(Snapshot {
                meta: snapshot_of_records(&state),
                snapshot: Box::new(Cursor::new(Vec::new())),
            });
        }
        // Byte-identical to InMemorySnapshotBuilder: serde_json over
        // the materialized catalog (carries the full revision state).
        let catalog_bytes =
            serde_json::to_vec(&state.catalog).map_err(|e| write_snapshot_err(None, &e))?;
        let rest_bytes = state
            .catalog
            .to_rest_bytes(&self.store.inner.sealer)
            .map_err(|e| write_snapshot_err(None, &e))?;
        let snapshot_index = state.snapshot_index + 1;
        let snapshot_id = format!("snap-{snapshot_index}");
        let meta = SnapshotMeta {
            last_log_id: state.last_applied,
            last_membership: state.last_membership.clone(),
            snapshot_id,
        };

        // T3.4: the snapshot, its bumped counter AND the applied image it is,
        // in one batch — so get_current_snapshot serves it after a restart,
        // and the image a restart boots from is never older than it.
        let signature = meta.signature();
        self.store.write_image(
            &mut state,
            &ImageWrite::Snapshot {
                catalog: &rest_bytes,
                meta: &meta,
                minted: Some(snapshot_index),
            },
            |e| write_snapshot_err(Some(signature.clone()), &io_to_anyerror_dyn(e)),
        )?;
        state.snapshot_index = snapshot_index;

        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(catalog_bytes)),
        })
    }
}

// =================================================================
// RaftStateMachine
// =================================================================

impl RaftStateMachine<TypeConfig> for FjallStore {
    type SnapshotBuilder = FjallSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<RNodeId>>, RMembership), StorageError<RNodeId>> {
        let state = self.inner.state.read().await;
        Ok((state.last_applied, state.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<ApplyResult>, StorageError<RNodeId>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        if let Some(last) = entries.last() {
            self.inner.news_gate.before(last.log_id.index).await;
        }
        let mut state = self.inner.state.write().await;
        let mut results = Vec::new();
        // Buffer the committed changes; we fan them to watchers AFTER
        // the fsync (durable-before-observable) but BEFORE dropping the
        // lock (so the replay→live handoff stays atomic).
        let mut committed: Vec<std::sync::Arc<crate::revision::Change>> = Vec::new();
        // Track whether last_membership changed so we persist it.
        let mut membership_changed = false;
        // Indexes skipped because the image already held them (T3.4).
        let mut skipped: Vec<u64> = Vec::new();

        let records_were_behind = std::mem::replace(&mut state.records_behind, true);
        let mut reshaped = false;
        let mut lost = false;
        let mut kept: std::collections::BTreeSet<ResourceKey> = std::collections::BTreeSet::new();
        let mut written: Vec<Arc<crate::revision::Change>> = Vec::new();

        for entry in entries {
            let log_id = entry.log_id;
            // ★ A REPLAY IS IDEMPOTENT. An entry the image already holds is
            // never applied again: a second apply of a Put renumbers the
            // object's resourceVersion, and every later revision with it.
            // openraft never offers one in steady state; a boot replay does
            // when the persisted `last_applied` lags the blob it was written
            // with (see `MaterializedState::holds`). No revision is consumed
            // and no event is fanned; the position still advances, since the
            // entry IS applied.
            if state.holds(&entry) {
                skipped.push(log_id.index);
                state.last_applied = state.last_applied.max(Some(log_id));
                results.push(ApplyResult {
                    applied_index: log_id.index,
                    applied_term: log_id.leader_id.term,
                    op: crate::command::ResourceOp::NoOp,
                    revision: state.catalog.revision().get(),
                    patch_error: None,
                });
                continue;
            }
            if let EntryPayload::Normal(ref logged) = entry.payload
                && logged.command().is_sealed_placeholder()
            {
                return Err(write_sm_err(&EntryRefused::Placeholder {
                    index: log_id.index,
                }));
            }
            let (op, patch_error) = match entry.payload {
                EntryPayload::Blank => (crate::command::ResourceOp::NoOp, None),
                EntryPayload::Normal(ref logged) => {
                    let outcome =
                        state
                            .catalog
                            .apply_logged(logged, log_id.leader_id.term, log_id.index);
                    let op = outcome.op;
                    let patch_error = outcome.patch_error.clone();
                    reshaped |= outcome.reshaped;
                    lost |= outcome.told.lost;
                    if self.inner.records.is_some() {
                        kept.extend(outcome.changes().map(|change| change.key.clone()));
                        written.extend(outcome.changes().cloned());
                        kept.extend(outcome.laid.iter().cloned());
                    }
                    committed.extend(outcome.told.changes.iter().cloned());
                    // Every change the entry committed, first and the rest:
                    // a live watcher sees what a replaying one does.
                    committed.extend(outcome.changes().cloned());
                    (op, patch_error)
                }
                EntryPayload::Membership(m) => {
                    state.last_membership = StoredMembership::new(Some(log_id), m);
                    membership_changed = true;
                    (crate::command::ResourceOp::NoOp, None)
                }
            };
            state.last_applied = Some(log_id);
            results.push(ApplyResult {
                applied_index: log_id.index,
                applied_term: log_id.leader_id.term,
                op,
                revision: state.catalog.revision().get(),
                patch_error,
            });
        }
        if let (Some(&first), Some(&last)) = (skipped.first(), skipped.last()) {
            trip!(
                state.tripwire,
                ImageInconsistency::AlreadyApplied,
                u64::try_from(skipped.len()).unwrap_or(u64::MAX),
                first,
                last,
                "apply was handed entries the image already holds; skipped them"
            );
        }

        // ── durable write ──────────────────────────────────────────
        // The catalog blob is a CACHE of applied state, not the durability
        // source: every entry was already fsynced into the `log` partition
        // BEFORE it reached this function, so a crash replays rather than
        // loses. Rewriting the whole blob per apply is what made writes take
        // seconds — see IMAGE_CADENCE for the measurement and why
        // replay is safe.
        //
        // ★ The catalog and `last_applied` move TOGETHER. Advancing the
        // persisted `last_applied` past the persisted catalog is the one way
        // to actually lose data here, so the only write is
        // `persist_applied_image`, which lands both in one atomic batch.
        // A membership change always forces a write — raft's own consistency
        // rests on it, and it is far too rare to be worth batching.
        if let Some(records) = &self.inner.records {
            if records_were_behind || reshaped {
                self.inner
                    .write_records(
                        records,
                        &state.catalog,
                        state.last_applied,
                        &state.last_membership,
                    )
                    .map_err(|e| write_sm_err(&io_to_anyerror_dyn(&*e)))?;
            } else {
                self.inner
                    .persist_changes(records, &state, &kept, &written, membership_changed)?;
            }
            state.records_behind = false;
        } else {
            state.applies_since_catalog_persist += 1;
            let due = state.last_catalog_persist.is_none_or(|written| {
                IMAGE_CADENCE.due(
                    state.applies_since_catalog_persist,
                    written.elapsed(),
                    state.last_image_cost,
                )
            });
            if membership_changed || reshaped || due {
                self.persist_applied_image(&mut state)?;
            }
        }

        // ── fan watch events: DURABLE-BEFORE-OBSERVABLE, UNDER THE LOCK ──
        // "A watcher never sees an event that didn't survive to disk" still
        // holds, and it is worth being explicit about WHY now that the
        // catalog write above is batched and may not have run on this pass:
        // the guarantee rests on the LOG, not on the catalog blob. Every
        // entry was serialized and fsynced into the `log` partition before
        // `apply` was ever called, so a change a watcher observes is already
        // durable — a crash replays it rather than losing it. Batching the
        // catalog cache does not weaken the promise; it only changes which
        // fsync backs it.
        //
        // Still-under-lock = the replay→live handoff stays atomic against a
        // concurrent `watch_from` registration (which also runs under this
        // same `state` lock). Non-blocking try_send (overflow → typed Gone,
        // never silent, never blocks).
        let floor = state.catalog.light_floor();
        let told = crate::state::Told {
            lost,
            changes: committed,
        };
        state.watchers.fan_told(&told, floor);
        drop(state);
        Ok(results)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        FjallSnapshotBuilder {
            store: self.clone(),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<RNodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<RNodeId, openraft::BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<RNodeId>> {
        let bytes = snapshot.into_inner();
        let mut catalog: ResourceCatalog = serde_json::from_slice(&bytes)
            .map_err(|e| read_snapshot_err(Some(meta.signature()), &e))?;
        let sealer = &self.inner.sealer;
        catalog.open_sealed(sealer);
        let holds_sealed_kind = catalog.holds_open_sealed_kind();
        if holds_sealed_kind && let Some(fault) = sealer.write_fault() {
            return Err(write_snapshot_err(Some(meta.signature()), &fault));
        }
        if let Some(records) = &self.inner.records {
            let mut state = self.inner.state.write().await;
            self.inner
                .write_records(records, &catalog, meta.last_log_id, &meta.last_membership)
                .map_err(|e| {
                    write_snapshot_err(Some(meta.signature()), &io_to_anyerror_dyn(&*e))
                })?;
            state.catalog = catalog;
            state.last_applied = meta.last_log_id;
            state.last_membership = meta.last_membership.clone();
            state.records_behind = false;
            return Ok(());
        }
        let rest_bytes = if holds_sealed_kind {
            catalog
                .to_rest_bytes(sealer)
                .map_err(|e| write_snapshot_err(Some(meta.signature()), &e))?
        } else {
            bytes
        };

        // ★ The lock BEFORE the write, held until the in-RAM copy matches it.
        // A flush that took the lock between a lock-free write and the in-RAM
        // update would see the old state as unwritten and land it over the
        // snapshot: an image older than the snapshot beside it.
        let mut state = self.inner.state.write().await;
        // T3.4: the snapshot keys and the image they are — the received bytes,
        // sealed under this node's key when they hold a sealed kind, as the
        // blob, `last_applied` and `last_membership` from the meta — in one
        // batch, so get_current_snapshot serves it after a restart and the
        // image is never older than it. Installing mints no snapshot counter.
        self.write_image(
            &mut state,
            &ImageWrite::Snapshot {
                catalog: &rest_bytes,
                meta,
                minted: None,
            },
            |e| write_snapshot_err(Some(meta.signature()), &io_to_anyerror_dyn(e)),
        )?;
        state.catalog = catalog;
        state.last_applied = meta.last_log_id;
        state.last_membership = meta.last_membership.clone();
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<RNodeId>> {
        if self.inner.records.is_some() {
            let state = self.inner.state.read().await;
            if state.last_applied.is_none() {
                return Ok(None);
            }
            let meta = snapshot_of_records(&state);
            let bytes = serde_json::to_vec(&state.catalog)
                .map_err(|e| read_snapshot_err(Some(meta.signature()), &e))?;
            return Ok(Some(Snapshot {
                meta,
                snapshot: Box::new(Cursor::new(bytes)),
            }));
        }
        let meta: Option<SnapshotMeta<RNodeId, openraft::BasicNode>> =
            meta_get_json(&self.inner.meta, META_SNAPSHOT_META)
                .map_err(|e| read_snapshot_err(None, &io_to_anyerror(&e)))?;
        let Some(meta) = meta else {
            return Ok(None);
        };
        let data = self
            .inner
            .meta
            .get(META_SNAPSHOT_DATA)
            .map_err(|e| read_snapshot_err(Some(meta.signature()), &e))?;
        let Some(data) = data else {
            return Ok(None);
        };
        let mut catalog: ResourceCatalog = serde_json::from_slice(&data)
            .map_err(|e| read_snapshot_err(Some(meta.signature()), &e))?;
        let bytes = if catalog.has_unreadable() {
            catalog.open_sealed(&self.inner.sealer);
            serde_json::to_vec(&catalog)
                .map_err(|e| read_snapshot_err(Some(meta.signature()), &e))?
        } else {
            data.to_vec()
        };
        Ok(Some(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(bytes)),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::at_rest::SealFault;
    use crate::command::{Reason, ResourceCommand};
    use crate::revision::{Revision, VersionMeta};
    use openraft::{CommittedLeaderId, EntryPayload, LogId};

    fn temp_dir(suffix: &str) -> PathBuf {
        std::env::temp_dir().join(format!("engenho-fjall-{}-{suffix}", std::process::id()))
    }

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
    async fn a_start_looks_for_members_only_in_what_it_has_not_applied() {
        let dir = temp_dir("members-not-applied");
        let _ = std::fs::remove_dir_all(&dir);
        let mut s = FjallStore::open(&dir).unwrap();
        let entries = || (1..=3).map(|i| put_entry(i, "a"));
        s.append_entries_durable(entries()).unwrap();
        s.apply(entries().collect::<Vec<_>>()).await.unwrap();
        for applied in 1..=3_u64 {
            s.inner
                .log
                .insert(applied.to_be_bytes(), b"nobody reads this again")
                .unwrap();
        }
        assert_eq!(s.newest_members().await.unwrap().voter_ids().count(), 0);

        let only = std::collections::BTreeSet::from([7]);
        let nodes = std::collections::BTreeMap::from([(7, openraft::BasicNode::default())]);
        let mut next = put_entry(4, "a");
        next.payload = EntryPayload::Membership(openraft::Membership::new(vec![only], nodes));
        s.append_entries_durable([next]).unwrap();
        let newest = s.newest_members().await.unwrap();
        assert_eq!(newest.voter_ids().collect::<Vec<_>>(), [7]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn empty_store_reports_no_log_state_and_not_initialized() {
        let dir = temp_dir("empty");
        let _ = std::fs::remove_dir_all(&dir);
        let mut s = FjallStore::open(&dir).unwrap();
        let state = s.get_log_state().await.unwrap();
        assert!(state.last_log_id.is_none());
        assert!(!s.is_initialized().await);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn vote_round_trips_across_reopen() {
        let dir = temp_dir("vote-reopen");
        let _ = std::fs::remove_dir_all(&dir);
        let vote = Vote::new(1, 42);
        {
            let mut s = FjallStore::open(&dir).unwrap();
            assert!(s.read_vote().await.unwrap().is_none());
            s.save_vote(&vote).await.unwrap();
            assert_eq!(s.read_vote().await.unwrap(), Some(vote));
            assert!(s.is_initialized().await);
        }
        // Drop + reopen the same dir — vote must survive.
        let mut s2 = FjallStore::open(&dir).unwrap();
        assert_eq!(s2.read_vote().await.unwrap(), Some(vote));
        assert!(s2.is_initialized().await);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn committed_round_trips_across_reopen() {
        let dir = temp_dir("committed-reopen");
        let _ = std::fs::remove_dir_all(&dir);
        let committed = LogId {
            leader_id: CommittedLeaderId::new(3, 0),
            index: 9,
        };
        {
            let mut s = FjallStore::open(&dir).unwrap();
            s.save_committed(Some(committed)).await.unwrap();
            assert_eq!(s.read_committed().await.unwrap(), Some(committed));
        }
        let mut s2 = FjallStore::open(&dir).unwrap();
        assert_eq!(s2.read_committed().await.unwrap(), Some(committed));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn log_append_persist_then_reopen_reads_back() {
        let dir = temp_dir("log-reopen");
        let _ = std::fs::remove_dir_all(&dir);
        {
            let s = FjallStore::open(&dir).unwrap();
            let entries = vec![put_entry(1, "a"), put_entry(2, "b"), put_entry(3, "c")];
            s.append_entries_durable(entries).unwrap();
        }
        let mut s2 = FjallStore::open(&dir).unwrap();
        let read = s2.try_get_log_entries(..).await.unwrap();
        assert_eq!(read.len(), 3);
        assert_eq!(read[0].log_id.index, 1);
        assert_eq!(read[2].log_id.index, 3);
        // get_log_state sees the last log id.
        let state = s2.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id.map(|l| l.index), Some(3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn append_span(s: &FjallStore, span: std::ops::RangeInclusive<u64>) {
        let indices: Vec<u64> = span.collect();
        for chunk in indices.chunks(10_000) {
            s.append_entries_durable(chunk.iter().map(|&i| put_entry(i, "p")))
                .unwrap();
        }
    }

    async fn timed_purge(s: &mut FjallStore, upto: u64) -> std::time::Duration {
        let started = std::time::Instant::now();
        s.purge(LogId {
            leader_id: CommittedLeaderId::new(1, 0),
            index: upto,
        })
        .await
        .unwrap();
        started.elapsed()
    }

    #[tokio::test]
    async fn a_purge_costs_its_own_span_not_the_history_purged_before_it() {
        const HISTORY: u64 = 400_000;
        const SPAN: u64 = 1_000;
        const TURNS: u64 = 5;
        let shallow_dir = temp_dir("purge-shallow");
        let deep_dir = temp_dir("purge-deep");
        let _ = std::fs::remove_dir_all(&shallow_dir);
        let _ = std::fs::remove_dir_all(&deep_dir);

        let mut shallow = FjallStore::open(&shallow_dir).unwrap();
        append_span(&shallow, 1..=(TURNS + 2) * SPAN);
        timed_purge(&mut shallow, SPAN).await;

        let mut deep = FjallStore::open(&deep_dir).unwrap();
        append_span(&deep, 1..=HISTORY + (TURNS + 1) * SPAN);
        timed_purge(&mut deep, HISTORY).await;

        // In turns, and the least of each: a busy machine slows one turn of
        // either, a cost that is there slows every turn of one.
        let mut shallow_cost = std::time::Duration::MAX;
        let mut deep_cost = std::time::Duration::MAX;
        for turn in 1..=TURNS {
            shallow_cost = shallow_cost.min(timed_purge(&mut shallow, (turn + 1) * SPAN).await);
            deep_cost = deep_cost.min(timed_purge(&mut deep, HISTORY + turn * SPAN).await);
        }

        let read = deep.try_get_log_entries(..).await.unwrap();
        assert_eq!(
            read.first().map(|e| e.log_id.index),
            Some(HISTORY + TURNS * SPAN + 1)
        );
        assert_eq!(read.len() as u64, SPAN);
        let state = deep.get_log_state().await.unwrap();
        assert_eq!(
            state.last_purged_log_id.map(|l| l.index),
            Some(HISTORY + TURNS * SPAN)
        );

        assert!(
            deep_cost <= shallow_cost * 5 + std::time::Duration::from_millis(100),
            "purging {SPAN} entries took {deep_cost:?} behind {HISTORY} purged ones and {shallow_cost:?} behind {SPAN}: \
             purge runs inside openraft's core, so its cost is how long every read index and write waits"
        );
        drop(shallow);
        drop(deep);
        let _ = std::fs::remove_dir_all(&shallow_dir);
        let _ = std::fs::remove_dir_all(&deep_dir);
    }

    #[tokio::test]
    async fn truncate_then_reopen() {
        let dir = temp_dir("truncate-reopen");
        let _ = std::fs::remove_dir_all(&dir);
        {
            let mut s = FjallStore::open(&dir).unwrap();
            let entries = vec![put_entry(1, "a"), put_entry(2, "b"), put_entry(3, "c")];
            s.append_entries_durable(entries).unwrap();
            // Truncate from index 2 → keep only index 1.
            s.truncate(LogId {
                leader_id: CommittedLeaderId::new(1, 0),
                index: 2,
            })
            .await
            .unwrap();
        }
        let mut s2 = FjallStore::open(&dir).unwrap();
        let read = s2.try_get_log_entries(..).await.unwrap();
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].log_id.index, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn purge_then_reopen() {
        let dir = temp_dir("purge-reopen");
        let _ = std::fs::remove_dir_all(&dir);
        {
            let mut s = FjallStore::open(&dir).unwrap();
            let entries = vec![put_entry(1, "a"), put_entry(2, "b"), put_entry(3, "c")];
            s.append_entries_durable(entries).unwrap();
            // Purge up to and including index 2 → keep only index 3.
            s.purge(LogId {
                leader_id: CommittedLeaderId::new(1, 0),
                index: 2,
            })
            .await
            .unwrap();
        }
        let mut s2 = FjallStore::open(&dir).unwrap();
        let read = s2.try_get_log_entries(..).await.unwrap();
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].log_id.index, 3);
        // last_purged survives → get_log_state sees it when log empty.
        let state = s2.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.map(|l| l.index), Some(2));
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn secret_put_entry(idx: u64, name: &str) -> Entry<TypeConfig> {
        let cmd = ResourceCommand::Put {
            key: ResourceKey::namespaced("", "v1", "Secret", "default", name),
            value: serde_json::json!({"stringData": {"token": "tail-canary"}}),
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

    fn lose_the_key(store: &std::path::Path) -> (PathBuf, Vec<u8>) {
        let path = crate::at_rest::keys_dir_for(store).join(crate::at_rest::KEY_FILE);
        let key = std::fs::read(&path).unwrap();
        let wrong: Vec<u8> = key.iter().map(|byte| byte ^ 0x5A).collect();
        std::fs::write(&path, wrong).unwrap();
        (path, key)
    }

    #[tokio::test]
    async fn a_replay_the_key_cannot_open_refuses_the_open_by_name_and_the_right_key_recovers() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        {
            let s = FjallStore::open(&dir).unwrap();
            s.append_entries_durable(vec![secret_put_entry(1, "a")])
                .unwrap();
        }
        let (path, key) = lose_the_key(&dir);
        let Err(refused) = FjallStore::open(&dir) else {
            panic!("a sealed replay opened under the wrong key");
        };
        assert!(
            matches!(
                refused,
                StoreError::SecretUnreadable {
                    fault: SealFault::WrongKey { .. },
                    ..
                }
            ),
            "got {refused}"
        );

        std::fs::write(&path, key).unwrap();
        let mut s = FjallStore::open(&dir).unwrap();
        let read = s.try_get_log_entries(..).await.unwrap();
        assert_eq!(read, vec![secret_put_entry(1, "a")]);
    }

    #[tokio::test]
    async fn an_applied_sealed_entry_reads_as_a_placeholder_no_store_appends_or_applies() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let log_id = LogId {
            leader_id: CommittedLeaderId::new(1, 0),
            index: 1,
        };
        {
            let mut s = FjallStore::open(&dir).unwrap();
            s.append_entries_durable(vec![secret_put_entry(1, "a")])
                .unwrap();
            s.apply(vec![secret_put_entry(1, "a")]).await.unwrap();
            let _ = s.flush().await.unwrap();
        }
        lose_the_key(&dir);

        let mut s = FjallStore::open(&dir).unwrap();
        let read = s.try_get_log_entries(..).await.unwrap();
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].log_id, log_id, "the log's shape stays readable");
        let EntryPayload::Normal(ref logged) = read[0].payload else {
            panic!("expected the placeholder");
        };
        assert!(logged.command().is_sealed_placeholder());

        let state = s.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, Some(log_id));

        let appended = s.append_entries_durable(read.clone());
        assert!(appended.is_err(), "a placeholder must never be stored");

        let mut next = read[0].clone();
        next.log_id.index = 2;
        assert!(
            s.apply(vec![next]).await.is_err(),
            "a placeholder must never be applied as a no-op"
        );
    }

    #[tokio::test]
    async fn a_replicated_write_over_a_value_this_node_cannot_open_is_rejected_and_stores_nothing()
    {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let key = ResourceKey::namespaced("", "v1", "Secret", "default", "a");
        {
            let mut s = FjallStore::open(&dir).unwrap();
            s.apply(vec![secret_put_entry(1, "a")]).await.unwrap();
            let _ = s.flush().await.unwrap();
        }
        lose_the_key(&dir);
        let mut s = FjallStore::open(&dir).unwrap();
        let fault = s
            .read_catalog(|c| c.secret_fault(&key))
            .await
            .expect("the value cannot be opened");
        let revision = s.current_revision().await;
        let results = s.apply(vec![secret_put_entry(2, "a")]).await.unwrap();
        assert_eq!(results[0].op, crate::command::ResourceOp::PatchRejected);
        assert!(
            results[0]
                .patch_error
                .as_ref()
                .unwrap()
                .contains(&fault.to_string())
        );
        assert_eq!(s.current_revision().await, revision);
        assert!(s.get_resource(&key).await.is_none());
    }

    #[tokio::test]
    async fn a_store_with_no_usable_key_refuses_to_log_a_secret_in_plaintext() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        drop(FjallStore::open(&dir).unwrap());
        lose_the_key(&dir);
        let s = FjallStore::open(&dir).unwrap();
        assert!(
            s.append_entries_durable(vec![secret_put_entry(1, "a")])
                .is_err()
        );
        s.append_entries_durable(vec![put_entry(1, "pod")])
            .expect("an unsealed kind still logs");
    }

    /// ★ THE INVARIANT THE BATCHED CATALOG WRITE RESTS ON.
    ///
    /// The catalog blob and `last_applied` are written together or not at
    /// all, so after a reopen the applied position INSIDE the rehydrated
    /// catalog must equal the separately-persisted `last_applied`. If
    /// `last_applied` were ever ahead, a restart would trust a catalog that
    /// is behind it and openraft would never replay the difference — the one
    /// way this optimization could actually lose data.
    ///
    /// Applies several entries in quick succession, so entries after the
    /// first are deliberately NOT persisted (the count and time bounds are
    /// both far away). The assertion is not "everything survived" — it is
    /// "whatever survived is CONSISTENT", which is what makes the replay
    /// openraft performs afterwards correct.
    #[tokio::test]
    async fn a_reopened_catalog_is_never_behind_its_own_applied_position() {
        let dir = temp_dir("apply-batched-consistency");
        let _ = std::fs::remove_dir_all(&dir);
        {
            let mut s = FjallStore::open(&dir).unwrap();
            // Several applies well inside both the count and time bounds, so
            // most of them skip the blob write.
            for i in 2..8u64 {
                s.apply(vec![put_entry(i, &format!("pod-{i}"))])
                    .await
                    .unwrap();
            }
        }
        let s2 = FjallStore::open(&dir).unwrap();
        let cat = s2.read_catalog(ResourceCatalog::clone).await;
        let persisted_applied = s2.inner.state.write().await.last_applied;

        assert_eq!(
            cat.last_applied_index,
            persisted_applied.map_or(0, |l| l.index),
            "the rehydrated catalog and the persisted last_applied disagree;              a restart would trust a catalog behind its own applied position"
        );
        // ★ NEGATIVE CONTROL — the test is only meaningful if writes were
        // actually SKIPPED. Six applies inside both bounds means only the
        // first persists (the time bound fires once, on `None`), so a
        // reopened catalog carrying all six would mean the batching never
        // engaged and the consistency assertion above proved nothing.
        assert!(
            cat.len() < 6,
            "batching did not engage — all {} applies persisted, so the \
             consistency assertion above is vacuous",
            cat.len()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn log_id(idx: u64) -> LogId<RNodeId> {
        LogId {
            leader_id: CommittedLeaderId::new(1, 0),
            index: idx,
        }
    }

    /// Log and apply `n` Puts at indexes `1..=n`, one apply each — the shape
    /// of `n` writes arriving inside one persist window.
    async fn log_and_apply(s: &mut FjallStore, n: usize) {
        for i in 1..=n {
            let idx = u64::try_from(i).unwrap();
            let e = put_entry(idx, &format!("pod-{i}"));
            s.append_entries_durable(vec![e.clone()]).unwrap();
            s.apply(vec![e]).await.unwrap();
        }
    }

    /// Reopen `dir` raw and report `(entries a boot would replay, objects in
    /// the rehydrated catalog)`. A boot replays the log entries after the
    /// persisted `last_applied` (up to `committed`, which never passes the
    /// last entry), so the first number bounds the replay from above.
    async fn replay_left_by(dir: &std::path::Path) -> (usize, usize) {
        let mut s = FjallStore::open(dir).unwrap();
        let (last_applied, _) = s.applied_state().await.unwrap();
        let from = last_applied.map_or(0, |l| l.index + 1);
        let pending = s.try_get_log_entries(from..).await.unwrap().len();
        (pending, s.read_catalog(ResourceCatalog::len).await)
    }

    /// T2.9-store: `flush`, then the process goes away WITHOUT `terminate`.
    /// The reopened store has nothing to replay and every applied object.
    #[tokio::test]
    async fn flush_then_drop_without_terminate_leaves_nothing_to_replay() {
        const N: usize = 6;
        let tmp = tempfile::tempdir().unwrap();

        // ★ NEGATIVE CONTROL: the same writes, dropped with no flush, leave a
        // replay behind. Without it, a green result below could mean the
        // cadence happened to persist everything and `flush` did nothing.
        let control = tmp.path().join("control");
        {
            let mut s = FjallStore::open(&control).unwrap();
            log_and_apply(&mut s, N).await;
        }
        let (control_pending, _) = replay_left_by(&control).await;
        assert!(
            control_pending > 0,
            "HARNESS PRECONDITION: without a flush the durable image must lag the log, \
             or this test proves nothing"
        );

        let dir = tmp.path().join("flushed");
        {
            let mut s = FjallStore::open(&dir).unwrap();
            log_and_apply(&mut s, N).await;
            assert_eq!(
                s.flush().await.unwrap(),
                Flushed::Persisted {
                    last_applied: Some(log_id(u64::try_from(N).unwrap())),
                },
                "flush must report that it wrote the image the cadence had left behind"
            );
            // Dropped here: no terminate.
        }
        let (pending, objects) = replay_left_by(&dir).await;
        assert_eq!(
            pending, 0,
            "a flushed store left {pending} log entries for the next boot to replay"
        );
        assert_eq!(objects, N, "the flushed image is missing applied objects");
    }

    /// `flush` writes only when something was applied since the image was
    /// last written or loaded, and always names the position the image stands
    /// at: a fresh store, a second flush in a row and a reopened store all
    /// answer `AlreadyDurable`.
    #[tokio::test]
    async fn an_image_dear_to_write_is_not_written_every_sixty_four_applies() {
        let dir = temp_dir("dear-image");
        let mut s = FjallStore::open(&dir).unwrap();
        s.apply([put_entry(1, "first")]).await.unwrap();
        assert!(s.inner.state.write().await.last_image_cost > std::time::Duration::ZERO);

        s.inner.state.write().await.last_image_cost = std::time::Duration::from_secs(3600);
        for idx in 2..=201 {
            s.apply([put_entry(idx, "again")]).await.unwrap();
        }
        assert_eq!(
            s.inner.state.write().await.applies_since_catalog_persist,
            200
        );

        s.inner.state.write().await.last_image_cost = std::time::Duration::ZERO;
        s.apply([put_entry(202, "again")]).await.unwrap();
        assert_eq!(s.inner.state.write().await.applies_since_catalog_persist, 0);
    }

    #[tokio::test]
    async fn flush_is_idempotent_and_names_the_position_it_left() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let mut s = FjallStore::open(&dir).unwrap();
        assert_eq!(
            s.flush().await.unwrap(),
            Flushed::AlreadyDurable { last_applied: None }
        );

        log_and_apply(&mut s, 3).await;
        let (Flushed::Persisted { last_applied } | Flushed::AlreadyDurable { last_applied }) =
            s.flush().await.unwrap();
        assert_eq!(last_applied, Some(log_id(3)));
        assert_eq!(
            s.flush().await.unwrap(),
            Flushed::AlreadyDurable {
                last_applied: Some(log_id(3))
            },
            "a second flush with no apply in between must write nothing"
        );
        drop(s);

        let reopened = FjallStore::open(&dir).unwrap();
        assert_eq!(
            reopened.flush().await.unwrap(),
            Flushed::AlreadyDurable {
                last_applied: Some(log_id(3))
            },
            "a reopened store holds exactly the image it loaded"
        );
    }

    /// T3.3: a reopened store holds no history, so every watch resume point
    /// below the revision it loaded is refused with the 410 a client relists
    /// on. Resuming from exactly the loaded revision is honoured.
    #[tokio::test]
    async fn a_reopened_store_refuses_a_watch_below_the_revision_it_loaded() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let mut s = FjallStore::open(&dir).unwrap();
        log_and_apply(&mut s, 3).await;
        assert!(
            s.watch_from(WatchOpts::live_tail(Revision::ZERO, 16))
                .await
                .is_ok(),
            "before the restart the ring backs every revision"
        );
        let (Flushed::Persisted { last_applied } | Flushed::AlreadyDurable { last_applied }) =
            s.flush().await.unwrap();
        assert_eq!(last_applied, Some(log_id(3)), "the image holds all three");
        drop(s);

        let reopened = FjallStore::open(&dir).unwrap();
        let head = reopened.current_revision().await;
        assert_eq!(
            head,
            Revision(3),
            "the flushed image holds all three writes"
        );
        for from in 0..head.get() {
            assert_eq!(
                reopened
                    .watch_from(WatchOpts::live_tail(Revision(from), 16))
                    .await
                    .err(),
                Some(WatchGone::CompactedTooOld {
                    requested: Revision(from),
                    compacted: head,
                }),
                "watch_from({from}) after a reopen must be refused: the ring did not survive"
            );
        }
        assert!(
            reopened
                .watch_from(WatchOpts::live_tail(head, 16))
                .await
                .is_ok(),
            "resuming from exactly the loaded revision is honoured"
        );
    }

    /// A read waits for a write, and never for another read.
    #[tokio::test]
    async fn reads_do_not_wait_for_each_other() {
        let tmp = tempfile::tempdir().unwrap();
        let store = FjallStore::open(tmp.path().join("s")).unwrap();
        let _slow = store.inner.state.read().await;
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
    /// holds. A rewind (a snapshot install) queued on the state lock right
    /// behind the subscriber lands after the whole subscription, never
    /// between reading the start and attaching at it, where the start would
    /// be ahead of the rewound catalog and the live tail refused.
    #[tokio::test]
    async fn a_rewind_queued_behind_a_live_tail_cannot_split_it() {
        let tmp = tempfile::tempdir().unwrap();
        let mut src = FjallStore::open(tmp.path().join("src")).unwrap();
        log_and_apply(&mut src, 2).await;
        let snap = src
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        let mut store = FjallStore::open(tmp.path().join("dst")).unwrap();
        log_and_apply(&mut store, 5).await;

        let held = store.inner.state.write().await;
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
            Revision(2),
            "precondition: the install rewound the store"
        );
        assert!(
            tail.is_ok(),
            "a live tail is never refused, whatever queues behind it: {:?}",
            tail.err()
        );
    }

    /// An installed snapshot IS the durable image, so `flush` afterwards has
    /// nothing to write — even when the store had unwritten applies before.
    #[tokio::test]
    async fn install_snapshot_leaves_nothing_for_flush_to_write() {
        let tmp = tempfile::tempdir().unwrap();
        let mut src = FjallStore::open(tmp.path().join("src")).unwrap();
        log_and_apply(&mut src, 4).await;
        let snap = src
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();

        let mut dst = FjallStore::open(tmp.path().join("dst")).unwrap();
        log_and_apply(&mut dst, 2).await;
        dst.install_snapshot(&snap.meta, snap.snapshot)
            .await
            .unwrap();
        assert_eq!(
            dst.flush().await.unwrap(),
            Flushed::AlreadyDurable {
                last_applied: snap.meta.last_log_id
            }
        );
    }

    #[tokio::test]
    async fn apply_then_reopen_rehydrates_catalog_with_revision() {
        let dir = temp_dir("apply-reopen");
        let _ = std::fs::remove_dir_all(&dir);
        let key = ResourceKey::namespaced("", "v1", "Pod", "default", "podinfo");
        {
            let mut s = FjallStore::open(&dir).unwrap();
            let res = s.apply(vec![put_entry(2, "podinfo")]).await.unwrap();
            assert_eq!(res.len(), 1);
            assert_eq!(res[0].op, crate::command::ResourceOp::Created);
            assert_eq!(res[0].revision, 1);
        }
        let s2 = FjallStore::open(&dir).unwrap();
        let cat = s2.read_catalog(ResourceCatalog::clone).await;
        assert_eq!(cat.len(), 1);
        assert!(cat.get(&key).is_some());
        assert_eq!(cat.revision(), Revision(1));
        let (_, meta) = cat.get_with_meta(&key).unwrap();
        assert_eq!(meta, VersionMeta::created_at(Revision(1)));
        // Applied position survived → store is initialized on reopen.
        assert!(s2.is_initialized().await);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn snapshot_build_install_round_trip_preserves_revision_and_floors_history_at_it() {
        let dir_a = temp_dir("snap-src");
        let dir_b = temp_dir("snap-dst");
        let _ = std::fs::remove_dir_all(&dir_a);
        let _ = std::fs::remove_dir_all(&dir_b);

        // Source store: apply a few puts so revision advances.
        let mut src = FjallStore::open(&dir_a).unwrap();
        for i in 2..=5u64 {
            src.apply(vec![put_entry(i, &format!("p{i}"))])
                .await
                .unwrap();
        }
        let src_cat = src.read_catalog(ResourceCatalog::clone).await;
        let src_rev = src_cat.revision();
        assert!(src_rev.get() >= 4);

        // Build snapshot from src.
        let mut builder = src.get_snapshot_builder().await;
        let snap = builder.build_snapshot().await.unwrap();
        let snap_bytes = snap.snapshot.get_ref().clone();
        let snap_meta = snap.meta.clone();

        // Install into a fresh destination store.
        let mut dst = FjallStore::open(&dir_b).unwrap();
        dst.install_snapshot(&snap_meta, Box::new(Cursor::new(snap_bytes)))
            .await
            .unwrap();
        let dst_cat = dst.read_catalog(ResourceCatalog::clone).await;
        assert_eq!(dst_cat.revision(), src_rev);
        // T3.3: the source evicted nothing, so its floor is 0 and its ring
        // backs every revision. A snapshot carries no ring, so the
        // destination's floor is the installed revision, and a watch below
        // it is a 410 rather than an empty replay.
        assert_eq!(src_cat.compacted_revision(), Revision::ZERO);
        assert_eq!(dst_cat.compacted_revision(), src_rev);
        assert_eq!(
            dst.watch_from(WatchOpts::live_tail(Revision::ZERO, 16))
                .await
                .err(),
            Some(WatchGone::CompactedTooOld {
                requested: Revision::ZERO,
                compacted: src_rev,
            }),
            "a watch from before the installed snapshot must be refused, not answered empty"
        );
        // Per-key VersionMeta matches.
        let k = ResourceKey::namespaced("", "v1", "Pod", "default", "p5");
        assert_eq!(
            dst_cat.get_with_meta(&k).map(|(_, m)| m),
            src_cat.get_with_meta(&k).map(|(_, m)| m)
        );

        // get_current_snapshot on dst serves the installed snapshot.
        let current = dst.get_current_snapshot().await.unwrap();
        assert!(current.is_some());

        let _ = std::fs::remove_dir_all(&dir_a);
        let _ = std::fs::remove_dir_all(&dir_b);
    }

    /// T2.1-store: a ticker parked mid-tick holds an upgraded
    /// `Arc<FjallInner>`, and with it the data-directory lock. After
    /// `quiesce_bookmarks`, the store is held by its owner alone, so
    /// dropping the store frees the directory at once and it reopens.
    #[tokio::test]
    async fn quiesce_bookmarks_frees_the_data_dir_even_when_the_ticker_is_mid_tick() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store");
        let store = FjallStore::open(&path).unwrap();

        let apply_in_progress = store.inner.state.write().await;
        assert!(
            crate::watch_backend::await_strong_count(&store.inner, 2).await,
            "precondition: the ticker upgraded its Weak and is parked on the state lock"
        );

        assert_eq!(store.quiesce_bookmarks().await, TaskStop::Cancelled);
        assert_eq!(
            Arc::strong_count(&store.inner),
            1,
            "quiesce_bookmarks returned while the ticker still held FjallInner"
        );

        drop(apply_in_progress);
        drop(store);
        let reopened = FjallStore::open(&path);
        assert!(
            reopened.is_ok(),
            "the data dir must be free the moment the last store handle drops: {:?}",
            reopened.err()
        );
    }

    // ── T3.4: the durable image is never older than a snapshot, and replay
    //    is idempotent ──────────────────────────────────────────────────────

    /// One process lifetime: dropping the runtime drops every task it spawned
    /// (raft, the state-machine worker, the bookmark ticker) and with them
    /// every handle on the store. Nothing is flushed — a kill.
    fn lifetime<F: std::future::Future>(f: F) -> F::Output {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let out = rt.block_on(f);
        drop(rt);
        out
    }

    /// Close `s` for good: stop the bookmark ticker (which can hold the store
    /// mid-tick), then drop the last handle, so the directory can be read raw.
    async fn close(s: FjallStore) {
        let _stopped = s.quiesce_bookmarks().await;
        assert_eq!(Arc::strong_count(&s.inner), 1, "another handle is alive");
        drop(s);
    }

    /// What a release before T3.4 boots from, read raw: the catalog blob's
    /// revision and the persisted `last_applied`, with no snapshot fallback
    /// and no check. T3.4 adds no key, so it is also exactly what a rollback
    /// to that release reads.
    fn image_as_a_release_before_t3_4_reads_it(
        dir: &std::path::Path,
    ) -> (Revision, Option<LogId<RNodeId>>) {
        let keyspace = fjall::Config::new(dir).open().unwrap();
        let catalog = keyspace
            .open_partition(CATALOG_PARTITION, fjall::PartitionCreateOptions::default())
            .unwrap();
        let meta = keyspace
            .open_partition(META_PARTITION, fjall::PartitionCreateOptions::default())
            .unwrap();
        let revision = catalog
            .get(CATALOG_KEY)
            .unwrap()
            .map_or(Revision::ZERO, |b| {
                serde_json::from_slice::<ResourceCatalog>(&b)
                    .unwrap()
                    .revision()
            });
        let last_applied = meta_get_json::<Option<LogId<RNodeId>>>(&meta, META_LAST_APPLIED)
            .unwrap()
            .flatten();
        (revision, last_applied)
    }

    /// The snapshot write a release before T3.4 made: the snapshot's data,
    /// meta and counter, and NOT the catalog blob or `last_applied`.
    async fn build_snapshot_as_before_t3_4(s: &FjallStore) -> RSnapshotMeta {
        let mut state = s.inner.state.write().await;
        let bytes = serde_json::to_vec(&state.catalog).unwrap();
        state.snapshot_index += 1;
        let meta = SnapshotMeta {
            last_log_id: state.last_applied,
            last_membership: state.last_membership.clone(),
            snapshot_id: format!("snap-{}", state.snapshot_index),
        };
        let m = &s.inner.meta;
        m.insert(
            META_SNAPSHOT_INDEX,
            serde_json::to_vec(&state.snapshot_index).unwrap(),
        )
        .unwrap();
        m.insert(META_SNAPSHOT_META, serde_json::to_vec(&meta).unwrap())
            .unwrap();
        m.insert(META_SNAPSHOT_DATA, bytes).unwrap();
        s.inner
            .keyspace
            .persist(fjall::PersistMode::SyncAll)
            .unwrap();
        meta
    }

    fn pod_key(name: &str) -> ResourceKey {
        ResourceKey::namespaced("", "v1", "Pod", "default", name)
    }

    fn resource_version(obj: &serde_json::Value) -> Option<&str> {
        obj.pointer("/metadata/resourceVersion")
            .and_then(serde_json::Value::as_str)
    }

    /// (a) After `build_snapshot` the durable image IS the snapshot — even as
    /// a release without T3.4's boot check reads it, and even though the
    /// cadence had left the blob five applies behind.
    #[tokio::test]
    async fn build_snapshot_lands_the_image_it_snapshots() {
        let tmp = tempfile::tempdir().unwrap();

        // ★ NEGATIVE CONTROL: the same applies with no snapshot leave the
        // image behind, so the green below is the snapshot's doing.
        let control = tmp.path().join("control");
        let mut c = FjallStore::open(&control).unwrap();
        log_and_apply(&mut c, 6).await;
        close(c).await;
        assert!(
            image_as_a_release_before_t3_4_reads_it(&control).0 < Revision(6),
            "HARNESS PRECONDITION: the cadence must leave the blob behind, or this test \
             proves nothing"
        );

        let dir = tmp.path().join("store");
        let mut s = FjallStore::open(&dir).unwrap();
        log_and_apply(&mut s, 6).await;
        let snap = s
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        assert_eq!(snap.meta.last_log_id, Some(log_id(6)));
        close(s).await; // no flush, no terminate

        assert_eq!(
            image_as_a_release_before_t3_4_reads_it(&dir),
            (Revision(6), Some(log_id(6))),
            "the durable image is older than the snapshot just built"
        );
        let reopened = FjallStore::open(&dir).unwrap();
        assert_eq!(
            reopened.image_tripwire().await.total(),
            0,
            "an image this tree wrote tripped the boot check"
        );
    }

    /// (b) `install_snapshot` holds the state lock across its write, so a
    /// flush queued behind a running apply cannot land the pre-install state
    /// over the installed image once both have run.
    #[tokio::test]
    async fn install_snapshot_is_never_overwritten_by_a_flush_queued_with_it() {
        let tmp = tempfile::tempdir().unwrap();
        let mut src = FjallStore::open(tmp.path().join("src")).unwrap();
        log_and_apply(&mut src, 4).await;
        let snap = src
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();

        let dir = tmp.path().join("dst");
        let dst = FjallStore::open(&dir).unwrap();
        let mut writer = dst.clone();
        log_and_apply(&mut writer, 2).await; // the second apply is unwritten
        drop(writer);

        // An apply is running: both the flush and the install queue behind
        // it, the flush first. Current-thread runtime, so each spawned task
        // runs to its first wait before the test task resumes.
        let apply_in_progress = dst.inner.state.write().await;
        let flusher = tokio::spawn({
            let d = dst.clone();
            async move { d.flush().await }
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let installer = tokio::spawn({
            let mut d = dst.clone();
            let meta = snap.meta.clone();
            let data = snap.snapshot;
            async move { d.install_snapshot(&meta, data).await }
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        drop(apply_in_progress);
        let _flushed = flusher.await.unwrap().unwrap();
        installer.await.unwrap().unwrap();

        assert_eq!(dst.current_revision().await, Revision(4));
        close(dst).await;
        assert_eq!(
            image_as_a_release_before_t3_4_reads_it(&dir),
            (Revision(4), snap.meta.last_log_id),
            "the durable image is older than the snapshot installed beside it"
        );
        let reopened = FjallStore::open(&dir).unwrap();
        assert_eq!(reopened.image_tripwire().await.total(), 0);
    }

    /// (c) An entry the image already holds is skipped: no revision consumed,
    /// no object renumbered, and the next fresh entry takes the next revision.
    #[tokio::test]
    async fn apply_skips_entries_the_image_already_holds() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = FjallStore::open(tmp.path().join("store")).unwrap();
        s.apply(vec![
            put_entry(1, "a"),
            put_entry(2, "b"),
            put_entry(3, "c"),
        ])
        .await
        .unwrap();
        assert_eq!(s.current_revision().await, Revision(3));

        let again = s
            .apply(vec![
                put_entry(2, "b"),
                put_entry(3, "c"),
                put_entry(4, "d"),
            ])
            .await
            .unwrap();
        let ops: Vec<_> = again.iter().map(|r| r.op).collect();
        assert_eq!(
            ops,
            vec![
                crate::command::ResourceOp::NoOp,
                crate::command::ResourceOp::NoOp,
                crate::command::ResourceOp::Created
            ],
            "re-offered entries were applied a second time"
        );
        assert_eq!(
            again[2].revision, 4,
            "the re-offered entries consumed revisions"
        );
        let b = s.get_resource(&pod_key("b")).await.unwrap();
        assert_eq!(resource_version(&b), Some("2"), "b was renumbered");
        assert_eq!(
            s.applied_state().await.unwrap().0,
            Some(log_id(4)),
            "the applied position must not move backwards over a skipped entry"
        );
        assert_eq!(
            s.image_tripwire()
                .await
                .count(ImageInconsistency::AlreadyApplied),
            2
        );
    }

    /// (d) An image a release before T3.4 wrote — the snapshot ahead of the
    /// blob — opens at the snapshot, counts the hit, and marks the blob
    /// behind so the next flush lands it.
    #[tokio::test]
    async fn open_boots_from_a_snapshot_newer_than_the_blob() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let mut s = FjallStore::open(&dir).unwrap();
        log_and_apply(&mut s, 6).await;
        let snap = build_snapshot_as_before_t3_4(&s).await;
        assert_eq!(snap.last_log_id, Some(log_id(6)));
        close(s).await;
        let (blob_at, _) = image_as_a_release_before_t3_4_reads_it(&dir);
        assert!(
            blob_at < Revision(6),
            "HARNESS PRECONDITION: the old write must leave the blob behind the snapshot"
        );

        let mut reopened = FjallStore::open(&dir).unwrap();
        assert_eq!(reopened.current_revision().await, Revision(6));
        assert_eq!(reopened.read_catalog(ResourceCatalog::len).await, 6);
        let (applied, membership) = reopened.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(6)));
        assert_eq!(membership, snap.last_membership);
        let tripwire = reopened.image_tripwire().await;
        assert_eq!(tripwire.count(ImageInconsistency::SnapshotNewerThanBlob), 1);
        assert_eq!(tripwire.total(), 1);
        assert_eq!(
            reopened.flush().await.unwrap(),
            Flushed::Persisted {
                last_applied: Some(log_id(6))
            },
            "the blob is behind the adopted snapshot, so flush must land it"
        );
        close(reopened).await;
        assert_eq!(
            image_as_a_release_before_t3_4_reads_it(&dir),
            (Revision(6), Some(log_id(6)))
        );
    }

    const MESH_NODE: RNodeId = 1;
    const MESH_ADDR: &str = "in-process://1";
    const MESH_LEADERSHIP: std::time::Duration = std::time::Duration::from_secs(10);

    fn put_pod(name: &str) -> ResourceCommand {
        ResourceCommand::put(
            pod_key(name),
            serde_json::json!({"spec": {"image": "v1"}}),
            Reason::Operator,
        )
    }

    /// How [`commit_writes`] ends its lifetime.
    #[derive(Clone, Copy)]
    enum Stop {
        /// `terminate`: the image lands every write.
        Clean,
        /// The runtime is dropped: the writes wait on the persist cadence.
        Kill,
    }

    /// One lifetime of a live single-node mesh on `dir` that commits one Put
    /// per name, and each acknowledgement as `(name, revision)`.
    fn commit_writes(dir: &std::path::Path, names: &[String], stop: Stop) -> Vec<(String, u64)> {
        lifetime(async {
            let (mesh, _) = crate::mesh::StoreMesh::start_or_resume(
                MESH_NODE,
                MESH_ADDR.into(),
                crate::network::InProcessRouter::new(),
                crate::mesh::default_config("t3-4-writer").unwrap(),
                dir,
            )
            .await
            .unwrap();
            assert!(mesh.wait_for_leadership(MESH_LEADERSHIP).await);
            let mut acks = Vec::with_capacity(names.len());
            for name in names {
                let res = mesh.propose(put_pod(name)).await.unwrap();
                acks.push((name.clone(), res.revision));
            }
            if let Stop::Clean = stop {
                mesh.terminate().await.unwrap();
            }
            acks
        })
    }

    /// One lifetime booting `dir` through the real path
    /// (`StoreMesh::start_durable`, whose `Raft::new` replays). Every ack must
    /// be present at the revision it was acknowledged at, and the next write
    /// must continue the revision. Returns what the boot check counted.
    fn boot_with_every_ack(dir: &std::path::Path, acks: &[(String, u64)]) -> ImageTripwire {
        lifetime(async {
            let mesh = crate::mesh::StoreMesh::start_durable(
                MESH_NODE,
                MESH_ADDR.into(),
                crate::network::InProcessRouter::new(),
                crate::mesh::default_config("t3-4-boot").unwrap(),
                dir,
            )
            .await
            .unwrap_or_else(|e| panic!("the node cannot boot: {e}"));
            assert!(mesh.wait_for_leadership(MESH_LEADERSHIP).await);
            for (name, revision) in acks {
                let obj = mesh.get(&pod_key(name)).await;
                assert_eq!(
                    obj.as_ref().and_then(resource_version),
                    Some(revision.to_string().as_str()),
                    "{name} is missing, or was applied again and renumbered"
                );
            }
            let head = acks.last().map_or(0, |(_, rev)| *rev);
            assert_eq!(mesh.current_revision().await.get(), head);
            let next = mesh.propose(put_pod("after-boot")).await.unwrap();
            assert_eq!(next.revision, head + 1, "the revision is not continuous");
            let tripwire = mesh.image_tripwire().await.unwrap();
            mesh.terminate().await.unwrap();
            tripwire
        })
    }

    fn pod_names(prefix: &str, n: usize) -> Vec<String> {
        (0..n).map(|i| format!("{prefix}-{i}")).collect()
    }

    /// (d), through the real boot: a node whose pre-T3.4 snapshot outran its
    /// blob, and whose log was then purged past the blob, boots with every
    /// acknowledged write at the revision it was acknowledged at. Before T3.4
    /// `Raft::new` failed on the purged replay.
    #[test]
    fn a_node_whose_snapshot_outran_its_blob_boots_after_a_purge() {
        const KEEP: usize = 5;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let acks = commit_writes(&dir, &pod_names("old", 30), Stop::Kill);

        // The next process catches the state machine up the way a boot does,
        // snapshots it the way a release before T3.4 did, and purges to near
        // the head. Then it is killed too.
        let purged = lifetime(async {
            let mut s = FjallStore::open(&dir).unwrap();
            let (applied, _) = s.applied_state().await.unwrap();
            let pending = s
                .try_get_log_entries(applied.map_or(0, |l| l.index + 1)..)
                .await
                .unwrap();
            let (first, rest) = pending.split_at(1);
            s.apply(first.to_vec()).await.unwrap(); // lands the blob here
            s.apply(rest.to_vec()).await.unwrap(); // left to the cadence
            let snap = build_snapshot_as_before_t3_4(&s).await;
            assert_eq!(
                snap.last_log_id,
                pending.last().map(|e| e.log_id),
                "HARNESS: the snapshot must stand at the head of the log"
            );
            let all = s.try_get_log_entries(..).await.unwrap();
            let purge_upto = all[all.len() - 1 - KEEP].log_id;
            s.save_committed(snap.last_log_id).await.unwrap();
            s.purge(purge_upto).await.unwrap();
            purge_upto
        });
        let (_, blob_applied) = image_as_a_release_before_t3_4_reads_it(&dir);
        assert!(
            blob_applied < Some(purged),
            "HARNESS PRECONDITION: the purge (to {purged}) must pass the blob (at \
             {blob_applied:?}), or the replay from it still finds its entries and this \
             test proves nothing"
        );

        let tripwire = boot_with_every_ack(&dir, &acks);
        assert_eq!(tripwire.count(ImageInconsistency::SnapshotNewerThanBlob), 1);
        assert_eq!(tripwire.count(ImageInconsistency::ReplayGap), 0);
    }

    /// (c), through the real boot: an image split by a crash between two
    /// inserts — the blob landed, `last_applied` did not, as the separate
    /// inserts before one batch allowed — replays without applying a single
    /// entry twice. Before T3.4 the replay re-applied every Put in the gap
    /// and renumbered each object.
    #[test]
    fn a_split_image_replays_without_renumbering_a_write() {
        const WRITES: usize = 8;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let acks = commit_writes(&dir, &pod_names("split", WRITES), Stop::Clean);

        // The split: `last_applied` rolled back to the first write, the blob
        // left holding all of them.
        let first_write = lifetime(async {
            let mut s = FjallStore::open(&dir).unwrap();
            let all = s.try_get_log_entries(..).await.unwrap();
            let first_write = all
                .iter()
                .find(|e| matches!(e.payload, EntryPayload::Normal(_)))
                .unwrap()
                .log_id;
            s.inner
                .meta
                .insert(
                    META_LAST_APPLIED,
                    serde_json::to_vec(&Some(first_write)).unwrap(),
                )
                .unwrap();
            s.inner
                .keyspace
                .persist(fjall::PersistMode::SyncAll)
                .unwrap();
            first_write
        });
        assert_eq!(
            image_as_a_release_before_t3_4_reads_it(&dir),
            (Revision(acks.last().unwrap().1), Some(first_write)),
            "HARNESS PRECONDITION: the blob holds every write while last_applied names \
             only the first"
        );

        let tripwire = boot_with_every_ack(&dir, &acks);
        assert_eq!(
            tripwire.count(ImageInconsistency::BlobAheadOfLastApplied),
            1
        );
        assert_eq!(
            tripwire.count(ImageInconsistency::AlreadyApplied),
            u64::try_from(WRITES - 1).unwrap(),
            "every write after the rolled-back position was re-offered and skipped"
        );
    }

    /// (e) Shadow: a snapshot ahead of the blob whose data cannot be decoded
    /// is counted, and the boot goes on from the blob — as the previous
    /// release's did. `open` gains no way to fail.
    #[tokio::test]
    async fn an_unusable_snapshot_is_counted_and_the_boot_goes_on_from_the_blob() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let mut s = FjallStore::open(&dir).unwrap();
        log_and_apply(&mut s, 6).await;
        build_snapshot_as_before_t3_4(&s).await;
        s.inner
            .meta
            .insert(META_SNAPSHOT_DATA, b"not a catalog".to_vec())
            .unwrap();
        s.inner
            .keyspace
            .persist(fjall::PersistMode::SyncAll)
            .unwrap();
        close(s).await;
        let (blob_at, blob_applied) = image_as_a_release_before_t3_4_reads_it(&dir);

        let reopened = FjallStore::open(&dir).expect("open must not refuse the boot");
        assert_eq!(reopened.current_revision().await, blob_at);
        assert_eq!(
            reopened.inner.state.write().await.last_applied,
            blob_applied
        );
        assert_eq!(
            reopened
                .image_tripwire()
                .await
                .count(ImageInconsistency::SnapshotUnreadable),
            1
        );
    }

    /// (e) Shadow: a purge past an image no snapshot covers is the one state
    /// neither the snapshot nor the log can rebuild. It is counted, and `open`
    /// still succeeds — the release that makes it fatal is a later one.
    #[tokio::test]
    async fn a_replay_gap_is_counted_and_open_still_succeeds() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let mut s = FjallStore::open(&dir).unwrap();
        log_and_apply(&mut s, 6).await; // the blob stays at the first apply
        s.save_committed(Some(log_id(6))).await.unwrap();
        s.purge(log_id(4)).await.unwrap();
        close(s).await;

        let reopened = FjallStore::open(&dir).expect("open must not refuse the boot");
        let tripwire = reopened.image_tripwire().await;
        assert_eq!(tripwire.count(ImageInconsistency::ReplayGap), 1);
        assert_eq!(tripwire.total(), 1);
    }

    fn entry(idx: u64, command: ResourceCommand) -> Entry<TypeConfig> {
        Entry {
            log_id: log_id(idx),
            payload: EntryPayload::Normal(crate::command::LoggedCommand::proposed(command)),
        }
    }

    fn open_as(dir: &std::path::Path, shape: StoreShape) -> FjallStore {
        FjallStore::open_with(dir, shape).unwrap()
    }

    async fn whole(s: &FjallStore) -> ResourceCatalog {
        s.read_catalog(ResourceCatalog::clone).await
    }

    fn on_disk(s: &FjallStore) -> Vec<RestRecord> {
        read_records(s.inner.records.as_ref().unwrap()).unwrap()
    }

    fn secret_key() -> ResourceKey {
        ResourceKey::namespaced("", "v1", "Secret", "default", "a")
    }

    fn key_of(n: u8) -> ResourceKey {
        match n {
            0 => secret_key(),
            1 => ResourceKey::cluster_scoped("", "v1", "Node", "n"),
            n => pod_key(&format!("pod-{n}")),
        }
    }

    #[derive(Clone, Debug)]
    enum Write {
        Put(u8, u8),
        Hold(u8),
        Patch(u8, u8),
        Delete(u8),
        Both(u8, u8),
    }

    impl Write {
        fn command(&self) -> ResourceCommand {
            match *self {
                Self::Put(k, v) => ResourceCommand::put(
                    key_of(k),
                    serde_json::json!({"spec": {"v": v}}),
                    Reason::Operator,
                ),
                Self::Hold(k) => ResourceCommand::put(
                    key_of(k),
                    serde_json::json!({"metadata": {"finalizers": ["example.com/hold"]}}),
                    Reason::Operator,
                ),
                Self::Patch(k, v) => ResourceCommand::Patch {
                    key: key_of(k),
                    patch: serde_json::json!({"metadata": {"finalizers": null}, "spec": {"v": v}}),
                    patch_type: crate::command::PatchType::Merge,
                    apply: None,
                    expected: None,
                    reason: Reason::Operator,
                },
                Self::Delete(k) => ResourceCommand::Delete {
                    key: key_of(k),
                    expected: None,
                    deletion_timestamp: Some("2026-01-01T00:00:00Z".into()),
                    grace_seconds: None,
                    reason: Reason::Operator,
                },
                Self::Both(put, delete) => ResourceCommand::Txn {
                    compares: vec![],
                    success: vec![
                        crate::command::TxnOp::Put {
                            key: key_of(put),
                            value: serde_json::json!({"spec": {"v": "both"}}),
                        },
                        crate::command::TxnOp::Delete {
                            key: key_of(delete),
                            deletion_timestamp: None,
                        },
                    ],
                    failure: vec![],
                    reason: Reason::Operator,
                },
            }
        }
    }

    fn a_write() -> impl proptest::strategy::Strategy<Value = Write> {
        use proptest::prelude::*;
        let k = || 0u8..5;
        prop_oneof![
            4 => (k(), 0u8..3).prop_map(|(k, v)| Write::Put(k, v)),
            1 => k().prop_map(Write::Hold),
            2 => (k(), 0u8..3).prop_map(|(k, v)| Write::Patch(k, v)),
            2 => k().prop_map(Write::Delete),
            1 => (k(), k()).prop_map(|(a, b)| Write::Both(a, b)),
        ]
    }

    const CASES_FOR_EACH_CASE_ON_DISK: u32 = 8;

    #[test]
    fn a_store_of_records_opens_as_exactly_what_it_applied() {
        use proptest::test_runner::{Config, TestRunner};
        let configured = Config::with_source_file(file!());
        let cases = configured.cases.div_ceil(CASES_FOR_EACH_CASE_ON_DISK);
        let histories = (
            proptest::collection::vec(proptest::collection::vec(a_write(), 1..4), 1..12),
            1usize..5,
        );
        let held = TestRunner::new(Config {
            cases,
            ..configured
        })
        .run(&histories, |(applies, reopen_every)| {
            lifetime(async {
                let tmp = tempfile::tempdir().unwrap();
                let dir = tmp.path().join("store");
                let mut s = open_as(&dir, StoreShape::Records);
                let mut expected = ResourceCatalog::default();
                let mut idx = 0;
                for (n, writes) in applies.iter().enumerate() {
                    let entries: Vec<_> = writes
                        .iter()
                        .map(|w| {
                            idx += 1;
                            entry(idx, w.command())
                        })
                        .collect();
                    for e in &entries {
                        if let EntryPayload::Normal(logged) = &e.payload {
                            expected.apply_logged(logged, 1, e.log_id.index);
                        }
                    }
                    s.append_entries_durable(entries.clone()).unwrap();
                    s.apply(entries).await.unwrap();
                    if n % reopen_every == 0 {
                        close(s).await;
                        s = open_as(&dir, StoreShape::Records);
                        assert_eq!(s.applied_state().await.unwrap().0, Some(log_id(idx)));
                    }
                    let (mine, uids) = (whole(&s).await, |c: &ResourceCatalog| {
                        c.resources
                            .iter()
                            .map(|(k, (v, m))| (k.clone(), without_uid(v), *m))
                            .collect::<Vec<_>>()
                    });
                    assert_eq!(uids(&mine), uids(&expected));
                    assert_eq!(mine.revision(), expected.revision());
                    assert_eq!(on_disk(&s).len(), mine.len());
                }
                close(s).await;
                let image = open_as(&dir, StoreShape::Image);
                let as_image = whole(&image).await;
                close(image).await;
                let again = open_as(&dir, StoreShape::Records);
                assert_eq!(whole(&again).await, as_image);
                assert_eq!(as_image.revision(), expected.revision());
                assert_eq!(as_image.len(), expected.len());
            });
            Ok(())
        });
        if let Err(broken) = held {
            panic!("{broken}");
        }
    }

    fn without_uid(value: &serde_json::Value) -> serde_json::Value {
        let mut value = value.clone();
        if let Some(meta) = value
            .get_mut("metadata")
            .and_then(serde_json::Value::as_object_mut)
        {
            meta.remove("uid");
            meta.remove("creationTimestamp");
        }
        value
    }

    #[tokio::test]
    async fn a_store_of_records_writes_only_what_changed() {
        const HELD: usize = 200;
        let tmp = tempfile::tempdir().unwrap();
        let grown_by_one_write = async |shape: StoreShape| {
            let mut s = open_as(&tmp.path().join(format!("{shape:?}")), shape);
            log_and_apply(&mut s, HELD).await;
            s.inner.state.write().await.last_image_cost = std::time::Duration::ZERO;
            let before = s.inner.keyspace.write_buffer_size();
            for idx in 1..=64 {
                s.apply(vec![put_entry(u64::try_from(HELD).unwrap() + idx, "again")])
                    .await
                    .unwrap();
            }
            s.inner.keyspace.write_buffer_size() - before
        };
        let records = grown_by_one_write(StoreShape::Records).await;
        let image = grown_by_one_write(StoreShape::Image).await;
        assert!(
            (64 * 100..64 * 2048).contains(&records),
            "64 small writes wrote {records} bytes"
        );
        assert!(
            image > 200 * 100,
            "HARNESS: the image must be written again in 64 applies, or this proves nothing: \
             {image}"
        );
    }

    #[tokio::test]
    async fn a_kill_leaves_records_with_nothing_to_replay() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let mut s = open_as(&dir, StoreShape::Records);
        log_and_apply(&mut s, 6).await;
        close(s).await;
        let mut s = open_as(&dir, StoreShape::Records);
        assert_eq!(s.applied_state().await.unwrap().0, Some(log_id(6)));
        assert_eq!(
            s.flush().await.unwrap(),
            Flushed::AlreadyDurable {
                last_applied: Some(log_id(6))
            }
        );
    }

    #[tokio::test]
    async fn an_engenho_that_knows_only_the_image_refuses_a_store_of_records() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = open_as(tmp.path(), StoreShape::Records);
        log_and_apply(&mut s, 2).await;
        let head = s.inner.catalog.get(CATALOG_KEY).unwrap().unwrap();
        let refused = serde_json::from_slice::<ResourceCatalog>(&head).unwrap_err();
        assert!(refused.to_string().contains("resources"), "{refused}");
    }

    #[tokio::test]
    async fn a_store_in_a_form_not_known_is_refused_by_name() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let s = open_as(&dir, StoreShape::Records);
        s.inner
            .catalog
            .insert(CATALOG_KEY, br#"{"shape":"pages"}"#.as_slice())
            .unwrap();
        s.inner
            .keyspace
            .persist(fjall::PersistMode::SyncAll)
            .unwrap();
        close(s).await;
        for shape in [StoreShape::Records, StoreShape::Image] {
            let refused = FjallStore::open_with(&dir, shape).err().unwrap();
            assert!(refused.to_string().contains("pages"), "{refused}");
        }
    }

    #[tokio::test]
    async fn records_go_back_to_an_image_with_the_snapshot_it_is() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let mut s = open_as(&dir, StoreShape::Records);
        log_and_apply(&mut s, 5).await;
        let held = whole(&s).await;
        close(s).await;

        let mut s = open_as(&dir, StoreShape::Image);
        assert_eq!(whole(&s).await, held);
        let snapshot = s.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.meta.last_log_id, Some(log_id(5)));
        assert_eq!(s.image_tripwire().await.total(), 0);
        assert!(open_records(&s.inner.keyspace).unwrap().is_empty().unwrap());
        close(s).await;
        assert_eq!(
            image_as_a_release_before_t3_4_reads_it(&dir),
            (Revision(5), Some(log_id(5)))
        );
    }

    #[tokio::test]
    async fn an_installed_snapshot_leaves_no_record_from_before_it() {
        let tmp = tempfile::tempdir().unwrap();
        let mut src = open_as(&tmp.path().join("src"), StoreShape::Records);
        log_and_apply(&mut src, 4).await;
        let sent = src.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(sent.meta.last_log_id, Some(log_id(4)));

        let dir = tmp.path().join("dst");
        let mut dst = open_as(&dir, StoreShape::Records);
        dst.apply(vec![put_entry(1, "from-before")]).await.unwrap();
        dst.install_snapshot(&sent.meta, sent.snapshot)
            .await
            .unwrap();
        close(dst).await;
        let dst = open_as(&dir, StoreShape::Records);
        assert_eq!(whole(&dst).await, whole(&src).await);
        assert!(dst.get_resource(&pod_key("from-before")).await.is_none());
    }

    #[tokio::test]
    async fn what_a_refused_apply_left_behind_is_landed_by_the_next() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let mut s = open_as(&dir, StoreShape::Records);
        s.apply(vec![put_entry(1, "kept")]).await.unwrap();
        {
            let mut state = s.inner.state.write().await;
            let EntryPayload::Normal(logged) = put_entry(2, "unlanded").payload else {
                unreachable!()
            };
            state.catalog.apply_logged(&logged, 1, 2);
            state.records_behind = true;
        }
        s.apply(vec![put_entry(3, "next")]).await.unwrap();
        let held = whole(&s).await;
        assert_eq!(held.len(), 3);
        close(s).await;
        assert_eq!(whole(&open_as(&dir, StoreShape::Records)).await, held);
    }

    #[tokio::test]
    async fn turning_seals_on_or_off_reaches_a_record_nobody_writes_again() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let sealed = |s: &FjallStore| {
            let stored = on_disk(s);
            assert_eq!(stored.len(), 1);
            is_envelope(&stored[0].1.0)
        };
        let open = |writes| {
            FjallStore::open_with(
                &dir,
                StoreOptions {
                    writes,
                    ..StoreShape::Records.into()
                },
            )
            .unwrap()
        };
        let mut s = open(SealWrites::Seal);
        s.apply(vec![secret_put_entry(1, "a")]).await.unwrap();
        let held = whole(&s).await;
        assert!(sealed(&s));
        close(s).await;
        for (writes, expected) in [(SealWrites::Plain, false), (SealWrites::Seal, true)] {
            let s = open(writes);
            assert_eq!(sealed(&s), expected);
            assert_eq!(whole(&s).await, held);
            close(s).await;
        }
    }

    #[tokio::test]
    async fn a_record_the_key_cannot_open_is_carried_as_it_was_found() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let mut s = open_as(&dir, StoreShape::Records);
        s.apply(vec![secret_put_entry(1, "a")]).await.unwrap();
        let (held, stored) = (whole(&s).await, on_disk(&s));
        close(s).await;
        let (key_file, key) = lose_the_key(&dir);

        let mut s = open_as(&dir, StoreShape::Records);
        assert!(whole(&s).await.has_unreadable());
        s.apply(vec![put_entry(2, "beside")]).await.unwrap();
        close(s).await;
        let s = open_as(&dir, StoreShape::Image);
        close(s).await;
        let s = open_as(&dir, StoreShape::Records);
        assert!(on_disk(&s).contains(&stored[0]));
        close(s).await;

        std::fs::write(key_file, key).unwrap();
        let s = open_as(&dir, StoreShape::Records);
        let key = &stored[0].0;
        assert_eq!(s.get_resource(key).await.as_ref(), held.get(key));
    }
}
