//! `StoreMesh` — public wrapper for engenho-store's Raft group.
//!
//! ★ Every read on this handle is TAPPABLE: inside
//! [`crate::recording_reads`] it records the kind it asked for, and a read
//! that names no kind — a watch, a visit over the whole catalog — records
//! that it is unbounded rather than recording nothing. See
//! [`crate::read_tap`]. A read made outside a recording pays one failed
//! task-local lookup and allocates nothing.
//!
//! Mirrors `engenho-revoada::consensus::RaftMesh` but for the
//! resource catalog. K8s API operations (apiserver) decompose into
//! `propose` of typed [`crate::ResourceCommand`]s through this
//! handle; reads go through `get` / `list` on the local catalog
//! (every node has the full data via Raft replication).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use engenho_substrate::{OwnedTask, TaskStop};
use openraft::error::{CheckIsLeaderError, RaftError};
use openraft::raft::ClientWriteResponse;
use openraft::{BasicNode, Config, Raft};
use tokio::sync::mpsc;

use crate::command::{LoggedCommand, ResourceCommand};
use crate::fjall_store::{FjallStore, Flushed, ImageTripwire};
use crate::network::{InProcessRouter, RpcRequest};
use crate::object_churn::{ObjectChurnDetector, ObjectChurnReport};
use crate::pagination::PageAtRevision;
use crate::read::{ReadConsistency, ReadRefused};
use crate::read_tap::{record_every, record_kind};
use crate::resource::{ListScope, ResourceKey, ResourceValue};
use crate::state::ResourceCatalog;
use crate::store::InMemoryStore;
use crate::type_config::{ApplyResult, RaftNodeId, TypeConfig};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("openraft config invalid: {0}")]
    ConfigInvalid(String),
    #[error("raft initialize failed: {0}")]
    InitializeFailed(String),
    #[error("client_write failed: {0}")]
    ClientWriteFailed(String),
    #[error("raft fatal: {0}")]
    Fatal(String),
    /// The durable image could not be written by [`StoreMesh::flush`]. The
    /// log still holds every applied entry, so nothing acknowledged is lost;
    /// the next boot replays them. Boxed so the error stays one pointer wide
    /// in every `Result` that carries it.
    #[error("persist the applied image: {0}")]
    Persist(Box<openraft::StorageError<RaftNodeId>>),
}

engenho_substrate::impl_error_kind! {
    StoreError {
        (ConfigInvalid(_)) => "config_invalid",
        (InitializeFailed(_)) => "initialize_failed",
        (ClientWriteFailed(_)) => "client_write_failed",
        (Fatal(_)) => "fatal",
        (Persist(_)) => "persist_failed",
    }
}

/// Why a read could not be FENCED — [`StoreMesh::linearizable_read`]'s only
/// failure surface.
///
/// Kept apart from [`StoreError`] on purpose. A `StoreError` says the store
/// as a whole is failing: a proposal that did not commit, a core that
/// stopped, an image that would not write. None of those is what this says.
/// This says the store is healthy and the read was simply asked of a replica
/// that cannot promise it is current — which is a routing fact, not a
/// failure of the store, and is answered by asking the leader instead.
/// Keeping it out of `StoreError` also keeps the controllers' exhaustive
/// `store_class` / `store_scope` tables honest: every arm there is a
/// whole-store failure that must stop a sweep, and neither of these is.
///
/// There is no variant that means "I could not check": a fence that cannot
/// confirm leadership is [`Self::NoQuorum`], never a silent `Ok`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotFenced {
    /// This replica is not the leader, so no heartbeat it sends proves
    /// anything about the commit index. `leader` is whom to ask instead,
    /// and is `None` while the group has no leader at all (an election is
    /// in flight, or quorum is gone).
    NotLeader { leader: Option<RaftNodeId> },
    /// This replica believes it leads, and a quorum of voters did not say
    /// so within the heartbeat interval. Its state machine may already be
    /// behind a newer leader's, so its revision is NOT a linearization
    /// point. `answered` is who did reply, including this node.
    NoQuorum {
        answered: BTreeSet<RaftNodeId>,
        cluster: String,
    },
    /// The Raft core is gone — shut down, or stopped by a storage error.
    /// Nothing about this node's state machine can be read as current.
    Fatal(String),
}

impl std::fmt::Display for NotFenced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotLeader { leader: Some(id) } => {
                write!(f, "not the leader; node {id} is — ask it for this read")
            }
            Self::NotLeader { leader: None } => {
                f.write_str("not the leader, and this node knows of no leader to forward to")
            }
            Self::NoQuorum { answered, cluster } => write!(
                f,
                "leadership unconfirmed: {} of the voters in {cluster} answered the fence",
                answered.len()
            ),
            Self::Fatal(reason) => write!(f, "raft stopped, so no read is fenced: {reason}"),
        }
    }
}

impl std::error::Error for NotFenced {}

engenho_substrate::impl_error_kind! {
    NotFenced {
        { NotLeader { .. } } => "not_leader",
        { NoQuorum { .. } } => "no_quorum",
        (Fatal(_)) => "raft_fatal",
    }
}

/// What [`StoreMesh::flush`] did, per backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum MeshFlushed {
    /// The in-memory backend: nothing outlives the process, so there is no
    /// image to write and nothing a boot could replay.
    Ephemeral,
    /// The durable backend's answer — see [`Flushed`].
    Durable(Flushed),
}

/// The store backend a [`StoreMesh`] is built over. Both variants
/// impl the same four openraft v2 traits + the same read/watch
/// surface; the enum routes the handle-side reads to whichever was
/// chosen at construction. The ephemeral [`InMemoryStore`] stays the
/// test double; [`FjallStore`] is the durable backend that survives
/// restart.
#[derive(Clone)]
enum StoreBackend {
    Memory(InMemoryStore),
    Fjall(FjallStore),
}

impl StoreBackend {
    async fn get_resource(&self, key: &ResourceKey) -> Option<ResourceValue> {
        match self {
            Self::Memory(s) => s.get_resource(key).await,
            Self::Fjall(s) => s.get_resource(key).await,
        }
    }

    /// The current MVCC revision, WITHOUT cloning the catalog.
    async fn current_revision(&self) -> crate::revision::Revision {
        match self {
            Self::Memory(s) => s.current_revision().await,
            Self::Fjall(s) => s.current_revision().await,
        }
    }

    /// List + revision without cloning the catalog's watch-replay ring — see
    /// [`crate::store::InMemoryStore::list_at_revision`] for the measurement
    /// that motivated it.
    async fn list_at_revision(
        &self,
        group: &str,
        version: &str,
        kind: &str,
        namespace: Option<&str>,
    ) -> (Vec<(ResourceKey, ResourceValue)>, crate::revision::Revision) {
        match self {
            Self::Memory(s) => s.list_at_revision(group, version, kind, namespace).await,
            Self::Fjall(s) => s.list_at_revision(group, version, kind, namespace).await,
        }
    }

    /// One page + revision under ONE backend guard, cloning only the page —
    /// see [`crate::store::InMemoryStore::list_page_at_revision`].
    async fn list_page_at_revision(
        &self,
        scope: ListScope<'_>,
        after: Option<&ResourceKey>,
        limit: usize,
    ) -> PageAtRevision {
        match self {
            Self::Memory(s) => s.list_page_at_revision(scope, after, limit).await,
            Self::Fjall(s) => s.list_page_at_revision(scope, after, limit).await,
        }
    }

    /// Run `read` over the backend's catalog under ONE guard — see
    /// [`InMemoryStore::read_catalog`]. Every catalog read on
    /// [`StoreMesh`] that is not one of the older per-backend pairs above
    /// goes through here, so a new accessor is written once, not twice.
    async fn read<R>(&self, read: impl FnOnce(&ResourceCatalog) -> R) -> R {
        match self {
            Self::Memory(s) => s.read_catalog(read).await,
            Self::Fjall(s) => s.read_catalog(read).await,
        }
    }

    async fn watch_from(
        &self,
        opts: crate::watch_backend::WatchOpts,
    ) -> Result<crate::watch_backend::WatchStream, crate::watch_backend::WatchGone> {
        match self {
            Self::Memory(s) => s.watch_from(opts).await,
            Self::Fjall(s) => s.watch_from(opts).await,
        }
    }

    async fn watch_subscribe(
        &self,
    ) -> Result<crate::watch_backend::WatchStream, crate::watch_backend::WatchGone> {
        match self {
            Self::Memory(s) => s.watch_subscribe().await,
            Self::Fjall(s) => s.watch_subscribe().await,
        }
    }

    async fn watch_subscriber_count(&self) -> usize {
        match self {
            Self::Memory(s) => s.watch_subscriber_count().await,
            Self::Fjall(s) => s.watch_subscriber_count().await,
        }
    }

    /// `true` if the underlying store already holds Raft state. The
    /// in-memory store is never durably initialized — it always reports
    /// `false` so the ephemeral path always initializes on `start`.
    async fn is_initialized(&self) -> bool {
        match self {
            Self::Memory(_) => false,
            Self::Fjall(s) => s.is_initialized().await,
        }
    }

    async fn quiesce_bookmarks(&self) -> TaskStop {
        match self {
            Self::Memory(s) => s.quiesce_bookmarks().await,
            Self::Fjall(s) => s.quiesce_bookmarks().await,
        }
    }

    async fn flush(&self) -> Result<MeshFlushed, StoreError> {
        match self {
            Self::Memory(_) => Ok(MeshFlushed::Ephemeral),
            Self::Fjall(s) => s
                .flush()
                .await
                .map(MeshFlushed::Durable)
                .map_err(|e| StoreError::Persist(Box::new(e))),
        }
    }
}

/// How [`StoreMesh::quiesce`] left each background task the mesh owns.
///
/// One field per owned task. `quiesce` destructures `StoreMesh` without
/// `..`, so a new field on the mesh does not compile (E0027) until quiesce
/// names it — stopped here, or bound to `_` with the reason it is not a
/// task. Choosing `_` wrongly is caught only by review.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub struct Quiesced {
    /// The raft RPC pump: the task that feeds peer RPCs from the router
    /// into `raft`.
    pub rpc_pump: TaskStop,
    /// The store's bookmark ticker, which holds an upgraded store reference
    /// for the length of each tick.
    pub bookmark_ticker: TaskStop,
}

impl Quiesced {
    /// `true` if either task had panicked before it was stopped — it is gone
    /// now, but it had stopped doing its job some time before.
    pub fn any_panicked(&self) -> bool {
        self.rpc_pump == TaskStop::Panicked || self.bookmark_ticker == TaskStop::Panicked
    }
}

/// How long [`StoreMesh::terminate`] waits for the state machine to catch up
/// to the log before it flushes anyway — and says at WARN that it did.
///
/// Long enough for a batch of applies a stop found in flight; short enough
/// that a replica whose uncommitted tail can never commit (its RPC pump is
/// stopped by [`StoreMesh::quiesce`], so no leader can advance its commit
/// index again) does not hold the stop open for the full wait every time.
pub const SETTLE_WITHIN: Duration = Duration::from_secs(2);

/// How far the state machine got before [`StoreMesh::settle`] stopped
/// waiting for it.
///
/// Two arms rather than a `bool`, because the two outcomes ask different
/// things of the caller: [`Self::Caught`] means a flush now leaves the next
/// boot nothing to replay, while [`Self::TimedOut`] means the stop is about
/// to defer `last_log - applied` entries to the next boot — durable, never
/// lost, but not the clean stop it looks like from the outside. A `bool`
/// would log the same line for both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Settled {
    /// The state machine has applied every entry the log holds.
    Caught {
        /// The index both positions met at.
        applied: u64,
    },
    /// The wait ran out — or raft stopped publishing metrics — with the
    /// state machine still behind the log.
    TimedOut {
        /// Where the state machine stood when the wait gave up.
        applied: u64,
        /// The last index the log holds: what `applied` had to reach.
        last_log: u64,
    },
}

/// Raft-replicated K8s resource store.
pub struct StoreMesh {
    raft: Raft<TypeConfig>,
    store: StoreBackend,
    node_id: RaftNodeId,
    listen_addr: String,
    router: InProcessRouter,
    /// Feeds peer RPCs from the router into `raft`, holding a `Raft` clone.
    /// Owned so [`Self::quiesce`] can abort AND await it.
    rpc_pump: OwnedTask,
    /// Counts the writes that LANDED, per (object, [`crate::scope`]). The
    /// outside view of a controller's claim to have changed nothing — see
    /// [`Self::object_churn`].
    churn: ObjectChurnDetector,
}

impl StoreMesh {
    /// Start an EPHEMERAL (in-memory) store mesh — the test / dev
    /// path. Process restart discards all state. For durable
    /// single-node restart-safe storage use [`Self::start_durable`].
    pub async fn start(
        node_id: RaftNodeId,
        listen_addr: String,
        router: InProcessRouter,
        config: Arc<Config>,
    ) -> Result<Self, StoreError> {
        let store = InMemoryStore::new();
        Self::start_with_backend(
            node_id,
            listen_addr,
            router,
            config,
            store.clone(),
            store.clone(),
            StoreBackend::Memory(store),
        )
        .await
    }

    /// Start a DURABLE store mesh backed by a fjall keyspace at
    /// `store_path`. The keyspace is opened (or created) + hydrated
    /// before `Raft::new`, so openraft sees any persisted vote / log /
    /// applied position and resumes WITHOUT re-initializing. On a
    /// fresh dir the store is empty and the caller must call
    /// [`Self::initialize_if_fresh`] (or [`Self::start_or_resume`],
    /// which does it for you).
    ///
    /// # Errors
    ///
    /// Returns [`StoreError::Fatal`] if the keyspace can't be opened /
    /// hydrated or `Raft::new` fails.
    pub async fn start_durable(
        node_id: RaftNodeId,
        listen_addr: String,
        router: InProcessRouter,
        config: Arc<Config>,
        store_path: impl Into<std::path::PathBuf>,
    ) -> Result<Self, StoreError> {
        Self::start_fjall(
            node_id,
            listen_addr,
            router,
            config,
            FjallStore::open(store_path)?,
        )
        .await
    }

    /// [`Self::start_durable`], reporting the store's durable-image tripwire
    /// into `would_reject` — the process's one ledger, so a hit at boot
    /// reaches `engenho_would_reject_total{gate="store_image",reason=…}`
    /// rather than a counter only this store can read.
    ///
    /// # Errors
    ///
    /// As [`Self::start_durable`].
    pub async fn start_durable_with(
        node_id: RaftNodeId,
        listen_addr: String,
        router: InProcessRouter,
        config: Arc<Config>,
        store_path: impl Into<std::path::PathBuf>,
        would_reject: Arc<engenho_substrate::WouldRejectLedger>,
    ) -> Result<Self, StoreError> {
        Self::start_fjall(
            node_id,
            listen_addr,
            router,
            config,
            FjallStore::open_with(store_path, would_reject)?,
        )
        .await
    }

    /// The tail both durable starts share: the store is the log store, the
    /// state machine and the read backend, so how it was opened is settled
    /// once, by the caller, and never twice here.
    async fn start_fjall(
        node_id: RaftNodeId,
        listen_addr: String,
        router: InProcessRouter,
        config: Arc<Config>,
        store: FjallStore,
    ) -> Result<Self, StoreError> {
        Self::start_with_backend(
            node_id,
            listen_addr,
            router,
            config,
            store.clone(),
            store.clone(),
            StoreBackend::Fjall(store),
        )
        .await
    }

    /// Start a durable mesh AND initialize it iff the store is fresh
    /// (no persisted vote / applied position). On a restart this is a
    /// no-op for initialization — openraft resumes from disk. The
    /// boolean in the return tuple is `true` when the mesh was freshly
    /// initialized this call, `false` when it resumed existing state.
    ///
    /// # Errors
    ///
    /// Propagates [`Self::start_durable`] + initialize failures.
    pub async fn start_or_resume(
        node_id: RaftNodeId,
        listen_addr: String,
        router: InProcessRouter,
        config: Arc<Config>,
        store_path: impl Into<std::path::PathBuf>,
    ) -> Result<(Self, bool), StoreError> {
        let mesh = Self::start_durable(node_id, listen_addr, router, config, store_path).await?;
        let initialized = mesh.initialize_if_fresh().await?;
        Ok((mesh, initialized))
    }

    /// [`Self::start_or_resume`], reporting the store's durable-image
    /// tripwire into the process's one `would_reject` ledger — see
    /// [`Self::start_durable_with`]. This is the call a daemon that owns a
    /// ledger boots through.
    ///
    /// # Errors
    ///
    /// Propagates [`Self::start_durable_with`] + initialize failures.
    pub async fn start_or_resume_with(
        node_id: RaftNodeId,
        listen_addr: String,
        router: InProcessRouter,
        config: Arc<Config>,
        store_path: impl Into<std::path::PathBuf>,
        would_reject: Arc<engenho_substrate::WouldRejectLedger>,
    ) -> Result<(Self, bool), StoreError> {
        let mesh = Self::start_durable_with(
            node_id,
            listen_addr,
            router,
            config,
            store_path,
            would_reject,
        )
        .await?;
        let initialized = mesh.initialize_if_fresh().await?;
        Ok((mesh, initialized))
    }

    /// Shared raft + rpc-task wiring. The store is passed three times
    /// — as the log store, the state machine, and the read-side
    /// backend handle — all clones of the same underlying store.
    async fn start_with_backend<LS, SM>(
        node_id: RaftNodeId,
        listen_addr: String,
        router: InProcessRouter,
        config: Arc<Config>,
        log_store: LS,
        state_machine: SM,
        backend: StoreBackend,
    ) -> Result<Self, StoreError>
    where
        LS: openraft::storage::RaftLogStorage<TypeConfig>,
        SM: openraft::storage::RaftStateMachine<TypeConfig>,
    {
        let (tx_rpc, mut rx_rpc) = mpsc::channel::<RpcRequest>(256);

        let raft =
            Raft::<TypeConfig>::new(node_id, config, router.clone(), log_store, state_machine)
                .await
                .map_err(|e| StoreError::Fatal(e.to_string()))?;

        router.register(node_id, tx_rpc).await;

        let raft_for_rpc = raft.clone();
        let rpc_pump = OwnedTask::spawn(async move {
            while let Some(req) = rx_rpc.recv().await {
                match req {
                    RpcRequest::AppendEntries(rpc, reply) => {
                        if let Ok(resp) = raft_for_rpc.append_entries(rpc).await {
                            let _ = reply.send(resp);
                        }
                    }
                    RpcRequest::Vote(rpc, reply) => {
                        if let Ok(resp) = raft_for_rpc.vote(rpc).await {
                            let _ = reply.send(resp);
                        }
                    }
                    RpcRequest::InstallSnapshot(rpc, reply) => {
                        if let Ok(resp) = raft_for_rpc.install_snapshot(rpc).await {
                            let _ = reply.send(resp);
                        }
                    }
                }
            }
        });

        Ok(Self {
            raft,
            store: backend,
            node_id,
            listen_addr,
            router,
            rpc_pump,
            churn: ObjectChurnDetector::new(),
        })
    }

    /// `true` if the underlying store already holds Raft state (a
    /// vote was persisted OR a command was applied). In-memory meshes
    /// always report `false`.
    pub async fn is_initialized(&self) -> bool {
        self.store.is_initialized().await
    }

    /// Initialize the singleton cluster ONLY when the store is fresh.
    /// Returns `true` if it initialized, `false` if the store already
    /// held state (a restart — calling `initialize` again would error).
    ///
    /// # Errors
    ///
    /// Propagates [`Self::initialize_singleton`] failures on a fresh
    /// store.
    pub async fn initialize_if_fresh(&self) -> Result<bool, StoreError> {
        if self.is_initialized().await {
            return Ok(false);
        }
        self.initialize_singleton().await?;
        Ok(true)
    }

    pub async fn initialize_singleton(&self) -> Result<(), StoreError> {
        let mut members = BTreeMap::new();
        members.insert(
            self.node_id,
            BasicNode {
                addr: self.listen_addr.clone(),
            },
        );
        self.raft
            .initialize(members)
            .await
            .map_err(|e| StoreError::InitializeFailed(e.to_string()))?;
        Ok(())
    }

    pub async fn initialize_with_voters(
        &self,
        voters: Vec<(RaftNodeId, String)>,
    ) -> Result<(), StoreError> {
        let mut members = BTreeMap::new();
        for (id, addr) in voters {
            members.insert(id, BasicNode { addr });
        }
        self.raft
            .initialize(members)
            .await
            .map_err(|e| StoreError::InitializeFailed(e.to_string()))?;
        Ok(())
    }

    /// Replicate `cmd` and return what the state machine did with it.
    ///
    /// Every proposal is logged under [`crate::command::ApplySemantics::CURRENT`]:
    /// an identical `Put` or `Patch` comes back
    /// [`crate::ResourceOp::Unchanged`] with the revision untouched.
    pub async fn propose(&self, cmd: ResourceCommand) -> Result<ApplyResult, StoreError> {
        // Classified BEFORE the command moves into the log entry, and kept
        // as the key alone: the detector counts objects, never their
        // contents. This is the ONE clone on the path, and it is forced —
        // the command is consumed by the Raft write, and the outcome that
        // decides whether the key is counted is not known until that write
        // returns, so the key has to be owned across the await. A write
        // that comes back `Unchanged` pays for a clone it does not use;
        // knowing that in advance would mean knowing the outcome in
        // advance.
        let written = cmd.write_target();
        let resp: ClientWriteResponse<TypeConfig> = self
            .raft
            .client_write(LoggedCommand::proposed(cmd))
            .await
            .map_err(|e| StoreError::ClientWriteFailed(e.to_string()))?;
        // AFTER the write returns, so what is counted is what the state
        // machine DID rather than what the caller asked for — an identical
        // Put comes back `Unchanged` and does not count.
        self.churn.observe(
            &written,
            crate::scope::current_controller(),
            resp.data.op,
            Instant::now(),
        );
        Ok(resp.data)
    }

    /// Which objects are being rewritten far more often than a settled
    /// reconciler rewrites them, and by whom.
    ///
    /// The store's outside view of a claim each controller makes about
    /// itself. A controller whose change-detection is broken writes an
    /// equal-but-not-identical object every tick and reports the sweep as
    /// changed-nothing, because the counter it reports IS the broken one;
    /// the writes still arrive here, and here they are counted by outcome.
    ///
    /// Attribution comes from the [`crate::scope`] the calling future ran
    /// in — see [`crate::scoped`] — so a caller that enters no scope is
    /// named [`crate::UNSCOPED`] rather than guessed at.
    ///
    /// Returns [`ObjectChurnReport`], not a bare `Vec`: rows are not the
    /// whole story. The table is bounded, and a multi-key `Txn` has no
    /// single object to key a row by at all, so the report carries a
    /// counter for each — an empty row list is only a quiet cluster when
    /// both are zero.
    ///
    /// Named apart from `engenho_runtime::ProposeRate`, which answers the
    /// neighbouring question (is a controller ticking without ever
    /// settling) from the runtime's vantage rather than the store's — see
    /// [`crate::object_churn`].
    #[must_use]
    pub fn object_churn(&self) -> ObjectChurnReport {
        self.churn.report(Instant::now())
    }

    /// Read a single resource by typed key — synchronous catalog
    /// read (no Raft round-trip needed; the local replica has the
    /// data once apply has caught up).
    pub async fn get(&self, key: &ResourceKey) -> Option<ResourceValue> {
        record_kind(&key.group, &key.version, &key.kind);
        self.store.get_resource(key).await
    }

    /// List resources matching (group, version, kind), optionally
    /// namespace-scoped — dropping the snapshot revision.
    ///
    /// Thin wrapper over [`Self::list_at_revision`]: callers that need
    /// the atomic list-then-watch resume point MUST use that instead.
    /// This method exists for the (rare) callers that only want the
    /// items.
    pub async fn list(
        &self,
        group: &str,
        version: &str,
        kind: &str,
        namespace: Option<&str>,
    ) -> Vec<(ResourceKey, ResourceValue)> {
        // The read is recorded by `list_at_revision`, which is where it
        // happens; recording here too would only insert the same kind twice.
        self.list_at_revision(group, version, kind, namespace)
            .await
            .0
    }

    /// List resources matching (group, version, kind), optionally
    /// namespace-scoped, AND the snapshot [`Revision`] read under the
    /// SAME backend guard — atomically.
    ///
    /// This is the atomic list-then-watch primitive the apiserver
    /// builds its `LIST` envelope on. Both the items and `rev` are read
    /// under ONE lock of the backend's catalog, so they are a consistent
    /// snapshot of each other. A
    /// client that LISTs at the returned `rev` then `watch_from(rev)`
    /// resumes from exactly that snapshot boundary — gap-free + dup-free.
    ///
    /// Returns `current_revision` (the dense MVCC counter the watch
    /// backend keys on), NEVER `last_applied_index` (the Raft log
    /// index) — the latter is the load-bearing bug item 4 fixes.
    pub async fn list_at_revision(
        &self,
        group: &str,
        version: &str,
        kind: &str,
        namespace: Option<&str>,
    ) -> (Vec<(ResourceKey, ResourceValue)>, crate::revision::Revision) {
        // ★ NOT a catalog clone (the removed `current_catalog()`). That
        // copied the whole catalog — including its 8192-entry watch-replay
        // history ring — so serving a
        // LIST cost time proportional to the cluster's AGE rather than to the
        // number of objects listed. Measured 2026-09-14: 4.4ms → 31.8ms as the
        // ring filled while ONE object existed, plateauing exactly at the cap;
        // on rio, whose ring held ~100KB Helm release Secrets, the same clone
        // pushed a single write to 12s fresh and 60s+ after hours and wedged
        // Flux for five days. Atomicity is unchanged and in fact tightened:
        // items and revision now come from one guard, not from a clone.
        record_kind(group, version, kind);
        self.store
            .list_at_revision(group, version, kind, namespace)
            .await
    }

    /// One page of resources matching (group, version, kind), optionally
    /// namespace-scoped, AND the [`crate::revision::Revision`] read under
    /// the SAME backend guard — so the items + the reported revision are
    /// mutually consistent FOR THIS CALL. The range-pagination sibling of
    /// [`Self::list_at_revision`].
    ///
    /// ★ NOT a catalog clone (the removed `current_catalog()`). That
    /// deep-cloned every resource plus the 8192-entry watch-replay ring,
    /// and this runs once per PAGE of every
    /// informer relist: after a restart every client relists at once, so a
    /// per-page clone multiplies the cost that wedged Flux on rio by the
    /// number of pages. The page is read under one guard, over the scope's
    /// own run of keys (see [`ListScope`]), and only its items are cloned.
    ///
    /// ## Consistency: per-call read, NOT cross-page snapshot isolation
    ///
    /// Each call reads the CURRENT catalog; the returned `snapshot_rev` is
    /// the live revision at THIS call. Across a page SERIES this is
    /// cursor-based pagination (gap/dup-free for a quiescent key set, and a
    /// PRE-cursor late insert cannot resurface), NOT true MVCC snapshot
    /// isolation: a POST-cursor insert committed between page calls WILL
    /// appear on a later page, because the next call reads the live catalog
    /// rather than reading AS OF the token's first-page revision. The
    /// `snapshot_rev` baked into the continue token is the envelope
    /// `resourceVersion` LABEL, not a read-isolation mechanism. A series
    /// that must be one snapshot reads each page with
    /// [`Self::list_page_consistent`] at
    /// [`crate::ReadConsistency::Exact`] of the first page's revision (T3.9b).
    ///
    /// Returns `(items, snapshot_rev, next, remaining)` — the fields of
    /// [`PageAtRevision`]:
    ///   * `items` — up to `limit` `(key, value)` pairs starting strictly
    ///     after `after`, in total key order.
    ///   * `snapshot_rev` — the catalog revision at this call (the LABEL
    ///     reported in the LIST envelope `resourceVersion`).
    ///   * `next` — the cursor key for the following page (the last
    ///     emitted key iff more matching items remain), else `None`.
    ///   * `remaining` — count of still-unreturned matching items.
    pub async fn list_page_at_revision(
        &self,
        group: &str,
        version: &str,
        kind: &str,
        namespace: Option<&str>,
        after: Option<&ResourceKey>,
        limit: usize,
    ) -> (
        Vec<(ResourceKey, ResourceValue)>,
        crate::revision::Revision,
        Option<ResourceKey>,
        u64,
    ) {
        record_kind(group, version, kind);
        let PageAtRevision {
            items,
            revision,
            next,
            remaining,
        } = self
            .store
            .list_page_at_revision(
                ListScope::new(group, version, kind, namespace),
                after,
                limit,
            )
            .await;
        (items, revision, next, remaining)
    }

    // ── Reads under a ReadConsistency (T3.9b) ──────────────────────────
    //
    // The contract a LIST or GET's resourceVersion + resourceVersionMatch
    // names: see [`crate::read`] for the table. Each read first waits, up to
    // `wait`, for this replica to reach the revision the consistency needs
    // (upstream waits `blockTimeout`, 3 s), then judges and reads under ONE
    // guard. The wait only decides how long to be patient; the judgement
    // under the guard decides the answer, so a rewind (a snapshot install, a
    // restore) between the two is refused rather than served.

    /// One page of `scope` read under `consistency`: items strictly after
    /// `after`, up to `limit` (`0` = all), with the revision they are at —
    /// the head for [`crate::ReadConsistency::Latest`] and
    /// [`crate::ReadConsistency::NotOlderThan`], the named revision itself
    /// for [`crate::ReadConsistency::Exact`].
    ///
    /// Reading every page of a series at [`crate::ReadConsistency::Exact`]
    /// of the first page's revision makes the series one snapshot, while
    /// that revision's history is retained.
    ///
    /// # Errors
    ///
    /// * [`crate::ReadRefused::TooLarge`] when this replica has not reached
    ///   the revision `consistency` needs within `wait` (upstream's 504).
    /// * [`crate::ReadRefused::Expired`] when an exact revision is below the
    ///   compaction floor (upstream's 410).
    pub async fn list_page_consistent(
        &self,
        scope: ListScope<'_>,
        after: Option<&ResourceKey>,
        limit: usize,
        consistency: ReadConsistency,
        wait: Duration,
    ) -> Result<PageAtRevision, ReadRefused> {
        record_kind(scope.group, scope.version, scope.kind);
        self.catch_up(consistency, wait).await;
        self.store
            .read(|c| c.read_page(scope, after, limit, consistency))
            .await
    }

    /// One resource read under `consistency`: [`Self::list_page_consistent`]
    /// for a single key. `Ok(None)` means the key did not exist at the
    /// revision read.
    ///
    /// # Errors
    ///
    /// As [`Self::list_page_consistent`].
    pub async fn get_consistent(
        &self,
        key: &ResourceKey,
        consistency: ReadConsistency,
        wait: Duration,
    ) -> Result<Option<ResourceValue>, ReadRefused> {
        record_kind(&key.group, &key.version, &key.kind);
        self.catch_up(consistency, wait).await;
        self.store.read(|c| c.read_one(key, consistency)).await
    }

    /// Wait, up to `wait`, for this replica to reach the revision
    /// `consistency` needs. Whether it did is not returned: the read that
    /// follows judges that under its own guard.
    async fn catch_up(&self, consistency: ReadConsistency, wait: Duration) {
        if let Some(required) = consistency.required() {
            self.wait_for_revision(required, wait).await;
        }
    }

    // ── The catalog's read surface: scalars and single-guard reads ─────
    //
    // ★ THERE IS NO WHOLE-CATALOG READ, AND THERE CANNOT BE ONE (T3.2b).
    // `current_catalog()` used to hand the catalog out by value, so reading
    // one integer — `.revision()`, `.last_applied_index` — deep-cloned every
    // resource plus the 8192-entry watch-replay ring (two full resource
    // bodies per entry) under the lock `apply` needs. Measured on rio: each
    // watch establishment cost hundreds of MB of memcpy, stalling writes for
    // tens of seconds at ~2 cores while FluxCD held dozens of watches.
    //
    // The catalog is now crate-private and the crate denies
    // `private_interfaces`, so a `pub fn` returning it does not compile.
    // What remains is the shape below: a scalar, one key, or a visitor that
    // runs under ONE guard and clones only what the caller keeps.

    /// The current MVCC revision, read WITHOUT cloning the catalog.
    pub async fn current_revision(&self) -> crate::revision::Revision {
        self.store.current_revision().await
    }

    /// The current MVCC revision, behind a REAL READ FENCE: openraft's
    /// read-index. Returns the revision only after this node has confirmed,
    /// by heartbeating a quorum of voters, that it still leads, and after
    /// its state machine has applied everything committed at that moment.
    ///
    /// This is what "linearizable" has to mean and what
    /// [`Self::current_revision`] does not: a local state-machine read on a
    /// replica that was deposed, or on a leader that has been partitioned
    /// away, returns a revision from before writes it never saw. Both nodes
    /// are up and answering; both would report a stale number as a current
    /// one. The fence is the only thing that tells those apart, so a caller
    /// that claims a read is linearizable — `/readyz`, a scheduler deciding
    /// on what it believes is the whole cluster — calls this.
    ///
    /// # Errors
    ///
    /// [`NotFenced`], and ONLY that: there is no fallback to
    /// [`Self::current_revision`] on a failed fence, because a revision
    /// returned that way is exactly the unfenced number the caller asked
    /// not to be given.
    pub async fn linearizable_read(&self) -> Result<crate::revision::Revision, NotFenced> {
        match self.raft.ensure_linearizable().await {
            Ok(_) => Ok(self.current_revision().await),
            Err(RaftError::APIError(CheckIsLeaderError::ForwardToLeader(to))) => {
                Err(NotFenced::NotLeader {
                    leader: to.leader_id,
                })
            }
            Err(RaftError::APIError(CheckIsLeaderError::QuorumNotEnough(short))) => {
                Err(NotFenced::NoQuorum {
                    answered: short.got,
                    cluster: short.cluster,
                })
            }
            Err(RaftError::Fatal(fatal)) => Err(NotFenced::Fatal(fatal.to_string())),
        }
    }

    /// The Raft log index of the last entry applied to the catalog — the
    /// read-after-write position [`Self::wait_for_applied`] waits on, and
    /// what etcd's `Status` reports as `raftAppliedIndex`.
    pub async fn last_applied_index(&self) -> u64 {
        self.store.read(|c| c.last_applied_index).await
    }

    /// The compaction watermark: every change above it is still retained
    /// for replay; a resume point below it is refused with
    /// [`crate::revision::CompactedTooOld`]. A store that has just loaded
    /// from disk or a snapshot starts with it equal to
    /// [`Self::current_revision`] (T3.3).
    pub async fn compacted_revision(&self) -> crate::revision::Revision {
        self.store.read(ResourceCatalog::compacted_revision).await
    }

    /// One resource with its MVCC version metadata — [`Self::get`] plus the
    /// `(create_revision, mod_revision, version)` triple etcd reports.
    pub async fn get_with_meta(
        &self,
        key: &ResourceKey,
    ) -> Option<(ResourceValue, crate::revision::VersionMeta)> {
        record_kind(&key.group, &key.version, &key.kind);
        self.store
            .read(|c| c.get_with_meta(key).map(|(v, m)| (v.clone(), m)))
            .await
    }

    /// Visit every stored resource, in key order, under ONE guard.
    ///
    /// For a reader whose selection is not a [`ListScope`] — the etcd
    /// façade's `/registry` prefix, or its size of everything served.
    /// Nothing is cloned for it: `visit` sees each resource by reference and
    /// keeps what it needs.
    ///
    /// ★ `visit` RUNS UNDER THE LOCK `apply` TAKES. Filter and clone in it;
    /// render after this returns. A visitor that serializes every object
    /// holds every write for the length of that work.
    ///
    /// ★ RETURNS THE REVISION THE VISITED OBJECTS ARE AT, read under the same
    /// guard. A reader that reports the objects with a revision must use this
    /// one. A revision from a second call can be newer than the objects, and
    /// a client that lists at it and then watches from the revision after it
    /// never sees the writes that landed in between.
    pub async fn for_each_resource(
        &self,
        mut visit: impl FnMut(&ResourceKey, &ResourceValue, crate::revision::VersionMeta),
    ) -> crate::revision::Revision {
        // Every kind the store holds is handed to `visit`, so what this read
        // could return is not a set of kinds anyone can name ahead of it.
        record_every();
        self.store
            .read(|c| {
                for (key, (value, meta)) in &c.resources {
                    visit(key, value, *meta);
                }
                c.revision()
            })
            .await
    }

    /// Visit every retained change with `revision > from`, in revision
    /// order, under ONE guard — the watch replay's own window, without
    /// cloning the ring to read it.
    ///
    /// ★ `visit` RUNS UNDER THE LOCK `apply` TAKES; see
    /// [`Self::for_each_resource`].
    ///
    /// # Errors
    ///
    /// [`crate::revision::CompactedTooOld`] when `from` is below
    /// [`Self::compacted_revision`]; `visit` is then never called, so a
    /// caller cannot mistake a partial window for the whole one.
    pub async fn for_each_change_since(
        &self,
        from: crate::revision::Revision,
        mut visit: impl FnMut(&crate::revision::Change),
    ) -> Result<(), crate::revision::CompactedTooOld> {
        // The retained window holds changes of every kind; see
        // [`Self::for_each_resource`].
        record_every();
        self.store
            .read(|c| {
                for change in c.changes_after(from)? {
                    visit(change);
                }
                Ok(())
            })
            .await
    }

    /// Open a RESUMABLE, gap-free watch from `opts.from`. The
    /// subscription registers under the backend's catalog lock, so the
    /// replay snapshot + the live-tail attachment are one atomic act —
    /// no change committed during subscription is missed or doubled.
    /// Routes through [`StoreBackend`] so both Memory + Fjall get the
    /// single implementation.
    ///
    /// This is the entry point the apiserver hands to kubectl
    /// `--watch` + controller informers: list at revision R, then
    /// `watch_from(R)` resumes with no gap + no dup.
    ///
    /// # Errors
    ///
    /// * [`crate::watch_backend::WatchGone::AheadOfStore`] when
    ///   `opts.from` is past the current revision. It is judged under the
    ///   registration's own catalog lock, so a caller's earlier read of
    ///   [`Self::current_revision`] followed by a rewind (a restore, a
    ///   snapshot install) is caught here rather than served (T3.9a).
    /// * [`crate::watch_backend::WatchGone::CompactedTooOld`] when
    ///   `opts.from` is below the compaction watermark.
    pub async fn watch_from(
        &self,
        opts: crate::watch_backend::WatchOpts,
    ) -> Result<crate::watch_backend::WatchStream, crate::watch_backend::WatchGone> {
        // [`crate::watch_backend::WatchOpts`] carries no kind: the stream
        // carries whatever is written. A watch that recorded nothing would
        // let a watch-driven unit of work be observed as reading nothing.
        record_every();
        self.store.watch_from(opts).await
    }

    /// Subscribe to the LIVE-TAIL watch stream (compatibility shim over
    /// [`Self::watch_from`]) — attaches from the current revision
    /// forward with NO replay + NO bookmarks. Surfaces overflow as a
    /// typed [`crate::watch_backend::WatchGone::Overflow`] (the
    /// consumer re-lists / resumes), never a silent
    /// `broadcast::RecvError::Lagged`.
    ///
    /// # Errors
    ///
    /// Never: the live tail starts at the current revision, read under the
    /// registration's own lock. The `Result` matches `watch_from`.
    pub async fn watch(
        &self,
    ) -> Result<crate::watch_backend::WatchStream, crate::watch_backend::WatchGone> {
        // Unfiltered, like [`Self::watch_from`] it shims.
        record_every();
        self.store.watch_subscribe().await
    }

    /// Active watch subscriber count (live registry size; telemetry +
    /// test helper).
    pub async fn watch_subscriber_count(&self) -> usize {
        self.store.watch_subscriber_count().await
    }

    pub async fn is_leader(&self) -> bool {
        let metrics = self.raft.metrics().borrow().clone();
        metrics.current_leader == Some(self.node_id)
    }

    pub async fn wait_for_leadership(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut rx = self.raft.metrics().clone();
        loop {
            if rx.borrow().current_leader == Some(self.node_id) {
                return true;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            if tokio::time::timeout(remaining, rx.changed()).await.is_err() {
                return false;
            }
        }
    }

    /// Wait for the state-machine apply index to reach `target`
    /// or `timeout` elapses.
    pub async fn wait_for_applied(&self, target: u64, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if self.last_applied_index().await >= target {
                return true;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50.min(remaining.as_millis() as u64))).await;
        }
    }

    /// Wait until this replica's catalog reaches `target`, or `within`
    /// elapses. Returns whether it did.
    ///
    /// Woken by raft's metrics, not by a timer: every revision a catalog
    /// reaches comes from applying a log entry or installing a snapshot, and
    /// raft publishes new metrics after each. The metrics are marked seen
    /// BEFORE the catalog is checked, so an apply that lands after the check
    /// still wakes the wait.
    pub async fn wait_for_revision(
        &self,
        target: crate::revision::Revision,
        within: Duration,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + within;
        let mut metrics = self.raft.metrics();
        loop {
            metrics.borrow_and_update();
            if self.current_revision().await >= target {
                return true;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            match tokio::time::timeout(remaining, metrics.changed()).await {
                Ok(Ok(())) => {}
                // Raft has shut down (no more metrics will come) or the time
                // is up: the catalog is as far as it will get in time.
                Ok(Err(_)) | Err(_) => return self.current_revision().await >= target,
            }
        }
    }

    pub fn node_id(&self) -> RaftNodeId {
        self.node_id
    }

    /// Stop every background task the mesh owns — the raft RPC pump and
    /// the store's bookmark ticker — aborting AND awaiting each, so that on
    /// return neither holds anything of the store's.
    ///
    /// Takes `&self` so a shutdown can call it while the mesh is still
    /// behind an `Arc`, before `Arc::try_unwrap` + [`Self::terminate`].
    ///
    /// Afterwards: peers can no longer reach this node (a request is refused
    /// at the send, never accepted and then dropped), and watchers receive
    /// no more periodic bookmarks. Raft itself keeps running until
    /// `terminate`. One-way and idempotent: a second call reports
    /// [`TaskStop::AlreadyStopped`] for both tasks.
    ///
    /// What it cannot reach: a task outside the mesh that upgrades a
    /// `Weak<StoreMesh>` (the etcd façade does, per request). Draining those
    /// is the caller's job; nothing here prevents a new one.
    pub async fn quiesce(&self) -> Quiesced {
        // Exhaustive on purpose (no `..`): every field is a decision.
        let Self {
            // Not a task: stopped by `terminate` (`Raft::shutdown`).
            raft: _,
            // Owns the bookmark ticker, stopped below.
            store,
            // Plain data.
            node_id: _,
            listen_addr: _,
            // A registry of senders, not a task; `terminate` deregisters.
            router: _,
            rpc_pump,
            // Counters behind a mutex: no task, no handle, nothing to stop.
            // Left intact on purpose — a quiesced mesh's last minute of
            // write attribution is exactly what a shutdown investigation
            // wants, and clearing it here would erase it.
            churn: _,
        } = self;
        let rpc_pump = rpc_pump.stop().await;
        let bookmark_ticker = store.quiesce_bookmarks().await;
        Quiesced {
            rpc_pump,
            bookmark_ticker,
        }
    }

    /// Wait until the state machine has applied every entry the log holds,
    /// or `within` elapses — so that a flush made after this returns
    /// [`Settled::Caught`] leaves the next boot nothing to replay.
    ///
    /// The gap this closes: openraft applies on a state-machine worker that
    /// `Raft::shutdown` does not join, so an entry a driver had in flight
    /// when it was aborted can be applied AFTER a stop has flushed. Nothing
    /// is lost — the log holds every entry and the next boot replays it —
    /// but a stop that meant to leave nothing behind left something, and a
    /// replay is exactly what makes rolling back across a change to apply
    /// semantics unsafe.
    ///
    /// Woken by raft's metrics, the same watch [`Self::wait_for_revision`]
    /// uses. `last_applied` there is published by the raft core when the
    /// state-machine worker reports an apply, so this OBSERVES the worker
    /// instead of guessing at it, and both positions are read from one
    /// borrow, so they are never half a tick apart. The metrics are marked
    /// seen BEFORE the comparison, so an apply that lands between the check
    /// and the wait still wakes it.
    ///
    /// Not a fence against new writes: it settles the log as it stands, and
    /// a proposal accepted while it waits extends the log it is chasing.
    /// Call it once the writers are gone — [`Self::terminate`] calls it
    /// after [`Self::quiesce`].
    ///
    /// The target is the last LOG index, not the last committed one, because
    /// that is the same pair the next boot compares
    /// ([`crate::DurableImage::nothing_to_replay`]). A replica holding an
    /// uncommitted tail no leader can advance any more therefore waits out
    /// `within` and answers [`Settled::TimedOut`] — honest about the replay
    /// it is leaving, rather than reporting a clean stop it did not make.
    pub async fn settle(&self, within: Duration) -> Settled {
        let deadline = tokio::time::Instant::now() + within;
        let mut metrics = self.raft.metrics();
        loop {
            let (applied, last_log) = {
                let m = metrics.borrow_and_update();
                (
                    m.last_applied.map_or(0, |id| id.index),
                    m.last_log_index.unwrap_or(0),
                )
            };
            if applied >= last_log {
                return Settled::Caught { applied };
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Settled::TimedOut { applied, last_log };
            }
            match tokio::time::timeout(remaining, metrics.changed()).await {
                Ok(Ok(())) => {}
                // The time is up, or raft published its last metrics (the
                // core stopped): this is as far as the state machine goes.
                Ok(Err(_)) | Err(_) => return Settled::TimedOut { applied, last_log },
            }
        }
    }

    /// Bring the durable image up to the applied state, so the next boot
    /// replays nothing applied before this call — see
    /// [`FjallStore::flush`]. The in-memory backend answers
    /// [`MeshFlushed::Ephemeral`].
    ///
    /// Takes `&self` so a stop can call it while the mesh is still behind an
    /// `Arc`, after [`Self::quiesce`] and before `Arc::try_unwrap`: if a
    /// leaked clone then makes the unwrap fail and [`Self::terminate`] never
    /// runs, the image is already current. `terminate` flushes again as its
    /// last step, which answers `AlreadyDurable` unless something was applied
    /// in between.
    ///
    /// # Errors
    ///
    /// [`StoreError::Persist`] if the durable batch cannot be written.
    pub async fn flush(&self) -> Result<MeshFlushed, StoreError> {
        self.store.flush().await
    }

    /// The durable-image tripwire counts (T3.4) — see
    /// [`FjallStore::image_tripwire`]. `None` for the in-memory backend,
    /// which has no durable image to disagree with itself.
    pub async fn image_tripwire(&self) -> Option<ImageTripwire> {
        match &self.store {
            StoreBackend::Memory(_) => None,
            StoreBackend::Fjall(s) => Some(s.image_tripwire().await),
        }
    }

    /// Deregister from the router, [`Self::quiesce`] (awaiting both owned
    /// tasks), [`Self::settle`] the state machine, shut raft down, then
    /// [`Self::flush`] — so a clean stop leaves the next boot nothing to
    /// replay. A task that had panicked is logged at ERROR rather than read
    /// as a clean stop.
    ///
    /// `settle` runs BEFORE `Raft::shutdown` on purpose: the state-machine
    /// worker is not joined by it, so an entry a driver had in flight when
    /// it was aborted would otherwise be applied after the flush below and
    /// replayed on the next boot. The wait is bounded by [`SETTLE_WITHIN`],
    /// and one that gives up is logged at WARN naming the gap it leaves —
    /// never rounded up to a clean stop. Nothing is lost either way: the log
    /// holds every entry.
    ///
    /// Still true on return, and unrelated to durability: the state-machine
    /// worker holds a store clone that `Raft::shutdown` does not join, so
    /// that clone is released when the worker next runs, not necessarily
    /// before this returns. That is a fact about the `Arc` count a caller
    /// may be about to unwrap.
    ///
    /// # Errors
    ///
    /// [`StoreError::Persist`] if the final flush cannot be written.
    pub async fn terminate(self) -> Result<(), StoreError> {
        self.router.deregister(self.node_id).await;
        let quiesced = self.quiesce().await;
        if quiesced.any_panicked() {
            tracing::error!(
                node_id = self.node_id,
                ?quiesced,
                "a store background task had panicked before terminate"
            );
        }
        if let Settled::TimedOut { applied, last_log } = self.settle(SETTLE_WITHIN).await {
            tracing::warn!(
                node_id = self.node_id,
                applied,
                last_log,
                within = ?SETTLE_WITHIN,
                "the state machine did not catch up to the log before terminate; \
                 the next boot replays the gap"
            );
        }
        let _ = self.raft.shutdown().await;
        let flushed = self.store.flush().await?;
        tracing::info!(
            node_id = self.node_id,
            ?flushed,
            "store flushed at terminate"
        );
        Ok(())
    }
}

pub fn default_config(cluster_name: &str) -> Result<Arc<Config>, StoreError> {
    let cfg = Config {
        cluster_name: cluster_name.to_string(),
        heartbeat_interval: 250,
        election_timeout_min: 500,
        election_timeout_max: 1000,
        enable_tick: true,
        enable_heartbeat: true,
        enable_elect: true,
        ..Default::default()
    };
    let validated = cfg
        .validate()
        .map_err(|e| StoreError::ConfigInvalid(e.to_string()))?;
    Ok(Arc::new(validated))
}
