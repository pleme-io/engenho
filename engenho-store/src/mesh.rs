//! `StoreMesh` — public wrapper for engenho-store's Raft group.
//!
//! Mirrors `engenho-revoada::consensus::RaftMesh` but for the
//! resource catalog. K8s API operations (apiserver) decompose into
//! `propose` of typed [`crate::ResourceCommand`]s through this
//! handle; reads go through `get` / `list` on the local catalog
//! (every node has the full data via Raft replication).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::future::BoxFuture;

use openraft::raft::ClientWriteResponse;
use openraft::{BasicNode, Config, Raft};
use tokio::sync::mpsc;

use crate::HeldAge;
use crate::at_rest::SealFault;
use crate::comeback::{self, Comeback};
use crate::command::{LoggedCommand, Reason, ResourceCommand, TxnOp};
use crate::fjall_store::{FjallStore, Flushed, ImageTripwire};
use crate::format::{Format, Readers};
use crate::lease::{Lease, Noting};
use crate::light_road::{self, LightRoad, NewsGate};
use crate::network::{
    Carried, ForwardRefused, Forwarded, LearnerAsk, LearnerVerdict, MeshNetwork, Receives,
    RpcRequest, Standing, TellFailed,
};
use crate::owned_task::{OwnedTask, TaskStop};
use crate::pagination::PageAtRevision;
use crate::read::{ReadConsistency, ReadRefused};
use crate::records::StoreOptions;
use crate::resource::{ListScope, ResourceKey, ResourceValue};
use crate::room::Room;
use crate::state::{Heard, News, ResourceCatalog, Road};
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
    #[error("no leader is known to forward the write to")]
    NoLeader,
    #[error("the write was not forwarded to leader {leader}: {reason}")]
    LeaderUnreachable { leader: RaftNodeId, reason: String },
    /// A sealed kind cannot be written, or sealed data cannot be used, on this
    /// node. What is stored is untouched.
    #[error("{subject}: {fault}")]
    SecretUnreadable { subject: String, fault: SealFault },
    #[error("the store directory was still held {within:?} after terminate")]
    DirectoryStillHeld { within: Duration },
    #[error("no linearizable read: this replica cannot confirm it is current; leader: {leader:?}")]
    NotLinearizable { leader: Option<RaftNodeId> },
    /// This member's [`Guard`] did not let it through.
    #[error("{0}")]
    Refused(String),
    /// What this was written under was given again since.
    #[error("this member no longer has {0}")]
    Unheld(crate::hold::Under),
    /// The disk has less left than this member keeps free. Deleting goes on.
    #[error("the store is full: {free} bytes are left on its disk; delete something, or make room")]
    Full { free: u64 },
    /// The disk holds what this engenho cannot read. Nothing was changed.
    #[error("the store was written by {by} and holds {holds}; start that engenho on it again")]
    Newer { by: String, holds: String },
}

/// Asked about every command this member proposes, before it is proposed.
#[async_trait]
pub trait Guard: Send + Sync {
    /// `command` as it may be written.
    ///
    /// # Errors
    /// Why it may not.
    async fn admitted(
        &self,
        store: &StoreMesh,
        command: ResourceCommand,
    ) -> Result<ResourceCommand, String>;
}

engenho_substrate::impl_error_kind! {
    StoreError {
        (ConfigInvalid(_)) => "config_invalid",
        (InitializeFailed(_)) => "initialize_failed",
        (ClientWriteFailed(_)) => "client_write_failed",
        (Fatal(_)) => "fatal",
        (Persist(_)) => "persist_failed",
        NoLeader => "no_leader",
        { LeaderUnreachable { .. } } => "leader_unreachable",
        { SecretUnreadable { .. } } => "secret_unreadable",
        { DirectoryStillHeld { .. } } => "directory_still_held",
        { NotLinearizable { .. } } => "not_linearizable",
        (Refused(_)) => "refused",
        (Unheld(_)) => "unheld",
        { Full { .. } } => "full",
        { Newer { .. } } => "newer",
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
pub(crate) enum StoreBackend {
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

    async fn membership(&self) -> openraft::StoredMembership<RaftNodeId, BasicNode> {
        match self {
            Self::Memory(s) => s.membership().await,
            Self::Fjall(s) => s.membership().await,
        }
    }

    async fn standing_of(&self, node: RaftNodeId) -> Standing {
        let known = self.membership().await;
        Standing {
            named: known.membership().get_node(&node).is_some(),
            as_of: known.log_id().map(|at| at.index),
            in_term: known.log_id().map(|at| at.leader_id.term),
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
    pub(crate) async fn read<R>(&self, read: impl FnOnce(&ResourceCatalog) -> R) -> R {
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

    pub(crate) async fn choose_road(
        &self,
        command: LoggedCommand,
        term: u64,
        always_kept: &std::collections::BTreeSet<engenho_types::written::LightClass>,
    ) -> Road<ApplyResult> {
        match self {
            Self::Memory(s) => s.choose_road(command, term, always_kept).await,
            Self::Fjall(s) => s.choose_road(command, term, always_kept).await,
        }
    }

    pub(crate) async fn hear(&self, news: News) -> Heard {
        match self {
            Self::Memory(s) => s.hear(news).await,
            Self::Fjall(s) => s.hear(news).await,
        }
    }

    pub(crate) fn news_gate(&self) -> &NewsGate {
        match self {
            Self::Memory(s) => s.news_gate(),
            Self::Fjall(s) => s.news_gate(),
        }
    }

    fn room(&self) -> Room {
        match self {
            Self::Memory(_) => Room::Enough { free: None },
            Self::Fjall(s) => s.room(),
        }
    }

    async fn write_refusal(&self, cmd: &ResourceCommand) -> Option<StoreError> {
        match self {
            Self::Memory(_) => None,
            Self::Fjall(s) => s.write_refusal(cmd).await,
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

    fn release_witness(&self) -> Option<crate::fjall_store::ReleaseWitness> {
        match self {
            Self::Memory(_) => None,
            Self::Fjall(s) => Some(s.release_witness()),
        }
    }
}

pub const DIRECTORY_RELEASE_WITHIN: Duration = Duration::from_secs(10);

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

pub(crate) trait Registration: Send + Sync {
    fn deregister(&self, node: RaftNodeId) -> BoxFuture<'_, ()>;

    fn forward(
        &self,
        leader: RaftNodeId,
        addr: String,
        command: LoggedCommand,
    ) -> BoxFuture<'_, Forwarded>;

    fn read_index(
        &self,
        leader: RaftNodeId,
        addr: String,
    ) -> BoxFuture<'_, crate::network::ReadIndex>;

    fn tell(
        &self,
        peer: RaftNodeId,
        addr: String,
        news: News,
    ) -> BoxFuture<'_, Result<Heard, TellFailed>>;

    fn reads(&self, peer: RaftNodeId, addr: String) -> BoxFuture<'_, Result<Format, TellFailed>>;

    fn ask(
        &self,
        peer: RaftNodeId,
        addr: String,
        me: RaftNodeId,
        question: String,
    ) -> BoxFuture<'_, Result<String, TellFailed>>;

    fn standing(
        &self,
        peer: RaftNodeId,
        addr: String,
        me: RaftNodeId,
    ) -> BoxFuture<'_, Result<Standing, TellFailed>>;

    fn stand(&self, peer: RaftNodeId, addr: String) -> BoxFuture<'_, Result<bool, TellFailed>>;

    fn vouch(
        &self,
        leader: RaftNodeId,
        addr: String,
        ask: LearnerAsk,
    ) -> BoxFuture<'_, Result<LearnerVerdict, TellFailed>>;

    fn through(&self, peer: RaftNodeId, addr: String)
    -> BoxFuture<'_, Result<Carried, TellFailed>>;

    fn received_by(&self, receives: Arc<dyn Receives>) -> bool;
}

/// Answers what one member asks another and the store knows nothing of.
#[async_trait]
pub trait Answers: Send + Sync {
    /// # Errors
    /// Why it is not answered here.
    async fn answer(&self, asker: RaftNodeId, question: String) -> Result<String, String>;
}

type Answerer = Arc<std::sync::OnceLock<Arc<dyn Answers>>>;

impl<N: MeshNetwork> Registration for N {
    fn deregister(&self, node: RaftNodeId) -> BoxFuture<'_, ()> {
        Box::pin(MeshNetwork::deregister(self, node))
    }

    fn forward(
        &self,
        leader: RaftNodeId,
        addr: String,
        command: LoggedCommand,
    ) -> BoxFuture<'_, Forwarded> {
        Box::pin(MeshNetwork::forward(self, leader, addr, command))
    }

    fn read_index(
        &self,
        leader: RaftNodeId,
        addr: String,
    ) -> BoxFuture<'_, crate::network::ReadIndex> {
        Box::pin(MeshNetwork::read_index(self, leader, addr))
    }

    fn tell(
        &self,
        peer: RaftNodeId,
        addr: String,
        news: News,
    ) -> BoxFuture<'_, Result<Heard, TellFailed>> {
        Box::pin(MeshNetwork::tell(self, peer, addr, news))
    }

    fn reads(&self, peer: RaftNodeId, addr: String) -> BoxFuture<'_, Result<Format, TellFailed>> {
        Box::pin(MeshNetwork::reads(self, peer, addr))
    }

    fn ask(
        &self,
        peer: RaftNodeId,
        addr: String,
        me: RaftNodeId,
        question: String,
    ) -> BoxFuture<'_, Result<String, TellFailed>> {
        Box::pin(MeshNetwork::ask(self, peer, addr, me, question))
    }

    fn standing(
        &self,
        peer: RaftNodeId,
        addr: String,
        me: RaftNodeId,
    ) -> BoxFuture<'_, Result<Standing, TellFailed>> {
        Box::pin(MeshNetwork::standing(self, peer, addr, me))
    }

    fn stand(&self, peer: RaftNodeId, addr: String) -> BoxFuture<'_, Result<bool, TellFailed>> {
        Box::pin(MeshNetwork::stand(self, peer, addr))
    }

    fn vouch(
        &self,
        leader: RaftNodeId,
        addr: String,
        ask: LearnerAsk,
    ) -> BoxFuture<'_, Result<LearnerVerdict, TellFailed>> {
        Box::pin(MeshNetwork::vouch(self, leader, addr, ask))
    }

    fn through(
        &self,
        peer: RaftNodeId,
        addr: String,
    ) -> BoxFuture<'_, Result<Carried, TellFailed>> {
        Box::pin(MeshNetwork::through(self, peer, addr))
    }

    fn received_by(&self, receives: Arc<dyn Receives>) -> bool {
        MeshNetwork::received_by(self, receives)
    }
}

/// How many of the longest elections a member waits for the others before it
/// trusts its own disk.
const TRUST_AFTER: u32 = 10;
/// How long a write follows the lead from one member to the next.
const FOLLOWED_FOR: Duration = Duration::from_secs(10);
const ANSWERED_WITHIN: Duration = Duration::from_secs(5);
/// How long a reader waits only to learn how old its answer is.
const AGE_ASKED_WITHIN: Duration = Duration::from_millis(250);
const FORWARD_CATCH_UP: Duration = Duration::from_secs(5);
const FORWARD_ELECTION_PAUSE: Duration = Duration::from_millis(500);
/// How long a write that met a member that does not lead waits to hear for
/// itself who does, before it asks whom that member named.
const HEARS_FOR_ITSELF: Duration = Duration::from_millis(50);

/// Raft-replicated K8s resource store, over whichever [`MeshNetwork`] it
/// was started on.
pub struct StoreMesh {
    raft: Raft<TypeConfig>,
    pub(crate) store: StoreBackend,
    node_id: RaftNodeId,
    listen_addr: String,
    router: Arc<dyn Registration>,
    /// Feeds peer RPCs from the router into `raft`, holding a `Raft` clone.
    /// Owned so [`Self::quiesce`] can abort AND await it.
    rpc_pump: OwnedTask,
    deletion_generation: crate::command::DeletionGeneration,
    light: Arc<LightRoad>,
    lease: Arc<Lease>,
    /// Whether this member stands for election by itself.
    elect: bool,
    readers: Arc<Readers>,
    answers: Answerer,
    teller: Option<OwnedTask>,
    comeback: Arc<Comeback>,
    freshness: crate::freshness::Freshness,
    returning: Option<OwnedTask>,
    listening: std::sync::Mutex<Option<Listening>>,
    heard: std::sync::Mutex<Looks>,
    /// Where the newest list that named this member stands.
    named: std::sync::Mutex<Option<Standing>>,
    guard: std::sync::OnceLock<Arc<dyn Guard>>,
}

#[derive(Default)]
struct Looks(BTreeMap<ResourceKey, Look>);

/// The mark an object carried when this member last looked at it.
struct Look {
    mark: String,
    looked: tokio::time::Instant,
    changed: Option<tokio::time::Instant>,
}

/// What nobody asked about for this long is forgotten.
const HEARD_KEPT: Duration = Duration::from_secs(3600);

struct Listening {
    term: u64,
    leader: RaftNodeId,
    since: tokio::time::Instant,
}

impl StoreMesh {
    /// Start an EPHEMERAL (in-memory) store mesh — the test / dev
    /// path. Process restart discards all state. For durable
    /// single-node restart-safe storage use [`Self::start_durable`].
    pub async fn start<N: MeshNetwork>(
        node_id: RaftNodeId,
        listen_addr: String,
        router: N,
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
            Comeback::not_needed(),
            None,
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
    pub async fn start_durable<N: MeshNetwork>(
        node_id: RaftNodeId,
        listen_addr: String,
        router: N,
        config: Arc<Config>,
        store_path: impl Into<std::path::PathBuf>,
    ) -> Result<Self, StoreError> {
        Self::start_durable_with(
            node_id,
            listen_addr,
            router,
            config,
            store_path,
            StoreOptions::default(),
        )
        .await
    }

    /// [`Self::start_durable`] with an explicit [`StoreOptions`].
    ///
    /// # Errors
    ///
    /// As [`Self::start_durable`], and [`StoreError::SecretUnreadable`] per
    /// [`FjallStore::open_with`].
    pub async fn start_durable_with<N: MeshNetwork>(
        node_id: RaftNodeId,
        listen_addr: String,
        router: N,
        config: Arc<Config>,
        store_path: impl Into<std::path::PathBuf>,
        options: impl Into<StoreOptions>,
    ) -> Result<Self, StoreError> {
        let store_path = store_path.into();
        let lost = comeback::read_mark(&store_path).map_err(|e| {
            StoreError::Fatal(format!("read the mark of a store being filled: {e}"))
        })?;
        let store = FjallStore::open_with(&store_path, options)?;
        Self::start_fjall(
            node_id,
            listen_addr,
            router,
            config,
            store,
            store_path,
            lost,
            BTreeMap::new(),
        )
        .await
    }

    /// Start a member of a system that already runs, whatever became of its
    /// disk. A store that is empty or cannot be read is set aside, and the
    /// `others` fill this member again before it votes. Never for a member of
    /// a system that has not started yet: nobody could fill it.
    ///
    /// # Errors
    ///
    /// As [`Self::start_durable_with`], or when the damaged store cannot be
    /// moved.
    pub async fn start_again<N: MeshNetwork>(
        node_id: RaftNodeId,
        listen_addr: String,
        router: N,
        config: Arc<Config>,
        store_path: impl Into<std::path::PathBuf>,
        options: impl Into<StoreOptions>,
        others: BTreeMap<RaftNodeId, String>,
    ) -> Result<Self, StoreError> {
        let (path, options) = (store_path.into(), options.into());
        let on_disk = |e: std::io::Error| StoreError::Fatal(format!("{}: {e}", path.display()));
        let opened = FjallStore::open_unless_damaged(&path, options)?;
        let empty = match &opened {
            Ok(store) => !store.is_initialized().await,
            Err(_) => true,
        };
        if empty {
            comeback::write_mark(&path, &others).map_err(on_disk)?;
        }
        let store = match opened {
            Ok(store) => store,
            Err(why) => {
                let to = comeback::set_aside(&path).map_err(on_disk)?;
                tracing::error!(node_id, %why, to = %to.display(),
                    "the store cannot be read; it is set aside and filled again by the others");
                FjallStore::open_with(&path, options)?
            }
        };
        let lost = comeback::read_mark(&path).map_err(on_disk)?;
        Self::start_fjall(
            node_id,
            listen_addr,
            router,
            config,
            store,
            path,
            lost,
            others,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_fjall<N: MeshNetwork>(
        node_id: RaftNodeId,
        listen_addr: String,
        router: N,
        config: Arc<Config>,
        store: FjallStore,
        path: std::path::PathBuf,
        lost: Option<BTreeMap<RaftNodeId, String>>,
        told_of: BTreeMap<RaftNodeId, String>,
    ) -> Result<Self, StoreError> {
        let (comeback, mark) = if let Some(others) = lost {
            (
                Comeback::among(others, true),
                Some(comeback::mark_of(&path)),
            )
        } else {
            let known = store.newest_members().await?;
            let voters: std::collections::BTreeSet<_> = known.voter_ids().collect();
            let others: BTreeMap<_, _> = known
                .nodes()
                .filter(|(id, _)| voters.contains(&node_id) && voters.contains(id))
                .filter(|(id, _)| **id != node_id)
                .map(|(id, node)| (*id, node.addr.clone()))
                .collect();
            // A disk from before the others joined names nobody but itself.
            let others = if others.is_empty() { told_of } else { others };
            (Comeback::among(others, false), None)
        };
        if !comeback.is_back() {
            store.no_longer_leads().await;
        }
        Self::start_with_backend(
            node_id,
            listen_addr,
            router,
            config,
            store.clone(),
            store.clone(),
            StoreBackend::Fjall(store),
            comeback,
            mark,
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
    pub async fn start_or_resume<N: MeshNetwork>(
        node_id: RaftNodeId,
        listen_addr: String,
        router: N,
        config: Arc<Config>,
        store_path: impl Into<std::path::PathBuf>,
    ) -> Result<(Self, bool), StoreError> {
        let mesh = Self::start_durable(node_id, listen_addr, router, config, store_path).await?;
        let initialized = mesh.initialize_if_fresh().await?;
        Ok((mesh, initialized))
    }

    /// Shared raft + rpc-task wiring. The store is passed three times
    /// — as the log store, the state machine, and the read-side
    /// backend handle — all clones of the same underlying store.
    #[allow(clippy::too_many_arguments)]
    async fn start_with_backend<N, LS, SM>(
        node_id: RaftNodeId,
        listen_addr: String,
        router: N,
        config: Arc<Config>,
        log_store: LS,
        state_machine: SM,
        backend: StoreBackend,
        comeback: Comeback,
        mark: Option<std::path::PathBuf>,
    ) -> Result<Self, StoreError>
    where
        N: MeshNetwork,
        LS: openraft::storage::RaftLogStorage<TypeConfig>,
        SM: openraft::storage::RaftStateMachine<TypeConfig>,
    {
        let (tx_rpc, mut rx_rpc) = mpsc::channel::<RpcRequest>(256);

        let followed_before = backend.is_initialized().await;
        let lease = Arc::new(Lease::new(Duration::from_millis(
            config.election_timeout_max,
        )));
        let network = Noting {
            inner: router.clone(),
            lease: Arc::clone(&lease),
        };
        let elect = config.enable_elect;
        let config = if comeback.is_back() {
            config
        } else {
            let mut silent = (*config).clone();
            silent.enable_elect = false;
            Arc::new(silent)
        };
        let trust_after = Duration::from_millis(config.election_timeout_max) * TRUST_AFTER;
        let comeback = Arc::new(comeback);
        let raft = Raft::<TypeConfig>::new(node_id, config, network, log_store, state_machine)
            .await
            .map_err(|e| StoreError::Fatal(e.to_string()))?;

        router.register(node_id, tx_rpc).await;

        let registry: Arc<dyn Registration> = Arc::new(router.clone());
        let readers = Arc::new(Readers::new(node_id, Arc::clone(&registry)));
        let registry_for_rpc = Arc::clone(&registry);
        let raft_for_rpc = raft.clone();
        let gate = Arc::clone(&comeback);
        let store_for_rpc = backend.clone();
        let light = Arc::new(LightRoad::under(Arc::clone(&lease), Arc::clone(&readers)));
        let light_for_rpc = Arc::clone(&light);
        let readers_for_rpc = Arc::clone(&readers);
        let comeback_for_rpc = Arc::clone(&comeback);
        let lease_for_rpc = Arc::clone(&lease);
        let answers = Answerer::default();
        let answers_for_rpc = Arc::clone(&answers);
        let rpc_pump = OwnedTask::spawn(async move {
            let mut admissions = tokio::task::JoinSet::new();
            while let Some(req) = rx_rpc.recv().await {
                while admissions.try_join_next().is_some() {}
                match req {
                    RpcRequest::AddLearner(ask, reply) => {
                        let raft = raft_for_rpc.clone();
                        let store = store_for_rpc.clone();
                        let readers = Arc::clone(&readers_for_rpc);
                        let router = Arc::clone(&registry_for_rpc);
                        admissions.spawn(async move {
                            let verdict =
                                admit_learner(&raft, &store, &readers, node_id, ask.clone()).await;
                            let _ = reply.send(vouched(&*router, node_id, ask, verdict).await);
                        });
                    }
                    RpcRequest::Vouched(ask, reply) => {
                        let raft = raft_for_rpc.clone();
                        let store = store_for_rpc.clone();
                        let readers = Arc::clone(&readers_for_rpc);
                        admissions.spawn(async move {
                            let _ = reply
                                .send(admit_learner(&raft, &store, &readers, node_id, ask).await);
                        });
                    }
                    RpcRequest::Ask(asker, question, reply) => {
                        let answers = answers_for_rpc.get().cloned();
                        admissions.spawn(async move {
                            let answer = match answers {
                                Some(answers) => answers.answer(asker, question).await,
                                None => Err("this member answers no question yet".into()),
                            };
                            let _ = reply.send(answer.map_err(ForwardRefused::Failed));
                        });
                    }
                    RpcRequest::Standing(node, reply) => {
                        let store = store_for_rpc.clone();
                        admissions.spawn(async move {
                            let _ = reply.send(store.standing_of(node).await);
                        });
                    }
                    RpcRequest::Stand(reply) => {
                        let raft = raft_for_rpc.clone();
                        let may = comeback_for_rpc.is_back() && votes_in(&raft, node_id);
                        let after = lease_for_rpc.lasts();
                        admissions.spawn(async move {
                            let term = raft.metrics().borrow().current_term;
                            let tries = may && raft.trigger().elect().await.is_ok();
                            let _ = reply.send(tries);
                            if tries {
                                stand_until_led(&raft, term, after).await;
                            }
                        });
                    }
                    RpcRequest::Reads(reply) => {
                        let _ = reply.send(readers_for_rpc.own());
                    }
                    RpcRequest::Tell(news, reply) => {
                        let store = store_for_rpc.clone();
                        admissions.spawn(async move {
                            let _ = reply.send(light_road::listen(&store, news).await);
                        });
                    }
                    RpcRequest::ReadIndex(reply) => {
                        let raft = raft_for_rpc.clone();
                        admissions.spawn(async move {
                            let _ = reply.send(lead_read(&raft, node_id).await);
                        });
                    }
                    RpcRequest::Forward(command, reply) => {
                        let light = Arc::clone(&light_for_rpc);
                        let raft = raft_for_rpc.clone();
                        let store = store_for_rpc.clone();
                        let readers = Arc::clone(&readers_for_rpc);
                        admissions.spawn(async move {
                            let rules = readers.all_read(&raft, &store).await.rules();
                            let command = command.no_newer_than(rules);
                            let _ = reply
                                .send(lead_write(&raft, &store, &light, node_id, command).await);
                        });
                    }
                    RpcRequest::Vote(rpc, reply) if comeback::asks_whom_we_follow(&rpc) => {
                        let answer = raft_for_rpc.vote(rpc).await;
                        let named = answer.map(|mut answer| {
                            let vote = gate.names(answer.vote)?;
                            answer.vote = vote;
                            Some(answer)
                        });
                        if let Some(named) = named.transpose() {
                            let _ = reply.send(named);
                        }
                    }
                    RpcRequest::AppendEntries(rpc, reply)
                        if !gate.hears(&rpc.vote, rpc.leader_commit.as_ref()) =>
                    {
                        drop(reply);
                    }
                    RpcRequest::InstallSnapshot(rpc, reply) if !gate.hears(&rpc.vote, None) => {
                        drop(reply);
                    }
                    RpcRequest::Vote(_, reply) if !gate.is_back() => {
                        drop(reply);
                    }
                    RpcRequest::AppendEntries(rpc, reply)
                        if !readers_for_rpc.decodes(&rpc.entries) =>
                    {
                        drop(reply);
                    }
                    RpcRequest::AppendEntries(rpc, reply) => {
                        let _ = reply.send(raft_for_rpc.append_entries(rpc).await);
                    }
                    RpcRequest::Vote(_, reply)
                        if followed_before && lease_for_rpc.may_owe_silence() =>
                    {
                        drop(reply);
                    }
                    RpcRequest::Vote(rpc, reply) => {
                        lease_for_rpc.count_anew();
                        let _ = reply.send(raft_for_rpc.vote(rpc).await);
                    }
                    RpcRequest::InstallSnapshot(rpc, reply) => {
                        let _ = reply.send(raft_for_rpc.install_snapshot(rpc).await);
                    }
                }
            }
        });

        let returning = (!comeback.is_back()).then(|| {
            let way = Arc::clone(&comeback);
            OwnedTask::spawn(way.run(router.clone(), raft.clone(), trust_after, elect, mark))
        });

        Ok(Self {
            raft,
            freshness: crate::freshness::Freshness::default(),
            comeback,
            returning,
            store: backend,
            node_id,
            listen_addr,
            router: registry,
            light,
            lease,
            elect,
            readers,
            answers,
            teller: None,
            listening: std::sync::Mutex::new(None),
            heard: std::sync::Mutex::default(),
            named: std::sync::Mutex::default(),
            guard: std::sync::OnceLock::new(),
            rpc_pump,
            deletion_generation: crate::command::DeletionGeneration::Bumped,
        })
    }

    /// What this node's deletes do to the generation of an object they
    /// leave Terminating ([`crate::command::DeletionGeneration::Bumped`]
    /// unless set). Carried in each proposed entry, so replicas replay it
    /// whatever their own setting.
    #[must_use]
    pub fn with_deletion_generation(mut self, rule: crate::command::DeletionGeneration) -> Self {
        self.deletion_generation = rule;
        self
    }

    /// How many version numbers each kept write leaves for light ones. Zero
    /// keeps every write in the log. The leader's own setting decides.
    #[must_use]
    pub fn with_light_room(mut self, room: u64) -> Self {
        self.light.set_room(room);
        self.teller = (room > 0).then(|| {
            OwnedTask::spawn(light_road::tell_the_rest(
                self.raft.clone(),
                self.store.clone(),
                Arc::clone(&self.router),
                Arc::clone(&self.light),
                self.node_id,
            ))
        });
        self
    }

    /// The classes this node, when it leads, keeps in the log though they could
    /// be told. Said once, before the first write.
    #[must_use]
    pub fn with_always_kept(
        self,
        classes: std::collections::BTreeSet<engenho_types::written::LightClass>,
    ) -> Self {
        self.light.keep_always(classes);
        self
    }

    /// Delete each of `keys`. The ones the log never held are forgotten one by
    /// one, and only the rest are written to it, `together` to an entry.
    ///
    /// # Errors
    ///
    /// The first [`StoreError`] a delete met; what came before it is deleted.
    pub async fn forget(
        &self,
        keys: Vec<ResourceKey>,
        reason: Reason,
        together: std::num::NonZeroUsize,
    ) -> Result<Vec<ApplyResult>, StoreError> {
        let (told, kept): (Vec<_>, Vec<_>) = self
            .store
            .read(|c| keys.into_iter().partition(|key| c.is_never_kept(key)))
            .await;
        let mut done = Vec::new();
        for key in told {
            done.push(self.propose(ResourceCommand::delete(key, reason)).await?);
        }
        let stamp = engenho_types::time::now_rfc3339_utc();
        for some in kept.chunks(together.get()) {
            let success = some
                .iter()
                .map(|key| TxnOp::Delete {
                    key: key.clone(),
                    deletion_timestamp: Some(stamp.clone()),
                })
                .collect();
            done.push(
                self.propose(ResourceCommand::Txn {
                    compares: Vec::new(),
                    success,
                    failure: Vec::new(),
                    reason,
                })
                .await?,
            );
        }
        Ok(done)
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

    /// How this member's store stands on its disk, read now.
    #[must_use]
    pub fn room(&self) -> Room {
        self.store.room()
    }

    /// Put every command proposed from here on to `guard`. The first one
    /// given stays; `false` when there was one.
    ///
    /// The store owns it, so it must not own the store.
    pub fn guarded_by(&self, guard: Arc<dyn Guard>) -> bool {
        self.guard.set(guard).is_ok()
    }

    /// Who answers what other members ask of this one. The first given stays.
    ///
    /// The store owns it, so it must not own the store.
    pub fn answered_by(&self, answers: Arc<dyn Answers>) -> bool {
        self.answers.set(answers).is_ok()
    }

    /// Who takes the streams other members open to this one. The first given
    /// stays, and it must not own the store.
    pub fn received_by(&self, receives: Arc<dyn Receives>) -> bool {
        self.router.received_by(receives)
    }

    /// Open a stream to `member`, to whoever takes them there.
    ///
    /// # Errors
    ///
    /// It is no other member, it cannot be reached, or it takes none.
    pub async fn through(&self, member: RaftNodeId) -> Result<Carried, TellFailed> {
        let addr = light_road::members_but(&self.raft, self.node_id)
            .into_iter()
            .find_map(|(node, addr)| (node == member).then_some(addr))
            .ok_or_else(|| TellFailed(format!("{member} is no other member")))?;
        self.router.through(member, addr).await
    }

    /// The answer of the first member that has one, the leader asked first.
    ///
    /// # Errors
    ///
    /// Nobody answered; says what each said.
    pub async fn ask_the_others(&self, question: &str) -> Result<String, String> {
        let leader = self.leader_known().0;
        let mut others: Vec<(RaftNodeId, String)> =
            light_road::members_but(&self.raft, self.node_id)
                .into_iter()
                .collect();
        others.sort_by_key(|(node, _)| Some(*node) != leader);
        let mut said = Vec::new();
        for (node, addr) in others {
            match self.ask_at(node, addr, question).await {
                Ok(answer) => return Ok(answer),
                Err(why) => said.push(why),
            }
        }
        if said.is_empty() {
            return Err("there is no other member".into());
        }
        Err(said.join("; "))
    }

    /// The answer of `member`.
    ///
    /// # Errors
    ///
    /// It is no other member, it did not answer, or it says why it will not.
    pub async fn ask(&self, member: RaftNodeId, question: &str) -> Result<String, String> {
        let addr = light_road::members_but(&self.raft, self.node_id)
            .remove(&member)
            .ok_or_else(|| format!("{member} is no other member"))?;
        self.ask_at(member, addr, question).await
    }

    async fn ask_at(
        &self,
        node: RaftNodeId,
        addr: String,
        question: &str,
    ) -> Result<String, String> {
        let asked = self
            .router
            .ask(node, addr, self.node_id, question.to_owned());
        match tokio::time::timeout(ANSWERED_WITHIN, asked).await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(why)) => Err(format!("node {node}: {why}")),
            Err(_) => Err(format!("node {node}: no answer")),
        }
    }

    /// Whether the system let this member go: a list of members newer than the
    /// newest one that named it leaves it out. A member that is let go is sent
    /// nothing more, so it has to ask. One that nobody answers was not let go.
    pub async fn was_let_go(&self) -> bool {
        let mine = self.store.standing_of(self.node_id).await;
        let named = {
            let mut named = self
                .named
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if mine.named {
                *named = Some(mine);
            }
            *named
        };
        let Some(named) = named else {
            return false;
        };
        let without_me = |said: Standing| !said.named && said.newer_than(named);
        if without_me(mine) {
            return true;
        }
        // One may know what the others do not: a system that was made whole
        // again from one member left all of them behind.
        let asked = light_road::members_but(&self.raft, self.node_id)
            .into_iter()
            .map(|(node, addr)| {
                let asked = self.router.standing(node, addr, self.node_id);
                tokio::time::timeout(ANSWERED_WITHIN, asked)
            });
        futures::future::join_all(asked)
            .await
            .into_iter()
            .filter_map(|said| said.ok()?.ok())
            .any(without_me)
    }

    /// Replicate `cmd` and return what the state machine did with it.
    ///
    /// Every proposal is logged under the newest rules every member reads
    /// ([`Self::all_read`]):
    /// an identical `Put` or `Patch` comes back
    /// [`crate::ResourceOp::Unchanged`] with the revision untouched.
    pub async fn propose(&self, mut cmd: ResourceCommand) -> Result<ApplyResult, StoreError> {
        if let Some(guard) = self.guard.get() {
            cmd = guard
                .admitted(self, cmd)
                .await
                .map_err(StoreError::Refused)?;
        }
        if let Some(refused) = self.store.write_refusal(&cmd).await {
            return Err(refused);
        }
        self.stamp_births(&mut cmd).await;
        let all_read = self.readers.all_read(&self.raft, &self.store).await;
        let hold = crate::hold::now().filter(|_| all_read >= Format::HOLDS);
        let command = LoggedCommand::proposed(cmd)
            .with_deletion_generation(self.deletion_generation)
            .no_newer_than(all_read.rules())
            .made_under(hold.clone())
            .of_a_named_system(
                all_read >= Format::NAMED && self.store.read(|c| c.system_key().is_some()).await,
            );
        let written = self.order(command).await?;
        match hold {
            Some(hold) if written.op == crate::command::ResourceOp::Unheld => {
                Err(StoreError::Unheld(hold))
            }
            _ => Ok(written),
        }
    }

    /// Have `command` put in the order of all writes, here or by whoever leads.
    async fn order(&self, command: LoggedCommand) -> Result<ApplyResult, StoreError> {
        let open = self.light.open().await;
        if self.leader_known().0 != Some(self.node_id) {
            drop(open);
            return self.forward(command).await;
        }
        let command = match self.take_light_road(command).await {
            Ok(command) => command,
            Err(answer) => return answer,
        };
        let resp: ClientWriteResponse<TypeConfig> = self
            .raft
            .client_write(command)
            .await
            .map_err(|e| StoreError::ClientWriteFailed(e.to_string()))?;
        Ok(resp.data)
    }

    /// The command as the log must have it, or the answer when the light road
    /// took it.
    async fn take_light_road(
        &self,
        command: LoggedCommand,
    ) -> Result<LoggedCommand, Result<ApplyResult, StoreError>> {
        self.light
            .take(&self.raft, &self.store, self.node_id, command)
            .await
            .map_err(|answer| {
                answer.map_err(|refused| StoreError::ClientWriteFailed(refused.to_string()))
            })
    }

    pub(crate) fn leader_known(&self) -> (Option<RaftNodeId>, Option<String>) {
        let leader = self.raft.metrics().borrow().current_leader;
        (leader, leader.and_then(|leader| self.addr_of(leader)))
    }

    fn addr_of(&self, member: RaftNodeId) -> Option<String> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow();
        let node = metrics.membership_config.membership().get_node(&member)?;
        Some(node.addr.clone())
    }

    async fn forward(&self, command: LoggedCommand) -> Result<ApplyResult, StoreError> {
        let until = tokio::time::Instant::now() + FOLLOWED_FOR;
        let in_time = || tokio::time::Instant::now() < until;
        let mut named = None;
        loop {
            let asked = named
                .take()
                .filter(|named| *named != self.node_id)
                .and_then(|named| Some((Some(named), Some(self.addr_of(named)?))));
            let (Some(leader), Some(addr)) = asked.unwrap_or_else(|| self.leader_known()) else {
                if in_time() && self.wait_for_a_known_leader(FORWARD_CATCH_UP).await {
                    continue;
                }
                return Err(StoreError::NoLeader);
            };
            if leader == self.node_id {
                let _open = self.light.open().await;
                if self.leader_known().0 != Some(self.node_id) {
                    continue;
                }
                let command = match self.take_light_road(command).await {
                    Ok(command) => command,
                    Err(answer) => return answer,
                };
                return self
                    .raft
                    .client_write(command)
                    .await
                    .map(|resp| resp.data)
                    .map_err(|e| StoreError::ClientWriteFailed(e.to_string()));
            }
            let refused = match self.router.forward(leader, addr, command.clone()).await {
                Ok(result) => {
                    self.wait_for_revision(
                        crate::revision::Revision(result.revision),
                        FORWARD_CATCH_UP,
                    )
                    .await;
                    return Ok(result);
                }
                Err(refused) => refused,
            };
            match refused {
                ForwardRefused::NotLeader { leader: None, .. } if in_time() => {
                    tokio::time::sleep(FORWARD_ELECTION_PAUSE).await;
                }
                ForwardRefused::NotLeader { leader: None, .. } => return Err(StoreError::NoLeader),
                ForwardRefused::NotLeader {
                    leader: Some(leads),
                    ..
                } if in_time() => {
                    if !self.hears_of_another(leader, HEARS_FOR_ITSELF).await {
                        named = Some(leads);
                    }
                }
                ForwardRefused::Failed(reason) => {
                    return Err(StoreError::ClientWriteFailed(reason));
                }
                other => {
                    return Err(StoreError::LeaderUnreachable {
                        leader,
                        reason: other.to_string(),
                    });
                }
            }
        }
    }

    /// Wait until this member knows of a leader, or `within` elapses, and say
    /// whether it does.
    pub async fn wait_for_a_known_leader(&self, within: Duration) -> bool {
        let mut metrics = self.raft.metrics();
        tokio::time::timeout(within, metrics.wait_for(|m| m.current_leader.is_some()))
            .await
            .is_ok_and(|known| known.is_ok())
    }

    async fn hears_of_another(&self, than: RaftNodeId, within: Duration) -> bool {
        let mut metrics = self.raft.metrics();
        tokio::time::timeout(
            within,
            metrics.wait_for(|m| m.current_leader.is_some_and(|l| l != than)),
        )
        .await
        .is_ok_and(|heard| heard.is_ok())
    }

    async fn stamp_births(&self, cmd: &mut ResourceCommand) {
        let now = engenho_types::time::now_rfc3339_utc();
        match cmd {
            ResourceCommand::Put { key, value, .. } => self.stamp_birth(key, value, &now).await,
            ResourceCommand::Txn {
                success, failure, ..
            } => {
                for op in success.iter_mut().chain(failure.iter_mut()) {
                    if let TxnOp::Put { key, value } = op {
                        self.stamp_birth(key, value, &now).await;
                    }
                }
            }
            ResourceCommand::Patch { .. }
            | ResourceCommand::Delete { .. }
            | ResourceCommand::Ceiling { .. } => {}
        }
    }

    async fn stamp_birth(&self, key: &ResourceKey, value: &mut ResourceValue, now: &str) {
        if self.get(key).await.is_none() {
            engenho_types::birth::stamp_born(
                &key.group,
                &key.kind,
                &key.name,
                key.namespace.as_deref(),
                value,
                now,
            );
        }
    }

    /// Why `key` cannot be read, when it is a sealed value this node cannot
    /// open. [`Self::get`] and the lists hold no such value, so a caller that
    /// would otherwise answer "not found" asks here first.
    pub async fn secret_fault(&self, key: &ResourceKey) -> Option<SealFault> {
        self.store.read(|c| c.secret_fault(key)).await
    }

    /// Every sealed value in `scope` this node cannot open.
    pub async fn secret_faults(&self, scope: ListScope<'_>) -> Vec<(ResourceKey, SealFault)> {
        self.store.read(|c| c.secret_faults(scope)).await
    }

    /// Every sealed value this node cannot open.
    pub async fn all_secret_faults(&self) -> Vec<(ResourceKey, SealFault)> {
        self.store.read(ResourceCatalog::all_secret_faults).await
    }

    /// Read a single resource by typed key — synchronous catalog
    /// read (no Raft round-trip needed; the local replica has the
    /// data once apply has caught up).
    pub async fn get(&self, key: &ResourceKey) -> Option<ResourceValue> {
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
        self.list_at_revision(group, version, kind, namespace)
            .await
            .0
    }

    /// The items of `scope` that `keep` says yes to. Whoever wants a few of
    /// many asks here: the store is held for as long as what it clones takes,
    /// and this clones only what is kept.
    pub async fn list_where(
        &self,
        scope: ListScope<'_>,
        keep: impl Fn(&ResourceValue) -> bool,
    ) -> Vec<(ResourceKey, ResourceValue)> {
        self.store.read(|c| c.list_where(scope, keep)).await
    }

    /// What `show` makes of each item of `scope`, and the revision of the same
    /// look: a list that copies only what is shown. The store is held for as
    /// long as that takes.
    pub async fn list_shown(
        &self,
        scope: ListScope<'_>,
        show: impl Fn(&ResourceValue) -> Option<ResourceValue>,
    ) -> (Vec<ResourceValue>, crate::revision::Revision) {
        self.store.read(|c| c.list_shown(scope, show)).await
    }

    /// Whether `scope` has at most `most` items.
    pub async fn has_at_most(&self, scope: ListScope<'_>, most: usize) -> bool {
        self.store.read(|c| c.has_at_most(scope, most)).await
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
        self.fence(consistency, wait).await?;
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
        self.fence(consistency, wait).await?;
        self.catch_up(consistency, wait).await;
        self.store.read(|c| c.read_one(key, consistency)).await
    }

    async fn fence(&self, consistency: ReadConsistency, wait: Duration) -> Result<(), ReadRefused> {
        if consistency != ReadConsistency::Latest || self.single_voter() {
            return Ok(());
        }
        self.read_index(wait).await
    }

    pub async fn linearizable_revision(
        &self,
        wait: Duration,
    ) -> Result<crate::revision::Revision, ReadRefused> {
        if !(self.single_voter() && self.is_leader().await) {
            self.read_index(wait).await?;
        }
        Ok(self.current_revision().await)
    }

    /// Hold everything that was committed when this was called, or say that
    /// the majority could not be asked. Who arrives while a round runs shares
    /// the next one.
    async fn read_index(&self, wait: Duration) -> Result<(), ReadRefused> {
        let arrived = tokio::time::Instant::now();
        let refused = match tokio::time::timeout(wait, self.brought_up_to(arrived)).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(refused)) => refused,
            Err(_) => ReadRefused::NotLinearizable {
                leader: self.leader_known().0,
            },
        };
        self.freshness.in_vain();
        Err(refused)
    }

    async fn brought_up_to(&self, moment: tokio::time::Instant) -> Result<(), ReadRefused> {
        let _round = self.freshness.round.lock().await;
        while !self.freshness.told_since(moment) {
            let began = tokio::time::Instant::now();
            match self.ask_for_the_read_index().await {
                Ok(index) => {
                    if !self.wait_for_raft_applied(index, Duration::MAX).await {
                        return Err(ReadRefused::NotLinearizable { leader: None });
                    }
                    self.freshness.told(began);
                }
                Err(ForwardRefused::NotLeader { .. } | ForwardRefused::Unreachable(_)) => {
                    tokio::time::sleep(FORWARD_ELECTION_PAUSE).await;
                }
                Err(ForwardRefused::Failed(_) | ForwardRefused::Unsupported) => {
                    return Err(ReadRefused::NotLinearizable {
                        leader: self.leader_known().0,
                    });
                }
            }
        }
        Ok(())
    }

    async fn ask_for_the_read_index(&self) -> crate::network::ReadIndex {
        match self.leader_known() {
            (Some(leader), Some(addr)) if leader != self.node_id => {
                self.router.read_index(leader, addr).await
            }
            _ => lead_read(&self.raft, self.node_id).await,
        }
    }

    /// How old what this member holds may be. The majority is asked when it
    /// was not lately, and waited for only a moment: a member that is cut off
    /// answers with the age it knows.
    pub async fn held_age(&self) -> HeldAge {
        if self.single_voter() {
            return HeldAge::Newest;
        }
        if self.freshness.worth_asking() {
            let _ = self.read_index(AGE_ASKED_WITHIN).await;
        }
        self.freshness.age()
    }

    /// Hold everything committed before this call.
    ///
    /// # Errors
    ///
    /// [`ReadRefused::NotLinearizable`] when the majority was not reached
    /// within `wait`.
    pub async fn read_the_newest(&self, wait: Duration) -> Result<(), ReadRefused> {
        self.fence(ReadConsistency::Latest, wait).await
    }

    async fn wait_for_raft_applied(&self, index: Option<u64>, within: Duration) -> bool {
        let mut metrics = self.raft.metrics();
        let reached = |m: &openraft::RaftMetrics<RaftNodeId, BasicNode>| {
            m.last_applied.map(|applied| applied.index) >= index
        };
        tokio::time::timeout(within, async {
            loop {
                if reached(&metrics.borrow_and_update()) {
                    return true;
                }
                if metrics.changed().await.is_err() {
                    return reached(&metrics.borrow());
                }
            }
        })
        .await
        .unwrap_or(false)
    }

    pub async fn is_member(&self, node: RaftNodeId) -> bool {
        self.raft
            .with_raft_state(move |state| {
                state
                    .membership_state
                    .effective()
                    .membership()
                    .get_node(&node)
                    .is_some()
            })
            .await
            .unwrap_or(false)
    }

    /// Whether this member is the only voter there is. One that knows of no
    /// voter at all has yet to hear from them, and one that comes back may
    /// remember a time when it was alone.
    fn single_voter(&self) -> bool {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow();
        let voters = metrics.membership_config.membership().voter_ids();
        self.comeback.is_back() && voters.eq([self.node_id])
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
        self.store.watch_subscribe().await
    }

    /// Active watch subscriber count (live registry size; telemetry +
    /// test helper).
    pub async fn watch_subscriber_count(&self) -> usize {
        self.store.watch_subscriber_count().await
    }

    /// How long the leader this member follows has led without a break, as
    /// this member saw it. The count starts at the first question.
    #[must_use]
    pub fn listened_for(&self) -> Duration {
        let (term, leader) = {
            let metrics = self.raft.metrics();
            let now = metrics.borrow();
            (now.current_term, now.current_leader)
        };
        let mut listening = self
            .listening
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(leader) = leader else {
            *listening = None;
            return Duration::ZERO;
        };
        match &*listening {
            Some(held) if held.term == term && held.leader == leader => held.since.elapsed(),
            _ => {
                *listening = Some(Listening {
                    term,
                    leader,
                    since: tokio::time::Instant::now(),
                });
                Duration::ZERO
            }
        }
    }

    /// How long ago, by this member's own clock, the mark an object carries
    /// changed while this member looked on. `None` when it never saw a change,
    /// so the first look says nothing. Clocks of other machines have no part
    /// in it.
    #[must_use]
    pub fn changed_ago(&self, key: &ResourceKey, mark: &str) -> Option<Duration> {
        let now = tokio::time::Instant::now();
        let mut all = self
            .heard
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let all = &mut all.0;
        if let Some(heard) = all.get_mut(key) {
            if heard.mark != mark {
                mark.clone_into(&mut heard.mark);
                heard.changed = Some(now);
            }
            heard.looked = now;
            return heard.changed.map(|at| now - at);
        }
        all.retain(|_, heard| now - heard.looked < HEARD_KEPT);
        let first = Look {
            mark: mark.to_owned(),
            looked: now,
            changed: None,
        };
        all.insert(key.clone(), first);
        None
    }

    /// The clock this member counts its lease on leaps `ahead`, and then runs
    /// at `percent` of its speed.
    #[cfg(any(test, feature = "test-support"))]
    pub fn bend_clock(&self, ahead: Duration, percent: u32) {
        self.light.bend_clock(ahead, percent);
    }

    pub async fn is_leader(&self) -> bool {
        let metrics = self.raft.metrics().borrow().clone();
        metrics.current_leader == Some(self.node_id)
    }

    /// The term this member leads in, if it leads.
    #[must_use]
    pub fn leads_in(&self) -> Option<u64> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow();
        (metrics.current_leader == Some(self.node_id)).then_some(metrics.current_term)
    }

    /// How long `member` has not answered this leader. `None` unless this one
    /// leads and a majority answers it.
    #[must_use]
    pub fn silent_for(&self, member: RaftNodeId) -> Option<Duration> {
        let metrics = self.raft.metrics().borrow().clone();
        self.lease
            .held_by(self.node_id, &metrics)
            .then(|| self.lease.silent_for(member, metrics.current_term))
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

    /// Wait until somebody leads, this member or another, and this one holds
    /// what was committed by then. A system that has more members goes on
    /// without the one that formed it, so nobody waits to lead it himself.
    pub async fn wait_until_led(&self, timeout: Duration) -> bool {
        let led = async {
            while self.linearizable_revision(timeout).await.is_err() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::time::timeout(timeout, led).await.is_ok()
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
        let mut news = self.store.news_gate().subscribe();
        loop {
            metrics.borrow_and_update();
            news.borrow_and_update();
            if self.current_revision().await >= target {
                return true;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let moved = async {
                tokio::select! {
                    changed = metrics.changed() => changed,
                    changed = news.changed() => changed,
                }
            };
            match tokio::time::timeout(remaining, moved).await {
                Ok(Ok(())) => {}
                // Raft has shut down (no more metrics will come) or the time
                // is up: the catalog is as far as it will get in time.
                Ok(Err(_)) | Err(_) => return self.current_revision().await >= target,
            }
        }
    }

    pub async fn drain_applies(&self, within: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + within;
        let mut metrics = self.raft.metrics();
        let barrier = tokio::time::timeout(within, self.raft.with_raft_state(|_| ())).await;
        if !matches!(barrier, Ok(Ok(()))) {
            return false;
        }
        metrics.borrow_and_update();
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, metrics.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) | Err(_) => return false,
            }
            let m = metrics.borrow_and_update();
            if m.last_applied.map(|applied| applied.index) >= m.last_log_index {
                return true;
            }
        }
    }

    pub fn node_id(&self) -> RaftNodeId {
        self.node_id
    }

    pub fn listen_addr(&self) -> &str {
        &self.listen_addr
    }

    pub fn metrics(
        &self,
    ) -> tokio::sync::watch::Receiver<openraft::RaftMetrics<RaftNodeId, BasicNode>> {
        self.raft.metrics()
    }

    pub async fn members(&self) -> Vec<(RaftNodeId, String, bool)> {
        self.raft
            .with_raft_state(|state| {
                let membership = state.membership_state.effective().membership();
                let voters: std::collections::BTreeSet<RaftNodeId> =
                    membership.voter_ids().collect();
                membership
                    .nodes()
                    .map(|(id, node)| (*id, node.addr.clone(), voters.contains(id)))
                    .collect()
            })
            .await
            .unwrap_or_default()
    }

    /// How much of the history's form every member reads, as this one knows it.
    /// Nothing newer is written.
    pub async fn all_read(&self) -> Format {
        self.readers.all_read(&self.raft, &self.store).await
    }

    /// Say that this member reads no more than `format`, as an older engenho
    /// does, so that nothing newer is written until it says otherwise.
    pub fn read_only(&self, format: Format) {
        self.readers.read_only(format);
    }

    async fn has_vote(&self, node: RaftNodeId) -> bool {
        let members = self.members().await;
        members.iter().any(|(id, _, votes)| *id == node && *votes)
    }

    /// Whether this member votes. One that started again does so only once the
    /// others have filled it.
    pub async fn came_back(&self, within: Duration) -> bool {
        let mut back = self.comeback.subscribe();
        tokio::time::timeout(within, back.wait_for(|back| *back))
            .await
            .is_ok_and(|seen| seen.is_ok())
    }

    /// From now on no write reaches this member's disk.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fill_disk(&self) {
        if let StoreBackend::Fjall(store) = &self.store {
            store.fill_disk();
        }
    }

    pub async fn campaign(&self) -> Result<(), StoreError> {
        if !self.comeback.is_back() {
            return Err(StoreError::Fatal(
                "this member is being filled and stands for nothing yet".into(),
            ));
        }
        if !self.has_vote(self.node_id).await {
            return Err(StoreError::Fatal(
                "this member has no seat and stands for nothing".into(),
            ));
        }
        self.raft
            .trigger()
            .elect()
            .await
            .map_err(|e| StoreError::Fatal(e.to_string()))
    }

    /// Let `node` follow this system from `addr`, without a vote. Only the
    /// leader can. A member that was emptied needs a number nobody had before:
    /// it forgot whom it voted for, and under its old number it could vote
    /// twice.
    ///
    /// # Errors
    ///
    /// This member does not lead, no quorum took the change, or `node` says it
    /// cannot read what this system writes.
    pub async fn admit(&self, node: RaftNodeId, addr: String) -> Result<(), StoreError> {
        let guest = self.readers.read_by(node, addr.clone()).await;
        self.readers
            .admit(&self.raft, &self.store, node, addr, guest)
            .await
            .map_err(|e| StoreError::ClientWriteFailed(format!("admit node {node}: {e}")))
    }

    /// Let `node` go: it has no vote any more, and nothing more is sent to it.
    /// Only the leader can, and it may let itself go. The last voter stays.
    ///
    /// # Errors
    ///
    /// This member does not lead, `node` is the last voter, or no quorum took
    /// the change.
    pub async fn let_go(&self, node: RaftNodeId) -> Result<(), StoreError> {
        let one = std::collections::BTreeSet::from([node]);
        let change = if self.has_vote(node).await {
            openraft::ChangeMembers::RemoveVoters(one)
        } else {
            openraft::ChangeMembers::RemoveNodes(one)
        };
        self.raft
            .change_membership(change, false)
            .await
            .map(|_| ())
            .map_err(|e| StoreError::ClientWriteFailed(format!("let node {node} go: {e}")))
    }

    /// Give the seats to exactly `voters`, in one step. Who loses one follows
    /// on. Only the leader can, and it may give up its own.
    ///
    /// # Errors
    ///
    /// This member does not lead, or no quorum took the change.
    pub async fn seat(
        &self,
        voters: std::collections::BTreeSet<RaftNodeId>,
    ) -> Result<(), StoreError> {
        self.raft
            .change_membership(openraft::ChangeMembers::ReplaceAllVoters(voters), true)
            .await
            .map(|_| ())
            .map_err(|e| StoreError::ClientWriteFailed(format!("change the seats: {e}")))
    }

    /// Let `heir` lead in place of this member, and return once somebody else
    /// does. No voter chooses anyone while it still owes its silence to this
    /// one, so writes wait that long and no longer. The heir is given all there
    /// is first, and this member does not stand against it.
    ///
    /// # Errors
    ///
    /// This member does not lead, `heir` will not try, or nobody else led in
    /// time. The system chooses for itself then.
    pub async fn hand_over(&self, heir: RaftNodeId) -> Result<(), StoreError> {
        let refused = |why: &str| StoreError::Fatal(format!("hand over to {heir}: {why}"));
        if !self.is_leader().await {
            return Err(refused("this member does not lead"));
        }
        let addr = light_road::members_but(&self.raft, self.node_id)
            .into_iter()
            .find_map(|(node, addr)| (node == heir).then_some(addr))
            .ok_or_else(|| refused("it is no other member"))?;
        let _closed = tokio::time::timeout(ANSWERED_WITHIN, self.light.closed())
            .await
            .map_err(|_| refused("a write on its way does not end"))?;
        self.raft
            .wait(Some(ANSWERED_WITHIN))
            .metrics(|now| has_it_all(now, heir), "the heir has it all")
            .await
            .map_err(|_| refused("it does not hold the whole history"))?;
        let _aside = StandsAside::of(&self.raft, self.elect);
        let tries = tokio::time::timeout(ANSWERED_WITHIN, self.router.stand(heir, addr))
            .await
            .map_err(|_| refused("it did not answer"))?
            .map_err(|why| refused(&why.0))?;
        if !tries {
            return Err(refused("it has no vote or is being filled"));
        }
        // Its answer to the next append says that this one leads no more.
        let _ = self.raft.trigger().heartbeat().await;
        let me = self.node_id;
        self.raft
            .wait(Some(self.lease.lasts() * STANDS_FOR))
            .metrics(
                |now| now.current_leader.is_some_and(|leads| leads != me),
                "somebody else leads",
            )
            .await
            .map(|_| ())
            .map_err(|_| refused("nobody else leads yet"))
    }

    /// How many entries of the history `node` does not have yet. Only the
    /// leader knows.
    #[must_use]
    pub fn misses(&self, node: RaftNodeId) -> Option<u64> {
        let metrics = self.raft.metrics();
        let now = metrics.borrow();
        if node == self.node_id {
            return Some(0);
        }
        let has = (*now.replication.as_ref()?.get(&node)?)?;
        Some(now.last_log_index?.saturating_sub(has.index))
    }

    pub async fn promote_voter(&self, node: RaftNodeId) -> Result<(), StoreError> {
        self.raft
            .change_membership(
                openraft::ChangeMembers::AddVoterIds(std::collections::BTreeSet::from([node])),
                false,
            )
            .await
            .map(|_| ())
            .map_err(|e| StoreError::ClientWriteFailed(format!("promote node {node}: {e}")))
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
            deletion_generation: _,
            light: _,
            // Its questions end with it, and hold nothing of the store.
            readers: _,
            // Who answers, not a task.
            answers: _,
            teller,
            comeback: _,
            freshness: _,
            returning,
            listening: _,
            heard: _,
            named: _,
            guard: _,
            lease: _,
            elect: _,
        } = self;
        if let Some(teller) = teller {
            let _ = teller.stop().await;
        }
        if let Some(returning) = returning {
            let _ = returning.stop().await;
        }
        let rpc_pump = rpc_pump.stop().await;
        let bookmark_ticker = store.quiesce_bookmarks().await;
        Quiesced {
            rpc_pump,
            bookmark_ticker,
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

    /// Take a copy of what this member holds, while writes go on: see
    /// [`FjallStore::copy_to`].
    ///
    /// # Errors
    ///
    /// As there, or this member keeps its store in memory.
    pub async fn copy_to(
        &self,
        place: &dyn crate::copies::Place,
        at_ms: u64,
        piece_bytes: usize,
    ) -> Result<crate::copies::StoreCopy, crate::copies::CopyFailed> {
        match &self.store {
            StoreBackend::Fjall(store) => store.copy_to(place, at_ms, piece_bytes).await,
            StoreBackend::Memory(_) => Err(crate::copies::CopyFailed::Store(StoreError::Fatal(
                "a store kept in memory is not copied".into(),
            ))),
        }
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
    /// tasks), shut raft down, then [`Self::flush`] — so a clean stop leaves
    /// the next boot nothing to replay. A task that had panicked is logged at
    /// ERROR rather than read as a clean stop.
    ///
    /// The flush runs after `Raft::shutdown`, when raft no longer drives
    /// applies. openraft's state-machine worker holds a store clone and
    /// `Raft::shutdown` does not join it; an entry it applies after the flush
    /// is durable in the log and replayed on the next boot. A durable store
    /// returns only once that last clone, and with it the directory lock, is
    /// gone.
    ///
    /// # Errors
    ///
    /// [`StoreError::Persist`] if the final flush cannot be written;
    /// [`StoreError::DirectoryStillHeld`] if the directory lock outlives
    /// [`DIRECTORY_RELEASE_WITHIN`].
    pub async fn terminate(self) -> Result<(), StoreError> {
        let witness = self.store.release_witness();
        self.router.deregister(self.node_id).await;
        let quiesced = self.quiesce().await;
        if quiesced.any_panicked() {
            tracing::error!(
                node_id = self.node_id,
                ?quiesced,
                "a store background task had panicked before terminate"
            );
        }
        let _ = self.raft.shutdown().await;
        let flushed = self.store.flush().await?;
        tracing::info!(
            node_id = self.node_id,
            ?flushed,
            "store flushed at terminate"
        );
        drop(self);
        match witness {
            Some(w) if !w.released(DIRECTORY_RELEASE_WITHIN).await => {
                Err(StoreError::DirectoryStillHeld {
                    within: DIRECTORY_RELEASE_WITHIN,
                })
            }
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod rpc_reply_tests;

#[cfg(test)]
mod p3_fault_router_partition;

#[cfg(test)]
mod p3_durable_vote;

#[cfg(test)]
mod terminate_releases_the_directory;

#[cfg(test)]
mod p4_learner_join;

#[cfg(test)]
mod p5_forwarded_write;

#[cfg(test)]
mod single_voter_read;

#[cfg(all(test, feature = "teia-nats"))]
mod nats_reply_tests;

async fn lead_read(raft: &Raft<TypeConfig>, me: RaftNodeId) -> crate::network::ReadIndex {
    match raft.get_read_log_id().await {
        Ok((read_at, _applied)) => Ok(read_at.map(|log_id| log_id.index)),
        Err(e) => Err(match e.forward_to_leader() {
            Some(forward) => ForwardRefused::NotLeader {
                at: me,
                leader: forward.leader_id,
            },
            None => ForwardRefused::Failed(e.to_string()),
        }),
    }
}

async fn lead_write(
    raft: &Raft<TypeConfig>,
    store: &StoreBackend,
    light: &LightRoad,
    me: RaftNodeId,
    command: LoggedCommand,
) -> Forwarded {
    if let Some(refused) = store.write_refusal(command.command()).await {
        return Err(ForwardRefused::Failed(refused.to_string()));
    }
    let _open = light.open().await;
    let command = match light.take(raft, store, me, command).await {
        Ok(command) => command,
        Err(answer) => return answer,
    };
    match raft.client_write(command).await {
        Ok(resp) => Ok(resp.data),
        Err(e) => Err(match e.forward_to_leader() {
            Some(forward) => ForwardRefused::NotLeader {
                at: me,
                leader: forward.leader_id,
            },
            None => ForwardRefused::Failed(e.to_string()),
        }),
    }
}

fn has_it_all(
    now: &openraft::RaftMetrics<RaftNodeId, openraft::BasicNode>,
    member: RaftNodeId,
) -> bool {
    let has = now.replication.as_ref().and_then(|all| all.get(&member));
    has.is_some_and(|has| has.map(|at| at.index) >= now.last_log_index)
}

/// While it lives, this member stands for no election.
struct StandsAside<'a> {
    raft: &'a Raft<TypeConfig>,
    elect: bool,
}

impl<'a> StandsAside<'a> {
    fn of(raft: &'a Raft<TypeConfig>, elect: bool) -> Self {
        raft.runtime_config().elect(false);
        Self { raft, elect }
    }
}

impl Drop for StandsAside<'_> {
    fn drop(&mut self) {
        self.raft.runtime_config().elect(self.elect);
    }
}

/// For how many leases a member that was asked to lead goes on trying.
const STANDS_FOR: u32 = 4;

fn votes_in(raft: &Raft<TypeConfig>, node: RaftNodeId) -> bool {
    let metrics = raft.metrics();
    let now = metrics.borrow();
    now.membership_config
        .membership()
        .voter_ids()
        .any(|voter| voter == node)
}

/// Stand as soon as the voters may choose, and again until somebody leads
/// after `term`. Each time is given what any election is: one that stands again
/// sooner takes back the question its voters are still writing down, and on
/// slow disks no one is ever chosen.
async fn stand_until_led(raft: &Raft<TypeConfig>, term: u64, lease: Duration) {
    let somebody_leads = async |within: Duration| {
        raft.wait(Some(within))
            .metrics(
                move |now| now.current_term > term && now.current_leader.is_some(),
                "somebody leads",
            )
            .await
            .is_ok()
    };
    let until = tokio::time::Instant::now() + lease * STANDS_FOR;
    let mut wait = lease + lease / 5;
    while tokio::time::Instant::now() < until && !somebody_leads(wait).await {
        if raft.trigger().elect().await.is_err() {
            return;
        }
        wait = lease;
    }
}

/// Whoever asked was judged here and somebody else leads: have the leader let
/// it in. One that does not know the question is asked by the machine itself.
async fn vouched(
    router: &dyn Registration,
    me: RaftNodeId,
    ask: LearnerAsk,
    verdict: LearnerVerdict,
) -> LearnerVerdict {
    let LearnerVerdict::NotLeader {
        leader: Some((leader, addr)),
    } = &verdict
    else {
        return verdict;
    };
    if *leader == me {
        return verdict;
    }
    match router.vouch(*leader, addr.clone(), ask).await {
        Ok(LearnerVerdict::NotLeader { .. }) | Err(_) => verdict,
        Ok(answered) => answered,
    }
}

async fn admit_learner(
    raft: &Raft<TypeConfig>,
    store: &StoreBackend,
    readers: &Readers,
    me: RaftNodeId,
    ask: LearnerAsk,
) -> LearnerVerdict {
    let (leader, nodes) = {
        let metrics = raft.metrics();
        let metrics = metrics.borrow();
        let nodes: Vec<(RaftNodeId, String)> = metrics
            .membership_config
            .membership()
            .nodes()
            .map(|(id, node)| (*id, node.addr.clone()))
            .collect();
        (metrics.current_leader, nodes)
    };
    if leader != Some(me) {
        return LearnerVerdict::NotLeader {
            leader: leader.and_then(|l| nodes.into_iter().find(|(id, _)| *id == l)),
        };
    }
    if let Err(refusal) = readers
        .admit(raft, store, ask.node_id, ask.addr, ask.reads)
        .await
    {
        return LearnerVerdict::Refused {
            reason: refusal.to_string(),
        };
    }
    let members = raft
        .with_raft_state(|state| {
            state
                .membership_state
                .effective()
                .membership()
                .nodes()
                .map(|(id, node)| (*id, node.addr.clone()))
                .collect()
        })
        .await
        .unwrap_or_default();
    LearnerVerdict::Admitted { members }
}

/// How long a member may take to receive and take over one part of a snapshot.
/// The last part holds the reply until the whole state is on its disk, so a slow
/// disk or a slow road needs far more than openraft's 200 ms, and with less it is
/// sent the same part for ever. A member that is gone ends its connection first.
const ONE_PART_WITHIN: Duration = Duration::from_secs(600);

pub fn default_config(cluster_name: &str) -> Result<Arc<Config>, StoreError> {
    let cfg = Config {
        cluster_name: cluster_name.to_string(),
        heartbeat_interval: 250,
        election_timeout_min: 500,
        election_timeout_max: 1000,
        enable_tick: true,
        enable_heartbeat: true,
        enable_elect: true,
        install_snapshot_timeout: u64::try_from(ONE_PART_WITHIN.as_millis()).unwrap_or(u64::MAX),
        ..Default::default()
    };
    let validated = cfg
        .validate()
        .map_err(|e| StoreError::ConfigInvalid(e.to_string()))?;
    Ok(Arc::new(validated))
}
