//! In-process [`RaftNetwork`] for engenho-store's Raft group.
//!
//! Mirrors engenho-revoada::consensus::network — same pattern,
//! separate router (so engenho-revoada's role-assignment Raft +
//! engenho-store's resource Raft don't accidentally share an RPC
//! channel even though they're in the same process).

use std::collections::HashMap;
use std::sync::Arc;

use openraft::BasicNode;
use openraft::error::{
    InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::command::LoggedCommand;
use crate::format::Format;
use crate::state::{Heard, News};
use crate::type_config::{ApplyResult, RaftNodeId, TypeConfig};

pub type RpcReply<T, E = RaftError<RaftNodeId>> = oneshot::Sender<Result<T, E>>;

pub enum RpcRequest {
    AppendEntries(
        AppendEntriesRequest<TypeConfig>,
        RpcReply<AppendEntriesResponse<RaftNodeId>>,
    ),
    Vote(VoteRequest<RaftNodeId>, RpcReply<VoteResponse<RaftNodeId>>),
    InstallSnapshot(
        InstallSnapshotRequest<TypeConfig>,
        RpcReply<InstallSnapshotResponse<RaftNodeId>, RaftError<RaftNodeId, InstallSnapshotError>>,
    ),
    AddLearner(LearnerAsk, oneshot::Sender<LearnerVerdict>),
    /// Another member judged whoever asks, and this one leads.
    Vouched(LearnerAsk, oneshot::Sender<LearnerVerdict>),
    Forward(LoggedCommand, oneshot::Sender<Forwarded>),
    ReadIndex(oneshot::Sender<ReadIndex>),
    Tell(News, oneshot::Sender<Heard>),
    Reads(oneshot::Sender<Format>),
    /// What the member of this id asks, where whoever carried it knows the id.
    Ask(
        RaftNodeId,
        String,
        oneshot::Sender<Result<String, ForwardRefused>>,
    ),
    Standing(RaftNodeId, oneshot::Sender<Standing>),
    Stand(oneshot::Sender<bool>),
}

/// What a member knows of another's place in the system.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Standing {
    /// Whether the newest committed list of members names it.
    pub named: bool,
    /// Where in the history that list stands. `None` when it knows no list.
    pub as_of: Option<u64>,
    /// The term that list was made in. A member older than this says nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_term: Option<u64>,
}

impl Standing {
    /// Whether its list is newer than the one `other` speaks of.
    #[must_use]
    pub fn newer_than(self, other: Self) -> bool {
        match (self.in_term, other.in_term) {
            (Some(mine), Some(theirs)) if mine != theirs => self.as_of.is_some() && mine > theirs,
            _ => self.as_of > other.as_of,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct TellFailed(pub String);

/// Bytes both ways between this member and another.
pub trait Duplex: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin {}

impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin> Duplex for T {}

/// A stream one member opened to another. Both have shown their key.
pub type Carried = Box<dyn Duplex>;

/// Takes the streams that other members open to this one.
#[async_trait::async_trait]
pub trait Receives: Send + Sync {
    async fn receive(&self, from: RaftNodeId, stream: Carried);
}

pub type Forwarded = Result<ApplyResult, ForwardRefused>;

/// The place in the log a member must have applied to hold everything that was
/// committed when it asked.
pub type ReadIndex = Result<Option<u64>, ForwardRefused>;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
pub enum ForwardRefused {
    #[error("node {at} is not the leader; the leader it knows is {leader:?}")]
    NotLeader {
        at: RaftNodeId,
        leader: Option<RaftNodeId>,
    },
    #[error("the leader did not commit it: {0}")]
    Failed(String),
    #[error("the leader was not reached: {0}")]
    Unreachable(String),
    #[error("this mesh network carries no forwarded writes")]
    Unsupported,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LearnerAsk {
    pub node_id: RaftNodeId,
    pub addr: String,
    pub reads: Format,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum LearnerVerdict {
    Admitted {
        members: Vec<(RaftNodeId, String)>,
    },
    NotLeader {
        leader: Option<(RaftNodeId, String)>,
    },
    Refused {
        reason: String,
    },
}

#[derive(serde::Serialize, serde::Deserialize)]
pub enum RpcEnvelope {
    AppendEntries(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<RaftNodeId>),
    InstallSnapshot(InstallSnapshotRequest<TypeConfig>),
    Forward(LoggedCommand),
    ReadIndex,
    Tell(News),
    Reads,
    Ask(String),
    Standing(RaftNodeId),
    Stand,
    /// Let this machine follow: the member that sends this has judged it.
    Vouched(LearnerAsk),
}

impl RpcEnvelope {
    /// Hand this to a member's `inbox`, as said by the member `from`.
    pub async fn deliver(
        self,
        from: RaftNodeId,
        inbox: &mpsc::Sender<RpcRequest>,
    ) -> std::io::Result<Vec<u8>> {
        fn encoded<T: serde::Serialize>(
            received: Result<T, oneshot::error::RecvError>,
        ) -> std::io::Result<Vec<u8>> {
            let answer = received.map_err(std::io::Error::other)?;
            serde_json::to_vec(&answer).map_err(std::io::Error::other)
        }
        let closed = |_| std::io::Error::other("the node's RPC inbox is closed");
        match self {
            Self::AppendEntries(rpc) => {
                let (tx, rx) = oneshot::channel();
                inbox
                    .send(RpcRequest::AppendEntries(rpc, tx))
                    .await
                    .map_err(closed)?;
                encoded(rx.await)
            }
            Self::Vote(rpc) => {
                let (tx, rx) = oneshot::channel();
                inbox
                    .send(RpcRequest::Vote(rpc, tx))
                    .await
                    .map_err(closed)?;
                encoded(rx.await)
            }
            Self::InstallSnapshot(rpc) => {
                let (tx, rx) = oneshot::channel();
                inbox
                    .send(RpcRequest::InstallSnapshot(rpc, tx))
                    .await
                    .map_err(closed)?;
                encoded(rx.await)
            }
            Self::Forward(command) => {
                let (tx, rx) = oneshot::channel();
                inbox
                    .send(RpcRequest::Forward(command, tx))
                    .await
                    .map_err(closed)?;
                encoded(rx.await)
            }
            Self::ReadIndex => {
                let (tx, rx) = oneshot::channel();
                inbox
                    .send(RpcRequest::ReadIndex(tx))
                    .await
                    .map_err(closed)?;
                encoded(rx.await)
            }
            Self::Ask(question) => {
                let (tx, rx) = oneshot::channel();
                inbox
                    .send(RpcRequest::Ask(from, question, tx))
                    .await
                    .map_err(closed)?;
                encoded(rx.await)
            }
            Self::Tell(news) => {
                let (tx, rx) = oneshot::channel();
                inbox
                    .send(RpcRequest::Tell(news, tx))
                    .await
                    .map_err(closed)?;
                encoded(rx.await.map(Ok::<_, ForwardRefused>))
            }
            Self::Standing(node) => {
                let (tx, rx) = oneshot::channel();
                inbox
                    .send(RpcRequest::Standing(node, tx))
                    .await
                    .map_err(closed)?;
                encoded(rx.await.map(Ok::<_, ForwardRefused>))
            }
            Self::Vouched(ask) => {
                let (tx, rx) = oneshot::channel();
                inbox
                    .send(RpcRequest::Vouched(ask, tx))
                    .await
                    .map_err(closed)?;
                encoded(rx.await.map(Ok::<_, ForwardRefused>))
            }
            Self::Stand => {
                let (tx, rx) = oneshot::channel();
                inbox.send(RpcRequest::Stand(tx)).await.map_err(closed)?;
                encoded(rx.await.map(Ok::<_, ForwardRefused>))
            }
            Self::Reads => {
                let (tx, rx) = oneshot::channel();
                inbox.send(RpcRequest::Reads(tx)).await.map_err(closed)?;
                encoded(rx.await.map(Ok::<_, ForwardRefused>))
            }
        }
    }
}

pub trait MeshNetwork: RaftNetworkFactory<TypeConfig> + Clone + Send + Sync + 'static {
    fn register(
        &self,
        node_id: RaftNodeId,
        sender: mpsc::Sender<RpcRequest>,
    ) -> impl std::future::Future<Output = ()> + Send;

    fn deregister(&self, node_id: RaftNodeId) -> impl std::future::Future<Output = ()> + Send;

    fn forward(
        &self,
        leader: RaftNodeId,
        addr: String,
        command: LoggedCommand,
    ) -> impl std::future::Future<Output = Forwarded> + Send {
        let _ = (leader, addr, command);
        std::future::ready(Err(ForwardRefused::Unsupported))
    }

    fn read_index(
        &self,
        leader: RaftNodeId,
        addr: String,
    ) -> impl std::future::Future<Output = ReadIndex> + Send {
        let _ = (leader, addr);
        std::future::ready(Err(ForwardRefused::Unsupported))
    }

    fn tell(
        &self,
        peer: RaftNodeId,
        addr: String,
        news: News,
    ) -> impl std::future::Future<Output = Result<Heard, TellFailed>> + Send {
        let _ = (peer, addr, news);
        std::future::ready(Err(TellFailed("this mesh network carries no news".into())))
    }

    /// What `peer` can read of the history. A member older than the question
    /// does not answer it.
    fn reads(
        &self,
        peer: RaftNodeId,
        addr: String,
    ) -> impl std::future::Future<Output = Result<Format, TellFailed>> + Send {
        let _ = (peer, addr);
        std::future::ready(Err(TellFailed("this mesh network does not ask".into())))
    }

    /// Ask `peer` what the store knows nothing of.
    fn ask(
        &self,
        peer: RaftNodeId,
        addr: String,
        me: RaftNodeId,
        question: String,
    ) -> impl std::future::Future<Output = Result<String, TellFailed>> + Send {
        let _ = (peer, addr, me, question);
        std::future::ready(Err(TellFailed("this mesh network does not ask".into())))
    }

    /// Ask `peer` whether `me` is still a member. A machine that was let go is
    /// answered too.
    fn standing(
        &self,
        peer: RaftNodeId,
        addr: String,
        me: RaftNodeId,
    ) -> impl std::future::Future<Output = Result<Standing, TellFailed>> + Send {
        let _ = (peer, addr, me);
        std::future::ready(Err(TellFailed("this mesh network does not ask".into())))
    }

    /// Tell the leader that `ask` may follow. Who asked showed it here, and the
    /// leader may be unable to judge it: not every member holds the system's key.
    fn vouch(
        &self,
        leader: RaftNodeId,
        addr: String,
        ask: LearnerAsk,
    ) -> impl std::future::Future<Output = Result<LearnerVerdict, TellFailed>> + Send {
        let _ = (leader, addr, ask);
        std::future::ready(Err(TellFailed("this mesh network lets nobody in".into())))
    }

    /// Open a stream to whatever `peer` has listening for its fellow members.
    fn through(
        &self,
        peer: RaftNodeId,
        addr: String,
    ) -> impl std::future::Future<Output = Result<Carried, TellFailed>> + Send {
        let _ = (peer, addr);
        std::future::ready(Err(TellFailed(
            "this mesh network carries no streams".into(),
        )))
    }

    /// Who takes the streams opened to this member. The first given stays.
    fn received_by(&self, receives: Arc<dyn Receives>) -> bool {
        let _ = receives;
        false
    }

    /// Ask `peer` to lead from now on. It says whether it will try.
    fn stand(
        &self,
        peer: RaftNodeId,
        addr: String,
    ) -> impl std::future::Future<Output = Result<bool, TellFailed>> + Send {
        let _ = (peer, addr);
        std::future::ready(Err(TellFailed("this mesh network does not ask".into())))
    }
}

#[derive(Clone, Default)]
pub struct InProcessRouter {
    nodes: Arc<Mutex<HashMap<RaftNodeId, mpsc::Sender<RpcRequest>>>>,
}

impl InProcessRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(&self, node_id: RaftNodeId, sender: mpsc::Sender<RpcRequest>) {
        self.nodes.lock().await.insert(node_id, sender);
    }

    pub async fn deregister(&self, node_id: RaftNodeId) {
        self.nodes.lock().await.remove(&node_id);
    }

    async fn lookup(&self, node_id: RaftNodeId) -> Option<mpsc::Sender<RpcRequest>> {
        self.nodes.lock().await.get(&node_id).cloned()
    }
}

impl MeshNetwork for InProcessRouter {
    async fn register(&self, node_id: RaftNodeId, sender: mpsc::Sender<RpcRequest>) {
        InProcessRouter::register(self, node_id, sender).await;
    }

    async fn deregister(&self, node_id: RaftNodeId) {
        InProcessRouter::deregister(self, node_id).await;
    }

    async fn forward(
        &self,
        leader: RaftNodeId,
        _addr: String,
        command: LoggedCommand,
    ) -> Forwarded {
        let unreachable =
            || ForwardRefused::Unreachable(format!("no in-process route to node {leader}"));
        let sender = self.lookup(leader).await.ok_or_else(unreachable)?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcRequest::Forward(command, tx))
            .await
            .map_err(|_| unreachable())?;
        rx.await.map_err(|_| unreachable())?
    }

    async fn read_index(&self, leader: RaftNodeId, _addr: String) -> ReadIndex {
        let unreachable =
            || ForwardRefused::Unreachable(format!("no in-process route to node {leader}"));
        let sender = self.lookup(leader).await.ok_or_else(unreachable)?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcRequest::ReadIndex(tx))
            .await
            .map_err(|_| unreachable())?;
        rx.await.map_err(|_| unreachable())?
    }

    async fn tell(&self, peer: RaftNodeId, _addr: String, news: News) -> Result<Heard, TellFailed> {
        let unreachable = || TellFailed(format!("no in-process route to node {peer}"));
        let sender = self.lookup(peer).await.ok_or_else(unreachable)?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcRequest::Tell(news, tx))
            .await
            .map_err(|_| unreachable())?;
        rx.await.map_err(|_| unreachable())
    }

    async fn reads(&self, peer: RaftNodeId, _addr: String) -> Result<Format, TellFailed> {
        let unreachable = || TellFailed(format!("no in-process route to node {peer}"));
        let sender = self.lookup(peer).await.ok_or_else(unreachable)?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcRequest::Reads(tx))
            .await
            .map_err(|_| unreachable())?;
        rx.await.map_err(|_| unreachable())
    }

    async fn ask(
        &self,
        peer: RaftNodeId,
        _addr: String,
        me: RaftNodeId,
        question: String,
    ) -> Result<String, TellFailed> {
        let unreachable = || TellFailed(format!("no in-process route to node {peer}"));
        let sender = self.lookup(peer).await.ok_or_else(unreachable)?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcRequest::Ask(me, question, tx))
            .await
            .map_err(|_| unreachable())?;
        rx.await
            .map_err(|_| unreachable())?
            .map_err(|refused| TellFailed(refused.to_string()))
    }

    async fn standing(
        &self,
        peer: RaftNodeId,
        _addr: String,
        me: RaftNodeId,
    ) -> Result<Standing, TellFailed> {
        let unreachable = || TellFailed(format!("no in-process route to node {peer}"));
        let sender = self.lookup(peer).await.ok_or_else(unreachable)?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcRequest::Standing(me, tx))
            .await
            .map_err(|_| unreachable())?;
        rx.await.map_err(|_| unreachable())
    }

    async fn stand(&self, peer: RaftNodeId, _addr: String) -> Result<bool, TellFailed> {
        let unreachable = || TellFailed(format!("no in-process route to node {peer}"));
        let sender = self.lookup(peer).await.ok_or_else(unreachable)?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcRequest::Stand(tx))
            .await
            .map_err(|_| unreachable())?;
        rx.await.map_err(|_| unreachable())
    }
}

pub(crate) fn remote_answer<T, E>(
    target: RaftNodeId,
    answer: Result<T, E>,
) -> Result<T, RPCError<RaftNodeId, BasicNode, E>>
where
    E: std::error::Error,
{
    answer.map_err(|e| RPCError::RemoteError(RemoteError::new(target, e)))
}

fn answered<T, E>(
    target: RaftNodeId,
    kind: &str,
    received: Result<Result<T, E>, oneshot::error::RecvError>,
) -> Result<T, RPCError<RaftNodeId, BasicNode, E>>
where
    E: std::error::Error,
{
    let answer = received.map_err(|e| {
        RPCError::Network(NetworkError::new(&std::io::Error::other(format!(
            "{kind} oneshot dropped: {e}"
        ))))
    })?;
    remote_answer(target, answer)
}

impl RaftNetworkFactory<TypeConfig> for InProcessRouter {
    type Network = InProcessNetwork;

    async fn new_client(&mut self, target: RaftNodeId, _node: &BasicNode) -> Self::Network {
        InProcessNetwork {
            target,
            router: self.clone(),
        }
    }
}

pub struct InProcessNetwork {
    target: RaftNodeId,
    router: InProcessRouter,
}

impl RaftNetwork<TypeConfig> for InProcessNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        AppendEntriesResponse<RaftNodeId>,
        RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId>>,
    > {
        let sender = self.router.lookup(self.target).await.ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&std::io::Error::other(format!(
                "no in-process route to node {}",
                self.target
            ))))
        })?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcRequest::AppendEntries(rpc, tx))
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        answered(self.target, "AppendEntries", rx.await)
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<RaftNodeId>,
        RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId, InstallSnapshotError>>,
    > {
        let sender = self.router.lookup(self.target).await.ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&std::io::Error::other(format!(
                "no in-process route to node {}",
                self.target
            ))))
        })?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcRequest::InstallSnapshot(rpc, tx))
            .await
            .map_err(|e| {
                RPCError::Unreachable(Unreachable::new(&std::io::Error::other(format!(
                    "InstallSnapshot send to {}: {e}",
                    self.target
                ))))
            })?;
        answered(self.target, "InstallSnapshot", rx.await)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<RaftNodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<RaftNodeId>, RPCError<RaftNodeId, BasicNode, RaftError<RaftNodeId>>>
    {
        let sender = self.router.lookup(self.target).await.ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&std::io::Error::other(format!(
                "no in-process route to node {}",
                self.target
            ))))
        })?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcRequest::Vote(rpc, tx))
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        answered(self.target, "Vote", rx.await)
    }
}

#[cfg(test)]
mod envelope_tests {
    use std::collections::{BTreeMap, BTreeSet};

    use openraft::{BasicNode, CommittedLeaderId, Entry, EntryPayload, LogId, Membership, Vote};

    use super::RpcEnvelope;
    use crate::type_config::TypeConfig;

    #[test]
    fn an_append_carrying_a_membership_entry_round_trips_through_json() {
        let voters = BTreeSet::from([1, 2, 3]);
        let nodes: BTreeMap<u64, BasicNode> = voters
            .iter()
            .map(|id| (*id, BasicNode::new(format!("127.0.0.1:{}", 7000 + id))))
            .collect();
        let entry = Entry::<TypeConfig> {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), 1),
            payload: EntryPayload::Membership(Membership::new(vec![voters], nodes)),
        };
        let envelope = RpcEnvelope::AppendEntries(openraft::raft::AppendEntriesRequest {
            vote: Vote::new_committed(1, 1),
            prev_log_id: None,
            entries: vec![entry.clone()],
            leader_commit: None,
        });
        let wire = serde_json::to_vec(&envelope).unwrap();
        let back: RpcEnvelope = serde_json::from_slice(&wire)
            .unwrap_or_else(|e| panic!("{e}: {}", String::from_utf8_lossy(&wire)));
        let RpcEnvelope::AppendEntries(decoded) = back else {
            panic!("decoded as another kind");
        };
        assert_eq!(decoded.entries, vec![entry]);
    }
}
