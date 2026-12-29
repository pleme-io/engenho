//! How the kubelet of another machine is reached: over the mesh, where each
//! member has shown its key. A kubelet's own port stays on its own machine.

use std::sync::{Arc, Weak};

use arc_swap::ArcSwap;
use engenho_apiserver::ApiError;
use engenho_kubelet::Kubelet;
use engenho_kubelet::server::KubeletServer;
use engenho_store::network::{Carried, Receives};
use engenho_store::{RaftNodeId, ResourceKey, StoreMesh};

use crate::leaving::{MEMBER, said};
use crate::runtime::WeakKubeletApi;

/// The way to a pod's machine.
#[derive(Clone)]
pub(crate) struct Reach {
    pub(crate) store: Arc<StoreMesh>,
    pub(crate) here: String,
}

impl Reach {
    /// A stream to the kubelet of `node`, or `None` when it is this one's or
    /// the machine is no member.
    pub(crate) async fn to(&self, node: &str) -> Result<Option<Carried>, ApiError> {
        if node == self.here {
            return Ok(None);
        }
        let live = self
            .store
            .get(&crate::node_registration::node_key(node))
            .await
            .ok_or_else(|| ApiError::NotFound(format!("node {node} not found")))?;
        let Some(member) = said(&live, MEMBER).and_then(|id| id.parse::<RaftNodeId>().ok()) else {
            return Ok(None);
        };
        let stream = self.store.through(member).await;
        stream
            .map(Some)
            .map_err(|why| ApiError::ServiceUnavailable(format!("node {node}: {}", why.0)))
    }

    /// The node a pod is on.
    pub(crate) async fn node_of(&self, namespace: &str, pod: &str) -> Option<String> {
        let key = ResourceKey::namespaced("", "v1", "Pod", namespace, pod);
        let pod = self.store.get(&key).await?;
        let node = pod.pointer("/spec/nodeName")?.as_str()?;
        (!node.is_empty()).then(|| node.to_owned())
    }
}

/// Serves this machine's kubelet to its fellow members.
pub(crate) struct ForMembers(pub(crate) Weak<ArcSwap<Kubelet>>);

#[async_trait::async_trait]
impl Receives for ForMembers {
    async fn receive(&self, _from: RaftNodeId, stream: Carried) {
        let Some(slot) = self.0.upgrade() else {
            return;
        };
        let api = Arc::new(WeakKubeletApi::of(&slot.load_full()));
        drop(slot);
        engenho_serve::serve_stream(stream, KubeletServer::new(api).routes()).await;
    }
}
