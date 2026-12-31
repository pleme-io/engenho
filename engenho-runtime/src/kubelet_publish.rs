//! A machine says on its `Node` where its kubelet is reached, and says it
//! again while that is not written there.

use std::net::{IpAddr, SocketAddr};
use std::sync::Weak;
use std::time::Duration;

use engenho_store::StoreMesh;
use tracing::warn;

use crate::node_registration::{HostOwned, KubeletEndpointFields, register_node, say_again};

/// How long a machine waits after a write that failed.
pub(crate) const RETRY: Duration = Duration::from_secs(10);

/// What the kubelet listener needs to say where it bound. The store is held
/// weakly, like the listener's kubelet.
#[derive(Clone)]
pub(crate) struct KubeletPublish {
    pub(crate) store: Weak<StoreMesh>,
    pub(crate) node_name: String,
    pub(crate) advertise_address: String,
    /// Where the other members find this machine.
    pub(crate) member_ip: Option<IpAddr>,
    /// `runtime.node_said_again_seconds`; zero: only until it was said once.
    pub(crate) again: Duration,
    /// How long after a write that failed the next one is.
    pub(crate) retry: Duration,
}

impl KubeletPublish {
    /// Merge the bound endpoint into this node's Node, so an apiserver on
    /// another node can reach the pods here, and look again for as long as the
    /// kubelet listens. What is there already is not written again, and a Node
    /// that is gone stays gone. A failure is a warning: the local node's own
    /// apiserver reaches its kubelet without the Node.
    pub(crate) async fn keep(self, bound: SocketAddr) {
        let mut first = true;
        while let Some(store) = self.store.upgrade() {
            let host =
                HostOwned::measured(&self.node_name).reachable_at(KubeletEndpointFields::derive(
                    &self.node_name,
                    bound,
                    &self.advertise_address,
                    self.member_ip,
                ));
            let said = if first {
                register_node(&store, &self.node_name, &host).await
            } else {
                say_again(&store, &self.node_name, &host).await
            };
            drop(store);
            first = false;
            let wait = match said {
                Ok(_) if self.again.is_zero() => return,
                Ok(_) => self.again,
                Err(e) => {
                    warn!(
                        node = %self.node_name,
                        error = %e,
                        again_in = ?self.retry,
                        "could not publish the kubelet endpoint on the Node; pods here are \
                         unreachable for exec, attach, port-forward and logs from other nodes"
                    );
                    self.retry
                }
            };
            tokio::time::sleep(wait).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use engenho_store::{InProcessRouter, Reason, ResourceCommand, default_config};
    use serde_json::json;

    use super::*;
    use crate::node_registration::node_key;

    const NODE: &str = "ant";
    const SOON: Duration = Duration::from_millis(20);

    async fn store() -> Arc<StoreMesh> {
        let router = InProcessRouter::new();
        let config = default_config("said-again").expect("config");
        Arc::new(
            StoreMesh::start(1, "in-process://1".into(), router, config)
                .await
                .expect("store starts"),
        )
    }

    async fn leads(store: &StoreMesh) {
        store.initialize_singleton().await.expect("initialize");
        assert!(store.wait_for_leadership(Duration::from_secs(5)).await);
    }

    fn says(store: &Arc<StoreMesh>, again: Duration) -> tokio::task::JoinHandle<()> {
        let publish = KubeletPublish {
            store: Arc::downgrade(store),
            node_name: NODE.to_owned(),
            advertise_address: String::new(),
            member_ip: None,
            again,
            retry: SOON,
        };
        tokio::spawn(publish.keep("10.0.0.7:10250".parse().expect("an address")))
    }

    async fn reached(store: &StoreMesh) -> Option<String> {
        let node = store.get(&node_key(NODE)).await?;
        engenho_apiserver::kubelet_authority_of_node(&node)
    }

    async fn is_said(store: &StoreMesh) -> bool {
        for _ in 0..500 {
            if reached(store).await.as_deref() == Some("10.0.0.7:10250") {
                return true;
            }
            tokio::time::sleep(SOON).await;
        }
        false
    }

    async fn is_lost(store: &StoreMesh) {
        store
            .propose(ResourceCommand::patch(
                node_key(NODE),
                json!({"status": {"addresses": null, "daemonEndpoints": null}}),
                Reason::Operator,
            ))
            .await
            .expect("the address is taken away");
    }

    #[tokio::test]
    async fn a_machine_whose_address_is_not_on_its_node_says_it_again() {
        let store = store().await;
        leads(&store).await;
        let task = says(&store, SOON);
        assert!(is_said(&store).await);
        is_lost(&store).await;
        assert!(is_said(&store).await, "it was lost and is said again");
        task.abort();
    }

    #[tokio::test]
    async fn a_write_that_failed_is_made_again() {
        let store = store().await;
        let task = says(&store, Duration::ZERO);
        tokio::time::sleep(SOON * 5).await;
        assert!(!task.is_finished(), "nobody leads, so nothing was written");
        leads(&store).await;
        register_node(&store, NODE, &HostOwned::measured(NODE))
            .await
            .expect("the boot registers it");
        assert!(is_said(&store).await);
        task.abort();
    }

    #[tokio::test]
    async fn a_node_that_was_deleted_is_not_made_again() {
        let store = store().await;
        leads(&store).await;
        let task = says(&store, SOON);
        assert!(is_said(&store).await);
        store
            .propose(ResourceCommand::delete(node_key(NODE), Reason::Operator))
            .await
            .expect("deleted");
        tokio::time::sleep(SOON * 10).await;
        assert!(store.get(&node_key(NODE)).await.is_none());
        assert!(!task.is_finished());
        task.abort();
    }

    #[tokio::test]
    async fn a_machine_told_to_say_it_once_does_so() {
        let store = store().await;
        leads(&store).await;
        says(&store, Duration::ZERO).await.expect("it ends");
        assert!(is_said(&store).await);
        is_lost(&store).await;
        tokio::time::sleep(SOON * 5).await;
        assert_eq!(reached(&store).await, None);
    }
}
