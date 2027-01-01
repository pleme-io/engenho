//! How a pod on one machine reaches a pod on another: every node routes the
//! range of each other node to that node's address. Nothing is wrapped and no
//! address is changed on the way, so the nodes must share a network, or one
//! that forwards these ranges.

use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use engenho_cni::Cidr;
use engenho_store::StoreMesh;
use serde_json::{Value, json};

use crate::controller::{Controller, ReconcileOutcome, ReconcileReport, ReconcileResult};
use crate::effect::Effect;
use crate::error::ControllerError;
use crate::pod_ranges::range_of;
use crate::reads::{DeclaresReads, Reads, gvk};
use crate::service_router::{DatapathInstall, IptablesRouter};

/// Where each range of pod addresses is.
pub type PodRoutes = BTreeMap<Cidr, Ipv4Addr>;

/// The range of this node's pods, known once the node has been given one: told
/// by [`PodNetwork`], read by whatever hands the addresses out.
#[derive(Clone, Debug, Default)]
pub struct OwnRange(Arc<std::sync::Mutex<Option<Cidr>>>);

impl OwnRange {
    /// The range, when there is one.
    #[must_use]
    pub fn get(&self) -> Option<Cidr> {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Say which range it is now.
    pub fn set(&self, range: Option<Cidr>) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = range;
    }
}

impl PartialEq for OwnRange {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}

impl Eq for OwnRange {}

/// Why the routes could not be set.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct RouteError(pub String);

/// What holds the routes of a machine.
#[async_trait::async_trait]
pub trait RouteTable: Send + Sync {
    /// Whether the routes work here or are only known.
    fn install(&self) -> DatapathInstall;

    /// Make the routes engenho owns these and no others. Says how many it
    /// changed; what cannot be set is told after everything else is.
    async fn settle(&self, wanted: &PodRoutes) -> Result<usize, RouteError>;
}

/// A machine that is no Linux keeps the routes in memory.
#[derive(Default)]
pub struct KnownRoutes(std::sync::Mutex<PodRoutes>);

#[async_trait::async_trait]
impl RouteTable for KnownRoutes {
    fn install(&self) -> DatapathInstall {
        DatapathInstall::Computed
    }

    async fn settle(&self, wanted: &PodRoutes) -> Result<usize, RouteError> {
        let mut held = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let changed = changes(&held, wanted).count();
        held.clone_from(wanted);
        Ok(changed)
    }
}

/// Every range whose route is not as wanted: where it goes now, and should.
fn changes<'a>(
    held: &'a PodRoutes,
    wanted: &'a PodRoutes,
) -> impl Iterator<Item = (Cidr, Option<Ipv4Addr>, Option<Ipv4Addr>)> + 'a {
    let gone = held
        .iter()
        .filter(|(range, _)| !wanted.contains_key(range))
        .map(|(range, via)| (*range, Some(*via), None));
    let come = wanted
        .iter()
        .filter(|(range, via)| held.get(range) != Some(via))
        .map(|(range, via)| (*range, held.get(range).copied(), Some(*via)));
    gone.chain(come)
}

#[cfg(target_os = "linux")]
pub use kernel::{KernelRoutes, hold_address};

/// Give this machine an address nobody else is asked for. Only Linux does.
///
/// # Errors
///
/// [`RouteError`] always: the address is put there by hand.
#[cfg(not(target_os = "linux"))]
#[allow(clippy::unused_async)]
pub async fn hold_address(_address: Ipv4Addr) -> Result<(), RouteError> {
    Err(RouteError(
        "only a Linux machine is given an address".into(),
    ))
}

#[cfg(target_os = "linux")]
mod kernel {
    use super::{Cidr, DatapathInstall, Ipv4Addr, PodRoutes, RouteError, RouteTable, changes};
    use futures::TryStreamExt;
    use rtnetlink::packet_route::route::{
        RouteAddress, RouteAttribute, RouteMessage, RouteProtocol,
    };
    use rtnetlink::{Handle, RouteMessageBuilder};

    /// The mark on every route that is engenho's; no other is touched.
    const OURS: RouteProtocol = RouteProtocol::Other(177);
    const FORWARDS: &str = "/proc/sys/net/ipv4/ip_forward";

    /// The routes of this machine's kernel.
    pub struct KernelRoutes;

    fn route(range: Cidr, via: Ipv4Addr) -> RouteMessage {
        RouteMessageBuilder::<Ipv4Addr>::new()
            .destination_prefix(range.network, range.prefix)
            .gateway(via)
            .protocol(OURS)
            .build()
    }

    fn read(message: &RouteMessage) -> Option<(Cidr, Ipv4Addr)> {
        let mut to = None;
        let mut via = None;
        for said in &message.attributes {
            match said {
                RouteAttribute::Destination(RouteAddress::Inet(at)) => to = Some(*at),
                RouteAttribute::Gateway(RouteAddress::Inet(at)) => via = Some(*at),
                _ => {}
            }
        }
        let range = Cidr {
            network: to?,
            prefix: message.header.destination_prefix_length,
        };
        (message.header.protocol == OURS).then_some((range, via?))
    }

    fn told(why: impl std::fmt::Display) -> RouteError {
        RouteError(why.to_string())
    }

    async fn ours(kernel: &Handle) -> Result<PodRoutes, RouteError> {
        kernel
            .route()
            .get(RouteMessageBuilder::<Ipv4Addr>::new().build())
            .execute()
            .try_filter_map(|message| std::future::ready(Ok(read(&message))))
            .try_collect()
            .await
            .map_err(told)
    }

    async fn forwards() -> Result<(), RouteError> {
        let now = tokio::fs::read_to_string(FORWARDS).await.map_err(told)?;
        if now.trim() == "0" {
            tokio::fs::write(FORWARDS, "1").await.map_err(told)?;
        }
        Ok(())
    }

    /// Give this machine an address nobody else is asked for, on its loopback
    /// link. One it has already stays.
    ///
    /// # Errors
    ///
    /// [`RouteError`] with what the kernel said.
    pub async fn hold_address(address: Ipv4Addr) -> Result<(), RouteError> {
        const LOOPBACK_LINK: u32 = 1;
        let (link, kernel, _) = rtnetlink::new_connection().map_err(told)?;
        let mut talks = tokio::task::JoinSet::new();
        talks.spawn(link);
        kernel
            .address()
            .add(LOOPBACK_LINK, address.into(), 32)
            .replace()
            .execute()
            .await
            .map_err(told)
    }

    #[async_trait::async_trait]
    impl RouteTable for KernelRoutes {
        fn install(&self) -> DatapathInstall {
            DatapathInstall::Installed
        }

        async fn settle(&self, wanted: &PodRoutes) -> Result<usize, RouteError> {
            let (link, kernel, _) = rtnetlink::new_connection().map_err(told)?;
            let mut talks = tokio::task::JoinSet::new();
            talks.spawn(link);
            let held = ours(&kernel).await?;
            if !wanted.is_empty() {
                forwards().await?;
            }
            let mut changed = 0;
            let mut refused = Vec::new();
            for (range, now, next) in changes(&held, wanted) {
                let done = match (now, next) {
                    (_, Some(via)) => {
                        kernel
                            .route()
                            .add(route(range, via))
                            .replace()
                            .execute()
                            .await
                    }
                    (Some(via), None) => kernel.route().del(route(range, via)).execute().await,
                    (None, None) => continue,
                };
                match done {
                    Ok(()) => changed += 1,
                    Err(why) => refused.push([&range.to_string(), ": ", &why.to_string()].concat()),
                }
            }
            if refused.is_empty() {
                Ok(changed)
            } else {
                Err(RouteError(refused.join("; ")))
            }
        }
    }
}

/// The file a container runtime reads to attach a pod: a bridge that hands out
/// this node's range and leaves the address of a pod as it is.
#[must_use]
pub fn conflist(range: Cidr) -> String {
    json!({
        "cniVersion": "1.0.0",
        "name": "engenho",
        "plugins": [
            {
                "type": "bridge",
                "bridge": "engenho0",
                "isGateway": true,
                "ipMasq": false,
                "hairpinMode": true,
                "ipam": {
                    "type": "host-local",
                    "ranges": [[{"subnet": range.to_string()}]],
                    "routes": [{"dst": "0.0.0.0/0"}]
                }
            },
            {"type": "portmap", "capabilities": {"portMappings": true}}
        ]
    })
    .to_string()
}

/// The address a node says it is at.
#[must_use]
pub fn address_of(node: &Value) -> Option<Ipv4Addr> {
    node.pointer("/status/addresses")?
        .as_array()?
        .iter()
        .filter(|address| address["type"] == "InternalIP")
        .find_map(|address| address["address"].as_str()?.parse().ok())
}

/// Where another node is, when it is a node whose pods can be routed to.
fn way_to(node: &Value) -> Option<(Cidr, Ipv4Addr)> {
    let at = address_of(node).filter(|at| !at.is_loopback())?;
    Some((range_of(node)?, at))
}

/// Keeps this machine's part of the pod network.
pub struct PodNetwork {
    store: Arc<StoreMesh>,
    node: String,
    all: Option<Cidr>,
    routes: Arc<dyn RouteTable>,
    cni_config: Option<PathBuf>,
    tells: OwnRange,
}

impl PodNetwork {
    /// The part of `node`. `cni_config` is where the file for a container
    /// runtime goes; without it, none is written.
    #[must_use]
    pub fn new(
        store: Arc<StoreMesh>,
        node: String,
        all: Option<Cidr>,
        routes: Arc<dyn RouteTable>,
        cni_config: Option<PathBuf>,
    ) -> Self {
        Self {
            store,
            node,
            all,
            routes,
            cni_config,
            tells: OwnRange::default(),
        }
    }

    /// Tell `whom` the range of this node as soon as it has one.
    #[must_use]
    pub fn telling(mut self, whom: OwnRange) -> Self {
        self.tells = whom;
        self
    }

    async fn attach(&self, all: Cidr, own: Cidr, file: &Path) -> Result<bool, ControllerError> {
        if self.routes.install() == DatapathInstall::Installed {
            IptablesRouter::new()
                .masquerade_leaving(&all.to_string())
                .await
                .map_err(|why| ControllerError::Internal(why.to_string()))?;
        }
        let wanted = conflist(own);
        if tokio::fs::read_to_string(file)
            .await
            .is_ok_and(|now| now == wanted)
        {
            return Ok(false);
        }
        let failed = |why: std::io::Error| {
            ControllerError::Internal(
                [&file.display().to_string(), ": ", &why.to_string()].concat(),
            )
        };
        if let Some(dir) = file.parent() {
            tokio::fs::create_dir_all(dir).await.map_err(failed)?;
        }
        let beside = file.with_extension("new");
        tokio::fs::write(&beside, wanted).await.map_err(failed)?;
        tokio::fs::rename(&beside, file).await.map_err(failed)?;
        tracing::info!(range = %own, file = %file.display(), "pods here are attached to this range");
        Ok(true)
    }
}

impl DeclaresReads for PodNetwork {
    fn reads(&self) -> Reads {
        Reads::of(&[gvk("", "v1", "Node")])
    }
}

#[async_trait::async_trait]
impl Controller for PodNetwork {
    fn name(&self) -> &'static str {
        "pod_network"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let mut report = ReconcileReport::default();
        let nodes = self.store.list("", "v1", "Node", None).await;
        report.objects_examined = nodes.len();
        let mut wanted = PodRoutes::new();
        let mut own = None;
        if self.all.is_some() {
            for (key, node) in &nodes {
                if key.name == self.node {
                    own = range_of(node);
                } else {
                    wanted.extend(way_to(node));
                }
            }
        }
        self.tells.set(own);
        if let (Some(all), Some(own), Some(file)) = (self.all, own, &self.cni_config) {
            report.record(Effect::answered(self.attach(all, own, file).await?));
        }
        let changed = self
            .routes
            .settle(&wanted)
            .await
            .map_err(|why| ControllerError::Internal(why.to_string()))?;
        for _ in 0..changed {
            report.record(Effect::answered(true));
        }
        Ok(ReconcileOutcome::new(report, ReconcileResult::Done))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cidr(text: &str) -> Cidr {
        Cidr::parse(text).expect("a range")
    }

    fn node(range: &str, kind: &str, at: &str) -> Value {
        json!({
            "spec": {"podCIDR": range},
            "status": {"addresses": [
                {"type": "Hostname", "address": "a"}, {"type": kind, "address": at}
            ]}
        })
    }

    #[test]
    fn a_node_is_routed_to_only_when_it_says_where_it_is() {
        let there = Some((cidr("10.244.1.0/24"), Ipv4Addr::new(10, 0, 0, 2)));
        assert_eq!(
            way_to(&node("10.244.1.0/24", "InternalIP", "10.0.0.2")),
            there
        );
        assert_eq!(way_to(&node("", "InternalIP", "10.0.0.2")), None);
        assert_eq!(
            way_to(&node("10.244.1.0/24", "InternalIP", "127.0.0.1")),
            None
        );
        assert_eq!(
            way_to(&node("10.244.1.0/24", "ExternalIP", "10.0.0.2")),
            None
        );
    }

    #[tokio::test]
    async fn the_routes_become_the_wanted_ones_and_then_rest() {
        let (a, b, c) = (
            cidr("10.244.1.0/24"),
            cidr("10.244.2.0/24"),
            cidr("10.244.3.0/24"),
        );
        let at = |n| Ipv4Addr::new(10, 0, 0, n);
        let held = PodRoutes::from([(a, at(1)), (b, at(2))]);
        let wanted = PodRoutes::from([(b, at(9)), (c, at(3))]);
        let all: Vec<_> = changes(&held, &wanted).collect();
        assert_eq!(
            all,
            [
                (a, Some(at(1)), None),
                (b, Some(at(2)), Some(at(9))),
                (c, None, Some(at(3))),
            ]
        );
        let table = KnownRoutes::default();
        assert_eq!(table.settle(&held).await.expect("held"), 2);
        assert_eq!(table.settle(&wanted).await.expect("wanted"), 3);
        assert_eq!(table.settle(&wanted).await.expect("at rest"), 0);
    }
}
