//! The network of a native pod that has its own: a namespace, an interface in
//! it, and an address out of this node's range.
//!
//! Every pod has a link of its own to the host and no bridge between them, so
//! what one pod sends another on the same machine is forwarded, and seen by
//! the rules that forward, like what comes from another machine.
//!
//! All of it is in the kernel under a name made from the pod's uid. The daemon
//! that replaces this one finds it there.

use std::collections::BTreeSet;
use std::net::Ipv4Addr;
use std::path::PathBuf;

use engenho_cni::ipam::IpamError;

use crate::backend::PodIdentity;

/// Whom a pod sends everything to that is not for itself: the host's end of
/// its link. No pod is ever given it.
pub const HOST_END: std::net::Ipv4Addr = std::net::Ipv4Addr::new(169, 254, 1, 1);

/// Where a pod with a network of its own is.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PodLink {
    /// The one address of the pod.
    pub address: Ipv4Addr,
    /// The file that is its network namespace.
    pub namespace: PathBuf,
}

/// Why a pod has no network of its own yet.
#[derive(Debug, thiserror::Error)]
pub enum LinkError {
    /// This node has no range of pod addresses.
    #[error("this node has no range of pod addresses yet (networking.native_pods is own)")]
    NoRange,
    /// No address was to be had.
    #[error("{0}")]
    Address(#[from] IpamError),
    /// The plugins of the machine are to link it, and nothing says how.
    #[error(
        "no network configuration that can be read is in {place} (networking.pod_link is cni); skipped: {skipped:?}"
    )]
    NoPlugin {
        /// Where one was looked for.
        place: String,
        /// What was there and could not be read.
        skipped: Vec<String>,
    },
    /// The pod is to have no way out, and has one.
    #[error("its namespace is airgapped, and {0}")]
    LeadsOut(&'static str),
    /// The host refused a step.
    #[error("{doing}: {why}")]
    Refused {
        /// The step.
        doing: &'static str,
        /// What the host said.
        why: String,
    },
}

/// Which roads a pod is given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Roads {
    /// Everywhere its host can send to.
    All,
    /// To the pods, the services and the names of the system. There is none to
    /// anything else, so there is nothing to shut.
    Inside,
}

/// What gives pods a network of their own.
#[async_trait::async_trait]
pub trait PodLinks: Send + Sync {
    /// Give `pod` its network, with these roads. One it has already stays as
    /// it is, and is refused where it leads out and must not.
    async fn attach(&self, pod: &PodIdentity, roads: Roads) -> Result<PodLink, LinkError>;

    /// The network `pod` has, if it has one.
    fn find(&self, pod: &str) -> Option<PodLink>;

    /// Take the network of every pod that is not in `pods`, and say how many
    /// went.
    async fn keep_only(&self, pods: &BTreeSet<String>) -> Result<usize, LinkError>;
}

#[cfg(target_os = "linux")]
pub use kernel::KernelLinks;

#[cfg(target_os = "linux")]
mod kernel {
    use super::{
        BTreeSet, HOST_END, Ipv4Addr, LinkError, PathBuf, PodIdentity, PodLink, PodLinks, Roads,
    };
    use crate::pod_plugins::Plugins;
    use std::os::fd::{AsFd as _, AsRawFd as _};
    use std::path::Path;

    use engenho_cni::Cidr;
    use engenho_cni::ipam::LeaseStore;
    use engenho_controllers::pod_network::OwnRange;
    use engenho_controllers::service_router::IptablesRouter;
    use futures::TryStreamExt as _;
    use rtnetlink::packet_route::route::{
        RouteAddress, RouteAttribute, RouteMessage, RouteProtocol, RouteScope,
    };
    use rtnetlink::{Handle, LinkUnspec, LinkVeth, RouteMessageBuilder};
    use rustix::mount::UnmountFlags;
    use rustix::thread::{LinkNameSpaceType, UnshareFlags};

    const INSIDE: &str = "eth0";
    const LOOPBACK_LINK: u32 = 1;
    /// The mark on every route that is engenho's.
    const OURS: RouteProtocol = RouteProtocol::Other(177);
    /// Who holds the first address of a range, which the bridge of a container
    /// runtime takes for itself.
    const FIRST: &str = "engenho-first-of-range";

    /// The links of this machine's kernel.
    pub struct KernelLinks {
        all: Option<Cidr>,
        own: OwnRange,
        leases: LeaseStore,
        dir: PathBuf,
        mine: String,
        one_at_a_time: tokio::sync::Mutex<()>,
        plugins: Plugins,
        by_plugins: bool,
        inside: Vec<Cidr>,
    }

    /// Everything there is, which is what a way out leads to.
    const EVERYWHERE: Cidr = Cidr {
        network: Ipv4Addr::UNSPECIFIED,
        prefix: 0,
    };

    fn refused<E: std::fmt::Display>(doing: &'static str) -> impl FnOnce(E) -> LinkError {
        move |why| LinkError::Refused {
            doing,
            why: why.to_string(),
        }
    }

    /// The host's end of the link of `pod`, and what the pod's end is called
    /// until it is inside: an interface has at most 15 letters.
    fn ends_of(pod: &str) -> (String, String) {
        let name = blake3::hash(pod.as_bytes()).to_hex();
        (
            ["epod", &name[..10]].concat(),
            ["epin", &name[..10]].concat(),
        )
    }

    /// Whether `file` is a namespace: the magic number of the kernel's nsfs.
    fn is_namespace(file: &Path) -> bool {
        rustix::fs::statfs(file).is_ok_and(|fs| fs.f_type == 0x6e73_6673)
    }

    /// Have the host answer for these pods on the bridge of a container
    /// runtime, whose pods take the whole range to be beside them. The bridge
    /// comes with the first such pod, so it is looked for again and again.
    async fn answer_on_the_bridge() -> Result<(), LinkError> {
        const ANSWERS: &str = "/proc/sys/net/ipv4/conf/engenho0/proxy_arp";
        const DOING: &str = "answer for the pod on the bridge";
        match tokio::fs::read_to_string(ANSWERS).await {
            Ok(now) if now.trim() == "0" => {
                tokio::fs::write(ANSWERS, "1").await.map_err(refused(DOING))
            }
            _ => Ok(()),
        }
    }

    /// The number of the interface `name`; `None` only when the kernel says
    /// that there is none.
    async fn index_of(kernel: &Handle, name: &str) -> Result<Option<u32>, LinkError> {
        let found = kernel
            .link()
            .get()
            .match_name(name)
            .execute()
            .try_next()
            .await;
        match found {
            Ok(link) => Ok(link.map(|link| link.header.index)),
            Err(rtnetlink::Error::NetlinkError(said)) if said.raw_code() == -libc::ENODEV => {
                Ok(None)
            }
            Err(why) => Err(refused("look for an interface")(why)),
        }
    }

    /// Run `work` on a thread of its own that ends with it, so that no other
    /// work of the daemon is ever in the network it goes into.
    async fn aside<T: Send + 'static>(
        doing: &'static str,
        work: impl FnOnce() -> Result<T, LinkError> + Send + 'static,
    ) -> Result<T, LinkError> {
        let (tell, told) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("engenho-link".into())
            .spawn(move || drop(tell.send(work())))
            .map_err(refused(doing))?;
        told.await.map_err(refused(doing))?
    }

    async fn open_namespace(at: PathBuf) -> Result<(), LinkError> {
        const DOING: &str = "make the pod's network namespace";
        aside(DOING, move || {
            #[allow(unsafe_code)]
            unsafe {
                rustix::thread::unshare_unsafe(UnshareFlags::NEWNET).map_err(refused(DOING))?;
            }
            rustix::mount::mount_bind("/proc/thread-self/ns/net", &at).map_err(refused(DOING))
        })
        .await
    }

    /// Bring the loopback of a pod up, which no plugin of a chain does.
    async fn loopback_up(namespace: std::fs::File) -> Result<(), LinkError> {
        const DOING: &str = "bring the pod's loopback up";
        within(DOING, namespace, async |kernel| {
            up(&kernel, LOOPBACK_LINK).await
        })
        .await
    }

    async fn up(kernel: &Handle, link: u32) -> Result<(), LinkError> {
        kernel
            .link()
            .set(LinkUnspec::new_with_index(link).up().build())
            .execute()
            .await
            .map_err(refused("bring an interface up"))
    }

    /// Bring the pod's end up, with its address and its roads.
    async fn furnish(
        namespace: std::fs::File,
        address: Ipv4Addr,
        roads: Vec<Cidr>,
    ) -> Result<(), LinkError> {
        const DOING: &str = "set up the pod's end of its link";
        within(DOING, namespace, async move |kernel| {
            furnish_here(&kernel, address, &roads).await
        })
        .await
    }

    /// Whether a pod has a road to anything that is not in `inside`.
    async fn leads_out(namespace: std::fs::File, inside: Vec<Cidr>) -> Result<bool, LinkError> {
        const DOING: &str = "read the roads of the pod";
        within(DOING, namespace, async move |kernel| {
            let roads: Vec<_> = kernel
                .route()
                .get(RouteMessageBuilder::<Ipv4Addr>::new().build())
                .execute()
                .try_collect()
                .await
                .map_err(refused(DOING))?;
            Ok(roads.iter().any(|road| is_outward(road, &inside)))
        })
        .await
    }

    /// Whether a road goes through the host to anything that is not in
    /// `inside`.
    fn is_outward(road: &RouteMessage, inside: &[Cidr]) -> bool {
        let through_the_host = road
            .attributes
            .iter()
            .any(|said| matches!(said, RouteAttribute::Gateway(_)));
        let network = road
            .attributes
            .iter()
            .find_map(|said| match said {
                RouteAttribute::Destination(RouteAddress::Inet(to)) => Some(*to),
                _ => None,
            })
            .unwrap_or(Ipv4Addr::UNSPECIFIED);
        let prefix = road.header.destination_prefix_length;
        through_the_host
            && !inside
                .iter()
                .any(|range| range.prefix <= prefix && range.contains(network))
    }

    /// Speak to the kernel from inside `namespace`.
    async fn within<T: Send + 'static>(
        doing: &'static str,
        namespace: std::fs::File,
        work: impl AsyncFnOnce(Handle) -> Result<T, LinkError> + Send + 'static,
    ) -> Result<T, LinkError> {
        aside(doing, move || {
            rustix::thread::move_into_link_name_space(
                namespace.as_fd(),
                Some(LinkNameSpaceType::Network),
            )
            .map_err(refused(doing))?;
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(refused(doing))?
                .block_on(async {
                    let (link, kernel, _) = rtnetlink::new_connection().map_err(refused(doing))?;
                    let talks = tokio::spawn(link);
                    let done = work(kernel).await;
                    talks.abort();
                    done
                })
        })
        .await
    }

    async fn furnish_here(
        kernel: &Handle,
        address: Ipv4Addr,
        roads: &[Cidr],
    ) -> Result<(), LinkError> {
        const DOING: &str = "set up the pod's end of its link";
        let inside = index_of(kernel, INSIDE)
            .await?
            .ok_or_else(|| refused(DOING)("the pod's end is not in its namespace"))?;
        for link in [LOOPBACK_LINK, inside] {
            up(kernel, link).await?;
        }
        kernel
            .address()
            .add(inside, address.into(), 32)
            .execute()
            .await
            .map_err(refused(DOING))?;
        kernel
            .route()
            .add(
                RouteMessageBuilder::<Ipv4Addr>::new()
                    .destination_prefix(HOST_END, 32)
                    .output_interface(inside)
                    .scope(RouteScope::Link)
                    .build(),
            )
            .execute()
            .await
            .map_err(refused(DOING))?;
        for road in roads {
            kernel
                .route()
                .add(
                    RouteMessageBuilder::<Ipv4Addr>::new()
                        .destination_prefix(road.network, road.prefix)
                        .gateway(HOST_END)
                        .output_interface(inside)
                        .build(),
                )
                .replace()
                .execute()
                .await
                .map_err(refused(DOING))?;
        }
        Ok(())
    }

    impl KernelLinks {
        /// Links whose addresses are out of `own`, a part of `all`. The
        /// namespaces are files in `dir`, which must not outlast a boot, and
        /// the leases are kept in `leases`, beside those of a container
        /// runtime that hands out the same range. `whose` is where the daemon
        /// keeps its state: what another daemon made is never touched. A new
        /// link is made by `plugins` where `by_plugins` says so. A pod that has
        /// no way out has a road to each of `inside`.
        #[must_use]
        #[allow(clippy::too_many_arguments)]
        pub fn new(
            all: Option<Cidr>,
            own: OwnRange,
            leases: LeaseStore,
            dir: PathBuf,
            whose: &Path,
            plugins: Plugins,
            by_plugins: bool,
            inside: Vec<Cidr>,
        ) -> Self {
            let tag = blake3::hash(whose.as_os_str().as_encoded_bytes()).to_hex();
            Self {
                mine: ["engenho-", &tag[..8], "-"].concat(),
                all,
                own,
                leases,
                dir,
                one_at_a_time: tokio::sync::Mutex::new(()),
                plugins,
                by_plugins,
                inside,
            }
        }

        fn namespace_of(&self, pod: &str) -> PathBuf {
            self.dir.join(self.holder(pod))
        }

        /// Who a lease and a namespace of `pod` are said to belong to.
        fn holder(&self, pod: &str) -> String {
            [&self.mine, pod].concat()
        }

        fn leased(&self, pod: &str) -> Option<Ipv4Addr> {
            let holder = self.holder(pod);
            self.leases
                .leases()
                .ok()?
                .into_iter()
                .find_map(|(address, by)| (by == holder).then_some(address))
        }

        async fn prepare(&self, all: Cidr) -> Result<(), LinkError> {
            const DOING: &str = "have the host forward what pods send";
            tokio::fs::write("/proc/sys/net/ipv4/ip_forward", "1")
                .await
                .map_err(refused(DOING))?;
            answer_on_the_bridge().await?;
            IptablesRouter::new()
                .masquerade_leaving(&all.to_string())
                .await
                .map_err(refused(DOING))
        }

        async fn connect(
            &self,
            kernel: &Handle,
            pod: &str,
            address: Ipv4Addr,
            roads: Roads,
        ) -> Result<(), LinkError> {
            const DOING: &str = "link the pod to its host";
            let (outside, coming) = ends_of(pod);
            let at = self.namespace_of(pod);
            if let Some(stale) = index_of(kernel, &outside).await? {
                kernel
                    .link()
                    .del(stale)
                    .execute()
                    .await
                    .map_err(refused(DOING))?;
            }
            if !is_namespace(&at) {
                open_namespace(at.clone()).await?;
            }
            let namespace = std::fs::File::open(&at).map_err(refused(DOING))?;
            kernel
                .link()
                .add(LinkVeth::new(&outside, &coming).build())
                .execute()
                .await
                .map_err(refused(DOING))?;
            let missing = || refused(DOING)("a link that was just made is not there");
            let inner = index_of(kernel, &coming).await?.ok_or_else(missing)?;
            let outer = index_of(kernel, &outside).await?.ok_or_else(missing)?;
            kernel
                .link()
                .set(
                    LinkUnspec::new_with_index(inner)
                        .setns_by_fd(namespace.as_raw_fd())
                        .name(INSIDE)
                        .build(),
                )
                .execute()
                .await
                .map_err(refused(DOING))?;
            kernel
                .link()
                .set(LinkUnspec::new_with_index(outer).up().build())
                .execute()
                .await
                .map_err(refused(DOING))?;
            kernel
                .address()
                .add(outer, HOST_END.into(), 32)
                .replace()
                .execute()
                .await
                .map_err(refused(DOING))?;
            let roads = match roads {
                Roads::All => vec![EVERYWHERE],
                Roads::Inside => self.inside.clone(),
            };
            furnish(namespace, address, roads).await?;
            kernel
                .route()
                .add(
                    RouteMessageBuilder::<Ipv4Addr>::new()
                        .destination_prefix(address, 32)
                        .output_interface(outer)
                        .scope(RouteScope::Link)
                        .protocol(OURS)
                        .build(),
                )
                .replace()
                .execute()
                .await
                .map_err(refused(DOING))
        }

        fn file_for(&self, pod: &str) -> Result<PathBuf, LinkError> {
            const DOING: &str = "make the pod's network namespace";
            std::fs::create_dir_all(&self.dir).map_err(refused(DOING))?;
            let namespace = self.namespace_of(pod);
            if !namespace.exists() {
                std::fs::File::create(&namespace).map_err(refused(DOING))?;
            }
            Ok(namespace)
        }

        async fn have_plugins_connect(&self, pod: &PodIdentity) -> Result<PodLink, LinkError> {
            const DOING: &str = "open the pod's network namespace";
            self.plugins.ready()?;
            let namespace = self.file_for(&pod.uid)?;
            if !is_namespace(&namespace) {
                open_namespace(namespace.clone()).await?;
            }
            loopback_up(std::fs::File::open(&namespace).map_err(refused(DOING))?).await?;
            let address = self.plugins.add(pod, &namespace).await?;
            Ok(PodLink { address, namespace })
        }

        async fn take(&self, kernel: &Handle, pod: &str) -> Result<(), LinkError> {
            const DOING: &str = "take the link of a pod that is gone";
            if let Some(link) = index_of(kernel, &ends_of(pod).0).await? {
                kernel
                    .link()
                    .del(link)
                    .execute()
                    .await
                    .map_err(refused(DOING))?;
            }
            let at = self.namespace_of(pod);
            self.plugins
                .del(pod, is_namespace(&at).then_some(at.as_path()))
                .await?;
            if is_namespace(&at) {
                rustix::mount::unmount(&at, UnmountFlags::DETACH).map_err(refused(DOING))?;
            }
            match std::fs::remove_file(&at) {
                Err(why) if why.kind() != std::io::ErrorKind::NotFound => {
                    return Err(refused(DOING)(why));
                }
                _ => {}
            }
            self.leases.release(&self.holder(pod))?;
            Ok(())
        }

        /// Every pod something here is left of.
        fn known(&self) -> Result<BTreeSet<String>, LinkError> {
            let mut known = self.plugins.known()?;
            known.extend(
                self.leases
                    .leases()?
                    .into_iter()
                    .filter_map(|(_, by)| by.strip_prefix(&self.mine).map(str::to_owned)),
            );
            if let Ok(files) = std::fs::read_dir(&self.dir) {
                known.extend(
                    files
                        .filter_map(Result::ok)
                        .filter_map(|file| file.file_name().into_string().ok())
                        .filter_map(|name| name.strip_prefix(&self.mine).map(str::to_owned)),
                );
            }
            Ok(known)
        }
    }

    #[async_trait::async_trait]
    impl PodLinks for KernelLinks {
        async fn attach(&self, identity: &PodIdentity, roads: Roads) -> Result<PodLink, LinkError> {
            const DOING: &str = "link the pod to its host";
            let pod = identity.uid.as_str();
            if pod.is_empty() || pod.contains(['/', '.']) {
                return Err(refused(DOING)("the pod has no uid to be known by"));
            }
            let _turn = self.one_at_a_time.lock().await;
            let (link, kernel, _) = rtnetlink::new_connection().map_err(refused(DOING))?;
            let mut talks = tokio::task::JoinSet::new();
            talks.spawn(link);
            if let Some(has) = self.find(pod)
                && (self.plugins.address(pod).is_some()
                    || index_of(&kernel, &ends_of(pod).0).await?.is_some())
            {
                if roads == Roads::Inside {
                    let namespace = std::fs::File::open(&has.namespace).map_err(refused(DOING))?;
                    if leads_out(namespace, self.inside.clone()).await? {
                        return Err(LinkError::LeadsOut(
                            "this pod has had a way out since before; make it again",
                        ));
                    }
                }
                return Ok(has);
            }
            if self.by_plugins && roads == Roads::Inside {
                return Err(LinkError::LeadsOut(
                    "the plugins of this machine give every pod a way out (networking.pod_link is cni)",
                ));
            }
            if self.by_plugins {
                let made = self.have_plugins_connect(identity).await;
                match &made {
                    Ok(link) => {
                        tracing::info!(%pod, address = %link.address, "the plugins of the machine gave a native pod its network");
                    }
                    Err(_) => {
                        if let Err(left) = self.take(&kernel, pod).await {
                            tracing::warn!(%pod, error = %left, "a link that could not be made was not cleared; the next try or sweep does");
                        }
                    }
                }
                return made;
            }
            let (all, range) = self.all.zip(self.own.get()).ok_or(LinkError::NoRange)?;
            self.prepare(all).await?;
            self.leases.allocate(range, FIRST)?;
            let address = self.leases.allocate(range, &self.holder(pod))?;
            let namespace = self.file_for(pod)?;
            if let Err(why) = self.connect(&kernel, pod, address, roads).await {
                if let Err(left) = self.take(&kernel, pod).await {
                    tracing::warn!(%pod, error = %left, "a link that could not be made was not cleared; the next try or sweep does");
                }
                return Err(why);
            }
            tracing::info!(%pod, %address, "a native pod has a network of its own");
            Ok(PodLink { address, namespace })
        }

        fn find(&self, pod: &str) -> Option<PodLink> {
            let namespace = self.namespace_of(pod);
            is_namespace(&namespace).then_some(())?;
            Some(PodLink {
                address: self.plugins.address(pod).or_else(|| self.leased(pod))?,
                namespace,
            })
        }

        async fn keep_only(&self, pods: &BTreeSet<String>) -> Result<usize, LinkError> {
            let _turn = self.one_at_a_time.lock().await;
            let known = self.known()?;
            if !known.is_empty() {
                answer_on_the_bridge().await?;
            }
            let gone: Vec<String> = known.difference(pods).cloned().collect();
            if gone.is_empty() {
                return Ok(0);
            }
            let (link, kernel, _) =
                rtnetlink::new_connection().map_err(refused("speak to the kernel"))?;
            let mut talks = tokio::task::JoinSet::new();
            talks.spawn(link);
            let (mut taken, mut left) = (0, None);
            for pod in &gone {
                match self.take(&kernel, pod).await {
                    Ok(()) => {
                        taken += 1;
                        tracing::info!(%pod, "the network of a pod that is gone is taken away");
                    }
                    Err(why) => left = Some(why),
                }
            }
            left.map_or(Ok(taken), Err)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn an_interface_is_named_after_its_pod_and_fits_the_kernel() {
            let (outside, coming) = ends_of("6d0ddf8b-3e94-4a5e-a1de-9b1f5b7b2f43");
            assert!(outside.len() <= 15 && coming.len() <= 15);
            assert_ne!(outside, coming);
            assert_ne!(outside, ends_of("another").0);
        }

        fn no_plugins(dir: &Path) -> Plugins {
            Plugins {
                configured_in: dir.join("net.d"),
                found_in: Vec::new(),
                records: dir.join("links"),
                runs: std::sync::Arc::new(engenho_cni::exec::PlanningOnlyCniEnv),
            }
        }

        fn pod(uid: &str) -> PodIdentity {
            PodIdentity {
                uid: uid.into(),
                ..PodIdentity::default()
            }
        }

        #[tokio::test]
        async fn a_node_without_a_range_gives_no_network_and_says_so() {
            let dir = tempfile::tempdir().expect("a folder");
            let links = KernelLinks::new(
                Cidr::parse("10.244.0.0/16").ok(),
                OwnRange::default(),
                LeaseStore::for_network(dir.path(), "engenho"),
                dir.path().join("netns"),
                dir.path(),
                no_plugins(dir.path()),
                false,
                Vec::new(),
            );
            assert!(matches!(
                links.attach(&pod("a"), Roads::All).await,
                Err(LinkError::NoRange)
            ));
            assert!(matches!(
                links.attach(&pod("../a"), Roads::All).await,
                Err(LinkError::Refused { .. })
            ));
            assert_eq!(links.find("a"), None);
        }

        #[tokio::test]
        async fn plugins_that_make_a_way_out_link_no_pod_that_must_have_none() {
            let dir = tempfile::tempdir().expect("a folder");
            let links = KernelLinks::new(
                None,
                OwnRange::default(),
                LeaseStore::for_network(dir.path(), "engenho"),
                dir.path().join("netns"),
                dir.path(),
                no_plugins(dir.path()),
                true,
                Vec::new(),
            );
            let one = pod("a");
            assert!(matches!(
                links.attach(&one, Roads::Inside).await,
                Err(LinkError::LeadsOut(_))
            ));
            assert!(matches!(
                links.attach(&one, Roads::All).await,
                Err(LinkError::NoPlugin { .. })
            ));
        }

        #[test]
        fn a_road_is_outward_that_goes_through_the_host_to_what_is_not_inside() {
            let inside = [
                Cidr::parse("10.244.0.0/16").expect("a range"),
                Cidr::parse("169.254.20.10/32").expect("a range"),
            ];
            let to = |text: &str, through_the_host: bool| {
                let to = Cidr::parse(text).expect("a range");
                let road = RouteMessageBuilder::<Ipv4Addr>::new()
                    .destination_prefix(to.network, to.prefix);
                let road = if through_the_host {
                    road.gateway(HOST_END)
                } else {
                    road.output_interface(2)
                };
                is_outward(&road.build(), &inside)
            };
            for shut in ["10.244.0.0/16", "10.244.3.0/24", "169.254.20.10/32"] {
                assert!(!to(shut, true), "{shut}");
            }
            for out in [
                "0.0.0.0/0",
                "10.0.0.0/8",
                "169.254.169.254/32",
                "192.168.1.0/24",
            ] {
                assert!(to(out, true), "{out}");
            }
            assert!(!to("169.254.1.1/32", false), "the host's own end");
        }

        #[tokio::test]
        async fn what_a_reboot_left_is_freed_and_what_others_lease_stays() {
            let dir = tempfile::tempdir().expect("a folder");
            let leases = LeaseStore::for_network(dir.path(), "engenho");
            let range = Cidr::parse("10.244.0.0/24").expect("a range");
            let of = |whose: &str| {
                KernelLinks::new(
                    Some(range),
                    OwnRange::default(),
                    leases.clone(),
                    dir.path().join("netns"),
                    Path::new(whose),
                    no_plugins(dir.path()),
                    false,
                    Vec::new(),
                )
            };
            let (links, another) = (of("/a"), of("/b"));
            let held_by = [
                FIRST.to_owned(),
                links.holder("gone"),
                links.holder("stays"),
                another.holder("gone"),
                "a-container".to_owned(),
            ];
            for by in &held_by {
                leases.allocate(range, by).expect("an address");
            }
            let kept = BTreeSet::from(["stays".to_owned()]);
            assert_eq!(links.known().expect("known").len(), 2);
            assert_eq!(links.keep_only(&kept).await.expect("swept"), 1);
            let held: Vec<String> = leases
                .leases()
                .expect("leases")
                .into_iter()
                .map(|(_, by)| by)
                .collect();
            let [first, _, stays, elsewhere, container] = held_by;
            assert_eq!(held, [first, stays, elsewhere, container]);
        }
    }
}
