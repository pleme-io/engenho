//! The runtime's one reading of [`EngenhoConfig`] (I21, T5.8).
//!
//! ── ★ AN UNREAD FIELD IS A COMPILE ERROR ─────────────────────────────────
//! [`BootConfig::read`] destructures `EngenhoConfig` and every section in it
//! with no `..`, and nothing else in this crate reads an `EngenhoConfig`
//! field: every runtime path takes a [`BootConfig`]. A field added to any
//! section therefore does not compile (E0027) until `read` gives it one of
//! four meanings:
//!
//!   * **run** — moved into [`BootConfig`], where the runtime reads it;
//!   * **refused** — the runtime cannot do what the field asks, so
//!     [`Runtime::start`](crate::Runtime::start) fails with [`Unhonoured`]
//!     rather than booting something else under the operator's name;
//!   * **read, not run** — the field asks for nothing this binary could do
//!     differently, so it is recorded as a [`NotRun`] and logged at boot;
//!   * **deprecated** — the key was something engenho once did and no longer
//!     does. It is accepted so the node boots, read by nothing, and carried
//!     as a [`ConfigDeprecation`] that the boot path WARNS once (I11). A
//!     not-run record would be the wrong shape: the operator is meant to
//!     delete the key, not to learn that this binary happens not to use it.
//!
//! Two sections are handed on whole rather than destructured here, each to
//! exactly one named reader: `scheduler` to
//! [`engenho_scheduler::Scheduler::from_config`], and `legacy_teia` to
//! [`EngenhoConfig::deprecations`]. Both destructure with no `..` of their
//! own, so the E0027 forcing holds through them.
//!
//! ── ★ AND IT IS READ ONLY AFTER IT IS JUDGED ─────────────────────────────
//! `read` takes a [`Validated`], never a bare `EngenhoConfig`, so every boot
//! step below it — the podman preflight first — happens after
//! `EngenhoConfig::validate` passed. See [`Validated`] (I38).
//!
//! ── ★ WHAT THIS DOES NOT MAKE IMPOSSIBLE ─────────────────────────────────
//! A field can still be bound as `field: _` beside a false comment; only
//! review catches that. The tier is "forced decision", not "proved use".
//! The runtime also keeps the whole `EngenhoConfig` for
//! [`Runtime::config`](crate::Runtime::config); nothing reads a field
//! through it.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use engenho_config::{
    ClusterConfig, ConfigDeprecation, ConfigError, ConsistencyConfig, ConsistencyTierKind,
    ControllerEnable, ControllersConfig, DatapathMode, EngenhoConfig, Fabric, KubeconfigVisibility,
    KubeletBackendKind, LoopbackAddr, NetworkingConfig, NodeLocalListener, RevoadaConfig,
    RuntimeConfig, SchedulerConfig, TlsConfig, TopologyConfig, TopologyStrategyKind,
};

use crate::health::Windows;

/// An [`EngenhoConfig`] that has passed [`EngenhoConfig::validate`].
///
/// ── ★ THE CONFIG IS JUDGED BEFORE THE HOST IS TOUCHED ────────────────────
/// This token is the only argument [`BootConfig::read`] takes, and every boot
/// step — the podman preflight, the backend build, the store, the PKI, every
/// listener — takes a [`BootConfig`]. So a boot path that probes the host
/// before the operator's config is judged has nothing to hand it: it does not
/// compile (I38).
///
/// Before the token, [`Runtime::start`](crate::Runtime::start) probed podman
/// and built the backend first, and `validate` ran a step later. A node whose
/// `runtime.kubelet_listen_addr` was not loopback — a config `validate`
/// refuses on its own, with no host in it — failed instead with
/// `ContainerRuntimeUnavailable { backend: "podman" }`: the host blamed for
/// the operator's field, on a machine that had nothing wrong with it. The two
/// public constructors also disagreed, because only one of them probed:
/// `start_with_backend` refused a `cri` config with its [`ConfigError`] while
/// `start` refused it as a backend.
///
/// ── ★ WHAT THIS DOES NOT MAKE IMPOSSIBLE ─────────────────────────────────
/// [`Validated::unchecked`] exists under `#[cfg(test)]`, so the preflight's
/// own tests can build a [`BootConfig`] for a backend `validate` refuses and
/// pin what the preflight does with it. It is compiled out of the shipped
/// crate, where `check` is the only constructor.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Validated<'a> {
    config: &'a EngenhoConfig,
    /// What judging the node-local listener fields PRODUCED: the loopback
    /// address each one binds, or `None` for a field the operator left
    /// empty.
    ///
    /// Resolved here rather than in [`BootConfig::read`] because here is
    /// where a refusal is still expressible: `check` already returns
    /// [`ConfigError`], and `read` does not, so a second parse down there
    /// could only report a refusal by panicking on a value `validate` has
    /// in fact already accepted.
    node_local: NodeLocalAddrs,
}

impl<'a> Validated<'a> {
    /// Judge `config`. The returned token IS the verdict — there is no way to
    /// hold one for a config that was not judged.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming the violated invariant, exactly as
    /// [`EngenhoConfig::validate`] names it.
    pub(crate) fn check(config: &'a EngenhoConfig) -> Result<Self, ConfigError> {
        config.validate()?;
        Ok(Self {
            config,
            node_local: NodeLocalAddrs::resolve(config)?,
        })
    }

    /// The address `listener` binds, as judging the config resolved it, or
    /// `None` when its field is empty and it does not bind.
    const fn node_local(self, listener: NodeLocalListener) -> Option<LoopbackAddr> {
        self.node_local.get(listener)
    }
}

#[cfg(test)]
impl<'a> Validated<'a> {
    /// A token for a config that has NOT been judged.
    ///
    /// `#[cfg(test)]` only: the preflight tests select `cri` — a backend
    /// [`EngenhoConfig::validate`] refuses — precisely to check that the
    /// preflight refuses it too, and they cannot do that through `check`.
    /// No shipped path can reach this, so the ordering the token enforces
    /// holds in the binary whatever the tests do.
    ///
    /// An unjudged node-local address reads as "does not bind": the token
    /// says nothing was judged, so it cannot claim one is loopback.
    pub(crate) fn unchecked(config: &'a EngenhoConfig) -> Self {
        Self {
            config,
            node_local: NodeLocalAddrs::resolve(config).unwrap_or(NodeLocalAddrs::NONE),
        }
    }
}

/// The loopback address each node-local listener binds, resolved once when
/// the config was judged.
///
/// ★ THE GATE AND THE BINDER READ ONE VALUE. `RuntimeConfig::validate`
/// parsed both fields into a [`LoopbackAddr`] and threw it away, and the
/// listeners bound the raw `String` beside it. They disagreed: an empty
/// `kubelet_listen_addr` — which the config reads as "does not bind" —
/// still spawned a listener that called `bind("")` and retried forever.
/// This is that parse, kept.
#[derive(Clone, Copy, Debug)]
struct NodeLocalAddrs {
    /// `runtime.kubelet_listen_addr`, resolved.
    kubelet: Option<LoopbackAddr>,
    /// `runtime.etcd_listen_addr`, resolved.
    etcd: Option<LoopbackAddr>,
}

impl NodeLocalAddrs {
    /// Neither listener binds. Reached only by [`Validated::unchecked`],
    /// which is `#[cfg(test)]`.
    #[cfg(test)]
    const NONE: Self = Self {
        kubelet: None,
        etcd: None,
    };

    /// Resolve both fields through the config's own judgement.
    ///
    /// # Errors
    ///
    /// [`ConfigError::NodeLocalListener`] for a field that is not a
    /// loopback `IP:port` literal, exactly as
    /// [`RuntimeConfig::node_local_addr`] refuses it.
    fn resolve(config: &EngenhoConfig) -> Result<Self, ConfigError> {
        Ok(Self {
            kubelet: config.runtime.node_local_addr(NodeLocalListener::Kubelet)?,
            etcd: config
                .runtime
                .node_local_addr(NodeLocalListener::EtcdFacade)?,
        })
    }

    /// `listener`'s resolved address.
    const fn get(self, listener: NodeLocalListener) -> Option<LoopbackAddr> {
        match listener {
            NodeLocalListener::Kubelet => self.kubelet,
            NodeLocalListener::EtcdFacade => self.etcd,
        }
    }
}

/// Everything the runtime runs, read from [`EngenhoConfig`] in one place.
///
/// Built only by [`BootConfig::read`], and so only from a [`Validated`]
/// config.
#[derive(Clone, Debug)]
pub(crate) struct BootConfig {
    /// `cluster.name`: the store's raft cluster name, and the cluster every
    /// kubeconfig this node writes names.
    pub(crate) cluster_name: String,
    /// `runtime.listen_addr`, as written. Parsed where it is bound, so the
    /// parse error can name the string.
    pub(crate) listen_addr: String,
    /// `runtime.data_dir`.
    pub(crate) data_dir: PathBuf,
    /// `runtime.durable`.
    pub(crate) durable: bool,
    /// `runtime.node_name`.
    pub(crate) node_name: String,
    /// `runtime.kubeconfig_publish_path`.
    pub(crate) kubeconfig_publish_path: String,
    /// `runtime.kubeconfig_publish_visibility`.
    pub(crate) kubeconfig_publish_visibility: KubeconfigVisibility,
    /// `runtime.pod_kubeconfig_publish_path`.
    pub(crate) pod_kubeconfig_publish_path: String,
    /// `runtime.advertise_address`.
    pub(crate) advertise_address: String,
    /// `runtime.remote_kubeconfig_publish_path`.
    pub(crate) remote_kubeconfig_publish_path: String,
    /// `runtime.kubelet_listen_addr`, resolved: the loopback address the
    /// :10250 listener binds. `None` when the field is empty, which is what
    /// "the kubelet HTTP surface does not bind" means — and, because
    /// [`crate::Listener::enabled`] reads this same value, what keeps the
    /// listener from being spawned at all.
    pub(crate) kubelet_listen_addr: Option<LoopbackAddr>,
    /// `runtime.etcd_listen_addr`, resolved. `None` disables the façade, by
    /// the same one reading.
    pub(crate) etcd_listen_addr: Option<LoopbackAddr>,
    /// `runtime.kubelet_backend`. Read by [`Runtime::start`](crate::Runtime::start)
    /// only: [`Runtime::start_with_backend`](crate::Runtime::start_with_backend)
    /// is handed the backend it drives.
    pub(crate) kubelet_backend: KubeletBackendKind,
    /// `runtime.podman_binary`, read with `kubelet_backend`.
    pub(crate) podman_binary: Option<String>,
    /// `runtime.host_path_allowlist`.
    pub(crate) host_path_allowlist: Vec<String>,
    /// `runtime.leadership_timeout_seconds`.
    pub(crate) leadership_timeout_seconds: u32,
    /// `runtime.tls`, as the apiserver serves it.
    pub(crate) tls: ApiserverTls,
    /// `scheduler`, whole. Its one reader is `Scheduler::from_config`.
    pub(crate) scheduler: SchedulerConfig,
    /// `controllers.enable`.
    pub(crate) enable: ControllerEnable,
    /// `controllers.namespace`: `None` is every namespace (empty in config).
    pub(crate) controllers_namespace: Option<String>,
    /// `controllers.fallback_interval_seconds`.
    fallback: Duration,
    /// `controllers.debounce_milliseconds`.
    debounce: Duration,
    /// `controllers.stuck_tick_after_seconds`. Longer than the idle window
    /// the two above imply — `ControllersConfig::validate` refuses the pair
    /// otherwise, and `read` only runs on a [`Validated`] config.
    stuck: Duration,
    /// `networking.service_cidr`.
    pub(crate) service_cidr: String,
    /// `networking.datapath_mode`.
    pub(crate) datapath_mode: DatapathMode,
    /// What was read and is not run, in section order.
    pub(crate) not_run: Vec<NotRun>,
    /// Every key the config carries that engenho accepts and no longer
    /// reads, in section order, for the boot path to warn once (I11).
    /// Empty for a config that uses none.
    pub(crate) deprecated: Vec<ConfigDeprecation>,
}

impl BootConfig {
    /// Read `config`: every field of every section, each run, refused or
    /// recorded as not run.
    ///
    /// Takes a [`Validated`] config, not an [`EngenhoConfig`]: this is the
    /// gate that puts `validate` ahead of every host probe and every write
    /// (I38).
    ///
    /// # Errors
    ///
    /// [`Unhonoured`] for a field that asks for something this runtime
    /// does not do.
    pub(crate) fn read(config: Validated<'_>) -> Result<Self, Unhonoured> {
        // Every accepted-and-ignored key, named once by the config crate
        // (which destructures with no `..` of its own) rather than derived a
        // second time here, where the two derivations could drift.
        let deprecated = config.config.deprecations();
        // ★ No `..` here or in the section readers it calls. A new field is
        // E0027 until it is run, refused, recorded as not run, or named a
        // deprecation.
        let EngenhoConfig {
            cluster,
            revoada,
            fabric,
            // The retired `teia:` section. Its one reader is
            // `EngenhoConfig::deprecations`, above: nothing in this runtime
            // can consult a NATS setting, and the section has no accessor to
            // consult one with.
            legacy_teia: _,
            scheduler,
            controllers,
            consistency,
            networking,
            runtime,
        } = config.config;
        let ClusterConfig { name, region } = cluster;
        // Section order: the not-run records read in the order the config does.
        let not_run = [
            (!region.is_empty()).then_some(NotRun::Region),
            Some(read_topology(revoada)?),
            read_fabric(*fabric),
        ]
        .into_iter()
        .flatten()
        .collect();
        read_consistency(consistency)?;

        let ControllersConfig {
            enable,
            namespace,
            fallback_interval_seconds,
            debounce_milliseconds,
            stuck_tick_after_seconds,
        } = controllers;

        let NetworkingConfig {
            service_cidr,
            datapath_mode,
        } = networking;

        let RuntimeConfig {
            listen_addr,
            data_dir,
            durable,
            node_name,
            kubeconfig_publish_path,
            kubeconfig_publish_visibility,
            pod_kubeconfig_publish_path,
            advertise_address,
            remote_kubeconfig_publish_path,
            // Read through the [`Validated`] token, which resolved both into
            // the [`LoopbackAddr`] a listener binds when the config was
            // judged. There is nothing bindable here to read instead: a
            // `WrittenAddr` hands out no string, so `TcpListener::bind` has
            // nothing to take from one (E0599).
            kubelet_listen_addr: _,
            etcd_listen_addr: _,
            kubelet_backend,
            podman_binary,
            host_path_allowlist,
            leadership_timeout_seconds,
            tls,
        } = runtime;

        Ok(Self {
            cluster_name: name.clone(),
            listen_addr: listen_addr.clone(),
            data_dir: data_dir.clone(),
            durable: *durable,
            node_name: node_name.clone(),
            kubeconfig_publish_path: kubeconfig_publish_path.clone(),
            kubeconfig_publish_visibility: *kubeconfig_publish_visibility,
            pod_kubeconfig_publish_path: pod_kubeconfig_publish_path.clone(),
            advertise_address: advertise_address.clone(),
            remote_kubeconfig_publish_path: remote_kubeconfig_publish_path.clone(),
            kubelet_listen_addr: config.node_local(NodeLocalListener::Kubelet),
            etcd_listen_addr: config.node_local(NodeLocalListener::EtcdFacade),
            kubelet_backend: *kubelet_backend,
            podman_binary: podman_binary.clone(),
            host_path_allowlist: host_path_allowlist.clone(),
            leadership_timeout_seconds: *leadership_timeout_seconds,
            tls: ApiserverTls::read(tls)?,
            scheduler: scheduler.clone(),
            enable: enable.clone(),
            controllers_namespace: Some(namespace).filter(|n| !n.is_empty()).cloned(),
            fallback: Duration::from_secs(u64::from(*fallback_interval_seconds)),
            debounce: Duration::from_millis(u64::from(*debounce_milliseconds)),
            stuck: Duration::from_secs(u64::from(*stuck_tick_after_seconds)),
            service_cidr: service_cidr.clone(),
            datapath_mode: *datapath_mode,
            not_run,
            deprecated,
        })
    }

    /// The windows every tick loop is driven on and judged by, with the
    /// scheduler's own fallback: the one `Scheduler::from_config` resolved
    /// from `scheduler.tick_interval_seconds`.
    pub(crate) fn windows(&self, scheduler_fallback: Duration) -> Windows {
        Windows::new(self.fallback, self.debounce, scheduler_fallback, self.stuck)
    }
}

/// How the apiserver serves, from `runtime.tls`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ApiserverTls {
    /// `enabled: false`: plaintext. Nothing is issued, so the PKI fields do
    /// not apply.
    Plaintext,
    /// `enabled` with `auto_generate`: the cluster CA under
    /// `data_dir/pki`, loaded or minted, and a serving certificate issued
    /// from it at every boot.
    SelfIssued {
        /// `extra_sans`, as written; classified where the certificate is
        /// issued.
        extra_sans: Vec<String>,
    },
}

impl ApiserverTls {
    /// Read `tls`.
    ///
    /// # Errors
    ///
    /// [`Unhonoured::OperatorPki`] when TLS is on and the config names a
    /// PKI the runtime would not use: `auto_generate: false`, or an explicit
    /// path. The runtime only loads or mints the CA under `data_dir/pki`,
    /// so either would be answered with the generated CA, silently.
    fn read(tls: &TlsConfig) -> Result<Self, Unhonoured> {
        let TlsConfig {
            enabled,
            auto_generate,
            ca_cert_path,
            ca_key_path,
            cert_path,
            key_path,
            extra_sans,
        } = tls;
        if !*enabled {
            return Ok(Self::Plaintext);
        }
        if !*auto_generate {
            return Err(Unhonoured::OperatorPki {
                field: PkiField::AutoGenerateOff,
            });
        }
        for (field, path) in [
            (PkiField::CaCertPath, ca_cert_path),
            (PkiField::CaKeyPath, ca_key_path),
            (PkiField::CertPath, cert_path),
            (PkiField::KeyPath, key_path),
        ] {
            if path.is_some() {
                return Err(Unhonoured::OperatorPki { field });
            }
        }
        Ok(Self::SelfIssued {
            extra_sans: extra_sans.clone(),
        })
    }

    /// Whether the apiserver serves TLS.
    pub(crate) const fn is_enabled(&self) -> bool {
        matches!(self, Self::SelfIssued { .. })
    }
}

/// `revoada`: a formation one node already is is read and not run; one that
/// names several masters is refused.
fn read_topology(revoada: &RevoadaConfig) -> Result<NotRun, Unhonoured> {
    let RevoadaConfig { topology } = revoada;
    let TopologyConfig {
        strategy,
        // Both are reactions to membership changes. One in-process voter has
        // no membership to change, so neither can fire.
        min_nodes: _,
        grace_period_seconds: _,
    } = topology;
    match masters_named(*strategy) {
        Some(masters) => Err(Unhonoured::MultiNodeFormation {
            strategy: *strategy,
            masters,
        }),
        None => Ok(NotRun::Topology {
            strategy: *strategy,
        }),
    }
}

/// `fabric`: what this runtime's parts use to reach one another.
///
/// [`Fabric::InBinary`] IS what this runtime does — the store's raft
/// transport is in-process (`boot_store`) — so there is nothing read-and-not-
/// run to record. A second arm would not compile here until it is given one
/// of the four meanings (T5.2).
///
/// The retired `teia:` section is NOT read here. It is a deprecation
/// ([`ConfigDeprecation::TeiaSection`]), warned at boot, not a not-run
/// record: an operator who still writes `teia:` is meant to delete it.
const fn read_fabric(fabric: Fabric) -> Option<NotRun> {
    match fabric {
        Fabric::InBinary => None,
    }
}

/// `consistency`: the store's own tier is run; any other is refused.
fn read_consistency(consistency: &ConsistencyConfig) -> Result<(), Unhonoured> {
    let ConsistencyConfig { default_tier } = consistency;
    match default_tier {
        // What the store is: every write a linearizable raft commit.
        ConsistencyTierKind::Strong => Ok(()),
        requested @ (ConsistencyTierKind::EventualGossip
        | ConsistencyTierKind::DurableStream
        | ConsistencyTierKind::Content) => Err(Unhonoured::ConsistencyTier {
            requested: *requested,
        }),
    }
}

/// How many masters `strategy` names by definition, when that is more than
/// the one voter this runtime runs; `None` for a formation one node already
/// is.
const fn masters_named(strategy: TopologyStrategyKind) -> Option<u32> {
    match strategy {
        // One node is a solo cluster, a mesh of one peer, and a phalanx of
        // ceil(2 * 1 / 5) = 1 master.
        TopologyStrategyKind::Solo
        | TopologyStrategyKind::MeshAllPeers
        | TopologyStrategyKind::Phalanx => None,
        TopologyStrategyKind::Pair => Some(2),
        TopologyStrategyKind::Quorum3M | TopologyStrategyKind::Cluster3MNW => Some(3),
    }
}

/// A PKI field the runtime does not serve from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PkiField {
    /// `runtime.tls.auto_generate: false`: an operator-supplied PKI.
    AutoGenerateOff,
    /// `runtime.tls.ca_cert_path`.
    CaCertPath,
    /// `runtime.tls.ca_key_path`.
    CaKeyPath,
    /// `runtime.tls.cert_path`.
    CertPath,
    /// `runtime.tls.key_path`.
    KeyPath,
}

impl fmt::Display for PkiField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AutoGenerateOff => "runtime.tls.auto_generate: false",
            Self::CaCertPath => "runtime.tls.ca_cert_path",
            Self::CaKeyPath => "runtime.tls.ca_key_path",
            Self::CertPath => "runtime.tls.cert_path",
            Self::KeyPath => "runtime.tls.key_path",
        })
    }
}

/// A config field that asks for something this runtime does not do.
///
/// Refused at start, before anything is written: booting would run
/// something else under the operator's name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unhonoured {
    /// TLS names a PKI other than the one the runtime mints under
    /// `data_dir/pki`. Serving the minted CA instead would hand clients a
    /// cluster identity the operator did not choose.
    #[error(
        "{field} is set, and this runtime serves only the CA it loads or mints under \
         data_dir/pki; unset it (with runtime.tls.auto_generate: true) or disable TLS"
    )]
    OperatorPki {
        /// The field that names the other PKI.
        field: PkiField,
    },
    /// `revoada.topology.strategy` names a formation of more than one
    /// master. This runtime is one in-process raft voter; the formation
    /// would not form, and nothing else would say so.
    #[error(
        "revoada.topology.strategy {strategy:?} names {masters} masters, and this runtime is \
         one in-process raft voter; use solo, phalanx or mesh_all_peers"
    )]
    MultiNodeFormation {
        /// The formation asked for.
        strategy: TopologyStrategyKind,
        /// How many masters it names.
        masters: u32,
    },
    /// `consistency.default_tier` names a tier the store does not serve.
    /// Every write is a linearizable raft commit; no gossip, stream or
    /// content-addressed tier exists behind the name.
    #[error(
        "consistency.default_tier {requested:?} is not served: the store runs strong \
         (linearizable raft) only"
    )]
    ConsistencyTier {
        /// The tier asked for.
        requested: ConsistencyTierKind,
    },
}

/// A config field the runtime reads and does not run, and why.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NotRun {
    /// `cluster.region`: nothing in a single-node runtime places or labels
    /// by region. Destination: the Node's `topology.kubernetes.io/region`
    /// label, once a label value is validated at the border.
    Region,
    /// `revoada.topology`: a formation one node already is. No topology
    /// strategy runs, and `min_nodes` and `grace_period_seconds` react to
    /// membership changes one voter never has.
    Topology {
        /// The formation named.
        strategy: TopologyStrategyKind,
    },
}

impl NotRun {
    /// The config section the field lives in, for the boot log.
    pub(crate) const fn field(self) -> &'static str {
        match self {
            Self::Region => "cluster.region",
            Self::Topology { .. } => "revoada.topology",
        }
    }
}

impl fmt::Display for NotRun {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Region => f.write_str("nothing in a single-node runtime places by region"),
            Self::Topology { strategy } => write!(
                f,
                "{strategy:?} is a formation one node already is; no topology strategy runs"
            ),
        }
    }
}

#[cfg(test)]
impl BootConfig {
    /// The prescribed default, read. Every test that needs a `BootConfig`
    /// and has no opinion starts here.
    pub(crate) fn prescribed() -> Self {
        use shikumi::TieredConfig as _;
        let config = EngenhoConfig::prescribed_default();
        let validated = Validated::check(&config).expect("the prescribed default is valid");
        Self::read(validated).expect("the prescribed default is run")
    }

    /// The windows the prescribed default runs on, the scheduler's fallback
    /// read as `Scheduler::from_config` reads it.
    pub(crate) fn prescribed_windows() -> Windows {
        let boot = Self::prescribed();
        let scheduler_fallback =
            Duration::from_secs(u64::from(boot.scheduler.tick_interval_seconds));
        boot.windows(scheduler_fallback)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use engenho_config::{ConsistencyTierKind, EngenhoConfig, TopologyStrategyKind};
    use shikumi::TieredConfig as _;

    use super::{
        ApiserverTls, BootConfig, ConfigDeprecation, NotRun, PkiField, Unhonoured, Validated,
    };

    /// The edited config, read. Every edit here keeps the config VALID —
    /// what these tests separate is run from refused-as-unhonoured, which is
    /// a different question from valid vs invalid — so `check` holding is
    /// part of what each case asserts.
    fn read(edit: impl FnOnce(&mut EngenhoConfig)) -> Result<BootConfig, Unhonoured> {
        let mut config = EngenhoConfig::prescribed_default();
        edit(&mut config);
        let validated = Validated::check(&config).expect("the edit leaves the config valid");
        BootConfig::read(validated)
    }

    /// **The stuck-tick window a node runs on is the one its operator
    /// wrote.** It used to be a `STUCK_TICK_AFTER` const in `health.rs`, so
    /// an operator whose image pulls ran past two minutes had no key to say
    /// so: the kubelet's tick read as hung, lease renewal stopped and the
    /// node went `NotReady` while it was working.
    ///
    /// Asserted through `BootConfig::read` → `windows()` rather than on the
    /// field, because what matters is that the value reaches the judge, and
    /// asserted at a value that is neither the old const nor the prescribed
    /// default, so a `Windows::new` that ignored its argument and a config
    /// whose key was dropped both show up here.
    #[test]
    fn the_stuck_window_is_the_configured_one_not_a_compiled_in_two_minutes() {
        let boot = read(|c| c.controllers.stuck_tick_after_seconds = 300)
            .expect("a longer stuck window is run, not refused");
        let windows = boot.windows(Duration::from_secs(5));
        assert_eq!(windows.stuck_tick_after(), Duration::from_secs(300));
        // And the two siblings still reach it, so this did not become the
        // only window `windows()` carries.
        assert_eq!(windows.fallback(), Duration::from_secs(30));
        assert_eq!(windows.debounce(), Duration::from_millis(50));
    }

    /// The prescribed default's own stuck window reaches the judge as 120 s
    /// — the value the deleted const held, now arrived at through the config
    /// rather than around it.
    #[test]
    fn the_prescribed_stuck_window_is_two_minutes_by_way_of_the_config() {
        assert_eq!(
            BootConfig::prescribed_windows().stuck_tick_after(),
            Duration::from_secs(120)
        );
    }

    /// The prescribed default boots, and says what it reads and does not
    /// run: the region and the formation. It carries no retired `teia:`
    /// section and `fabric: in_binary` is what this runtime does, so neither
    /// adds a record and nothing is deprecated (T5.2).
    #[test]
    fn the_prescribed_default_is_run_and_names_what_it_does_not_run() {
        let boot = BootConfig::prescribed();
        assert_eq!(
            boot.not_run,
            vec![
                NotRun::Region,
                NotRun::Topology {
                    strategy: TopologyStrategyKind::Phalanx
                },
            ]
        );
        assert_eq!(boot.deprecated, Vec::new());
        assert!(matches!(boot.tls, ApiserverTls::SelfIssued { .. }));
    }

    /// **A config still carrying the retired `teia:` section boots, and the
    /// section is carried to the boot log as a deprecation — not as a
    /// not-run record.** The two are different instructions to the operator:
    /// a not-run field is one engenho may yet honour, and `teia:` is one it
    /// will not, so the only thing to do with it is delete it.
    ///
    /// The section is accepted for one release (T5.2) and read by nothing —
    /// it has no accessor — so `Runtime::start` must not refuse it either.
    #[test]
    fn a_retired_teia_section_is_accepted_and_reported_as_a_deprecation() {
        let boot = read(with_legacy_teia).expect("a config with the retired section still boots");
        assert_eq!(boot.deprecated, vec![ConfigDeprecation::TeiaSection]);
        assert_eq!(
            boot.not_run,
            BootConfig::prescribed().not_run,
            "the retired section is a deprecation, not a not-run record"
        );
    }

    /// The warn the boot path prints is built from the typed deprecation, so
    /// each field an operator greps for is there and names the replacement
    /// rather than only the retired key.
    #[test]
    fn a_deprecation_names_the_key_its_replacement_and_a_stable_kind() {
        let boot = read(with_legacy_teia).expect("boots");
        let [d] = boot.deprecated[..] else {
            panic!("exactly one deprecation: {:?}", boot.deprecated)
        };
        assert_eq!(d.kind(), "teia_section");
        assert_eq!(d.key(), "teia");
        assert_eq!(d.replacement(), "fabric: in_binary");
    }

    /// The retired section, exactly as an operator's file still carries it.
    fn with_legacy_teia(c: &mut EngenhoConfig) {
        c.legacy_teia = serde_json::from_value(serde_json::json!({
            "servers": ["nats://127.0.0.1:4222"],
            "cluster": "engenho",
        }))
        .expect("the retired section still deserializes");
    }

    #[test]
    fn an_empty_region_is_not_recorded() {
        let boot = read(|c| c.cluster.region.clear()).expect("run");
        assert!(
            !boot.not_run.contains(&NotRun::Region),
            "{:?}",
            boot.not_run
        );
    }

    /// Before I21 the runtime minted its own CA whatever `runtime.tls`
    /// named, so an operator's PKI was answered with a different cluster
    /// identity, silently.
    #[test]
    fn an_operator_pki_is_refused_not_replaced_by_the_minted_ca() {
        let refused = |edit: fn(&mut EngenhoConfig)| read(edit).map(|_| ()).unwrap_err();
        assert_eq!(
            refused(|c| {
                c.runtime.tls.auto_generate = false;
                c.runtime.tls.ca_cert_path = Some("/pki/ca.crt".into());
                c.runtime.tls.ca_key_path = Some("/pki/ca.key".into());
                c.runtime.tls.cert_path = Some("/pki/srv.crt".into());
                c.runtime.tls.key_path = Some("/pki/srv.key".into());
            }),
            Unhonoured::OperatorPki {
                field: PkiField::AutoGenerateOff
            }
        );
        assert_eq!(
            refused(|c| c.runtime.tls.ca_cert_path = Some("/pki/ca.crt".into())),
            Unhonoured::OperatorPki {
                field: PkiField::CaCertPath
            }
        );
        assert_eq!(
            refused(|c| c.runtime.tls.key_path = Some("/pki/srv.key".into())),
            Unhonoured::OperatorPki {
                field: PkiField::KeyPath
            }
        );
    }

    /// With TLS off nothing is issued, so the PKI fields ask for nothing.
    #[test]
    fn plaintext_reads_no_pki_field() {
        let boot = read(|c| {
            c.runtime.tls.enabled = false;
            c.runtime.tls.auto_generate = false;
            c.runtime.tls.ca_cert_path = Some("/pki/ca.crt".into());
        })
        .expect("run");
        assert_eq!(boot.tls, ApiserverTls::Plaintext);
    }

    #[test]
    fn a_multi_master_formation_is_refused() {
        for (strategy, masters) in [
            (TopologyStrategyKind::Pair, 2),
            (TopologyStrategyKind::Quorum3M, 3),
            (TopologyStrategyKind::Cluster3MNW, 3),
        ] {
            assert_eq!(
                read(|c| {
                    c.revoada.topology.strategy = strategy;
                    c.revoada.topology.min_nodes = 3;
                })
                .map(|_| ())
                .unwrap_err(),
                Unhonoured::MultiNodeFormation { strategy, masters },
            );
        }
    }

    #[test]
    fn a_formation_one_node_already_is_is_run() {
        for strategy in [
            TopologyStrategyKind::Solo,
            TopologyStrategyKind::MeshAllPeers,
            TopologyStrategyKind::Phalanx,
        ] {
            let boot = read(|c| c.revoada.topology.strategy = strategy).expect("run");
            assert!(
                boot.not_run.contains(&NotRun::Topology { strategy }),
                "{:?}",
                boot.not_run
            );
        }
    }

    #[test]
    fn only_the_strong_tier_is_served() {
        for requested in [
            ConsistencyTierKind::EventualGossip,
            ConsistencyTierKind::DurableStream,
            ConsistencyTierKind::Content,
        ] {
            assert_eq!(
                read(|c| c.consistency.default_tier = requested)
                    .map(|_| ())
                    .unwrap_err(),
                Unhonoured::ConsistencyTier { requested },
            );
        }
    }

    /// An empty `controllers.namespace` is every namespace, never the
    /// namespace named "".
    #[test]
    fn an_empty_controllers_namespace_is_every_namespace() {
        assert_eq!(BootConfig::prescribed().controllers_namespace, None);
        let boot = read(|c| c.controllers.namespace = "team-a".into()).expect("run");
        assert_eq!(boot.controllers_namespace.as_deref(), Some("team-a"));
    }
}
