//! Cluster networking config — the Service VIP (`ClusterIP`) range.
//!
//! The `service_cidr` is the address pool the `ClusterIP` allocator
//! (`engenho_controllers::cluster_ip`) draws Service virtual IPs from.
//! Upstream Kubernetes defaults this to `10.96.0.0/12`; engenho mirrors
//! that default so a Service created with no explicit `clusterIP` lands
//! a VIP in the same range kube-proxy + every consuming controller
//! expect.

use serde::{Deserialize, Serialize};
use shikumi::TieredConfig;

use crate::error::ConfigError;

/// Which Service VIP datapath backend the `ServiceRoutingController`
/// installs — the typed, operator-overridable selection of *how* a
/// Service's computed routes reach the kernel (or whether they do).
///
/// `Auto` (the default) platform-detects: on a Linux node it resolves to
/// `Iptables` (the kernel installs the `KUBE-SVC`/`KUBE-SEP` chains); on a
/// non-Linux host (e.g. engenho on Darwin with pods in a podman Linux VM,
/// the bootstrap dev topology) it resolves to `ComputeOnly`, where the
/// controller still runs + computes + observes the desired rules but never
/// shells to a non-existent `iptables-restore`. The explicit arms let an
/// operator force a backend (or force compute-only) regardless of platform.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatapathMode {
    /// Platform-detect: Linux → `Iptables`, non-Linux → `ComputeOnly`.
    Auto,
    /// Force the iptables kernel backend (a Linux node).
    Iptables,
    /// Force the ipvs kernel backend (a Linux node, scalable).
    Ipvs,
    /// Force compute-only: routes are computed + observable, no kernel
    /// install attempted. The fail-safe state on a non-Linux host.
    ComputeOnly,
}

/// The concrete datapath backend `Auto` (or an explicit arm) resolves to
/// once the host platform is known — a kernel backend or compute-only.
/// Pure output of [`DatapathMode::resolve`]; the runtime maps each arm to
/// the matching `ServiceRouter` implementation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolvedDatapath {
    /// Install the iptables kernel datapath.
    Iptables,
    /// Install the ipvs kernel datapath.
    Ipvs,
    /// Compute routes only; install nothing in the kernel.
    ComputeOnly,
}

impl DatapathMode {
    /// Resolve this mode against a host platform (`is_linux`) into the
    /// concrete backend the runtime should construct.
    ///
    /// Pure — takes `is_linux` explicitly (rather than reading `cfg!`) so
    /// the platform-selection logic is directly unit-testable for both
    /// arms. The runtime calls `resolve(cfg!(target_os = "linux"))`.
    ///
    /// - `Auto` + Linux → `Iptables`; `Auto` + non-Linux → `ComputeOnly`.
    /// - `Iptables` / `Ipvs` / `ComputeOnly` → the matching arm verbatim
    ///   (an operator override is honored on any platform — forcing a
    ///   kernel backend off-Linux is the operator's explicit choice, and
    ///   the backend's own spawn would surface the missing binary as a
    ///   typed `RouterError::Backend`, never a silent skip).
    #[must_use]
    pub fn resolve(self, is_linux: bool) -> ResolvedDatapath {
        match self {
            Self::Auto => {
                if is_linux {
                    ResolvedDatapath::Iptables
                } else {
                    ResolvedDatapath::ComputeOnly
                }
            }
            Self::Iptables => ResolvedDatapath::Iptables,
            Self::Ipvs => ResolvedDatapath::Ipvs,
            Self::ComputeOnly => ResolvedDatapath::ComputeOnly,
        }
    }
}

/// serde default for `datapath_mode` — `Auto` so an operator YAML written
/// before the field existed (a `deny_unknown_fields` struct) still
/// deserializes, platform-detecting the backend (mirrors
/// `prescribed_default`).
fn default_datapath_mode() -> DatapathMode {
    DatapathMode::Auto
}

/// Where the addresses of pods come from.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PodNetworkMode {
    /// Every node has its own range, and every other node routes to it.
    #[default]
    NodeRanges,
    /// Somebody else sees to it: no node is given a range and no route is set.
    Off,
}

/// Whose network a native pod stands in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativePods {
    /// The one of its machine, with every port of it.
    #[default]
    Host,
    /// Its own: an interface, and an address out of this node's range. A pod
    /// with `hostNetwork` still has the machine's.
    Own,
}

/// What is done with the rules a network policy asks for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyMode {
    /// They are worked out, and the policy says that nothing holds them.
    #[default]
    Computed,
    /// They are in the kernel of the node a pod runs on, before its first
    /// program is.
    Enforce,
}

/// Which pods the rules hold.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyCovers {
    /// Those a policy selects, as Kubernetes has it.
    #[default]
    Selected,
    /// Every one: what no policy allows does not pass.
    All,
}

/// Who makes the interface of a native pod with a network of its own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PodLinkMaker {
    /// This daemon.
    #[default]
    Engenho,
    /// The plugins that the machine's own CNI configuration names.
    Cni,
}

/// Where every installer of plugins puts them.
fn default_cni_plugins() -> Vec<std::path::PathBuf> {
    vec!["/opt/cni/bin".into()]
}

/// Whom a native pod with a network of its own is told to ask for a name.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PodNames {
    /// What its `dnsPolicy` says: the system, where this daemon answers.
    #[default]
    System,
    /// Nobody but whom its own `dnsConfig` names.
    None,
}

/// Whether this daemon answers the names of the system.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DnsMode {
    /// Where it runs as root and routes Services: a name leads to an address
    /// that works.
    #[default]
    Auto,
    /// Always.
    On,
    /// Never: somebody else does.
    Off,
}

/// The address node-local resolvers use by custom; engenho puts it on the
/// machine.
fn default_dns_listen_addr() -> String {
    "169.254.20.10:53".into()
}

fn default_cluster_domain() -> String {
    "cluster.local".into()
}

fn default_pod_cidr() -> String {
    "10.244.0.0/16".into()
}

const fn default_node_prefix() -> u8 {
    24
}

/// Networking config — the Service `ClusterIP` CIDR + VIP datapath backend.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkingConfig {
    /// The CIDR the `ClusterIP` allocator draws Service VIPs from. The
    /// allocator skips the network address (first host) per upstream
    /// convention and never reuses a VIP held by a live Service.
    /// Default `10.96.0.0/12` (upstream parity).
    pub service_cidr: String,
    /// Which Service VIP datapath backend the `ServiceRoutingController`
    /// installs. Default `Auto` (platform-detect: Linux → iptables,
    /// non-Linux → compute-only). `#[serde(default)]` is REQUIRED (the
    /// struct is `deny_unknown_fields`) so pre-existing operator YAML
    /// written before this field still deserializes.
    #[serde(default = "default_datapath_mode")]
    pub datapath_mode: DatapathMode,
    /// Whether engenho sees to it that pods on different nodes reach each
    /// other. The nodes must share a network.
    #[serde(default)]
    pub pod_network: PodNetworkMode,
    /// What every node's range of pod addresses is cut from.
    #[serde(default = "default_pod_cidr")]
    pub pod_cidr: String,
    /// How large a node's range is: 24 leaves room for about 250 pods.
    #[serde(default = "default_node_prefix")]
    pub node_prefix: u8,
    /// Where to write the CNI file that attaches pods to this node's range,
    /// for the container runtime to read. Absent, none is written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cni_config: Option<std::path::PathBuf>,
    /// Whose network a native pod stands in. A pod that runs keeps what it
    /// started with.
    #[serde(default)]
    pub native_pods: NativePods,
    /// Who makes the interface of a native pod with a network of its own. A
    /// pod that runs keeps what it started with.
    #[serde(default)]
    pub pod_link: PodLinkMaker,
    /// Where the CNI plugins are.
    #[serde(default = "default_cni_plugins")]
    pub cni_plugins: Vec<std::path::PathBuf>,
    /// What is done with the rules a network policy asks for.
    #[serde(default)]
    pub policy: PolicyMode,
    /// Which pods the rules hold, where they are enforced.
    #[serde(default)]
    pub policy_covers: PolicyCovers,
    /// Whom a native pod with a network of its own is told to ask for a name.
    #[serde(default)]
    pub pod_names: PodNames,
    /// Whether this daemon answers the names of the system.
    #[serde(default)]
    pub dns: DnsMode,
    /// Where it answers. A pod is told of it only on port 53 of an address it
    /// can reach.
    #[serde(default = "default_dns_listen_addr")]
    pub dns_listen_addr: String,
    /// What every name of the system ends in.
    #[serde(default = "default_cluster_domain")]
    pub cluster_domain: String,
}

impl TieredConfig for NetworkingConfig {
    fn bare() -> Self {
        Self {
            service_cidr: String::new(),
            datapath_mode: DatapathMode::Auto,
            pod_network: PodNetworkMode::Off,
            pod_cidr: String::new(),
            node_prefix: default_node_prefix(),
            cni_config: None,
            native_pods: NativePods::Host,
            pod_link: PodLinkMaker::Engenho,
            cni_plugins: default_cni_plugins(),
            policy: PolicyMode::Computed,
            policy_covers: PolicyCovers::Selected,
            pod_names: PodNames::System,
            dns: DnsMode::Auto,
            dns_listen_addr: default_dns_listen_addr(),
            cluster_domain: default_cluster_domain(),
        }
    }

    fn prescribed_default() -> Self {
        Self {
            // Upstream kube-apiserver default service CIDR.
            service_cidr: "10.96.0.0/12".into(),
            // Platform-detect: Linux installs the kernel datapath, a
            // non-Linux dev host runs compute-only.
            datapath_mode: DatapathMode::Auto,
            pod_network: PodNetworkMode::NodeRanges,
            pod_cidr: default_pod_cidr(),
            node_prefix: default_node_prefix(),
            cni_config: None,
            native_pods: NativePods::Host,
            pod_link: PodLinkMaker::Engenho,
            cni_plugins: default_cni_plugins(),
            policy: PolicyMode::Computed,
            policy_covers: PolicyCovers::Selected,
            pod_names: PodNames::System,
            dns: DnsMode::Auto,
            dns_listen_addr: default_dns_listen_addr(),
            cluster_domain: default_cluster_domain(),
        }
    }

    fn extend(self, base: &Self) -> Self {
        // `datapath_mode` is `Copy` with a meaningful zero-arg default
        // (`Auto`); an overlay always carries an explicit value, so take
        // the overlay's verbatim (no "empty-means-inherit" sentinel exists
        // for an enum — `Auto` IS the inherit-platform behavior).
        let _ = base;
        Self {
            service_cidr: if self.service_cidr.is_empty() {
                base.service_cidr.clone()
            } else {
                self.service_cidr
            },
            datapath_mode: self.datapath_mode,
            pod_network: self.pod_network,
            pod_cidr: if self.pod_cidr.is_empty() {
                base.pod_cidr.clone()
            } else {
                self.pod_cidr
            },
            node_prefix: self.node_prefix,
            cni_config: self.cni_config.or_else(|| base.cni_config.clone()),
            native_pods: self.native_pods,
            pod_link: self.pod_link,
            cni_plugins: self.cni_plugins,
            policy: self.policy,
            policy_covers: self.policy_covers,
            pod_names: self.pod_names,
            dns: self.dns,
            dns_listen_addr: self.dns_listen_addr,
            cluster_domain: self.cluster_domain,
        }
    }
}

impl NetworkingConfig {
    /// Validate the networking config.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidField`] when `service_cidr` is empty
    /// or not a parseable `a.b.c.d/prefix` IPv4 CIDR.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.service_cidr.is_empty() {
            return Err(ConfigError::InvalidField {
                field: "networking.service_cidr".into(),
                reason: "service CIDR cannot be empty".into(),
            });
        }
        // Parse `a.b.c.d/prefix` into octets + prefix; a malformed value
        // is a typed config error, never a silent fallback.
        parse_ipv4_cidr(&self.service_cidr).map_err(|reason| ConfigError::InvalidField {
            field: "networking.service_cidr".into(),
            reason,
        })?;
        let refused = |field: &str, reason: &str| ConfigError::InvalidField {
            field: field.into(),
            reason: reason.into(),
        };
        if self
            .dns_listen_addr
            .parse::<std::net::SocketAddr>()
            .is_err()
        {
            return Err(refused(
                "networking.dns_listen_addr",
                "an address and a port, such as 169.254.20.10:53",
            ));
        }
        if !self.cluster_domain.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        }) {
            return Err(refused(
                "networking.cluster_domain",
                "a domain in lower case, such as cluster.local",
            ));
        }
        if self.native_pods == NativePods::Own
            && self.pod_link == PodLinkMaker::Engenho
            && self.pod_network == PodNetworkMode::Off
        {
            return Err(refused(
                "networking.native_pods",
                "own takes addresses out of this node's range, and networking.pod_network is off; networking.pod_link: cni takes them from the plugins",
            ));
        }
        if self.policy == PolicyMode::Enforce && self.pod_network == PodNetworkMode::Off {
            return Err(refused(
                "networking.policy",
                "enforce knows a pod by its address in networking.pod_cidr, and networking.pod_network is off",
            ));
        }
        if self.pod_network == PodNetworkMode::NodeRanges {
            let (_, all) =
                parse_ipv4_cidr(&self.pod_cidr).map_err(|reason| ConfigError::InvalidField {
                    field: "networking.pod_cidr".into(),
                    reason,
                })?;
            if self.node_prefix < all || self.node_prefix > 30 {
                return Err(ConfigError::InvalidField {
                    field: "networking.node_prefix".into(),
                    reason: "a node's range is inside networking.pod_cidr and holds a pod: \
                             between its prefix and 30"
                        .into(),
                });
            }
        }
        Ok(())
    }
}

/// Parse an IPv4 CIDR `a.b.c.d/prefix` into `(base_u32, prefix_len)`.
///
/// Pure — shared by the config validator + the allocator so both agree
/// on what a legal CIDR is (solve-once). `prefix` must be `0..=32`.
///
/// # Errors
/// A human-readable reason string on any malformed input.
pub fn parse_ipv4_cidr(cidr: &str) -> Result<(u32, u8), String> {
    let (addr, prefix) = cidr
        .split_once('/')
        .ok_or_else(|| format!("'{cidr}' is not a CIDR (missing '/prefix')"))?;
    let prefix: u8 = prefix
        .parse()
        .map_err(|_| format!("'{cidr}' has a non-numeric prefix"))?;
    if prefix > 32 {
        return Err(format!("'{cidr}' prefix {prefix} exceeds 32"));
    }
    let octets: Vec<&str> = addr.split('.').collect();
    if octets.len() != 4 {
        return Err(format!("'{addr}' is not a dotted-quad IPv4 address"));
    }
    let mut base: u32 = 0;
    for oct in octets {
        let v: u8 = oct
            .parse()
            .map_err(|_| format!("'{addr}' has a non-numeric octet '{oct}'"))?;
        base = (base << 8) | u32::from(v);
    }
    Ok((base, prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prescribed_default_validates() {
        NetworkingConfig::prescribed_default().validate().unwrap();
    }

    #[test]
    fn bare_fails_validation() {
        assert!(NetworkingConfig::bare().validate().is_err());
    }

    #[test]
    fn prescribed_default_is_upstream_range() {
        assert_eq!(
            NetworkingConfig::prescribed_default().service_cidr,
            "10.96.0.0/12"
        );
    }

    #[test]
    fn extend_fills_empty_from_base() {
        let overlay = NetworkingConfig {
            service_cidr: String::new(),
            datapath_mode: DatapathMode::Auto,
            ..NetworkingConfig::prescribed_default()
        };
        let base = NetworkingConfig::prescribed_default();
        let merged = overlay.extend(&base);
        assert_eq!(merged.service_cidr, "10.96.0.0/12");
    }

    #[test]
    fn names_are_answered_at_an_address_and_under_a_domain() {
        let said = |at: &str, domain: &str| NetworkingConfig {
            dns_listen_addr: at.into(),
            cluster_domain: domain.into(),
            ..NetworkingConfig::prescribed_default()
        };
        assert!(said("10.0.0.1:53", "a.example").validate().is_ok());
        for (at, domain) in [
            ("10.0.0.1", "a"),
            ("h:53", "a"),
            ("10.0.0.1:53", "A"),
            ("10.0.0.1:53", "a."),
        ] {
            assert!(said(at, domain).validate().is_err(), "{at} {domain}");
        }
    }

    #[test]
    fn a_nodes_range_is_inside_the_range_of_all() {
        let sized = |pod_cidr: &str, node_prefix| NetworkingConfig {
            pod_cidr: pod_cidr.into(),
            node_prefix,
            ..NetworkingConfig::prescribed_default()
        };
        assert!(sized("10.244.0.0/16", 24).validate().is_ok());
        assert!(sized("10.244.0.0/16", 16).validate().is_ok());
        for (all, prefix) in [
            ("10.244.0.0/16", 15),
            ("10.244.0.0/16", 31),
            ("10.244.0.0", 24),
        ] {
            assert!(sized(all, prefix).validate().is_err(), "{all} {prefix}");
            let off = NetworkingConfig {
                pod_network: PodNetworkMode::Off,
                ..sized(all, prefix)
            };
            assert!(off.validate().is_ok(), "nobody cuts it");
        }
    }

    #[test]
    fn a_pod_has_a_network_of_its_own_only_where_there_is_a_range() {
        let with = |pod_network, native_pods| NetworkingConfig {
            pod_network,
            native_pods,
            ..NetworkingConfig::prescribed_default()
        };
        assert_eq!(
            NetworkingConfig::prescribed_default().native_pods,
            NativePods::Host
        );
        assert!(
            with(PodNetworkMode::NodeRanges, NativePods::Own)
                .validate()
                .is_ok()
        );
        assert!(
            with(PodNetworkMode::Off, NativePods::Own)
                .validate()
                .is_err()
        );
    }

    #[test]
    fn a_policy_is_enforced_only_where_a_pod_is_known_by_its_address() {
        let with = |pod_network, policy| NetworkingConfig {
            pod_network,
            policy,
            ..NetworkingConfig::prescribed_default()
        };
        let starts = NetworkingConfig::prescribed_default();
        assert_eq!(
            (starts.policy, starts.policy_covers, starts.pod_names),
            (
                PolicyMode::Computed,
                PolicyCovers::Selected,
                PodNames::System
            )
        );
        assert!(
            with(PodNetworkMode::NodeRanges, PolicyMode::Enforce)
                .validate()
                .is_ok()
        );
        assert!(
            with(PodNetworkMode::Off, PolicyMode::Enforce)
                .validate()
                .is_err()
        );
    }

    #[test]
    fn extend_keeps_override() {
        let overlay = NetworkingConfig {
            service_cidr: "10.43.0.0/16".into(),
            datapath_mode: DatapathMode::Ipvs,
            ..NetworkingConfig::prescribed_default()
        };
        let base = NetworkingConfig::prescribed_default();
        let merged = overlay.extend(&base);
        assert_eq!(merged.service_cidr, "10.43.0.0/16");
        // The overlay's explicit datapath_mode wins over the base default.
        assert_eq!(merged.datapath_mode, DatapathMode::Ipvs);
    }

    #[test]
    fn prescribed_default_datapath_mode_is_auto() {
        assert_eq!(
            NetworkingConfig::prescribed_default().datapath_mode,
            DatapathMode::Auto
        );
    }

    #[test]
    fn datapath_auto_resolves_by_platform() {
        // Auto on a Linux node installs the iptables kernel datapath.
        assert_eq!(DatapathMode::Auto.resolve(true), ResolvedDatapath::Iptables);
        // Auto off-Linux (Darwin dev host) runs compute-only — no kernel
        // install is attempted, so the local daemon keeps running fine.
        assert_eq!(
            DatapathMode::Auto.resolve(false),
            ResolvedDatapath::ComputeOnly
        );
    }

    #[test]
    fn datapath_explicit_arms_ignore_platform() {
        // An explicit override is honored regardless of host platform.
        assert_eq!(
            DatapathMode::Iptables.resolve(false),
            ResolvedDatapath::Iptables
        );
        assert_eq!(DatapathMode::Ipvs.resolve(true), ResolvedDatapath::Ipvs);
        assert_eq!(
            DatapathMode::ComputeOnly.resolve(true),
            ResolvedDatapath::ComputeOnly
        );
    }

    #[test]
    fn pre_existing_yaml_without_datapath_mode_still_deserializes() {
        // The serde default contract: an operator YAML written before
        // `datapath_mode` existed (deny_unknown_fields struct) still
        // deserializes, defaulting to Auto.
        let yaml = "service_cidr: \"10.96.0.0/12\"\n";
        let cfg: NetworkingConfig = serde_norway::from_str(yaml).unwrap();
        assert_eq!(cfg.datapath_mode, DatapathMode::Auto);
    }

    #[test]
    fn datapath_mode_serde_snake_case() {
        let yaml = "service_cidr: \"10.96.0.0/12\"\ndatapath_mode: compute_only\n";
        let cfg: NetworkingConfig = serde_norway::from_str(yaml).unwrap();
        assert_eq!(cfg.datapath_mode, DatapathMode::ComputeOnly);
    }

    #[test]
    fn parse_cidr_extracts_base_and_prefix() {
        let (base, prefix) = parse_ipv4_cidr("10.96.0.0/12").unwrap();
        assert_eq!(prefix, 12);
        // 10.96.0.0 = 0x0A_60_00_00
        assert_eq!(base, 0x0A60_0000);
    }

    #[test]
    fn parse_cidr_rejects_malformed() {
        assert!(parse_ipv4_cidr("not-a-cidr").is_err());
        assert!(parse_ipv4_cidr("10.96.0.0").is_err());
        assert!(parse_ipv4_cidr("10.96.0/12").is_err());
        assert!(parse_ipv4_cidr("10.96.0.0/33").is_err());
        assert!(parse_ipv4_cidr("10.96.0.x/12").is_err());
    }

    #[test]
    fn validate_rejects_malformed_cidr() {
        let cfg = NetworkingConfig {
            service_cidr: "10.96.0.0".into(),
            datapath_mode: DatapathMode::Auto,
            ..NetworkingConfig::prescribed_default()
        };
        assert!(cfg.validate().is_err());
    }
}
