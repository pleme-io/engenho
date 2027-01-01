//! Bridge from [`engenho_config`] selections to a concrete
//! [`Box<dyn ContainerRuntime>`].

use std::sync::Arc;

use crate::backend::{ContainerRuntime, FakeBackend, PodmanBackend};
use crate::cri_backend::CriGaps;

/// The operator's backend choice: [`engenho_config::KubeletBackendKind`].
///
/// Re-exported, not mirrored (I39). This crate used to declare its own enum
/// with the same five arms, and the runtime converted a parsed config into it
/// arm by arm. Two lists of one fact is where a new backend lands in one and
/// not the other; with one type a parsed config's choice reaches
/// [`make_container_runtime`] as-is. The path `config_bridge::KubeletBackendKind`
/// still resolves.
pub use engenho_config::KubeletBackendKind;
pub use engenho_config::NativeCgroups;

/// Why `kind` may not be constructed, or `None` when it may.
///
/// Decided from the kind alone — no socket is probed — so a node's config
/// can be checked before anything boots, and a host that happens to run
/// containerd is refused exactly like one that does not.
///
/// This is the refusal from EVIDENCE: `cri` is refused while
/// [`CriGaps::outstanding`] names a gap. The config refuses the same kinds by
/// policy, when it is parsed ([`KubeletBackendKind::selection_refusal`]),
/// because `engenho-config` cannot see the gap list; a test here holds the
/// two answers equal for every kind.
#[must_use]
pub fn construction_refusal(kind: KubeletBackendKind) -> Option<BackendRefused> {
    match kind {
        KubeletBackendKind::Cri => {
            CriGaps::outstanding().map(|missing| BackendRefused::CriIncomplete { missing })
        }
        KubeletBackendKind::PodmanApi
        | KubeletBackendKind::Podman
        | KubeletBackendKind::Fake
        | KubeletBackendKind::Native => None,
    }
}

/// Why [`make_container_runtime`] refused to build the selected backend.
///
/// A construction refusal, not an operation error: it is returned before any
/// runtime exists, so a node configured for a refused backend never runs a
/// pod on it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BackendRefused {
    /// `cri` was selected and the CRI backend still silently drops part of
    /// every Pod.
    ///
    /// Before this refusal, selecting `cri` built a runtime anyway — CRI when
    /// a socket existed, podman when none did — and every pod on the CRI path
    /// started without its volumes, its pod IP or its securityContext.
    #[error(
        "kubelet backend `cri` is refused at construction: it {missing} \
         (pending-cri); select `podman_api` or `native`"
    )]
    CriIncomplete {
        /// What the CRI backend does not do yet. Never empty.
        missing: CriGaps,
    },
    /// `runtime.native_workloads: outlive` on a platform where a workload's
    /// process cannot be identified across a daemon restart.
    #[error(
        "`runtime.native_workloads: outlive` is refused on this platform: a \
         native workload is adopted by its pidfd and its /proc start time, \
         which only Linux has; select `bound`"
    )]
    OutliveUnsupported,
    /// `networking.native_pods: own` where no pod can be given a network.
    #[error(
        "`networking.native_pods: own` is refused on this platform: only Linux \
         gives a process a network of its own; select `host`"
    )]
    OwnNetworkUnsupported,
    /// A `cri` runtime bound to an endpoint that is not a unix socket path.
    #[error(
        "the CRI endpoint {0:?} is not a unix socket (`unix:///path` or an absolute \
         path); CRI over TCP is unauthenticated and is not dialled"
    )]
    CriEndpoint(String),
    /// The records of outliving native workloads cannot be kept.
    #[error("the native backend cannot keep its workload records: {0}")]
    NativeSurvival(String),
}

/// What a native pod with a network of its own is given.
#[derive(Clone, Debug)]
pub struct NativeNetwork {
    /// Whether new pods get one.
    pub own: bool,
    /// The range every node's is cut from.
    pub all: Option<engenho_cni::Cidr>,
    /// Where a pod of an airgapped namespace has a road to.
    pub inside: Vec<engenho_cni::Cidr>,
    /// Whether the plugins of the machine link a new one, and not engenho.
    pub by_plugins: bool,
    /// Where those plugins are.
    pub plugins: Vec<std::path::PathBuf>,
    /// Where the file is that says which of them.
    pub plugins_configured_in: std::path::PathBuf,
    /// This node's range.
    pub range: engenho_controllers::pod_network::OwnRange,
    /// Where such a pod finds the API server.
    pub apiserver: Option<(String, u16)>,
    /// What answers the names of the system, where something does.
    pub names: Option<crate::pod_sandbox::SystemNames>,
    /// Whether a pod is told of a resolver it did not name itself.
    pub told_names: bool,
    /// What holds such a pod to the network policies.
    pub walls: Arc<engenho_controllers::policy_walls::PolicyWalls>,
}

#[cfg(target_os = "linux")]
fn own_network(
    network: NativeNetwork,
    data_dir: Option<&std::path::Path>,
) -> Result<Option<crate::native_backend::OwnNetwork>, BackendRefused> {
    let whose = data_dir.unwrap_or_else(|| std::path::Path::new("/"));
    let pods = data_dir
        .unwrap_or_else(|| std::path::Path::new("/run/engenho"))
        .join("pods");
    Ok(Some(crate::native_backend::OwnNetwork {
        links: Arc::new(crate::pod_link::KernelLinks::new(
            network.all,
            network.range,
            engenho_cni::ipam::LeaseStore::for_network("/var/lib/cni", "engenho"),
            "/run/netns".into(),
            whose,
            crate::pod_plugins::Plugins {
                configured_in: network.plugins_configured_in,
                found_in: network.plugins.clone(),
                records: pods.join("links"),
                runs: Arc::new(engenho_cni::exec::ExecCniEnv::new(network.plugins)),
            },
            network.by_plugins,
            network.inside,
        )),
        given: network.own,
        apiserver: network.apiserver,
        names: crate::pod_names::PodNames {
            dir: pods.join("names"),
            system: network.names,
            told: network.told_names,
        },
        walls: network.walls,
    }))
}

#[cfg(not(target_os = "linux"))]
fn own_network(
    network: NativeNetwork,
    _data_dir: Option<&std::path::Path>,
) -> Result<Option<crate::native_backend::OwnNetwork>, BackendRefused> {
    if network.own {
        return Err(BackendRefused::OwnNetworkUnsupported);
    }
    Ok(None)
}

/// Where the native backend keeps container logs.
///
/// Under the user's state dir rather than /var/log: this backend runs as
/// whatever principal the daemon has, and a path it cannot write would turn
/// every container start into a failure at the log-file step.
///
/// Also says whether the directory is this daemon's own. The one under the
/// home directory is not: every daemon of one user would write there.
fn native_log_dir(data_dir: Option<&std::path::Path>) -> (std::path::PathBuf, bool) {
    const VAR: &str = "ENGENHO_NATIVE_LOG_DIR";
    const LEAF: &str = "containers";
    match (told(VAR), data_dir) {
        (Some(named), _) => (named, true),
        (None, Some(data_dir)) => (data_dir.join(LEAF), true),
        (None, None) => (under_home(LEAF), false),
    }
}

/// Where the wasm backend keeps component logs, by the same rule.
fn wasm_log_dir() -> std::path::PathBuf {
    told("ENGENHO_WASM_LOG_DIR").unwrap_or_else(|| under_home("wasm"))
}

fn under_home(leaf: &str) -> std::path::PathBuf {
    told("HOME")
        .unwrap_or_else(std::env::temp_dir)
        .join(".local/share/engenho")
        .join(leaf)
}

fn told(var: &str) -> Option<std::path::PathBuf> {
    std::env::var_os(var).map(std::path::PathBuf::from)
}

/// Construct the runtime trait object from the operator's choice.
///
/// # Errors
/// [`BackendRefused`] when `kind` is refused — see [`construction_refusal`].
pub fn make_container_runtime(
    kind: KubeletBackendKind,
    podman_binary: Option<&str>,
) -> Result<Arc<dyn ContainerRuntime>, BackendRefused> {
    make_container_runtime_with_apiserver(kind, podman_binary, None)
}

/// As [`make_container_runtime`], plus the API-server `(host, port)` injected
/// into every container as the `KUBERNETES_SERVICE_*` block.
///
/// Separate constructor rather than a changed signature: every existing
/// caller keeps working and gets `None`, which is the pre-existing behaviour.
/// A `None` here means an in-cluster client sees no service env and reports
/// "no kubeconfig" — correct-but-useless, and exactly what the real
/// pangea-operator hit.
///
/// # Errors
/// [`BackendRefused`] when `kind` is refused — see [`construction_refusal`].
/// Checked before anything is probed or built.
pub fn make_container_runtime_with_apiserver(
    kind: KubeletBackendKind,
    podman_binary: Option<&str>,
    apiserver: Option<(String, u16)>,
) -> Result<Arc<dyn ContainerRuntime>, BackendRefused> {
    make_container_runtime_on_node(
        kind,
        podman_binary,
        apiserver,
        NativeCgroups::default(),
        engenho_config::NativeSecurity::default(),
        engenho_config::NativeMounts::default(),
        engenho_config::NativeFsGroup::default(),
        crate::native_survival::WorkloadLifetime::Bound,
    )
}

#[allow(missing_docs, clippy::missing_errors_doc)]
pub fn make_container_runtime_on_node(
    kind: KubeletBackendKind,
    podman_binary: Option<&str>,
    apiserver: Option<(String, u16)>,
    native_cgroups: NativeCgroups,
    native_security: engenho_config::NativeSecurity,
    native_mounts: engenho_config::NativeMounts,
    native_fs_group: engenho_config::NativeFsGroup,
    native_lifetime: crate::native_survival::WorkloadLifetime,
) -> Result<Arc<dyn ContainerRuntime>, BackendRefused> {
    make_container_runtime_with_classes(
        &NodeRuntime {
            kind,
            apiserver,
            cri_endpoint: None,
            cri_handler: None,
            names: None,
        },
        &[],
        podman_binary,
        native_cgroups,
        native_security,
        native_mounts,
        native_fs_group,
        engenho_config::NativeSlices::default(),
        engenho_config::NativeSeatbelt::default(),
        engenho_config::NativeAccounts::default(),
        crate::kakoi::UsersToGive::default(),
        crate::native_backend::SHARED_LOOPBACK,
        None,
        engenho_substrate::held::VolumeLimits::default(),
        native_lifetime,
        None,
    )
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeRuntime {
    pub kind: KubeletBackendKind,
    pub apiserver: Option<(String, u16)>,
    /// For `cri`, the one runtime socket this runtime drives; `None` takes the
    /// first well-known socket that exists.
    pub cri_endpoint: Option<String>,
    /// For `cri`, the runtime handler sandboxes run under; `None` is the
    /// runtime's default.
    pub cri_handler: Option<String>,
    /// For `cri`, what answers the names of the system; `None` leaves a pod
    /// with the node's resolver.
    pub names: Option<crate::pod_sandbox::SystemNames>,
}

#[allow(missing_docs, clippy::missing_errors_doc)]
pub fn make_container_runtime_with_classes(
    default: &NodeRuntime,
    classes: &[(String, NodeRuntime)],
    podman_binary: Option<&str>,
    native_cgroups: NativeCgroups,
    native_security: engenho_config::NativeSecurity,
    native_mounts: engenho_config::NativeMounts,
    native_fs_group: engenho_config::NativeFsGroup,
    native_slices: engenho_config::NativeSlices,
    native_seatbelt: engenho_config::NativeSeatbelt,
    native_accounts: engenho_config::NativeAccounts,
    native_users: crate::kakoi::UsersToGive,
    native_pod_ip: std::net::IpAddr,
    native_network: Option<NativeNetwork>,
    volume_limits: engenho_substrate::held::VolumeLimits,
    native_lifetime: crate::native_survival::WorkloadLifetime,
    data_dir: Option<&std::path::Path>,
) -> Result<Arc<dyn ContainerRuntime>, BackendRefused> {
    let build = |runtime: &NodeRuntime, lifetime| {
        make_one_runtime(
            runtime.kind,
            podman_binary,
            runtime.apiserver.clone(),
            runtime.cri_endpoint.as_deref(),
            runtime.cri_handler.as_deref(),
            runtime.names.as_ref(),
            native_cgroups,
            native_security,
            native_mounts,
            native_fs_group,
            native_slices,
            native_seatbelt,
            native_accounts,
            native_users,
            native_pod_ip,
            native_network.clone(),
            volume_limits,
            lifetime,
            data_dir,
        )
    };
    let mut router =
        crate::runtime_class::RuntimeClassRouter::new(build(default, native_lifetime)?).with_class(
            crate::wasm_backend::WASM_RUNTIME_CLASS,
            Arc::new(crate::wasm_backend::WasmBackend::new(wasm_log_dir(), false)),
        );
    for (class, runtime) in classes {
        router = router.with_class(
            class.clone(),
            build(runtime, crate::native_survival::WorkloadLifetime::Bound)?,
        );
    }
    Ok(Arc::new(router))
}

fn make_one_runtime(
    kind: KubeletBackendKind,
    podman_binary: Option<&str>,
    apiserver: Option<(String, u16)>,
    cri_endpoint: Option<&str>,
    cri_handler: Option<&str>,
    names: Option<&crate::pod_sandbox::SystemNames>,
    native_cgroups: NativeCgroups,
    native_security: engenho_config::NativeSecurity,
    native_mounts: engenho_config::NativeMounts,
    native_fs_group: engenho_config::NativeFsGroup,
    native_slices: engenho_config::NativeSlices,
    native_seatbelt: engenho_config::NativeSeatbelt,
    native_accounts: engenho_config::NativeAccounts,
    native_users: crate::kakoi::UsersToGive,
    native_pod_ip: std::net::IpAddr,
    native_network: Option<NativeNetwork>,
    volume_limits: engenho_substrate::held::VolumeLimits,
    native_lifetime: crate::native_survival::WorkloadLifetime,
    data_dir: Option<&std::path::Path>,
) -> Result<Arc<dyn ContainerRuntime>, BackendRefused> {
    if let Some(refused) = construction_refusal(kind) {
        return Err(refused);
    }
    if kind == KubeletBackendKind::Native
        && !cfg!(target_os = "linux")
        && native_lifetime != crate::native_survival::WorkloadLifetime::Bound
    {
        return Err(BackendRefused::OutliveUnsupported);
    }
    let (native_logs, owns_logs) = native_log_dir(data_dir);
    let runtime: Arc<dyn ContainerRuntime> = match kind {
        KubeletBackendKind::PodmanApi => {
            // ── A MISSING SOCKET FALLS BACK, LOUDLY ───────────────────────
            // Refusing to construct would mean a node with podman installed
            // but its socket unit not enabled fails to start its kubelet
            // entirely — a worse outcome than the shell-out path it had
            // yesterday. So it degrades to the CLI backend and says so at WARN
            // with the remedy in the message.
            //
            // This is a fallback, NOT a silent one: the log line names the
            // socket paths tried and the systemctl command that fixes it. The
            // failure it prevents (a kubelet that will not start) is worse
            // than the one it accepts (a subprocess seam for one boot).
            match crate::podman_api::PodmanApiBackend::discover() {
                Ok(b) => {
                    tracing::info!(
                        socket = %b.endpoint_path().display(),
                        "kubelet driving podman over its API socket (no subprocess)"
                    );
                    Arc::new(match apiserver {
                        Some((h, p)) => b.with_kubernetes_service(h, p),
                        None => b,
                    })
                }
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "podman API socket unavailable — falling back to the shell-out backend \
                         for this boot"
                    );
                    let b = match podman_binary {
                        Some(path) => PodmanBackend::with_binary(path),
                        None => PodmanBackend::new(),
                    };
                    Arc::new(match apiserver {
                        Some((h, p)) => b.with_kubernetes_service(h, p),
                        None => b,
                    })
                }
            }
        }
        KubeletBackendKind::Podman => {
            let b = match podman_binary {
                Some(path) => PodmanBackend::with_binary(path),
                None => PodmanBackend::new(),
            };
            Arc::new(match apiserver {
                Some((h, p)) => b.with_kubernetes_service(h, p),
                None => b,
            })
        }
        KubeletBackendKind::Cri => {
            // Reached only once `cri_backend::UNSUPPORTED` is empty; until
            // then `construction_refusal` returned above.
            //
            // ── A MISSING SOCKET FALLS BACK, LOUDLY — same rule as PodmanApi.
            // An operator who selected `cri` on a node whose containerd has not
            // come up yet gets a working kubelet and a WARN naming the paths
            // tried, rather than a node that refuses to start. The difference
            // from PodmanApi's fallback is that this one says which runtime it
            // ended up on, because silently running podman when the operator
            // asked for CRI is the kind of substitution that gets discovered
            // three debugging hours later.
            let bound = match cri_endpoint {
                Some(endpoint) => Some(
                    crate::cri_backend::CriBackend::at(endpoint)
                        .ok_or_else(|| BackendRefused::CriEndpoint(endpoint.to_string()))?,
                ),
                None => crate::cri_backend::CriBackend::discover(None),
            };
            if let Some(b) = bound {
                tracing::info!(
                    endpoint = b.endpoint_path(),
                    "kubelet driving a CRI runtime over gRPC"
                );
                let b = match cri_handler {
                    Some(handler) => b.with_runtime_handler(handler),
                    None => b,
                }
                .with_names(names.cloned());
                Arc::new(match apiserver {
                    Some((h, p)) => b.with_kubernetes_service(h, p),
                    None => b,
                })
            } else {
                tracing::warn!(
                    tried = ?crate::cri::DEFAULT_ENDPOINTS,
                    "no CRI socket found — falling back to podman for this boot; \
                     the kubelet is NOT on the runtime that was selected"
                );
                let b = PodmanBackend::new();
                Arc::new(match apiserver {
                    Some((h, p)) => b.with_kubernetes_service(h, p),
                    None => b,
                })
            }
        }
        KubeletBackendKind::Fake => Arc::new(FakeBackend::new()),
        KubeletBackendKind::Native => {
            let b = crate::native_backend::NativeBackend::new(
                // The honest tier, named at the construction site so it appears in
                // review rather than only in a doc comment: this backend confines
                // nothing yet. See native_backend's module docs.
                crate::native_backend::Isolation::HostProcess,
                native_logs,
                crate::cgroup::Cgroups::select(native_cgroups, native_lifetime.home()),
            )
            .owning_its_logs(owns_logs)
            .with_security(native_security)
            .with_mounts(native_mounts)
            .with_fs_group(native_fs_group)
            .with_slices(native_slices)
            .with_seatbelt(native_seatbelt)
            .with_accounts(native_accounts)
            .with_users(native_users)
            .with_pod_ip(native_pod_ip)
            .with_volume_limits(volume_limits)
            .with_lifetime(native_lifetime)
            .map_err(|e| BackendRefused::NativeSurvival(e.to_string()))?;
            let own = match native_network {
                Some(network) => own_network(network, data_dir)?,
                None => None,
            };
            let b = match own {
                Some(own) => b.with_own_network(own),
                None => b,
            };
            Arc::new(match apiserver {
                Some((h, p)) => b.with_kubernetes_service(h, p),
                None => b,
            })
        }
    };
    let runtime: Arc<dyn ContainerRuntime> = match kind {
        KubeletBackendKind::PodmanApi | KubeletBackendKind::Podman | KubeletBackendKind::Cri => {
            Arc::new(crate::enclosure_gate::EnclosureGate::new(
                runtime,
                native_security,
            ))
        }
        KubeletBackendKind::Native | KubeletBackendKind::Fake => runtime,
    };
    Ok(runtime)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asks_for_privilege() -> crate::backend::ContainerSpec {
        crate::backend::ContainerSpec {
            name: "default/p/c".to_string(),
            image: "img".to_string(),
            confinement: crate::backend::Confinement {
                privileged: true,
                ..crate::backend::Confinement::default()
            },
            ..crate::backend::ContainerSpec::default()
        }
    }

    #[allow(clippy::disallowed_methods)]
    #[tokio::test]
    async fn a_podman_node_refuses_a_privileged_pod_with_no_grant_before_podman_runs() {
        let runtime = make_container_runtime_on_node(
            KubeletBackendKind::Podman,
            Some("/nonexistent/podman"),
            None,
            NativeCgroups::default(),
            engenho_config::NativeSecurity::Enforce,
            engenho_config::NativeMounts::Off,
            engenho_config::NativeFsGroup::Applied,
            crate::native_survival::WorkloadLifetime::Bound,
        )
        .expect("constructs");
        let shown = runtime
            .start(&asks_for_privilege())
            .await
            .expect_err("refused")
            .to_string();
        assert!(shown.contains(crate::kakoi::GRANT_ANNOTATION), "{shown}");
        assert!(!shown.contains("/nonexistent/podman"), "{shown}");
    }

    #[allow(clippy::disallowed_methods)]
    #[tokio::test]
    async fn a_podman_node_with_security_off_hands_the_pod_to_podman() {
        let runtime = make_container_runtime_on_node(
            KubeletBackendKind::Podman,
            Some("/nonexistent/podman"),
            None,
            NativeCgroups::default(),
            engenho_config::NativeSecurity::Off,
            engenho_config::NativeMounts::Off,
            engenho_config::NativeFsGroup::Applied,
            crate::native_survival::WorkloadLifetime::Bound,
        )
        .expect("constructs");
        let shown = runtime
            .start(&asks_for_privilege())
            .await
            .expect_err("no podman here")
            .to_string();
        assert!(!shown.contains(crate::kakoi::GRANT_ANNOTATION), "{shown}");
    }

    fn in_class(class: Option<&str>) -> crate::backend::ContainerSpec {
        crate::backend::ContainerSpec {
            name: "default/p/c".to_string(),
            image: "docker.io/library/busybox:1.36".to_string(),
            runtime_class: class.map(|c| crate::backend::RuntimeClassRequest {
                name: c.to_string(),
                ..crate::backend::RuntimeClassRequest::default()
            }),
            ..crate::backend::ContainerSpec::default()
        }
    }

    fn node(kind: KubeletBackendKind) -> NodeRuntime {
        NodeRuntime {
            kind,
            apiserver: None,
            cri_endpoint: None,
            cri_handler: None,
            names: None,
        }
    }

    fn with_oci_class(
        kind: KubeletBackendKind,
    ) -> Result<Arc<dyn ContainerRuntime>, BackendRefused> {
        with_class(node(kind))
    }

    fn with_class(class: NodeRuntime) -> Result<Arc<dyn ContainerRuntime>, BackendRefused> {
        make_container_runtime_with_classes(
            &node(KubeletBackendKind::Fake),
            &[("oci".to_string(), class)],
            Some("/nonexistent/podman"),
            NativeCgroups::default(),
            engenho_config::NativeSecurity::Enforce,
            engenho_config::NativeMounts::default(),
            engenho_config::NativeFsGroup::default(),
            engenho_config::NativeSlices::default(),
            engenho_config::NativeSeatbelt::default(),
            engenho_config::NativeAccounts::default(),
            crate::kakoi::UsersToGive::default(),
            crate::native_backend::SHARED_LOOPBACK,
            None,
            engenho_substrate::held::VolumeLimits::default(),
            crate::native_survival::WorkloadLifetime::Bound,
            None,
        )
    }

    #[allow(clippy::disallowed_methods)]
    #[tokio::test]
    async fn a_pod_naming_a_configured_class_reaches_that_class_backend_and_no_other_pod_does() {
        let runtime = with_oci_class(KubeletBackendKind::Podman).expect("constructs");
        assert_eq!(runtime.name(), "fake");
        let shown = runtime
            .start(&in_class(Some("oci")))
            .await
            .expect_err("no podman here")
            .to_string();
        assert!(shown.contains("podman"), "{shown}");
        runtime
            .start(&in_class(None))
            .await
            .expect("a pod naming no class stays on the default backend");
        let unknown = runtime
            .start(&in_class(Some("gvisor")))
            .await
            .expect_err("an unserved class is refused")
            .to_string();
        assert!(!unknown.contains("podman"), "{unknown}");
    }

    #[allow(clippy::disallowed_methods)]
    #[tokio::test]
    async fn a_cri_class_is_served_by_its_own_socket_and_never_by_podman() {
        let runtime = with_class(NodeRuntime {
            cri_endpoint: Some("unix:///nonexistent/containerd.sock".to_string()),
            cri_handler: None,
            names: None,
            ..node(KubeletBackendKind::Cri)
        })
        .expect("a cri class constructs");
        let mut spec = in_class(Some("oci"));
        spec.pod = crate::backend::PodIdentity {
            namespace: "default".into(),
            name: "p".into(),
            uid: "u".into(),
            container_name: "c".into(),
            init: false,
        };
        let shown = runtime
            .start(&spec)
            .await
            .expect_err("no containerd here")
            .to_string();
        assert!(shown.contains("/nonexistent/containerd.sock"), "{shown}");
        assert!(!shown.contains("podman"), "{shown}");
    }

    #[test]
    fn a_cri_endpoint_that_is_not_a_unix_socket_refuses_the_node() {
        let refused = with_class(NodeRuntime {
            cri_endpoint: Some("tcp://10.0.0.1:1234".to_string()),
            cri_handler: None,
            names: None,
            ..node(KubeletBackendKind::Cri)
        });
        assert!(
            matches!(refused, Err(BackendRefused::CriEndpoint(_))),
            "{:?}",
            refused.map(|r| r.name())
        );
    }

    #[test]
    fn the_config_reserves_exactly_the_classes_the_kubelet_serves_itself() {
        assert_eq!(
            engenho_config::RESERVED_RUNTIME_CLASSES,
            [crate::wasm_backend::WASM_RUNTIME_CLASS]
        );
    }

    #[test]
    fn fake_backend_constructed() {
        let rt =
            make_container_runtime(KubeletBackendKind::Fake, None).expect("fake is not refused");
        assert_eq!(rt.name(), "fake");
    }

    #[test]
    fn podman_backend_default_path() {
        let rt = make_container_runtime(KubeletBackendKind::Podman, None)
            .expect("podman is not refused");
        assert_eq!(rt.name(), "podman");
    }

    #[test]
    fn podman_backend_custom_path() {
        let rt = make_container_runtime(KubeletBackendKind::Podman, Some("/opt/podman/bin/podman"))
            .expect("podman is not refused");
        assert_eq!(rt.name(), "podman");
    }

    // ── T5.9: CRI is admitted once no gap remains ─────────────────────────

    #[test]
    fn cri_is_admitted_once_no_gap_remains() {
        assert_eq!(crate::cri_backend::UNSUPPORTED, &[]);
        assert_eq!(construction_refusal(KubeletBackendKind::Cri), None);
    }

    #[test]
    fn cri_is_built_on_the_constructor_the_runtime_boots_through() {
        make_container_runtime_with_apiserver(
            KubeletBackendKind::Cri,
            Some("/opt/podman/bin/podman"),
            Some(("10.43.0.1".to_string(), 443)),
        )
        .expect("cri constructs");
    }

    #[test]
    fn no_backend_a_node_runs_today_is_refused() {
        for kind in [
            KubeletBackendKind::Cri,
            KubeletBackendKind::PodmanApi,
            KubeletBackendKind::Podman,
            KubeletBackendKind::Fake,
            KubeletBackendKind::Native,
        ] {
            assert_eq!(
                construction_refusal(kind),
                None,
                "{kind:?} must not be refused"
            );
        }
    }

    // ── I38/I39: one backend type, refused at parse and at construction ──

    /// Every kind, for the tests that must cover all of them.
    ///
    /// The `match` has no wildcard, so a new variant does not compile here
    /// until it is placed; the list beside it is then the one to extend. That
    /// keeps the list honest by review, not by type.
    fn every_kind() -> [KubeletBackendKind; 5] {
        let every = [
            KubeletBackendKind::Cri,
            KubeletBackendKind::PodmanApi,
            KubeletBackendKind::Podman,
            KubeletBackendKind::Fake,
            KubeletBackendKind::Native,
        ];
        for kind in every {
            match kind {
                KubeletBackendKind::Cri
                | KubeletBackendKind::PodmanApi
                | KubeletBackendKind::Podman
                | KubeletBackendKind::Fake
                | KubeletBackendKind::Native => {}
            }
        }
        every
    }

    #[test]
    fn the_config_refuses_exactly_the_backends_the_kubelet_refuses() {
        // The config refuses by policy because it cannot see the gap list;
        // this holds the policy to the evidence. Closing the last CRI gap turns
        // it red until the config's refusal lifts too, and a config that lifted
        // it early turns it red the other way.
        for kind in every_kind() {
            assert_eq!(
                kind.selection_refusal().is_some(),
                construction_refusal(kind).is_some(),
                "{kind:?}: the config (selection_refusal) and the kubelet \
                 (construction_refusal) disagree on whether it may be used"
            );
        }
    }

    #[test]
    fn a_parsed_config_selects_the_runtime_with_no_conversion() {
        // One type end to end: the value the config parsed is the value the
        // kubelet constructs from.
        let cfg = engenho_config::EngenhoConfig::from_yaml_with_defaults(
            "runtime:\n  kubelet_backend: fake\n",
        )
        .expect("`fake` parses");
        let rt =
            make_container_runtime(cfg.runtime.kubelet_backend, None).expect("fake is not refused");
        assert_eq!(rt.name(), "fake");
    }

    #[test]
    fn a_config_selecting_cri_reaches_the_kubelet() {
        let cfg = engenho_config::EngenhoConfig::from_yaml_with_defaults(
            "runtime:\n  kubelet_backend: cri\n",
        )
        .expect("`cri` parses");
        assert_eq!(cfg.runtime.kubelet_backend, KubeletBackendKind::Cri);
        make_container_runtime(cfg.runtime.kubelet_backend, None).expect("cri constructs");
    }
}
