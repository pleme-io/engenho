//! I38: `Runtime::start` judges the CONFIG before it touches the HOST.
//!
//! The runtime probed podman and built the backend first, and validated the
//! config one step later. So an operator whose config was invalid on its own
//! terms — a field no host has any say in — was handed a host error:
//!
//! | config | host | what `Runtime::start` returned | what it returns now |
//! |---|---|---|---|
//! | `kubelet_listen_addr: 0.0.0.0:10250` | no usable podman | `ContainerRuntimeUnavailable { backend: "podman" }` | `ConfigError::NodeLocalListener` |
//!
//! The cost is not the wording. `ContainerRuntimeUnavailable` names the HOST,
//! so it sends whoever is holding the node to podman — to a machine that has
//! nothing wrong with it — while the line that actually has to change is in
//! their config file. It also moves: the same config file boots or does not
//! boot depending on whether that node happens to have a working podman, and
//! on a node where podman works the config error appears, so the two nodes
//! disagree about a file that is byte-identical on both.
//!
//! `kubelet_listen_addr` is a good probe for this because the kubelet's
//! listener must be node-local: `0.0.0.0:10250` is exposure, which is why
//! `RuntimeConfig::validate` refuses it, and no amount of podman makes it
//! loopback.
//!
//! The ordering is now carried by a type rather than by the order of two
//! statements: `BootConfig::read` takes a `Validated` config, every boot step
//! takes a `BootConfig`, and `Validated::check` is the only way to make one.
//! This test pins the BEHAVIOUR that guarantee exists for.

use engenho_config::{ConfigError, EngenhoConfig, KubeletBackendKind, NodeLocalListener};
use engenho_runtime::{Runtime, RuntimeError};
use shikumi::TieredConfig;

/// A config that is invalid on its own terms AND selects a backend whose
/// host probe cannot pass. The config error must win.
#[tokio::test]
async fn an_invalid_config_is_refused_as_config_not_as_a_broken_host() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let data_dir = scratch.path().join("never-created");

    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.data_dir = data_dir.clone();
    cfg.runtime.tls.enabled = false;
    // The invalid field: the kubelet's listener is node-local, and this is
    // every interface on the box.
    cfg.runtime.kubelet_listen_addr = "0.0.0.0:10250".into();
    // A backend that IS probed, with a binary that cannot answer. Before the
    // ordering fix this probe ran first and its failure was the error the
    // operator got.
    cfg.runtime.kubelet_backend = KubeletBackendKind::PodmanApi;
    cfg.runtime.podman_binary = Some("/nonexistent/definitely-not-podman".into());

    match Runtime::start(cfg).await {
        Err(RuntimeError::Config(ConfigError::NodeLocalListener { listener, .. })) => {
            assert_eq!(
                listener,
                NodeLocalListener::Kubelet,
                "the refusal must name the field that is wrong"
            );
        }
        Err(RuntimeError::ContainerRuntimeUnavailable { backend, .. }) => panic!(
            "the config is invalid on its own terms, but start blamed the host \
             ({backend}): the host was probed before the config was judged"
        ),
        Err(other) => panic!("expected the typed config refusal, got: {other}"),
        Ok(_) => panic!("a node-local listener bound to 0.0.0.0 must never boot"),
    }
    assert!(
        !data_dir.exists(),
        "the refusal must land before anything is written under data_dir"
    );
}

/// The positive control for the test above.
///
/// With the SAME unusable podman binary and a VALID config, `start` must
/// still fail on the host probe — otherwise the test above passes because
/// the probe never runs at all, and it would prove nothing about ordering.
#[tokio::test]
async fn a_valid_config_still_reaches_the_host_probe_and_fails_on_it() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let data_dir = scratch.path().join("never-created");

    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.data_dir = data_dir.clone();
    cfg.runtime.tls.enabled = false;
    cfg.runtime.kubelet_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::PodmanApi;
    cfg.runtime.podman_binary = Some("/nonexistent/definitely-not-podman".into());

    match Runtime::start(cfg).await {
        Err(RuntimeError::ContainerRuntimeUnavailable { backend, .. }) => {
            assert_eq!(backend, "podman", "the probe names the runtime it ran");
        }
        Err(other) => panic!(
            "a valid config must be carried to the host probe and fail there, \
             got: {other}"
        ),
        Ok(_) => panic!("podman cannot be at /nonexistent/definitely-not-podman"),
    }
    assert!(
        !data_dir.exists(),
        "a failed preflight must land before anything is written under data_dir"
    );
}

/// Both public constructors judge the config first, so an invalid config is
/// refused identically whether or not the caller brought its own backend.
#[tokio::test]
async fn start_with_backend_refuses_the_same_invalid_config() {
    let scratch = tempfile::tempdir().expect("a scratch directory");

    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.data_dir = scratch.path().join("never-created");
    cfg.runtime.tls.enabled = false;
    cfg.runtime.kubelet_listen_addr = "0.0.0.0:10250".into();

    let backend: std::sync::Arc<dyn engenho_kubelet::ContainerRuntime> =
        std::sync::Arc::new(engenho_kubelet::FakeBackend::new());
    match Runtime::start_with_backend(cfg, backend).await {
        Err(RuntimeError::Config(ConfigError::NodeLocalListener { listener, .. })) => {
            assert_eq!(listener, NodeLocalListener::Kubelet);
        }
        Err(other) => panic!("expected the typed config refusal, got: {other}"),
        Ok(_) => panic!("a node-local listener bound to 0.0.0.0 must never boot"),
    }
}
