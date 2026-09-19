//! I38 / node T5.9: a node configured `kubelet_backend: cri` fails
//! `Runtime::start` with the config's typed refusal, before anything boots.
//!
//! | configured | podman on the host | what `Runtime::start` returns |
//! |---|---|---|
//! | `cri` | unusable | `ConfigError::KubeletBackendRefused`, the config's own refusal |
//! | `cri` | usable | the same: the refusal consults nothing on the host |
//!
//! Before I38 the preflight probed podman for `cri`, so the first row
//! returned `ContainerRuntimeUnavailable { backend: "podman" }`: an error
//! naming a runtime the node was configured not to use. Only the second row
//! reached a refusal. The test pins the first row, with a podman binary
//! that cannot work, so it fails on every machine the old order runs on.
//!
//! The refusal is now the CONFIG's, not the kubelet's, because
//! `EngenhoConfig::validate` runs before the preflight and before the backend
//! is built — and before `Runtime::start_with_backend` does anything either,
//! so BOTH constructors refuse this config the same way. The two answers are
//! held equal kind for kind by `engenho-kubelet`'s `config_bridge` tests: the
//! assertion below re-reads the kubelet's evidence so that admitting CRI
//! turns this test red rather than leaving it pinning a stale premise.
//!
//! The data directory is a path that does not exist yet. It still does not
//! exist afterwards: the refusal lands before the store, the PKI or any
//! listener is created.

use engenho_config::{ConfigError, EngenhoConfig, KubeletBackendKind, KubeletBackendRefusal};
use engenho_runtime::{Runtime, RuntimeError};
use shikumi::TieredConfig;

#[tokio::test]
async fn a_cri_node_fails_start_with_the_typed_refusal_not_a_podman_error() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let data_dir = scratch.path().join("never-created");

    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.kubelet_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.data_dir = data_dir.clone();
    cfg.runtime.tls.enabled = false;
    cfg.runtime.kubelet_backend = KubeletBackendKind::Cri;
    cfg.runtime.podman_binary = Some("/nonexistent/definitely-not-podman".into());

    // The premise: the kubelet still refuses to CONSTRUCT cri, from its own
    // outstanding gap list. The config refuses the same kind by policy, which
    // is what a booting node now reports. Once CRI is admitted this premise is
    // gone and both refusals are lifted together (the `config_bridge` tests
    // hold them equal), which turns the assertions below red.
    assert!(
        engenho_kubelet::config_bridge::construction_refusal(KubeletBackendKind::Cri).is_some(),
        "CRI is refused while cri_backend::UNSUPPORTED is non-empty. Once it is \
         admitted this premise is gone: give preflight_backend's Cri arm the probe \
         its pending-cri note names, then rewrite this test"
    );

    match Runtime::start(cfg).await {
        Err(RuntimeError::Config(ConfigError::KubeletBackendRefused(
            KubeletBackendRefusal::CriIncomplete,
        ))) => {}
        Err(other) => panic!("a cri node must fail with the typed refusal, got: {other}"),
        Ok(_) => panic!("a cri node booted, but cri is refused before anything is probed"),
    }
    assert!(
        !data_dir.exists(),
        "the refusal must land before anything is written under data_dir"
    );
}

/// ★ Both public constructors refuse the same config the same way.
///
/// `start_with_backend` never probed a host, so it always reported the
/// `ConfigError`; `start` probed first and reported a backend error. Two
/// answers to one question about one config file, decided by which
/// constructor the caller happened to use. The config is judged first in
/// both now, so there is one answer.
#[tokio::test]
async fn both_constructors_give_a_cri_config_the_same_refusal() {
    let scratch = tempfile::tempdir().expect("a scratch directory");

    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.kubelet_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.data_dir = scratch.path().join("never-created");
    cfg.runtime.tls.enabled = false;
    cfg.runtime.kubelet_backend = KubeletBackendKind::Cri;
    cfg.runtime.podman_binary = Some("/nonexistent/definitely-not-podman".into());

    let via_start = Runtime::start(cfg.clone())
        .await
        .err()
        .expect("a cri config never boots")
        .to_string();
    let backend: std::sync::Arc<dyn engenho_kubelet::ContainerRuntime> =
        std::sync::Arc::new(engenho_kubelet::FakeBackend::new());
    let via_backend = Runtime::start_with_backend(cfg, backend)
        .await
        .err()
        .expect("a cri config never boots")
        .to_string();

    assert_eq!(
        via_start, via_backend,
        "one config, one refusal — whichever constructor the caller used"
    );
}
