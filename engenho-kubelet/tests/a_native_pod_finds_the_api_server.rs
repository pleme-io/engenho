//! A native pod finds the API server as a pod does anywhere. The closure is one
//! this machine has already, so a build sandbox runs this too.

#![allow(
    clippy::disallowed_methods,
    reason = "drives the native runtime directly; no kubelet in the loop"
)]

use engenho_kubelet::backend::{ContainerSpec, LogOptions, PodIdentity};

/// The store path of the `env` on this machine's `PATH`.
fn closure_with_env() -> String {
    let path = std::env::var_os("PATH").expect("PATH");
    std::env::split_paths(&path)
        .filter_map(|dir| dir.join("env").canonicalize().ok())
        .find_map(|env| {
            let root = env.parent()?.parent()?;
            (root.parent()? == std::path::Path::new("/nix/store"))
                .then(|| root.display().to_string())
        })
        .expect("an env out of the nix store")
}

#[tokio::test]
async fn a_native_pod_is_told_where_the_api_server_is_and_its_own_word_wins() {
    let runtime = engenho_kubelet::make_container_runtime_on_node(
        engenho_config::KubeletBackendKind::Native,
        None,
        Some(("127.0.0.1".to_string(), 6443)),
        engenho_config::NativeCgroups::Off,
        engenho_config::NativeSecurity::default(),
        engenho_config::NativeMounts::default(),
        engenho_config::NativeFsGroup::default(),
        engenho_kubelet::native_survival::WorkloadLifetime::Bound,
    )
    .expect("the native runtime");
    let asked = ContainerSpec {
        name: "told".to_string(),
        image: ["nix:", &closure_with_env()].concat(),
        command: vec!["env".to_string()],
        env: [("KUBERNETES_SERVICE_PORT".to_string(), "7777".to_string())].into(),
        pod: PodIdentity {
            namespace: "default".to_string(),
            name: "told".to_string(),
            container_name: "told".to_string(),
            ..PodIdentity::default()
        },
        ..ContainerSpec::default()
    };
    let id = runtime.start(&asked).await.expect("start").container_id;
    for _ in 0..100 {
        let status = runtime.status(&id).await.expect("status").expect("tracked");
        if !status.is_running() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let told = runtime
        .logs(&id, &LogOptions::default())
        .await
        .expect("its output");
    let lines: Vec<&str> = told.lines().collect();
    assert!(
        lines.contains(&"KUBERNETES_SERVICE_HOST=127.0.0.1"),
        "{told}"
    );
    assert!(lines.contains(&"KUBERNETES_SERVICE_PORT=7777"), "{told}");
    runtime.remove(&id).await.expect("remove");
}
