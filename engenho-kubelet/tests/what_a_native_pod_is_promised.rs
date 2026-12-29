//! What a native pod is promised as a pod is anywhere: it is told where the API
//! server is, and it starts where it says. The closure is one this machine has
//! already, so a build sandbox runs this too.

#![allow(
    clippy::disallowed_methods,
    reason = "drives the native runtime directly; no kubelet in the loop"
)]

use engenho_kubelet::backend::{ContainerRuntime, ContainerSpec, LogOptions, PodIdentity};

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

fn runtime() -> std::sync::Arc<dyn ContainerRuntime> {
    engenho_kubelet::make_container_runtime_on_node(
        engenho_config::KubeletBackendKind::Native,
        None,
        Some(("127.0.0.1".to_string(), 6443)),
        engenho_config::NativeCgroups::Off,
        engenho_config::NativeSecurity::default(),
        engenho_config::NativeMounts::default(),
        engenho_config::NativeFsGroup::default(),
        engenho_kubelet::native_survival::WorkloadLifetime::Bound,
    )
    .expect("the native runtime")
}

fn asked(name: &str, command: &[&str]) -> ContainerSpec {
    ContainerSpec {
        name: name.to_string(),
        image: ["nix:", &closure_with_env()].concat(),
        command: command.iter().map(|word| (*word).to_string()).collect(),
        pod: PodIdentity {
            namespace: "default".to_string(),
            name: name.to_string(),
            container_name: name.to_string(),
            ..PodIdentity::default()
        },
        ..ContainerSpec::default()
    }
}

/// What `spec` prints until it ends.
async fn printed(runtime: &dyn ContainerRuntime, spec: &ContainerSpec) -> String {
    let id = runtime.start(spec).await.expect("start").container_id;
    for _ in 0..100 {
        let status = runtime.status(&id).await.expect("status").expect("tracked");
        if !status.is_running() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let said = runtime
        .logs(&id, &LogOptions::default())
        .await
        .expect("its output");
    runtime.remove(&id).await.expect("remove");
    said
}

#[tokio::test]
async fn a_native_pod_is_told_where_the_api_server_is_and_its_own_word_wins() {
    let mut spec = asked("told", &["env"]);
    spec.env = [("KUBERNETES_SERVICE_PORT".to_string(), "7777".to_string())].into();
    let told = printed(runtime().as_ref(), &spec).await;
    let lines: Vec<&str> = told.lines().collect();
    assert!(
        lines.contains(&"KUBERNETES_SERVICE_HOST=127.0.0.1"),
        "{told}"
    );
    assert!(lines.contains(&"KUBERNETES_SERVICE_PORT=7777"), "{told}");
}

#[tokio::test]
async fn a_native_pod_starts_in_its_working_dir_and_so_does_a_command_run_in_it() {
    let runtime = runtime();
    let dir = tempfile::tempdir().expect("a directory");
    let dir = dir.path().canonicalize().expect("its real name");
    let dir = dir.to_str().expect("utf-8");
    let mut spec = asked("placed", &["pwd", "-P"]);
    spec.working_dir = Some(dir.to_string());
    assert_eq!(printed(runtime.as_ref(), &spec).await.trim(), dir);

    let mut stays = asked("stays", &["sleep", "60"]);
    stays.working_dir = Some(dir.to_string());
    let id = runtime.start(&stays).await.expect("start").container_id;
    let ran = runtime
        .exec(&id, &["pwd".to_string(), "-P".to_string()])
        .await
        .expect("a command in it");
    assert_eq!(ran.stdout.trim(), dir, "{ran:?}");
    runtime.stop(&id).await.expect("stop");

    let mut lost = asked("lost", &["pwd"]);
    lost.working_dir = Some("/no/such/place".to_string());
    let why = runtime.start(&lost).await.expect_err("no such directory");
    assert!(why.to_string().contains("/no/such/place"), "{why}");
}
