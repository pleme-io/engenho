use std::path::Path;

use engenho_config::EngenhoConfig;

pub fn place(cfg: &mut EngenhoConfig, data_dir: &Path) {
    cfg.runtime.data_dir = data_dir.to_path_buf();
    cfg.runtime.node_manifests_dir = data_dir.join("manifests.d");
}

/// Say that the Service `name` is answered on this machine's own `port`. The
/// API refuses an address of the machine itself, as upstream does, so a test
/// whose other server stands here writes it where a controller would.
#[allow(dead_code)]
pub async fn answers_here(rt: &engenho_runtime::Runtime, name: &str, port: u16) {
    use engenho_store::command::{Reason, ResourceCommand};
    rt.store()
        .propose(ResourceCommand::Put {
            key: engenho_store::ResourceKey::namespaced("", "v1", "Endpoints", "default", name),
            value: serde_json::json!({
                "apiVersion": "v1", "kind": "Endpoints",
                "metadata": { "name": name, "namespace": "default" },
                "subsets": [{
                    "addresses": [{ "ip": "127.0.0.1" }],
                    "ports": [{ "name": "https", "port": port }]
                }]
            }),
            expected: None,
            reason: Reason::Controller,
        })
        .await
        .unwrap();
}
