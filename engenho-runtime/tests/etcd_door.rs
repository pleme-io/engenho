#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::net::SocketAddr;
use std::path::Path;

use engenho_apiserver::{
    ClientMaterial, PkiFile, issue_admin_client_material, load_or_generate_ca,
};
use engenho_config::{EngenhoConfig, EtcdClients, KubeletBackendKind};
use engenho_runtime::Runtime;
use shikumi::TieredConfig;

const UNAUTHENTICATED: &str = "16";

fn free_addr() -> SocketAddr {
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    held.local_addr().unwrap()
}

fn config(data_dir: &Path, door: SocketAddr, tls: bool) -> EngenhoConfig {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.kubelet_listen_addr = "127.0.0.1:0".into();
    cfg.runtime.etcd_listen_addr = door.to_string();
    support::place(&mut cfg, data_dir);
    cfg.runtime.node_name = "node-A".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 10;
    cfg.runtime.tls.enabled = tls;
    cfg.runtime.kubeconfig_publish_path = String::new();
    cfg
}

fn client(ca: &str, who: Option<&ClientMaterial>) -> reqwest::Client {
    let builder = reqwest::Client::builder()
        .use_rustls_tls()
        .add_root_certificate(reqwest::Certificate::from_pem(ca.as_bytes()).unwrap());
    let builder = match who {
        Some(who) => {
            let pem = [who.cert_pem.as_str(), "\n", who.key_pem.as_str()].concat();
            builder.identity(reqwest::Identity::from_pem(pem.as_bytes()).unwrap())
        }
        None => builder,
    };
    builder.build().unwrap()
}

/// A gRPC call for every key under `/registry/`, as its bytes.
fn everything() -> Vec<u8> {
    let (from, to) = (b"/registry/", b"/registry0");
    let mut message = vec![0x0a, u8::try_from(from.len()).unwrap()];
    message.extend(from);
    message.extend([0x12, u8::try_from(to.len()).unwrap()]);
    message.extend(to);
    let mut call = vec![0, 0, 0, 0, u8::try_from(message.len()).unwrap()];
    call.extend(message);
    call
}

/// The refusal's code, and what was sent.
async fn range(client: &reqwest::Client, url: &str) -> reqwest::Result<(Option<String>, Vec<u8>)> {
    let answer = client
        .post([url, "/etcdserverpb.KV/Range"].concat())
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(everything())
        .send()
        .await?;
    let refused = answer.headers().get("grpc-status").cloned();
    let refused = refused.map(|code| code.to_str().unwrap().to_owned());
    Ok((refused, answer.bytes().await?.to_vec()))
}

/// The door opens a moment after the node has booted.
async fn answered(client: &reqwest::Client, url: &str) -> (Option<String>, Vec<u8>) {
    for _ in 0..100 {
        if let Ok(answer) = range(client, url).await {
            return answer;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("nobody answers at {url}");
}

fn shows_a_namespace(sent: &[u8]) -> bool {
    let key = b"/registry/namespaces/default";
    sent.windows(key.len()).any(|at| at == key)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_etcd_door_knows_who_is_asking() {
    let tmp = tempfile::tempdir().unwrap();
    let door = free_addr();
    let rt = Runtime::boot(config(tmp.path(), door, true)).await.unwrap();
    let ca = std::fs::read_to_string(PkiFile::CaCert.path(tmp.path())).unwrap();
    let admin = ClientMaterial {
        cert_pem: std::fs::read_to_string(PkiFile::AdminCert.path(tmp.path())).unwrap(),
        key_pem: std::fs::read_to_string(PkiFile::AdminKey.path(tmp.path())).unwrap(),
    };
    let url = ["https://", &door.to_string()].concat();

    let (refused, sent) = answered(&client(&ca, Some(&admin)), &url).await;
    assert_eq!(refused, None);
    assert!(shows_a_namespace(&sent));

    let (refused, sent) = answered(&client(&ca, None), &url).await;
    assert_eq!(refused.as_deref(), Some(UNAUTHENTICATED));
    assert!(sent.is_empty());

    let elsewhere = tempfile::tempdir().unwrap();
    let their_ca = load_or_generate_ca(elsewhere.path()).unwrap();
    let their_admin = issue_admin_client_material(&their_ca).unwrap();
    assert!(
        range(&client(&ca, Some(&their_admin)), &url).await.is_err(),
        "the admin of another system is nobody here"
    );
    rt.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_tls_nobody_is_known_and_a_door_set_open_answers_as_it_did() {
    for (clients, refused) in [
        (EtcdClients::Certificate, Some(UNAUTHENTICATED)),
        (EtcdClients::Anyone, None),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let door = free_addr();
        let mut cfg = config(tmp.path(), door, false);
        cfg.runtime.etcd_clients = clients;
        let rt = Runtime::boot(cfg).await.unwrap();
        let plain = reqwest::Client::builder()
            .http2_prior_knowledge()
            .build()
            .unwrap();
        let url = ["http://", &door.to_string()].concat();
        let (code, sent) = answered(&plain, &url).await;
        assert_eq!(code.as_deref(), refused, "{clients:?}");
        assert_eq!(shows_a_namespace(&sent), refused.is_none(), "{clients:?}");
        rt.shutdown().await.unwrap();
    }
}
