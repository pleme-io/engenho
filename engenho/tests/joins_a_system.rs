//! Two daemons of the BUILT binary, one system.

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

mod common;
use common::{Daemon, ctl_json, ctl_until};

const PATIENCE: Duration = Duration::from_secs(90);
const MAPS: &str = "/api/v1/namespaces/default/configmaps";

struct Member {
    daemon: Daemon,
    api: SocketAddr,
    data: PathBuf,
    socket: PathBuf,
}

impl Member {
    fn start(root: &Path, name: &str, mesh: SocketAddr, seeds: &[SocketAddr]) -> Self {
        let home = root.join(name);
        let pki = engenho_apiserver::PkiFile::dir(root);
        let api = TcpListener::bind("127.0.0.1:0")
            .and_then(|taken| taken.local_addr())
            .expect("a free port");
        let (data, socket) = (home.join("data"), home.join("ctl.sock"));
        let config = serde_json::json!({
            "cluster": { "shared": {
                "name": "two-of-the-shipped",
                "ca_cert_path": pki.join("ca.crt"),
                "ca_key_path": pki.join("ca.key"),
                "identity_key_path": home.join("mesh").join("node.key"),
                "seeds": seeds,
            } },
            "fabric": { "quic": { "bind": mesh } },
            "runtime": {
                "listen_addr": api,
                "kubelet_listen_addr": "127.0.0.1:0",
                "etcd_listen_addr": "127.0.0.1:0",
                "data_dir": data,
                "node_manifests_dir": home.join("manifests.d"),
                "durable": true,
                "node_name": name,
                "kubelet_backend": "fake",
                "kubeconfig_publish_path": home.join("published-kubeconfig"),
                "tls": { "enabled": false },
            },
            "control": { "socket": { "path": socket } },
        });
        std::fs::create_dir_all(&home).expect("a home");
        let path = home.join("engenho.yaml");
        std::fs::write(&path, config.to_string()).expect("write the config");
        let daemon = Daemon::spawn(&home, &path);
        ctl_until(&socket, &["runtime", "show"], PATIENCE, |shown| {
            shown["lifecycle"]["state"] == "running"
        });
        Self {
            daemon,
            api,
            data,
            socket,
        }
    }

    fn ask(&self, method: &str, path: &str, body: &str) -> String {
        let token =
            std::fs::read_to_string(engenho_apiserver::PkiFile::AdminToken.path(&self.data))
                .expect("the admin token");
        let mut stream = TcpStream::connect(self.api).expect("the API answers");
        let head = [
            [method, " ", path, " HTTP/1.1"].concat(),
            "host: engenho".to_string(),
            "connection: close".to_string(),
            "content-type: application/json".to_string(),
            ["authorization: Bearer ", token.trim()].concat(),
            ["content-length: ", &body.len().to_string()].concat(),
        ]
        .join("\r\n");
        stream
            .write_all([&head, "\r\n\r\n", body].concat().as_bytes())
            .expect("send");
        let mut answer = String::new();
        stream.read_to_string(&mut answer).expect("read");
        answer
    }

    fn stop(mut self) {
        ctl_json(&self.socket, &["runtime", "exit"]);
        let status = self
            .daemon
            .wait_for_exit(PATIENCE)
            .unwrap_or_else(|| panic!("it did not exit:\n{}", self.daemon.output()));
        assert!(status.success(), "{status}:\n{}", self.daemon.output());
    }
}

fn free_mesh_address() -> SocketAddr {
    UdpSocket::bind("127.0.0.1:0")
        .and_then(|taken| taken.local_addr())
        .expect("a free port")
}

#[test]
fn the_shipped_binary_can_join_a_system() {
    let root = tempfile::tempdir().expect("tempdir");
    engenho_apiserver::load_or_generate_ca(root.path()).expect("the system's CA");
    let at = free_mesh_address();
    let one = Member::start(root.path(), "one", at, &[]);
    let two = Member::start(root.path(), "two", free_mesh_address(), &[at]);

    for (writes, reads, name) in [(&one, &two, "from-one"), (&two, &one, "from-two")] {
        let made = serde_json::json!({
            "apiVersion": "v1", "kind": "ConfigMap",
            "metadata": { "name": name }, "data": { "by": name }
        });
        let answer = writes.ask("POST", MAPS, &made.to_string());
        assert!(answer.starts_with("HTTP/1.1 201"), "{answer}");
        let deadline = Instant::now() + PATIENCE;
        loop {
            let seen = reads.ask("GET", &[MAPS, "/", name].concat(), "");
            if seen.starts_with("HTTP/1.1 200") {
                break;
            }
            assert!(Instant::now() < deadline, "never seen: {seen}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    let nodes = two.ask("GET", "/api/v1/nodes", "");
    assert!(
        nodes.contains("\"one\"") && nodes.contains("\"two\""),
        "both nodes are in the one system: {nodes}"
    );

    two.stop();
    one.stop();
}
