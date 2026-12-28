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
    mesh: SocketAddr,
}

impl Member {
    fn start(root: &Path, name: &str, mesh: SocketAddr, seeds: &[SocketAddr]) -> Self {
        let pki = engenho_apiserver::PkiFile::dir(root);
        let keys = serde_json::json!({
            "ca_cert_path": pki.join("ca.crt"),
            "ca_key_path": pki.join("ca.key"),
        });
        Self::start_with(root, name, mesh, seeds, &keys)
    }

    fn start_with(
        root: &Path,
        name: &str,
        mesh: SocketAddr,
        seeds: &[SocketAddr],
        keys: &serde_json::Value,
    ) -> Self {
        let mut started = Self::spawn(root, name, mesh, seeds, keys);
        ctl_until(&started.socket, &["runtime", "show"], PATIENCE, |shown| {
            shown["lifecycle"]["state"] == "running"
        });
        started.running();
        started
    }

    fn running(&mut self) {
        assert!(
            self.daemon.wait_for_exit(Duration::ZERO).is_none(),
            "it ended:\n{}",
            self.daemon.output()
        );
    }

    fn spawn(
        root: &Path,
        name: &str,
        mesh: SocketAddr,
        seeds: &[SocketAddr],
        keys: &serde_json::Value,
    ) -> Self {
        let home = root.join(name);
        let mut shared = serde_json::json!({
            "name": "two-of-the-shipped",
            "identity_key_path": home.join("mesh").join("node.key"),
            "seeds": seeds,
        });
        for (key, value) in keys.as_object().expect("the keys") {
            shared[key] = value.clone();
        }
        let api = TcpListener::bind("127.0.0.1:0")
            .and_then(|taken| taken.local_addr())
            .expect("a free port");
        let (data, socket) = (home.join("data"), home.join("ctl.sock"));
        let config = serde_json::json!({
            "cluster": { "shared": shared },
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
        Self {
            daemon,
            api,
            data,
            socket,
            mesh,
        }
    }

    fn ask(&self, method: &str, path: &str, body: &str) -> String {
        let token =
            std::fs::read_to_string(engenho_apiserver::PkiFile::AdminToken.path(&self.data))
                .expect("the admin token");
        self.ask_as(&token, method, path, body)
    }

    fn make(&self, path: &str, body: &serde_json::Value) -> serde_json::Value {
        let answer = self.ask("POST", path, &body.to_string());
        assert!(answer.starts_with("HTTP/1.1 201"), "{answer}");
        body_of(&answer)
    }

    fn sees(&self, path: &str) -> serde_json::Value {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let seen = self.ask("GET", path, "");
            if seen.starts_with("HTTP/1.1 200") {
                return body_of(&seen);
            }
            assert!(Instant::now() < deadline, "never seen: {seen}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn ask_as(&self, token: &str, method: &str, path: &str, body: &str) -> String {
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

fn body_of(answer: &str) -> serde_json::Value {
    let body = answer.split_once("\r\n\r\n").expect("a body").1;
    serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {answer}"))
}

/// Open one claim in the system of `member` and place it where the machine
/// `for_whom` will read it.
fn claim(member: &Member, root: &Path, for_whom: &str) -> PathBuf {
    let since = std::time::UNIX_EPOCH.elapsed().expect("a clock").as_nanos();
    let (name, proof) = ("abc123", format!("{:016x}", since % (1 << 64)));
    let object = ["bootstrap-token-", name].concat();
    member.make(
        "/api/v1/namespaces/kube-system/secrets",
        &serde_json::json!({
            "apiVersion": "v1", "kind": "Secret",
            "metadata": { "name": object },
            "type": "bootstrap.kubernetes.io/token",
            "stringData": {
                "token-id": name,
                "token-secret": proof,
                "expiration": "2099-01-01T00:00:00Z",
                "usage-bootstrap-membership": "true",
            }
        }),
    );
    let home = root.join(for_whom);
    std::fs::create_dir_all(&home).expect("a home");
    let path = home.join("claim");
    std::fs::write(&path, [name, ".", &proof, "\n"].concat()).expect("place the claim");
    path
}

/// A system of the machine that formed it and one that was let in by a claim.
fn one_and_a_claimed_two(root: &Path) -> (Member, Member, SocketAddr) {
    engenho_apiserver::load_or_generate_ca(root).expect("the system's CA");
    let at = free_mesh_address();
    let one = Member::start(root, "one", at, &[]);
    one.make(MAPS, &config_map("before-two"));
    let keys = serde_json::json!({ "claim_path": claim(&one, root, "two") });
    let two = Member::start_with(root, "two", free_mesh_address(), &[at], &keys);
    (one, two, at)
}

fn config_map(name: &str) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": { "name": name }, "data": { "by": name }
    })
}

fn files_under(dir: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flat_map(|entry| {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                files_under(&path)
            } else if path.is_file() {
                vec![path]
            } else {
                Vec::new()
            }
        })
        .collect()
}

#[test]
fn a_machine_joins_without_holding_the_system_key() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, at) = one_and_a_claimed_two(root.path());
    let key = std::fs::read_to_string(engenho_apiserver::PkiFile::dir(root.path()).join("ca.key"))
        .expect("the system's key");
    let needle = key.lines().nth(1).expect("its text");
    let files = files_under(&root.path().join("two"));
    assert!(
        files
            .iter()
            .any(|file| file.ends_with("signed.json") || file.ends_with("ca.crt")),
        "its keys are looked through too: {files:?}"
    );
    for file in files {
        let held = std::fs::read(&file).expect("read");
        assert!(
            !held.windows(needle.len()).any(|w| w == needle.as_bytes()),
            "{} holds the system's key",
            file.display()
        );
    }

    let keys = serde_json::json!({ "claim_path": root.path().join("two").join("claim") });
    let three = Member::spawn(root.path(), "three", free_mesh_address(), &[at], &keys);
    let failed = ctl_until(&three.socket, &["runtime", "show"], PATIENCE, |shown| {
        shown["lifecycle"]["state"] == "failed"
    });
    assert!(
        failed
            .to_string()
            .contains("another machine used this claim"),
        "{failed}"
    );
    drop(three);

    let mesh = two.mesh;
    two.stop();
    std::fs::remove_file(root.path().join("two").join("claim")).expect("the claim is gone");
    let two = Member::start_with(root.path(), "two", mesh, &[at], &keys);
    two.make(MAPS, &config_map("after-a-restart"));
    one.sees(&[MAPS, "/after-a-restart"].concat());
    two.stop();
    one.stop();
}

#[test]
fn a_service_account_token_is_good_on_every_node() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, _) = one_and_a_claimed_two(root.path());
    let accounts = "/api/v1/namespaces/default/serviceaccounts";
    for (mints, checks, name) in [(&one, &two, "robot-one"), (&two, &one, "robot-two")] {
        let account = serde_json::json!({
            "apiVersion": "v1", "kind": "ServiceAccount", "metadata": { "name": name }
        });
        mints.make(accounts, &account);
        checks.sees(&[accounts, "/", name].concat());
        let minted = mints.make(
            &[accounts, "/", name, "/token"].concat(),
            &serde_json::json!({
                "apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "spec": {}
            }),
        );
        let token = minted["status"]["token"].as_str().expect("a token");
        let who = ["system:serviceaccount:default:", name].concat();
        for member in [mints, checks] {
            let answer = member.ask_as(token, "GET", MAPS, "");
            assert!(
                answer.starts_with("HTTP/1.1 403") && answer.contains(&who),
                "known, and allowed nothing yet: {answer}"
            );
        }
        let answer = checks.ask_as(&[token, "x"].concat(), "GET", MAPS, "");
        assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
    }
    two.stop();
    one.stop();
}

#[test]
#[expect(non_snake_case, reason = "it is named in the promise's own words")]
fn every_member_holds_the_history_and_serves_the_API() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, _) = one_and_a_claimed_two(root.path());
    two.sees(&[MAPS, "/before-two"].concat());
    two.make(MAPS, &config_map("from-two"));
    one.make(MAPS, &config_map("from-one"));
    for (member, name) in [(&one, "from-two"), (&two, "from-one")] {
        member.sees(&[MAPS, "/", name].concat());
    }
    for name in ["before-two", "from-two", "from-one"] {
        let path = [MAPS, "/", name].concat();
        assert_eq!(one.sees(&path), two.sees(&path), "one object, one version");
    }
    two.stop();
    one.stop();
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
        writes.make(MAPS, &config_map(name));
        reads.sees(&[MAPS, "/", name].concat());
    }
    let nodes = two.ask("GET", "/api/v1/nodes", "");
    assert!(
        nodes.contains("\"one\"") && nodes.contains("\"two\""),
        "both nodes are in the one system: {nodes}"
    );

    two.stop();
    one.stop();
}
