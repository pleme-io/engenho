//! Two daemons of the BUILT binary, one system.

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

mod common;
use common::{Daemon, ctl, ctl_json, ctl_until, free_address};

const PATIENCE: Duration = Duration::from_secs(90);
const MAPS: &str = "/api/v1/namespaces/default/configmaps";

struct Member {
    daemon: Daemon,
    api: SocketAddr,
    data: PathBuf,
    socket: PathBuf,
    mesh: SocketAddr,
    names: SocketAddr,
}

const LIGHT_ROOM: &str = "light_room";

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
            if key != LIGHT_ROOM {
                shared[key] = value.clone();
            }
        }
        let (api, names) = (free_address(), free_address());
        let (data, socket) = (home.join("data"), home.join("ctl.sock"));
        let mut config = serde_json::json!({
            "cluster": { "shared": shared },
            "fabric": { "quic": { "bind": mesh } },
            "networking": { "dns": "on", "dns_listen_addr": names },
            "runtime": {
                "listen_addr": api,
                "pods_move_after_seconds": 2,
                "token_keys_overlap_seconds": 2,
                "duties_quiet_seconds": 2,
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
        if let Some(room) = keys.get(LIGHT_ROOM) {
            config["runtime"][LIGHT_ROOM] = room.clone();
        }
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
            names,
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

    /// The address the daemon gives a name, asked the way a pod asks.
    fn resolves(&self, name: &str) -> std::net::Ipv4Addr {
        let mut query = vec![0, 7, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0];
        for label in name.split('.') {
            query.push(u8::try_from(label.len()).expect("a label"));
            query.extend(label.bytes());
        }
        query.extend([0, 0, 1, 0, 1]);
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").expect("a socket");
        socket
            .set_read_timeout(Some(Duration::from_secs(1)))
            .expect("a limit");
        let deadline = Instant::now() + PATIENCE;
        loop {
            socket.send_to(&query, self.names).expect("ask");
            let mut said = [0; 512];
            if let Ok(len) = socket.recv(&mut said)
                && said[..8] == [0, 7, 0x85, 0x80, 0, 1, 0, 1]
            {
                let at: [u8; 4] = said[len - 4..len].try_into().expect("an address");
                return at.into();
            }
            assert!(Instant::now() < deadline, "{name} is not resolved");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn ask_as(&self, token: &str, method: &str, path: &str, body: &str) -> String {
        ask_at(self.api, token, method, path, body)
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

fn ask_at(api: SocketAddr, token: &str, method: &str, path: &str, body: &str) -> String {
    let mut stream = TcpStream::connect(api).expect("the API answers");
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

fn body_of(answer: &str) -> serde_json::Value {
    let body = answer.split_once("\r\n\r\n").expect("a body").1;
    serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {answer}"))
}

/// Open one claim in the system of `member` and place it where the machine
/// `for_whom` will read it.
fn claim(member: &Member, root: &Path, for_whom: &str) -> PathBuf {
    let since = std::time::UNIX_EPOCH.elapsed().expect("a clock").as_nanos();
    let (name, proof) = (
        format!("{for_whom:x<6}"),
        format!("{:016x}", since % (1 << 64)),
    );
    let object = ["bootstrap-token-", &name].concat();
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
    std::fs::write(&path, [&name, ".", &proof, "\n"].concat()).expect("place the claim");
    path
}

/// A system of the machine that formed it and one that was let in by a claim.
fn one_and_a_claimed_two(root: &Path) -> (Member, Member, SocketAddr) {
    engenho_apiserver::load_or_generate_ca(root).expect("the system's CA");
    let at = free_address();
    let one = Member::start(root, "one", at, &[]);
    one.make(MAPS, &config_map("before-two"));
    let two = let_in(&one, root, "two", at);
    (one, two, at)
}

/// One more machine, let in through the machine at `at`.
fn let_in(one: &Member, root: &Path, name: &str, at: SocketAddr) -> Member {
    let keys = serde_json::json!({ "claim_path": claim(one, root, name) });
    Member::start_with(root, name, free_address(), &[at], &keys)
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
fn a_service_name_resolves_on_every_node() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, _) = one_and_a_claimed_two(root.path());
    let made = one.make(
        "/api/v1/namespaces/default/services",
        &serde_json::json!({
            "apiVersion": "v1", "kind": "Service",
            "metadata": { "name": "web" },
            "spec": { "ports": [{ "name": "http", "port": 80 }] }
        }),
    );
    let at = made["spec"]["clusterIP"].as_str().expect("an address");
    for member in [&one, &two] {
        assert_eq!(
            member.resolves("web.default.svc.cluster.local").to_string(),
            at
        );
    }
    two.stop();
    one.stop();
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
    let three = Member::spawn(root.path(), "three", free_address(), &[at], &keys);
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
fn a_machine_that_left_can_open_no_new_secret() {
    const SECRETS: &str = "/api/v1/namespaces/default/secrets";
    const ROBOT: &str = "/api/v1/namespaces/default/serviceaccounts/robot";
    const ISSUER: &str = "https://kubernetes.default.svc";
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, _) = one_and_a_claimed_two(root.path());
    one.make(
        "/api/v1/namespaces/default/serviceaccounts",
        &serde_json::json!({
            "apiVersion": "v1", "kind": "ServiceAccount", "metadata": { "name": "robot" }
        }),
    );
    one.make(
        "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings",
        &serde_json::json!({
            "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
            "metadata": { "name": "robot" },
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole",
                "name": "cluster-admin"
            },
            "subjects": [{ "kind": "ServiceAccount", "name": "robot", "namespace": "default" }]
        }),
    );
    let of = |member: &Member| {
        let asks = serde_json::json!({
            "apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "spec": {}
        });
        let minted = member.make(&[ROBOT, "/token"].concat(), &asks);
        minted["status"]["token"]
            .as_str()
            .expect("a token")
            .to_owned()
    };
    two.sees(ROBOT);
    let taken = root.path().join("taken");
    let key = |data: &Path| engenho_apiserver::PkiFile::SaKey.path(data);
    std::fs::create_dir_all(engenho_apiserver::PkiFile::dir(&taken)).expect("a place");
    std::fs::copy(key(&two.data), key(&taken)).expect("whoever has the machine has its key");
    let taken = engenho_apiserver::sa_token::load_or_generate_sa_key(&taken).expect("the key");
    let uid = one.sees(ROBOT)["metadata"]["uid"]
        .as_str()
        .expect("a uid")
        .to_owned();
    let forged = || {
        let now = std::time::UNIX_EPOCH.elapsed().expect("a clock").as_secs();
        engenho_apiserver::sa_token::issue(
            &taken.signing,
            ISSUER,
            "default",
            "robot",
            &uid,
            &[ISSUER.to_owned()],
            None,
            i64::try_from(now).expect("it fits"),
            3600,
        )
        .expect("a token")
    };
    let reads = |token: &str| one.ask_as(token, "GET", SECRETS, "");
    let old = of(&two);
    for token in [&old, &forged()] {
        let answer = reads(token);
        assert!(
            answer.starts_with("HTTP/1.1 200"),
            "it is a member: {answer}"
        );
    }

    std::thread::scope(|scope| {
        let watch = [SECRETS, "?watch=true&timeoutSeconds=300"].concat();
        let (old, api) = (&old, one.api);
        let watches = scope.spawn(move || ask_at(api, old, "GET", &watch, ""));
        let_go(&one, "two");
        until_it_left(&two);
        until_gone(&one, "two");
        until("what was opened with its key ends", || {
            watches.is_finished()
        });
    });
    for token in [&old, &forged()] {
        let answer = reads(token);
        assert!(answer.starts_with("HTTP/1.1 401"), "it left: {answer}");
    }
    let answer = reads(&of(&one));
    assert!(
        answer.starts_with("HTTP/1.1 200"),
        "whoever stays goes on: {answer}"
    );

    let three = let_in(&one, root.path(), "three", one.mesh);
    let answer = reads(&of(&three));
    assert!(
        answer.starts_with("HTTP/1.1 200"),
        "and so does a new one: {answer}"
    );
    three.stop();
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

#[test]
fn the_shipped_binary_can_join_a_system() {
    let root = tempfile::tempdir().expect("tempdir");
    engenho_apiserver::load_or_generate_ca(root.path()).expect("the system's CA");
    let at = free_address();
    let one = Member::start(root.path(), "one", at, &[]);
    let two = Member::start(root.path(), "two", free_address(), &[at]);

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

const NODES: &str = "/api/v1/nodes";
const PODS: &str = "/api/v1/namespaces/default/pods";
const BUDGETS: &str = "/apis/policy/v1/namespaces/default/poddisruptionbudgets";

/// The pods that are placed, each with its owner's kind and its node.
fn placed(member: &Member) -> Vec<(String, String)> {
    let pods = member.sees(PODS);
    let text = |pod: &serde_json::Value, at: &str| {
        pod.pointer(at)
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let mut placed: Vec<(String, String)> = pods["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|pod| {
            (
                text(pod, "/metadata/ownerReferences/0/kind"),
                text(pod, "/spec/nodeName"),
            )
        })
        .filter(|(_, node)| !node.is_empty())
        .collect();
    placed.sort();
    placed
}

fn until(what: &str, mut held: impl FnMut() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !held() {
        assert!(Instant::now() < deadline, "never: {what}");
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn cordon(member: &Member, node: &str, cordoned: bool) {
    let path = [NODES, "/", node].concat();
    let mut seen = member.sees(&path);
    seen["spec"]["unschedulable"] = cordoned.into();
    until("the node takes it", || {
        let answer = member.ask("PUT", &path, &seen.to_string());
        if !answer.starts_with("HTTP/1.1 200") {
            seen = member.sees(&path);
            seen["spec"]["unschedulable"] = cordoned.into();
            return false;
        }
        true
    });
}

#[test]
fn a_machine_that_leaves_is_drained_first_and_forgotten_after() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, at) = one_and_a_claimed_two(root.path());
    until("both nodes are ready", || {
        let nodes = one.sees(NODES);
        let ready = |node: &serde_json::Value| {
            node["status"]["conditions"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|c| c["type"] == "Ready" && c["status"] == "True")
        };
        let nodes = nodes["items"].as_array().expect("items");
        nodes.len() == 2 && nodes.iter().all(ready)
    });
    cordon(&one, "one", true);
    let template = serde_json::json!({
        "metadata": { "labels": { "app": "web" } },
        "spec": { "containers": [{ "name": "c", "image": "nix:/nix/store/a-c" }] }
    });
    let workload = |kind: &str, app: &str, spec: serde_json::Value| {
        let mut whole = serde_json::json!({
            "apiVersion": "apps/v1", "kind": kind, "metadata": { "name": app },
            "spec": { "selector": { "matchLabels": { "app": app } }, "template": template }
        });
        whole["spec"]["template"]["metadata"]["labels"]["app"] = app.into();
        for (key, value) in spec.as_object().expect("a spec") {
            whole["spec"][key] = value.clone();
        }
        whole
    };
    let apps = "/apis/apps/v1/namespaces/default/";
    one.make(
        &[apps, "statefulsets"].concat(),
        &workload(
            "StatefulSet",
            "web",
            serde_json::json!({ "replicas": 2, "serviceName": "web" }),
        ),
    );
    let pair = |kind: &str, node: &str| (kind.to_owned(), node.to_owned());
    let on_two = pair("StatefulSet", "two");
    until("both pods are on two", || {
        placed(&one) == [on_two.clone(), on_two.clone()]
    });
    cordon(&one, "one", false);
    one.make(
        &[apps, "daemonsets"].concat(),
        &workload("DaemonSet", "agent", serde_json::json!({})),
    );
    let daemons = [pair("DaemonSet", "one"), pair("DaemonSet", "two")];
    until("a daemon is on each node", || {
        daemons.iter().all(|daemon| placed(&one).contains(daemon))
    });
    until(
        "every pod runs, for no budget holds one that never did",
        || {
            let pods = one.sees(PODS);
            let pods = pods["items"].as_array().expect("items");
            pods.len() == 4 && pods.iter().all(|pod| pod["status"]["phase"] == "Running")
        },
    );
    one.make(
        BUDGETS,
        &serde_json::json!({
            "apiVersion": "policy/v1", "kind": "PodDisruptionBudget",
            "metadata": { "name": "web" },
            "spec": { "maxUnavailable": 0, "selector": { "matchLabels": { "app": "web" } } }
        }),
    );

    let node = [NODES, "/two"].concat();
    let answer = one.ask("DELETE", &node, "");
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    let waits = |what: &str| {
        one.sees(&node)["metadata"]["annotations"]["engenho.io/leaving-waits-for"]
            .as_str()
            .is_some_and(|said| said.contains(what))
    };
    until("it waits for the budget", || waits("disruption budget"));
    let all_there = [
        daemons[0].clone(),
        daemons[1].clone(),
        on_two.clone(),
        on_two,
    ];
    assert_eq!(placed(&one), all_there, "the budget holds them");
    two.make(MAPS, &config_map("two-is-still-a-member"));

    let answer = one.ask("DELETE", &[BUDGETS, "/web"].concat(), "");
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    until("the node is gone", || {
        one.ask("GET", &node, "").starts_with("HTTP/1.1 404")
    });
    until("every pod is on one", || {
        let on_one = pair("StatefulSet", "one");
        placed(&one) == [daemons[0].clone(), on_one.clone(), on_one]
    });

    until_it_left(&two);
    let mesh = two.mesh;
    two.stop();
    let keys = serde_json::json!({ "claim_path": root.path().join("two").join("claim") });
    let again = Member::spawn(root.path(), "two", mesh, &[at], &keys);
    until_it_left(&again);
    drop(again);
    one.make(MAPS, &config_map("one-serves-on"));
    one.stop();
}

/// Its daemon stays and says that the machine was let go.
fn until_it_left(member: &Member) {
    let shown = ctl_until(&member.socket, &["runtime", "show"], PATIENCE, |shown| {
        shown["lifecycle"]["state"] == "failed"
    });
    assert!(
        shown.to_string().contains("let go by the system"),
        "{shown}"
    );
}

/// Another system, and a claim to it that lies where machine two reads its own.
fn another_system(root: &Path, two_reads: &Path) -> (Member, SocketAddr, serde_json::Value) {
    engenho_apiserver::load_or_generate_ca(root).expect("its CA");
    let pki = engenho_apiserver::PkiFile::dir(root);
    let at = free_address();
    let keys = serde_json::json!({
        "name": "the-other",
        "ca_cert_path": pki.join("ca.crt"),
        "ca_key_path": pki.join("ca.key"),
    });
    let other = Member::start_with(root, "other", at, &[], &keys);
    other.make(MAPS, &config_map("of-the-other"));
    let keys = serde_json::json!({
        "name": "the-other",
        "claim_path": claim(&other, two_reads, "two"),
    });
    (other, at, keys)
}

#[test]
fn an_engenho_belongs_to_one_system_or_to_none() {
    let (root, elsewhere) = (
        tempfile::tempdir().expect("tempdir"),
        tempfile::tempdir().expect("tempdir"),
    );
    let (one, two, at) = one_and_a_claimed_two(root.path());
    let mesh = two.mesh;
    two.stop();
    let (other, at_other, keys) = another_system(elsewhere.path(), root.path());

    let asks = Member::spawn(root.path(), "two", mesh, &[at_other], &keys);
    let shown = ctl_until(&asks.socket, &["runtime", "show"], PATIENCE, |shown| {
        shown["lifecycle"]["state"] == "failed"
    });
    assert!(
        shown
            .to_string()
            .contains("belongs to the system \\\"two-of-the-shipped\\\""),
        "{shown}"
    );
    asks.stop();
    let nodes = other.sees(NODES);
    assert_eq!(nodes["items"].as_array().map(Vec::len), Some(1), "{nodes}");

    let keys = serde_json::json!({ "claim_path": root.path().join("two").join("claim") });
    let two = Member::start_with(root.path(), "two", mesh, &[at], &keys);
    two.make(MAPS, &config_map("two-is-still-of-the-first"));
    one.sees(&[MAPS, "/two-is-still-of-the-first"].concat());
    two.stop();
    one.stop();
    other.stop();
}

#[test]
fn an_engenho_with_an_old_history_is_emptied_before_it_is_let_in() {
    let (root, elsewhere) = (
        tempfile::tempdir().expect("tempdir"),
        tempfile::tempdir().expect("tempdir"),
    );
    let (one, two, _) = one_and_a_claimed_two(root.path());
    two.sees(&[MAPS, "/before-two"].concat());
    let_go(&one, "two");
    until_gone(&one, "two");
    until_it_left(&two);
    let mesh = two.mesh;
    let key = root.path().join("two").join("mesh").join("node.key");
    let old = std::fs::read(&key).expect("its key in the first system");
    two.stop();

    let (other, at_other, keys) = another_system(elsewhere.path(), root.path());
    let two = Member::start_with(root.path(), "two", mesh, &[at_other], &keys);
    two.sees(&[MAPS, "/of-the-other"].concat());
    other.sees(&[NODES, "/two"].concat());
    let answer = two.ask("GET", &[MAPS, "/before-two"].concat(), "");
    assert!(answer.starts_with("HTTP/1.1 404"), "{answer}");
    assert_ne!(std::fs::read(&key).expect("its key now"), old);
    let kept = files_under(&two.data).into_iter().any(|file| {
        file.to_string_lossy().contains("left-a-system-") && file.ends_with("node.key")
    });
    assert!(
        kept,
        "what it held of the first system is set aside, not lost"
    );
    two.stop();
    one.stop();
    other.stop();
}

/// Which machines vote, as `member` reads it off their Nodes. One that nothing
/// is said of yet is not in it.
fn seats(member: &Member) -> std::collections::BTreeMap<String, bool> {
    let nodes = member.sees(NODES);
    nodes["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter_map(|node| {
            let seat = node["metadata"]["annotations"]["engenho.io/seat"].as_str()?;
            let name = node["metadata"]["name"].as_str()?;
            Some((name.to_owned(), seat == "votes"))
        })
        .collect()
}

fn until_seats(member: &Member, wanted: &[(&str, bool)]) {
    let wanted = wanted.iter().map(|(name, v)| ((*name).to_owned(), *v));
    let wanted: std::collections::BTreeMap<String, bool> = wanted.collect();
    until("the seats are given out", || seats(member) == wanted);
}

fn until_writes(member: &Member, name: &str) {
    until("a write is taken", || {
        let answer = member.ask("POST", MAPS, &config_map(name).to_string());
        answer.starts_with("HTTP/1.1 201") || answer.starts_with("HTTP/1.1 409")
    });
}

#[test]
fn a_system_has_one_three_or_five_seats_and_everyone_else_follows() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, at) = one_and_a_claimed_two(root.path());
    until_seats(&one, &[("one", true), ("two", false)]);
    let three = let_in(&one, root.path(), "three", at);
    until_seats(&one, &[("one", true), ("two", true), ("three", true)]);
    let four = let_in(&one, root.path(), "four", at);
    let settled = [
        ("one", true),
        ("two", true),
        ("three", true),
        ("four", false),
    ];
    until_seats(&one, &settled);
    until_seats(&four, &settled);
    for member in [four, three, two, one] {
        member.stop();
    }
}

#[test]
fn three_voters_outlive_any_one_of_them() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, at) = one_and_a_claimed_two(root.path());
    let three = let_in(&one, root.path(), "three", at);
    let four = let_in(&one, root.path(), "four", at);
    until("three of four vote", || {
        let seats = seats(&one);
        seats.len() == 4 && seats.values().filter(|votes| **votes).count() == 3
    });
    one.make(MAPS, &config_map("while-all-were-there"));

    drop(one);
    until_writes(&two, "after-the-first-was-killed");
    for member in [&two, &three, &four] {
        member.sees(&[MAPS, "/while-all-were-there"].concat());
        member.sees(&[MAPS, "/after-the-first-was-killed"].concat());
    }
    until_seats(
        &three,
        &[
            ("one", false),
            ("two", true),
            ("three", true),
            ("four", true),
        ],
    );

    drop(two);
    until_writes(&three, "after-the-second-was-killed");
    four.sees(&[MAPS, "/after-the-second-was-killed"].concat());
    drop((three, four));
}

fn let_go(through: &Member, name: &str) {
    let answer = through.ask("DELETE", &[NODES, "/", name].concat(), "");
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
}

fn until_gone(on: &Member, name: &str) {
    until("the node is gone", || {
        on.ask("GET", &[NODES, "/", name].concat(), "")
            .starts_with("HTTP/1.1 404")
    });
}

fn until_it_waits_for(on: &Member, name: &str, what: &str) {
    until("it says what it waits for", || {
        on.sees(&[NODES, "/", name].concat())["metadata"]["annotations"]["engenho.io/leaving-waits-for"]
            .as_str()
            .is_some_and(|said| said.contains(what))
    });
}

#[test]
fn a_system_of_one_is_upgraded_through_a_second() {
    let root = tempfile::tempdir().expect("tempdir");
    engenho_apiserver::load_or_generate_ca(root.path()).expect("the system's CA");
    let at = free_address();
    let one = Member::start(root.path(), "one", at, &[]);
    one.make(MAPS, &config_map("while-it-was-alone"));
    let_go(&one, "one");
    until_it_waits_for(&one, "one", "this one is the whole system");
    one.make(MAPS, &config_map("and-it-serves-on"));

    let two = Member::start(root.path(), "two", free_address(), &[at]);
    until_gone(&two, "one");
    until_seats(&two, &[("two", true)]);
    until_writes(&two, "after-the-first-went");
    for name in ["while-it-was-alone", "and-it-serves-on"] {
        two.sees(&[MAPS, "/", name].concat());
    }
    one.stop();
    two.make(MAPS, &config_map("alone-again"));
    two.stop();
}

#[test]
fn the_last_machine_that_holds_the_systems_key_stays() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, at) = one_and_a_claimed_two(root.path());
    until_seats(&one, &[("one", true), ("two", false)]);
    let_go(&two, "one");
    until_it_waits_for(&two, "one", "holds the system's key");
    let three = Member::start(root.path(), "three", free_address(), &[at]);
    until_gone(&three, "one");
    until_writes(&two, "after-the-key-was-in-other-hands");
    for member in [one, two, three] {
        member.stop();
    }
}

fn stand_alone(member: &Member, gone: &[&str]) -> Result<serde_json::Value, String> {
    let gone = serde_json::json!(gone).to_string();
    let phrase = "two-of-the-shipped";
    let args = [
        "--json",
        "reinit",
        "stand-alone",
        "--gone",
        &gone,
        "--confirm-phrase",
        phrase,
    ];
    let out = ctl(&member.socket, &args);
    if out.status.success() {
        return Ok(serde_json::from_slice(&out.stdout).expect("a report"));
    }
    Err(String::from_utf8_lossy(&out.stderr).into_owned())
}

#[test]
fn one_surviving_voter_is_made_the_whole_when_a_person_says_so() {
    let root = tempfile::tempdir().expect("tempdir");
    let root = root.path();
    engenho_apiserver::load_or_generate_ca(root).expect("the system's CA");
    let at = free_address();
    let one = Member::start(root, "one", at, &[]);
    let two = Member::start(root, "two", free_address(), &[at]);
    let three = Member::start(root, "three", free_address(), &[at]);
    until_seats(&one, &[("one", true), ("two", true), ("three", true)]);
    one.make(MAPS, &config_map("all-agreed"));
    let (at_two, at_three) = (two.mesh, three.mesh);
    drop((two, three));

    let rests = |member: &Member, state: &str| {
        ctl_until(&member.socket, &["runtime", "show"], PATIENCE, |shown| {
            shown["lifecycle"]["state"] == state
        });
    };
    ctl_json(&one.socket, &["runtime", "stop"]);
    rests(&one, "stopped");
    let refused = stand_alone(&one, &["two"]).expect_err("three was not named");
    assert!(refused.contains("every other voter"), "{refused}");

    let pki = engenho_apiserver::PkiFile::dir(root);
    let keys = serde_json::json!({
        "ca_cert_path": pki.join("ca.crt"),
        "ca_key_path": pki.join("ca.key"),
    });
    let two = Member::spawn(root, "two", at_two, &[at], &keys);
    until("two is seen to be up", || {
        stand_alone(&one, &["two", "three"])
            .expect_err("nothing is done while one of them may answer")
            .contains("two answers")
    });
    drop(two);

    let shown = ctl_json(
        &one.socket,
        &[
            "reinit",
            "prepare",
            "--request",
            &serde_json::json!({"operation": "stand_alone", "gone": ["two", "three"]}).to_string(),
        ],
    );
    let told = shown["blast_radius"].to_string();
    assert!(told.contains("is lost"), "{told}");
    let done = stand_alone(&one, &["three", "two"]).expect("nobody answers");
    let kept = PathBuf::from(done["attic_path"].as_str().expect("a copy"));
    assert!(kept.join("store").exists(), "{done}");

    ctl_json(&one.socket, &["runtime", "start"]);
    rests(&one, "running");
    until_writes(&one, "it-goes-on-alone");
    one.sees(&[MAPS, "/all-agreed"].concat());
    assert_eq!(seats(&one).get("one"), Some(&true));

    let back = [("two", at_two), ("three", at_three)]
        .map(|(name, mesh)| Member::spawn(root, name, mesh, &[at], &keys));
    back.iter().for_each(until_it_left);
    one.make(MAPS, &config_map("and-stays-so"));
    for name in ["two", "three"] {
        let_go(&one, name);
        until_gone(&one, name);
    }
    until_seats(&one, &[("one", true)]);
    one.stop();
}

/// Everything the far side sends once a request for `path` was upgraded.
fn upgraded(member: &Member, path: &str) -> String {
    let token = std::fs::read_to_string(engenho_apiserver::PkiFile::AdminToken.path(&member.data))
        .expect("the admin token");
    let mut stream = TcpStream::connect(member.api).expect("the API answers");
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .expect("a bound");
    let head = [
        ["GET ", path, " HTTP/1.1"].concat(),
        "host: engenho".to_string(),
        "connection: Upgrade".to_string(),
        "upgrade: websocket".to_string(),
        "sec-websocket-version: 13".to_string(),
        "sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==".to_string(),
        "sec-websocket-protocol: v5.channel.k8s.io".to_string(),
        ["authorization: Bearer ", token.trim()].concat(),
    ]
    .join("\r\n");
    stream
        .write_all([&head, "\r\n\r\n"].concat().as_bytes())
        .expect("send");
    let mut said = Vec::new();
    let mut some = [0u8; 4096];
    while let Ok(n @ 1..) = stream.read(&mut some) {
        said.extend_from_slice(&some[..n]);
        if String::from_utf8_lossy(&said).contains("\"status\":") {
            break;
        }
    }
    String::from_utf8_lossy(&said).into_owned()
}

#[test]
fn logs_and_exec_work_whichever_node_holds_the_pod() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, _) = one_and_a_claimed_two(root.path());
    for node in ["one", "two"] {
        one.make(
            PODS,
            &serde_json::json!({
                "apiVersion": "v1", "kind": "Pod", "metadata": { "name": (["on-", node].concat()) },
                "spec": {
                    "nodeName": node,
                    "containers": [{ "name": "c", "image": "nix:/nix/store/a-c" }]
                }
            }),
        );
        for member in [&one, &two] {
            let pod = [PODS, "/on-", node].concat();
            until("it runs", || {
                member.sees(&pod)["status"]["phase"] == "Running"
            });
            let log = member.ask("GET", &[&pod, "/log"].concat(), "");
            assert!(
                log.starts_with("HTTP/1.1 200") && log.contains(" log line"),
                "the log of a pod on {node}: {log}"
            );
            let refused = member.ask("GET", &[&pod, "/log?container=none"].concat(), "");
            assert!(!refused.starts_with("HTTP/1.1 200"), "{refused}");
            let ran = upgraded(member, &[&pod, "/exec?command=true&stdout=true"].concat());
            assert!(
                ran.starts_with("HTTP/1.1 101") && ran.contains("Success"),
                "a command in a pod on {node}: {ran}"
            );
        }
    }
    two.stop();
    one.stop();
}

/// What a watch from `version` tells of the maps called `w-…` in `seconds`:
/// what happened, to which, at which version.
fn watched(member: &Member, version: &str, seconds: u32) -> Vec<(String, String, String)> {
    events(member, MAPS, version, seconds)
        .iter()
        .map(|event| {
            let text = |at: &str| {
                event
                    .pointer(at)
                    .and_then(|t| t.as_str())
                    .map(str::to_owned)
            };
            let name = text("/object/metadata/name").unwrap_or_default();
            (
                text("/type").expect("a type"),
                name,
                version_of(&event["object"]),
            )
        })
        .filter(|(_, name, _)| name.starts_with("w-"))
        .collect()
}

/// Every event of a watch on `list` from `version`, for `seconds`.
fn events(member: &Member, list: &str, version: &str, seconds: u32) -> Vec<serde_json::Value> {
    let path = [
        list,
        "?watch=true&resourceVersion=",
        version,
        "&timeoutSeconds=",
        &seconds.to_string(),
    ]
    .concat();
    let answer = member.ask("GET", &path, "");
    assert!(
        answer.starts_with("HTTP/1.1 200") && !answer.contains("\"ERROR\""),
        "from {version}: {answer}"
    );
    answer
        .lines()
        .filter(|line| line.starts_with('{'))
        .map(|line| serde_json::from_str(line).expect("an event"))
        .collect()
}

fn version_of(object: &serde_json::Value) -> String {
    object["metadata"]["resourceVersion"]
        .as_str()
        .expect("a version")
        .to_owned()
}

#[test]
fn a_watch_begun_at_one_member_goes_on_at_another() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, at) = one_and_a_claimed_two(root.path());
    let three = Member::start(root.path(), "three", free_address(), &[at]);
    let began = version_of(&one.sees(MAPS));
    for (n, member) in [&one, &two, &three, &one].into_iter().enumerate() {
        member.make(MAPS, &config_map(&["w-", &n.to_string()].concat()));
    }
    let all = watched(&one, &began, 2);
    let names: Vec<&str> = all.iter().map(|(_, name, _)| name.as_str()).collect();
    assert_eq!(names, ["w-0", "w-1", "w-2", "w-3"]);
    for member in [&two, &three] {
        assert_eq!(
            watched(member, &all[1].2, 2),
            all[2..],
            "nothing lost or told twice"
        );
    }

    for n in 0..5 {
        let made = one.make(MAPS, &config_map(&["w-new-", &n.to_string()].concat()));
        assert_eq!(
            watched(&two, &version_of(&made), 1),
            [],
            "two is at most a moment behind, and says nothing twice"
        );
    }

    let_go(&two, "one");
    until_gone(&two, "one");
    for member in [&two, &three] {
        let told = watched(member, &all[1].2, 2);
        assert_eq!(told[..2], all[2..], "whoever leads now, the numbers go on");
        assert_eq!(told.len(), 7);
    }
    for member in [one, two, three] {
        member.stop();
    }
}

#[test]
fn a_new_machine_is_ready_before_the_one_it_replaces_is_asked_to_go() {
    let root = tempfile::tempdir().expect("tempdir");
    engenho_apiserver::load_or_generate_ca(root.path()).expect("the system's CA");
    let at = free_address();
    // One watch tells the whole story: with light writes it begins again when
    // the leader goes.
    let pki = engenho_apiserver::PkiFile::dir(root.path());
    let kept = serde_json::json!({
        "ca_cert_path": pki.join("ca.crt"), "ca_key_path": pki.join("ca.key"),
        "light_room": 0,
    });
    let one = Member::start_with(root.path(), "one", at, &[], &kept);
    let two = Member::start_with(root.path(), "two", free_address(), &[at], &kept);
    let began = version_of(&one.sees(NODES));
    one.make(
        NODES,
        &serde_json::json!({
            "apiVersion": "v1", "kind": "Node",
            "metadata": { "name": "three" }, "spec": { "unschedulable": true }
        }),
    );
    let keys = serde_json::json!({
        "ca_cert_path": pki.join("ca.crt"), "ca_key_path": pki.join("ca.key"),
        "replaces": "one", "light_room": 0,
    });
    let three = Member::start_with(root.path(), "three", free_address(), &[at], &keys);
    let of_three = [NODES, "/three"].concat();
    until("the new machine says why the old one stays", || {
        two.sees(&of_three)["metadata"]["annotations"]["engenho.io/replacing-waits-for"]
            .as_str()
            .is_some_and(|said| said.contains("cordoned"))
    });
    let old = one.sees(&[NODES, "/one"].concat());
    assert!(old["metadata"]["deletionTimestamp"].is_null(), "{old}");
    one.make(MAPS, &config_map("half-way-it-is-a-whole-system"));

    cordon(&two, "three", false);
    until_gone(&two, "one");
    let mut ready = false;
    let mut asked = false;
    for event in events(&two, NODES, &began, 2) {
        let node = &event["object"];
        match node["metadata"]["name"].as_str() {
            Some("three") => {
                ready = node["status"]["conditions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|said| said["type"] == "Ready" && said["status"] == "True");
            }
            Some("one") if !node["metadata"]["deletionTimestamp"].is_null() => {
                assert!(ready, "asked to go before the new machine was ready");
                asked = true;
            }
            _ => {}
        }
    }
    assert!(asked, "the watch tells of the old machine being asked");
    until("it is written down whose place it took", || {
        two.sees(&of_three)["metadata"]["annotations"]["engenho.io/replaced"] == "one"
    });
    until_writes(&three, "after-the-old-one-went");
    one.stop();

    let again = Member::start_with(
        &root.path().join("again"),
        "one",
        free_address(),
        &[two.mesh],
        &serde_json::json!({
            "ca_cert_path": pki.join("ca.crt"), "ca_key_path": pki.join("ca.key"),
        }),
    );
    let mesh = three.mesh;
    three.stop();
    let three = Member::start_with(root.path(), "three", mesh, &[two.mesh], &keys);
    until_seats(&two, &[("one", true), ("two", true), ("three", true)]);
    let later = two.sees(&[NODES, "/one"].concat());
    assert!(
        later["metadata"]["deletionTimestamp"].is_null(),
        "a later machine of that name is another machine: {later}"
    );
    for member in [again, two, three] {
        member.stop();
    }
}

/// A pod that may run anywhere, called `web`, and one of its name, `db-0`; both
/// run on `on`, and every machine of `all` may take them afterwards.
fn two_kinds_of_pods(through: &Member, on: &str, all: &[&str]) {
    for other in all.iter().filter(|other| **other != on) {
        cordon(through, other, true);
    }
    for (kind, name) in [("ReplicaSet", "web"), ("StatefulSet", "db")] {
        let path = [
            "/apis/apps/v1/namespaces/default/",
            &kind.to_lowercase(),
            "s",
        ]
        .concat();
        through.make(
            &path,
            &serde_json::json!({
                "apiVersion": "apps/v1", "kind": kind, "metadata": { "name": name },
                "spec": {
                    "replicas": 1, "serviceName": name,
                    "selector": { "matchLabels": { "app": name } },
                    "template": {
                        "metadata": { "labels": { "app": name } },
                        "spec": { "containers": [{ "name": "c", "image": "nix:/nix/store/a-c" }] }
                    }
                }
            }),
        );
        until("it runs where it was put", || {
            pods_of(through, name)
                .iter()
                .any(|pod| pod["spec"]["nodeName"] == on && pod["status"]["phase"] == "Running")
        });
    }
    for other in all.iter().filter(|other| **other != on) {
        cordon(through, other, false);
    }
}

fn pods_of(member: &Member, app: &str) -> Vec<serde_json::Value> {
    let list = member.sees(&[PODS, "?labelSelector=app%3D", app].concat());
    list["items"].as_array().expect("items").clone()
}

fn runs_off(member: &Member, app: &str, machine: &str) -> bool {
    pods_of(member, app)
        .iter()
        .any(|pod| pod["spec"]["nodeName"] != machine && pod["status"]["phase"] == "Running")
}

fn is_held_by(member: &Member, app: &str, machine: &str) -> bool {
    matches!(pods_of(member, app).as_slice(), [pod]
        if pod["spec"]["nodeName"] == machine && !pod["metadata"]["deletionTimestamp"].is_null())
}

#[test]
fn a_machine_that_vanishes_gives_its_pods_back() {
    let root = tempfile::tempdir().expect("tempdir");
    engenho_apiserver::load_or_generate_ca(root.path()).expect("the system's CA");
    let at = free_address();
    let one = Member::start(root.path(), "one", at, &[]);
    let two = Member::start(root.path(), "two", free_address(), &[at]);
    let three = Member::start(root.path(), "three", free_address(), &[at]);
    until_seats(&one, &[("one", true), ("two", true), ("three", true)]);
    two_kinds_of_pods(&one, "three", &["one", "two", "three"]);

    let mesh = three.mesh;
    drop(three);
    until("what may run anywhere runs elsewhere", || {
        runs_off(&one, "web", "three")
    });
    until("the one of its name is asked for", || {
        is_held_by(&one, "db", "three")
    });
    std::thread::sleep(Duration::from_secs(5));
    assert!(
        is_held_by(&one, "db", "three"),
        "nobody else starts it while the silent machine may run it: {:?}",
        pods_of(&one, "db")
    );

    let three = Member::start(root.path(), "three", mesh, &[at]);
    until("the machine that came back let both go", || {
        let web = pods_of(&two, "web");
        let db = pods_of(&two, "db");
        web.len() == 1
            && web[0]["spec"]["nodeName"] != "three"
            && matches!(db.as_slice(), [pod] if pod["status"]["phase"] == "Running"
                && pod["metadata"]["deletionTimestamp"].is_null())
    });
    until("it is heard again", || {
        let node = two.sees(&[NODES, "/three"].concat());
        !node["spec"]["taints"].to_string().contains("unreachable")
    });
    for member in [three, two, one] {
        member.stop();
    }
}

/// Who has each duty, by its name.
fn duties(member: &Member) -> std::collections::BTreeMap<String, String> {
    let leases = member.sees("/apis/coordination.k8s.io/v1/namespaces/kube-system/leases");
    let text = |of: &serde_json::Value| of.as_str().unwrap_or_default().to_owned();
    leases["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|l| {
            (
                text(&l["metadata"]["name"]),
                text(&l["spec"]["holderIdentity"]),
            )
        })
        .filter(|(name, _)| name.starts_with("engenho-"))
        .collect()
}

/// What each member of the system is called, as `member` heard it say so.
fn heard(member: &Member) -> Vec<Option<String>> {
    let view = ctl_json(&member.socket, &["members", "list"]);
    let members = view["members"].as_array().expect("members").iter();
    let mut names: Vec<_> = members
        .map(|m| m["said"]["name"].as_str().map(str::to_owned))
        .collect();
    names.sort();
    names
}

const SYSTEMS: &str = "/apis/engenho.io/v1/systems";

/// The founding key of RFC 8410, section 10.1.
fn declares_its_edge(member: &Member, admits: &serde_json::Value) {
    let system = |version: Option<&serde_json::Value>| {
        serde_json::json!({
            "apiVersion": "engenho.io/v1", "kind": "System",
            "metadata": { "name": "this", "resourceVersion": version },
            "spec": {
                "foundingKey": "MCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE=",
                "type": "site",
                "edge": { "admits": admits }
            }
        })
        .to_string()
    };
    let this = [SYSTEMS, "/this"].concat();
    until("the edge is declared", || {
        let held = member.ask("GET", &this, "");
        let answer = if held.starts_with("HTTP/1.1 200") {
            let version = &body_of(&held)["metadata"]["resourceVersion"];
            member.ask("PUT", &this, &system(Some(version)))
        } else {
            member.ask("POST", SYSTEMS, &system(None))
        };
        answer.starts_with("HTTP/1.1 20")
    });
}

/// It asks once with the claim it has, and is told no. What it is told.
fn is_refused(root: &Path, name: &str, mesh: SocketAddr, at: SocketAddr) -> String {
    let keys = serde_json::json!({ "claim_path": root.join(name).join("claim") });
    let asks = Member::spawn(root, name, mesh, &[at], &keys);
    let shown = ctl_until(&asks.socket, &["runtime", "show"], PATIENCE, |shown| {
        shown["lifecycle"]["state"] == "failed"
    });
    asks.stop();
    shown.to_string()
}

#[test]
fn where_a_system_ends_is_declared_and_never_guessed() {
    let (ours, theirs) = (tempfile::tempdir(), tempfile::tempdir());
    let (ours, theirs) = (ours.expect("tempdir"), theirs.expect("tempdir"));
    for root in [&ours, &theirs] {
        engenho_apiserver::load_or_generate_ca(root.path()).expect("the system's CA");
    }
    let root = ours.path();
    let at = free_address();
    let one = Member::start(root, "one", at, &[]);
    let near = Member::start(theirs.path(), "near", free_address(), &[]);
    let nodes = |member: &Member| {
        member.sees(NODES)["items"]
            .as_array()
            .map_or(0, std::vec::Vec::len)
    };

    declares_its_edge(&one, &serde_json::json!([]));
    claim(&one, root, "two");
    claim(&one, root, "three");
    let (two_at, three_at) = (free_address(), free_address());
    let told = is_refused(root, "two", two_at, at);
    assert!(told.contains("does not admit this machine"), "{told}");
    let key = told.split_once("whose key is ").expect("its key").1;
    let key: String = key.chars().take("sha256:".len() + 64).collect();
    let held = one.sees("/api/v1/namespaces/kube-system/secrets/bootstrap-token-twoxxx");
    assert!(
        held["metadata"]["annotations"]["engenho.io/taken-by"].is_null(),
        "a claim that let nobody in is not used up: {held}"
    );

    let by_name = serde_json::json!([{ "key": key }]);
    declares_its_edge(&one, &by_name);
    let told = is_refused(root, "three", three_at, at);
    assert!(told.contains("does not admit this machine"), "{told}");
    let keys = |name: &str| serde_json::json!({ "claim_path": root.join(name).join("claim") });
    let two = Member::start_with(root, "two", two_at, &[at], &keys("two"));
    until("two is a member", || nodes(&one) == 2);

    declares_its_edge(
        &one,
        &serde_json::json!([{ "claimLabels": { "rack": "a" } }]),
    );
    let told = is_refused(root, "three", three_at, at);
    assert!(told.contains("does not admit this machine"), "{told}");
    let path = "/api/v1/namespaces/kube-system/secrets/bootstrap-token-threex";
    let mut labelled = one.sees(path);
    labelled["metadata"]["labels"] = serde_json::json!({ "rack": "a" });
    let answer = one.ask("PUT", path, &labelled.to_string());
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    let three = Member::start_with(root, "three", three_at, &[at], &keys("three"));
    until("three is a member", || nodes(&one) == 3);
    two.make(MAPS, &config_map("two-stays-though-the-edge-moved"));
    three.sees(&[MAPS, "/two-stays-though-the-edge-moved"].concat());

    assert_eq!(nodes(&near), 1, "it shares the site and nothing else");
    assert_eq!(heard(&near), [Some("near".to_owned())]);
    for member in [three, two, one, near] {
        member.stop();
    }
}

#[test]
fn gossip_stops_at_the_edge_of_its_system() {
    let (ours, theirs) = (tempfile::tempdir(), tempfile::tempdir());
    let (ours, theirs) = (ours.expect("tempdir"), theirs.expect("tempdir"));
    for root in [&ours, &theirs] {
        engenho_apiserver::load_or_generate_ca(root.path()).expect("the system's CA");
    }
    let at = free_address();
    let one = Member::start(ours.path(), "one", at, &[]);
    let two = Member::start(ours.path(), "two", free_address(), &[at]);
    let near = Member::start(theirs.path(), "near", free_address(), &[]);
    let names = |of: &[&str]| -> Vec<_> { of.iter().map(|n| Some((*n).to_owned())).collect() };
    until("each member heard every other", || {
        [&one, &two].map(heard) == [names(&["one", "two"]), names(&["one", "two"])]
    });
    assert_eq!(heard(&near), names(&["near"]));
    assert_eq!(heard(&one), names(&["one", "two"]));

    let_go(&one, "two");
    until_it_left(&two);
    until("nobody speaks of one that left", || {
        heard(&one) == names(&["one"])
    });
    assert_eq!(heard(&near), names(&["near"]));
}

#[test]
fn every_duty_is_taken_up_by_any_engenho_and_none_is_given_by_name() {
    const DUTIES: [&str; 4] = ["scheduler", "deployment", "replicaset", "gc"];
    let root = tempfile::tempdir().expect("tempdir");
    engenho_apiserver::load_or_generate_ca(root.path()).expect("the system's CA");
    let at = free_address();
    let one = Member::start(root.path(), "one", at, &[]);
    let two = Member::start(root.path(), "two", free_address(), &[at]);
    let three = Member::start(root.path(), "three", free_address(), &[at]);
    until_seats(&one, &[("one", true), ("two", true), ("three", true)]);
    let all_with = |on: &Member, whose: &dyn Fn(&str) -> bool| {
        let duties = duties(on);
        DUTIES
            .iter()
            .all(|duty| duties.contains_key(&["engenho-", duty].concat()))
            && duties.values().all(|holder| whose(holder))
    };
    let runs = |on: &Member, name: &str| {
        on.make(
            "/apis/apps/v1/namespaces/default/deployments",
            &serde_json::json!({
                "apiVersion": "apps/v1", "kind": "Deployment", "metadata": { "name": name },
                "spec": {
                    "selector": { "matchLabels": { "app": name } },
                    "template": {
                        "metadata": { "labels": { "app": name } },
                        "spec": { "containers": [{ "name": "c", "image": "nix:/nix/store/a-c" }] }
                    }
                }
            }),
        );
        until("the duties are done", || {
            let pods = pods_of(on, name);
            pods.iter().any(|pod| pod["status"]["phase"] == "Running")
        });
    };
    until("every duty has a holder", || {
        all_with(&two, &|holder| !holder.is_empty())
    });
    runs(&two, "all-are-here");

    drop(one);
    until("another holds what the dead one held", || {
        all_with(&two, &|holder| ["two", "three"].contains(&holder))
    });
    runs(&two, "one-is-dead");

    let_go(&two, "two");
    until(
        "one that leaves gives its duties back, and the other takes them",
        || all_with(&three, &|holder| holder == "three"),
    );
    runs(&three, "one-leaves");
    drop((two, three));
}

#[test]
fn whoever_deletes_a_dead_machine_frees_what_only_it_could_run() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, _) = one_and_a_claimed_two(root.path());
    until_seats(&one, &[("one", true), ("two", false)]);
    two_kinds_of_pods(&one, "two", &["one", "two"]);

    drop(two);
    until("the one of its name is asked for", || {
        is_held_by(&one, "db", "two")
    });
    let_go(&one, "two");
    until_gone(&one, "two");
    until("it runs on the machine that is left", || {
        runs_off(&one, "db", "two")
    });
    one.stop();
}

#[test]
fn a_machine_that_leaves_is_replaced_before_its_pods_end() {
    let root = tempfile::tempdir().expect("tempdir");
    let (one, two, _) = one_and_a_claimed_two(root.path());
    until_seats(&one, &[("one", true), ("two", false)]);
    two_kinds_of_pods(&one, "two", &["one", "two"]);
    one.make(
        "/api/v1/namespaces/default/services",
        &serde_json::json!({
            "apiVersion": "v1", "kind": "Service", "metadata": { "name": "web" },
            "spec": { "selector": { "app": "web" }, "ports": [{ "port": 80 }] }
        }),
    );
    let told = "/api/v1/namespaces/default/endpoints";
    let addresses = |endpoints: &serde_json::Value| {
        endpoints
            .pointer("/subsets/0/addresses")
            .and_then(serde_json::Value::as_array)
            .map_or(0, Vec::len)
    };
    let web = [told, "/web"].concat();
    until("the service sends to it", || {
        one.ask("GET", &web, "").starts_with("HTTP/1.1 200") && addresses(&one.sees(&web)) == 1
    });
    let (pods_from, told_from) = (version_of(&one.sees(PODS)), version_of(&one.sees(told)));

    let_go(&one, "two");
    until_gone(&one, "two");
    assert!(runs_off(&one, "web", "two"));
    let mut told_of = 0;
    for event in events(&one, told, &told_from, 2) {
        if event["object"]["metadata"]["name"] == "web" {
            assert!(addresses(&event["object"]) > 0, "nobody was told: {event}");
            told_of += 1;
        }
    }
    assert!(told_of >= 1, "the service sends elsewhere now");

    let mut other_ready = false;
    let mut asked_to_go = false;
    for event in events(&one, PODS, &pods_from, 2) {
        let pod = &event["object"];
        if pod["metadata"]["labels"]["app"] != "web" {
            continue;
        }
        if pod["spec"]["nodeName"] == "one" {
            other_ready |= pod["status"]["conditions"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|said| said["type"] == "Ready" && said["status"] == "True");
        } else if !pod["metadata"]["deletionTimestamp"].is_null() {
            assert!(other_ready, "it was asked to go before another was ready");
            asked_to_go = true;
        }
    }
    assert!(asked_to_go);
    two.stop();
    one.stop();
}
