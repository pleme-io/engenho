//! Booting the BUILT `engenho` binary the way a unit file does, and reading
//! back the log an operator would read.
//!
//! Every test here that asserts on daemon BEHAVIOUR — rather than on a
//! library call — needs the same three things: an operator config for one
//! throwaway node, a child process started as `engenho daemon` with
//! `$ENGENHO_CONFIG` pointing at it, and both of its output streams drained
//! line by line so a `wait_for_line` never deadlocks on a full pipe. That is
//! this module. A test supplies the config value and the lines it is
//! waiting for.
//!
//! The draining is the part worth sharing rather than copying: a second
//! hand-rolled reader that forgets one of the two streams turns a failing
//! assertion into a hang, which is the most expensive way for a test to be
//! wrong.

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use nix::unistd::Pid;
use serde_json::{Value, json};

/// The line `run_daemon` logs once the apiserver is bound — by then the
/// daemon is fully up and its stop signals are subscribed.
pub const BOOTED: &str = "engenho up";

/// How long a daemon may take to reach [`BOOTED`] on a loaded CI box.
pub const BOOT_TIMEOUT: Duration = Duration::from_secs(90);

/// The operator config for one throwaway node, as a typed value.
///
/// Serialized from a typed value (JSON is a subset of YAML 1.2), never
/// assembled as text. Every address is `127.0.0.1:0` so concurrent tests
/// never contend for :6443, :10250 or :2379, and the kubeconfig publish path
/// is pinned inside the tempdir so nothing is written under `$HOME`.
///
/// A test that needs more than this — a section the base does not carry —
/// edits the returned value before handing it to [`Daemon::spawn`].
pub fn base_config(root: &Path, node_name: &str) -> Value {
    json!({
        "runtime": {
            "listen_addr": "127.0.0.1:0",
            "kubelet_listen_addr": "127.0.0.1:0",
            "etcd_listen_addr": "127.0.0.1:0",
            "data_dir": root.join("data"),
            "durable": true,
            "node_name": node_name,
            "kubelet_backend": "fake",
            "kubeconfig_publish_path": root.join("published-kubeconfig"),
            "tls": { "enabled": false },
        },
    })
}

/// Write `config` under `root` and return the path to hand `$ENGENHO_CONFIG`.
pub fn write_config(root: &Path, config: &Value) -> PathBuf {
    let path = root.join("engenho.yaml");
    let body = serde_json::to_vec_pretty(config).expect("serialize test config");
    std::fs::write(&path, body).expect("write test config");
    path
}

/// A running `engenho daemon` child whose stdout and stderr are drained, line
/// by line, into one channel. Dropping it kills the child, so a failed
/// assertion never leaks a daemon.
pub struct Daemon {
    child: Child,
    lines: mpsc::Receiver<String>,
    seen: Vec<String>,
    readers: Vec<thread::JoinHandle<()>>,
}

impl Daemon {
    /// Spawn `engenho daemon` on `config`, with `root` as its throwaway
    /// `$HOME` as well as its data directory.
    pub fn spawn(root: &Path, config: &Value) -> Self {
        let config = write_config(root, config);
        let home = root.join("home");
        std::fs::create_dir_all(&home).expect("create throwaway HOME");
        let mut child = Command::new(env!("CARGO_BIN_EXE_engenho"))
            .arg("daemon")
            .env("ENGENHO_CONFIG", &config)
            .env("HOME", &home)
            .env("XDG_CONFIG_HOME", home.join(".config"))
            // The production filter, not whatever the test runner exported,
            // and no ANSI escapes splitting the fields we read back.
            .env_remove("RUST_LOG")
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn the engenho binary");

        let (tx, lines) = mpsc::channel();
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let readers = vec![pump(stdout, tx.clone()), pump(stderr, tx)];
        Self {
            child,
            lines,
            seen: Vec::new(),
            readers,
        }
    }

    /// The child's pid, for a test that signals it.
    #[allow(dead_code)] // Each test binary compiles this module; not all use every item.
    pub fn pid(&self) -> Pid {
        Pid::from_raw(i32::try_from(self.child.id()).expect("pid fits in pid_t"))
    }

    /// Wait until a line containing `needle` has been printed. `false` on
    /// timeout, or when the child's output closed without it.
    pub fn wait_for_line(&mut self, needle: &str, timeout: Duration) -> bool {
        if self.seen.iter().any(|l| l.contains(needle)) {
            return true;
        }
        let deadline = Instant::now() + timeout;
        while let Some(left) = deadline.checked_duration_since(Instant::now()) {
            match self.lines.recv_timeout(left) {
                Ok(line) => {
                    let hit = line.contains(needle);
                    self.seen.push(line);
                    if hit {
                        return true;
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout | mpsc::RecvTimeoutError::Disconnected) => {
                    return false;
                }
            }
        }
        false
    }

    /// Wait for the child to exit, then collect every line it printed.
    /// `None` when it is still running at the deadline.
    #[allow(dead_code)] // Each test binary compiles this module; not all use every item.
    pub fn wait_for_exit(&mut self, timeout: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + timeout;
        let status = loop {
            if let Some(status) = self.child.try_wait().expect("poll the child") {
                break status;
            }
            if Instant::now() >= deadline {
                return None;
            }
            thread::sleep(Duration::from_millis(50));
        };
        // The pipes close with the process, so the readers finish and every
        // line they read is already in the channel.
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
        self.seen.extend(self.lines.try_iter());
        Some(status)
    }

    /// Every line read so far, for an assertion message.
    pub fn output(&self) -> String {
        self.seen.join("\n")
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn pump(stream: impl Read + Send + 'static, tx: mpsc::Sender<String>) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        for line in BufReader::new(stream).lines() {
            let Ok(line) = line else { break };
            if tx.send(line).is_err() {
                break;
            }
        }
    })
}
