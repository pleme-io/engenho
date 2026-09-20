//! I11 — a config key engenho accepts and no longer reads is WARNED at boot,
//! not silently ignored.
//!
//! The retired `teia:` section is the live instance. engenho once opened NATS
//! connections for it; it does not any more — the store's raft transport is
//! in-process — and the section is kept deserializable for one release only
//! so that a node whose file still carries it boots instead of failing to
//! parse. That acceptance is the whole hazard: an operator gets no signal
//! that the key is doing nothing, so it survives into the next file, and the
//! next cluster, long after the thing it configured was removed. It is also
//! indistinguishable, from the outside, from a key engenho reads.
//!
//! So the boot log has to say it. These tests boot the BUILT binary the way
//! a unit file does and read the line back out of its output, because that is
//! where the operator reads it: a `BootConfig` unit test can prove the
//! deprecation was CARRIED (`engenho-runtime/src/boot_config.rs`), and only
//! this can prove it was PRINTED.
//!
//! Tier: a log line is a signal, not a gate. Nothing here makes a silently
//! ignored key unrepresentable — what forces the decision is the destructure
//! in `boot_config.rs` (E0027) plus `EngenhoConfig::deprecations`, which also
//! destructures with no `..`, so a newly retired key cannot land without
//! being given one of the four meanings. This pins that the chosen meaning
//! reaches stderr.

mod common;

use common::{BOOT_TIMEOUT, BOOTED, Daemon, base_config};

/// The `kind` field of `ConfigDeprecation::TeiaSection` — the stable token an
/// operator or a log query greps for, which does not move when the prose
/// does.
const TEIA_KIND: &str = "teia_section";
/// The message the boot path logs for every deprecation.
const DEPRECATED: &str = "deprecated config key accepted and ignored";

/// **A config still carrying `teia:` boots, and says so.** Two halves, and
/// both matter:
///
/// * the daemon reaches [`BOOTED`] — the section is ACCEPTED, so upgrading a
///   node does not need the file edited first (T5.2). A runtime that refused
///   it would fail this line, not the warn;
/// * the log carries the warn naming the key, the replacement and the stable
///   kind — the section is IGNORED, and the operator is told to delete it.
///
/// Red before I11: the daemon booted and printed nothing about `teia:` at
/// all. The two halves are asserted together because either alone reads as
/// correct — a refused boot "handles" the key, and a warn with no boot
/// behind it is a node that does not start.
#[test]
fn a_retired_teia_section_boots_and_is_warned_about() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut config = base_config(tmp.path(), "i11-deprecated-node");
    // Exactly as an operator's file still carries it, before `fabric:`
    // existed: NATS servers for the teia mesh.
    config["teia"] = serde_json::json!({
        "servers": ["nats://127.0.0.1:4222"],
        "cluster": "engenho",
    });
    let mut daemon = Daemon::spawn(tmp.path(), &config);

    assert!(
        daemon.wait_for_line(BOOTED, BOOT_TIMEOUT),
        "a config carrying the retired `teia:` section must still boot; output so far:\n{}",
        daemon.output()
    );

    let output = daemon.output();
    let warned = output
        .lines()
        .find(|l| l.contains(DEPRECATED))
        .unwrap_or_else(|| {
            panic!("the boot log must warn about the retired `teia:` section; output:\n{output}")
        });
    for expected in [TEIA_KIND, "teia", "fabric: in_binary", "WARN"] {
        assert!(
            warned.contains(expected),
            "the deprecation line must name {expected:?}, so an operator knows \
             which key and what to write instead; the line was:\n{warned}"
        );
    }
}

/// **A config that uses no retired key is not warned at.** The warn has to
/// mean something: a boot that prints it unconditionally teaches operators to
/// ignore it, and would make the test above pass for a runtime that never
/// looked at the config at all.
#[test]
fn a_config_with_no_retired_key_is_not_warned_at() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let config = base_config(tmp.path(), "i11-clean-node");
    let mut daemon = Daemon::spawn(tmp.path(), &config);

    assert!(
        daemon.wait_for_line(BOOTED, BOOT_TIMEOUT),
        "the daemon never reported {BOOTED:?}; output so far:\n{}",
        daemon.output()
    );

    let output = daemon.output();
    assert!(
        !output.contains(DEPRECATED),
        "a config using no retired key must draw no deprecation warning; output:\n{output}"
    );
}
