//! Every `Reason` the vocabulary advertises has a site that emits it — or a
//! row in [`AWAITING_EMITTER`] saying, on the record, that it does not yet.
//!
//! `event_recorder`'s module doc used to carry that status as prose: "the two
//! exceptions, `ProbeBlind` and `WouldReject`, say on their variant which
//! emitter they are waiting for". Prose cannot be wrong loudly. It was wrong
//! twice over — eight further variants had no emitting site either, and
//! `ProbeBlind`'s note ("at this commit still records `Unhealthy`") described
//! a commit that had moved on. Both readings are one defect: a claim about
//! the code, kept by hand, beside the code it describes.
//!
//! So the status is measured instead. This gate reads the vocabulary's own
//! `as_str` match for the variant list (the compiler rejects a missing arm
//! there, so a new variant cannot hide from it), scans every crate's `src/`
//! for the sites that construct each one, and fails unless the set with no
//! site equals the ledger below — in both directions:
//!
//! * a variant with no emitter and no row is advertised with zero behaviour,
//!   a promise the cluster does not keep;
//! * a row whose variant has gained an emitter is a promise now kept, and the
//!   row has to go, or the next reader is told the opposite of the truth.
//!
//! A gate, not a type. Nothing stops a variant being added with no emitter;
//! this fails the build when one is.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

/// The `Reason` variants no `src/` site in the workspace constructs.
///
/// A ledger of promises not yet kept, not a licence to keep them unkept.
/// What each would mean is on its variant in `event_recorder.rs`; which
/// emitter it waits for is named there only where the code knows, and is not
/// guessed at here.
///
/// Two rows are in motion, both waiting on the kubelet, which is a different
/// lane's crate — so each landed here as a vocabulary entry first, and this
/// gate is what makes the other half arrive rather than be forgotten. When
/// either emitter lands the gate goes red naming its variant, and the fix is
/// to delete that row.
///
/// * `ProbeBlind`: the kubelet's `report_blindness` is being switched from
///   `Unhealthy` to it (T1.1 / I27).
/// * `FailedMount`: the kubelet's `start_bound_pod` announces a credential it
///   could not mount under `Failed`, and its `resolve_or_pending` announces an
///   unresolvable `ConfigMap`/`Secret`/claim with no Event at all (I7). Both
///   move to `FailedMount` on a counted `VOLUME_PENDING` miss.
const AWAITING_EMITTER: &[&str] = &[
    "Created",
    "FailedMount",
    "FailedScheduling",
    "ProbeBlind",
    "ProvisioningSucceeded",
    "Pulled",
    "ScalingReplicaSet",
    "Scheduled",
    "SuccessfulCreate",
    "SuccessfulDelete",
    "WouldReject",
];

/// The file that defines the vocabulary. Excluded from the scan: the enum,
/// its `as_str`/`severity` matches and its unit tests all name every variant,
/// and none of them emits an Event.
const VOCABULARY: &str = "engenho-controllers/src/event_recorder.rs";

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the crate sits in the workspace root")
        .to_path_buf()
}

/// Every `Reason` variant, read from the `as_str` match arms.
///
/// That match is the one place the enum is written out exhaustively with no
/// wildcard arm, so the compiler already refuses a variant missing from it —
/// which makes it a list that cannot silently fall behind the enum.
fn reason_variants(src: &str) -> BTreeSet<String> {
    let after_impl = src
        .split_once("impl Reason {")
        .expect("the vocabulary has an `impl Reason` block")
        .1;
    let after_fn = after_impl
        .split_once("pub fn as_str(self)")
        .expect("`impl Reason` defines `as_str`")
        .1;
    let arms = after_fn
        .split_once("\n    }")
        .expect("`as_str` closes at four-space indent")
        .0;
    arms.lines()
        .filter_map(|line| line.trim().strip_prefix("Self::"))
        .filter_map(|arm| arm.split_once(" =>"))
        .map(|(name, _)| name.to_owned())
        .collect()
}

/// The names a file can reach the vocabulary by.
///
/// Nine controllers import it as `use crate::event_recorder::Reason as
/// EventReason`, so a scan that only knew the bare name would read their
/// Warnings as absent and call kept promises broken. Aliases are taken from
/// the file's own imports rather than listed here, so a tenth spelling needs
/// no edit.
fn vocabulary_names(text: &str) -> BTreeSet<String> {
    const ALIAS: &str = "Reason as ";
    let ident = |c: char| c.is_alphanumeric() || c == '_';
    let mut names = BTreeSet::new();
    names.insert("Reason".to_owned());
    for line in text.lines().filter(|l| l.contains("event_recorder::")) {
        for (at, _) in line.match_indices(ALIAS) {
            let alias: String = line[at + ALIAS.len()..]
                .chars()
                .take_while(|&c| ident(c))
                .collect();
            if !alias.is_empty() {
                names.insert(alias);
            }
        }
    }
    names
}

/// The file's non-test source: everything before its `#[cfg(test)] mod` block.
///
/// A variant a unit test constructs is not an emitter. Cutting there keeps a
/// test fixture from reading as a promise kept.
fn non_test_source(text: &str) -> String {
    let mut kept: Vec<&str> = Vec::new();
    let mut lines = text.lines().peekable();
    while let Some(line) = lines.next() {
        if line.trim() == "#[cfg(test)]"
            && lines
                .peek()
                .is_some_and(|next| next.trim().starts_with("mod "))
        {
            break;
        }
        kept.push(line);
    }
    kept.join("\n")
}

/// The variants this line of code names, comments stripped.
///
/// `engenho_store::command::Reason` and `role_assignment::Reason` share the
/// bare name; both are imported under their own alias where they appear
/// beside this one, and neither shares a variant name with it, so a hit on
/// `CommandReason::Operator` matches no variant and is dropped. A future
/// collision would surface here as a variant that suddenly looks emitted —
/// which the gate reports, rather than hides.
fn reasons_named(line: &str, names: &BTreeSet<String>, variants: &BTreeSet<String>) -> Vec<String> {
    let ident = |c: char| c.is_alphanumeric() || c == '_';
    let code = line.split("//").next().unwrap_or_default();
    let mut found = Vec::new();
    for name in names {
        let mark = [name.as_str(), "::"].concat();
        for (at, _) in code.match_indices(mark.as_str()) {
            if code[..at].chars().next_back().is_some_and(ident) {
                continue;
            }
            let variant: String = code[at + mark.len()..]
                .chars()
                .take_while(|&c| ident(c))
                .collect();
            if variants.contains(&variant) {
                found.push(variant);
            }
        }
    }
    found
}

fn rust_sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<PathBuf> = fs::read_dir(dir)
        .expect("readable source dir")
        .map(|e| e.expect("dir entry").path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            rust_sources(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// Where each variant is constructed, keyed by variant, as
/// `crate/src/file.rs:line`. Every variant gets an entry, empty or not.
fn emit_sites(root: &Path, variants: &BTreeSet<String>) -> BTreeMap<String, Vec<String>> {
    let mut sites: BTreeMap<String, Vec<String>> =
        variants.iter().map(|v| (v.clone(), Vec::new())).collect();
    let mut crates: Vec<PathBuf> = fs::read_dir(root)
        .expect("workspace root")
        .map(|e| e.expect("dir entry").path().join("src"))
        .filter(|src| src.is_dir())
        .collect();
    crates.sort();
    for src in crates {
        let mut files = Vec::new();
        rust_sources(&src, &mut files);
        for file in files {
            let rel = file
                .strip_prefix(root)
                .expect("under the root")
                .to_string_lossy()
                .replace('\\', "/");
            if rel == VOCABULARY {
                continue;
            }
            let text = fs::read_to_string(&file).expect("utf-8 source");
            let names = vocabulary_names(&text);
            for (n, line) in non_test_source(&text).lines().enumerate() {
                for variant in reasons_named(line, &names, variants) {
                    sites
                        .get_mut(&variant)
                        .expect("a variant the scan was given")
                        .push([rel.as_str(), ":", &(n + 1).to_string()].concat());
                }
            }
        }
    }
    sites
}

/// The reader itself, against sites read by hand. An empty scan would make
/// the ledger trivially true, so this fails first when the scan goes blind.
#[test]
fn the_gate_reads_the_vocabulary_and_real_emitters() {
    let root = workspace_root();
    let src = fs::read_to_string(root.join(VOCABULARY)).expect("the vocabulary is readable");
    let variants = reason_variants(&src);

    assert!(
        variants.len() >= 20,
        "the variant reader found only {} arms; it has lost the `as_str` match: {variants:?}",
        variants.len()
    );
    for known in ["Pulled", "Unhealthy", "ProbeBlind", "WouldReject"] {
        assert!(variants.contains(known), "`{known}` is a Reason variant");
    }

    let sites = emit_sites(&root, &variants);
    let of = |v: &str| sites.get(v).expect("every variant is keyed").clone();

    // Reached by the bare name, from another crate's fully qualified path.
    assert!(
        of("Unhealthy")
            .iter()
            .any(|at| at.starts_with("engenho-kubelet/src/kubelet.rs:")),
        "the scan must see the kubelet's probe Warning; found {:?}",
        of("Unhealthy")
    );
    // Reached by the bare name, in this crate.
    assert!(
        of("NetworkPolicyNotEnforced")
            .iter()
            .any(|at| at.starts_with("engenho-controllers/src/network_policy_controller.rs:")),
        "the scan must see the NetworkPolicy controller's own Warning; found {:?}",
        of("NetworkPolicyNotEnforced")
    );
    // Reached through the `Reason as EventReason` alias: the spelling that a
    // name-blind scan misses, taking nine controllers' Warnings with it.
    assert!(
        of("ProvisioningFailed")
            .iter()
            .any(|at| at.starts_with("engenho-controllers/src/pv_binder.rs:")),
        "the scan must follow the EventReason alias; found {:?}",
        of("ProvisioningFailed")
    );
}

/// The gate. The set of reasons with no emitter is exactly the ledger.
#[test]
fn a_reason_with_no_emitter_is_on_the_record() {
    let root = workspace_root();
    let src = fs::read_to_string(root.join(VOCABULARY)).expect("the vocabulary is readable");
    let variants = reason_variants(&src);
    let sites = emit_sites(&root, &variants);

    for name in AWAITING_EMITTER {
        assert!(
            variants.contains(*name),
            "the ledger names `{name}`, which is not a Reason variant"
        );
    }

    let declared: BTreeSet<&str> = AWAITING_EMITTER.iter().copied().collect();
    let measured: BTreeSet<&str> = variants
        .iter()
        .filter(|v| sites[v.as_str()].is_empty())
        .map(String::as_str)
        .collect();

    let undeclared: Vec<&str> = measured.difference(&declared).copied().collect();
    assert!(
        undeclared.is_empty(),
        "these reasons are advertised with zero behaviour — no `src/` site \
         constructs them and no row in AWAITING_EMITTER admits it: {undeclared:?}. \
         Emit them, or add the row."
    );

    let now_kept: Vec<(&str, &Vec<String>)> = declared
        .difference(&measured)
        .map(|v| (*v, sites.get(*v).expect("a known variant")))
        .collect();
    assert!(
        now_kept.is_empty(),
        "these reasons now have an emitter and their AWAITING_EMITTER row is \
         stale — delete it, so the ledger keeps saying what is true: {now_kept:#?}"
    );
}
