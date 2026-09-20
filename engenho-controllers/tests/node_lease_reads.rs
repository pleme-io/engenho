//! Every site that reads a node's Lease out of the store is either
//! [`engenho_controllers::node_lease::observe`] or a row in
//! [`SPELLS_ITS_OWN_LEASE_READ`] saying, on the record, that it is not yet.
//!
//! ## What the gate is for
//!
//! `project_ready_condition` is a faithful function of the Lease it is handed,
//! so it cannot notice being handed the wrong one. The half that CAN be wrong
//! is the lookup — `store.get(&lease_key(name))` — and that half was written
//! out by hand at each caller: the apiserver's Node read path, the scheduler's
//! per-tick observation, the kubelet's publish. A Lease read for node B and
//! projected onto node A makes node A read `Ready` because node B is alive,
//! and nothing downstream can tell: the lookup succeeded and the projection is
//! correct for its input.
//!
//! `observe` is the pair written once. This gate is what stops a second copy
//! appearing, by failing when a `src/` file resolves a node Lease key and
//! reads it out of the store without going through it.
//!
//! ## Both directions
//!
//! * a site with no row is a hand-rolled lookup nobody agreed to — the thing
//!   `observe` exists to remove;
//! * a row whose site has been migrated is a claim that has gone stale, and it
//!   has to go, or the next reader is told the opposite of the truth.
//!
//! ## What it is not
//!
//! A gate, not a type. Nothing stops a caller handing `observe` some other
//! node's name; that stays one reviewable argument at one call site. And the
//! scan reads text, so it sees a lookup spelled `.get(…lease_key(…))` on one
//! line — the spelling all three sites use. A lookup split across a helper
//! would need a row here the moment it was written, which is why the reader
//! test below pins that the scan still finds the sites that exist.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

/// The one file allowed to pair a node Lease lookup with the projection: the
/// pair itself, plus its tests.
const OBSERVE: &str = "engenho-controllers/src/node_lease.rs";

/// The `src/` files that resolve a node Lease key and read it out of the store
/// for themselves, each with why.
///
/// Two rows are in motion. Both are another lane's crate, so `observe` landed
/// here first and this gate is what makes the other half arrive rather than be
/// forgotten. When either call site is migrated the gate goes red naming its
/// file, and the fix is to delete that row.
///
/// * `engenho-apiserver/src/handler.rs` — `project_node_readiness` keeps its
///   `serves_nodes()` and empty-name guards and then calls `observe`
///   (ctrl-17 step 2, pending).
/// * `engenho-scheduler/src/scheduler.rs` — `Scheduler::observe` moves to an
///   `ObservedNode::observe(store, node, now)` constructor over `observe`, so
///   the type's "only constructor runs the projection" seal covers the lookup
///   too (ctrl-17 step 3, pending).
/// * `engenho-kubelet/src/kubelet.rs` — the node's own writer path, not a
///   read path: it fetches its own Lease and hands it to
///   `node_readiness::publish_ready`, which derives the condition AND writes it
///   back at the revision it read, re-deriving once on a lost CAS race.
///   `observe` projects in memory and returns nothing to write with, so this
///   is a different shape rather than a copy of one.
const SPELLS_ITS_OWN_LEASE_READ: &[&str] = &[
    "engenho-apiserver/src/handler.rs",
    STANDING,
    "engenho-scheduler/src/scheduler.rs",
];

/// The one row of [`SPELLS_ITS_OWN_LEASE_READ`] that is not in motion, named
/// separately because the anti-blindness control below is anchored on it.
///
/// The other two rows are pending migrations, so a control naming either of
/// them would go red on the commit that migrates it — reporting a scan that
/// saw correctly as a scan that stopped seeing. This one is a different shape
/// by design rather than a copy awaiting removal, so it is the row that can
/// carry a claim about the scan for as long as the gate exists.
const STANDING: &str = "engenho-kubelet/src/kubelet.rs";

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the crate sits in the workspace root")
        .to_path_buf()
}

/// The file's source with every `#[cfg(test)] mod` body removed.
///
/// A test that seeds a Lease and reads it back is not a production lookup, so
/// a fixture must not read as a site.
///
/// ★ The skip is brace-balanced rather than a cut at the first test module.
/// Cutting is the obvious spelling and it is wrong in exactly the way this
/// gate cannot afford: `node_lease.rs` carries its unit tests in the MIDDLE,
/// so a cut drops every line after them — including the pair the whole gate
/// points sites at — and the scan reports a clean workspace because it stopped
/// reading, not because there is nothing there.
fn non_test_source(text: &str) -> String {
    let mut kept: Vec<&str> = Vec::new();
    let mut lines = text.lines().peekable();
    while let Some(line) = lines.next() {
        let opens_a_test_mod = line.trim() == "#[cfg(test)]"
            && lines
                .peek()
                .is_some_and(|next| next.trim().starts_with("mod ") && next.contains('{'));
        if !opens_a_test_mod {
            kept.push(line);
            continue;
        }
        // Consume the module, `{` for `}`, starting at its own `mod … {` line.
        let mut depth: usize = 0;
        let mut entered = false;
        for body in lines.by_ref() {
            let code = body.split("//").next().unwrap_or_default();
            depth += code.matches('{').count();
            depth = depth.saturating_sub(code.matches('}').count());
            entered |= depth > 0;
            if entered && depth == 0 {
                break;
            }
        }
    }
    kept.join("\n")
}

/// Whether this line resolves a node Lease key and reads it out of a store.
///
/// Comments are stripped first: `observe`'s own doc quotes the spelling it
/// replaces, and a doc comment is not a lookup.
fn reads_a_lease(line: &str) -> bool {
    let code = line.split("//").next().unwrap_or_default();
    code.contains("lease_key(")
        && (code.contains(".get(")
            || code.contains("get_consistent(")
            || code.contains("get_with_meta("))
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

/// Every `<crate>/src/` file with a hand-written node Lease read, as
/// `crate/src/file.rs`, [`OBSERVE`] excluded.
fn lease_read_sites(root: &Path) -> BTreeSet<String> {
    let mut crates: Vec<PathBuf> = fs::read_dir(root)
        .expect("workspace root")
        .map(|e| e.expect("dir entry").path().join("src"))
        .filter(|src| src.is_dir())
        .collect();
    crates.sort();

    let mut sites = BTreeSet::new();
    for src in crates {
        let mut files = Vec::new();
        rust_sources(&src, &mut files);
        for file in files {
            let rel = file
                .strip_prefix(root)
                .expect("under the root")
                .to_string_lossy()
                .replace('\\', "/");
            if rel == OBSERVE {
                continue;
            }
            let text = fs::read_to_string(&file).expect("utf-8 source");
            if non_test_source(&text).lines().any(reads_a_lease) {
                sites.insert(rel);
            }
        }
    }
    sites
}

/// The reader itself, against sites read by hand. A scan that has gone blind
/// would make the ledger trivially true, so this fails first when it has.
#[test]
fn the_scan_finds_the_lease_reads_that_exist() {
    let root = workspace_root();

    // The pair is where the gate says it is. A deleted `observe` would leave
    // every row below describing a migration to nowhere.
    let pair = fs::read_to_string(root.join(OBSERVE)).expect("the pair is readable");
    assert!(
        pair.contains("pub async fn observe("),
        "`{OBSERVE}` must define the one lookup-plus-projection this gate points sites at"
    );
    // And the excluded file really does contain the shape being scanned for,
    // so the exclusion is hiding the definition rather than an empty scan.
    assert!(
        non_test_source(&pair).lines().any(reads_a_lease),
        "`{OBSERVE}` must itself read a Lease, or the scan matches nothing"
    );

    // ★ THE CONTROL IS ANCHORED ON THE STANDING ROW, NOT A PENDING ONE.
    // A control naming `handler.rs` or `scheduler.rs` reads well today and
    // expires: those are the two rows the ledger exists to migrate, so the
    // commit that finally deletes a row would turn this red for the opposite
    // of its reason — the scan seeing correctly, reported as the scan having
    // gone blind. `kubelet.rs` is the row documented as never migrating (a
    // writer path, a different shape rather than a copy), so it proves the
    // scan reaches another crate's `src/` for as long as the gate exists.
    let sites = lease_read_sites(&root);
    assert!(
        sites.contains(STANDING),
        "the scan must see `{STANDING}`, the standing row — it reads a node Lease today and is \
         not slated to migrate, so its absence is the scan having gone blind across crates, \
         never the work having landed; found {sites:?}"
    );

    // A comment is not a lookup, and a test fixture is not one either: the
    // runtime's Lease reads are all inside its `#[cfg(test)] mod`.
    assert!(
        !sites.contains("engenho-runtime/src/node_lease.rs"),
        "a `#[cfg(test)]` Lease read must not count as a site; found {sites:?}"
    );
}

/// The gate. The set of hand-written node Lease reads is exactly the ledger.
#[test]
fn a_hand_written_lease_read_is_on_the_record() {
    let root = workspace_root();
    let measured = lease_read_sites(&root);
    let declared: BTreeSet<String> = SPELLS_ITS_OWN_LEASE_READ
        .iter()
        .map(|s| (*s).to_owned())
        .collect();

    let undeclared: Vec<&String> = measured.difference(&declared).collect();
    assert!(
        undeclared.is_empty(),
        "these files resolve a node Lease key and read it out of the store by hand: {undeclared:?}\n\
         Call `engenho_controllers::node_lease::observe(store, name, node, now)` instead — the \
         lookup and the projection are one call so a Lease read for the wrong node cannot be \
         paired with a projection onto this one. If a site genuinely cannot (the kubelet's write \
         path is the standing example), add it to SPELLS_ITS_OWN_LEASE_READ with why."
    );

    let migrated: Vec<&String> = declared.difference(&measured).collect();
    assert!(
        migrated.is_empty(),
        "these rows of SPELLS_ITS_OWN_LEASE_READ no longer read a Lease by hand: {migrated:?}\n\
         The migration landed — delete each row, or the next reader is told the opposite of \
         the truth."
    );
}
