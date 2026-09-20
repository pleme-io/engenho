//! `closed_enum!` has one owner, and it is this crate.
//!
//! The macro used to be declared in `engenho-controllers`, which put a
//! leaf-crate shape behind a crate that pulls tokio, `engenho-store` and
//! `engenho-types`: a crate wanting a catalog enum had to depend on the
//! controllers to get it, or write the `ALL` list by hand. It lives in the
//! tokio-free core now, and the leaf (`engenho_substrate`) re-exports this
//! crate whole, so every existing `engenho_substrate::` and
//! `engenho_controllers::` path still names the same one definition.
//!
//! This is a GATE, not a type: nothing in Rust stops a file from declaring
//! the macro a second time. What the gate pins is that a second declaration
//! cannot land unnoticed — it names the file.
//!
//! Scope, stated honestly:
//!
//!   * **library code** — exactly one declaration under any workspace
//!     member's `src/`, and it is [`OWNER`];
//!   * **test code** — no declaration beyond the ones [`KNOWN_TEST_LOCAL`]
//!     names. That list is a ceiling that only shrinks: removing an entry
//!     keeps the gate green, adding a file fails it.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

/// The one file that may declare the macro.
const OWNER: &str = "engenho-substrate-core/src/closed_enum.rs";

/// Test files that still carry their own copy, each owned by another crate's
/// lane. A ceiling, not a permission: the gate is a subset check, so these
/// may be deleted without touching this test, and nothing may be added.
const KNOWN_TEST_LOCAL: [&str; 1] = ["engenho-apiserver/tests/w1_one_write_pipeline.rs"];

/// Built at run time from two pieces so this file does not itself contain the
/// text it scans for — a gate that matched itself would be green for the
/// wrong reason.
fn needle() -> String {
    let mut n = String::from("macro_rules!");
    n.push(' ');
    n.push_str("closed_enum");
    n
}

fn rust_sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            rust_sources(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// Every `.rs` file under each workspace member's `src/` and `tests/`, as a
/// workspace-relative path.
fn workspace_sources(root: &Path) -> Vec<(String, PathBuf)> {
    let mut members: Vec<PathBuf> = fs::read_dir(root)
        .expect("workspace root")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| p.is_dir())
        .collect();
    members.sort();
    let mut files = Vec::new();
    for member in members {
        for leg in ["src", "tests"] {
            let mut found = Vec::new();
            rust_sources(&member.join(leg), &mut found);
            for path in found {
                let rel = path
                    .strip_prefix(root)
                    .expect("under the root")
                    .to_string_lossy()
                    .replace('\\', "/");
                files.push((rel, path));
            }
        }
    }
    files.sort();
    files
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the crate sits in the workspace root")
        .to_path_buf()
}

/// Every file in the workspace that declares the macro.
fn declarations(root: &Path) -> BTreeSet<String> {
    let needle = needle();
    let mut found = BTreeSet::new();
    let mut scanned = 0usize;
    for (rel, path) in workspace_sources(root) {
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        scanned += 1;
        if text.contains(&needle) {
            found.insert(rel);
        }
    }
    // Positive control: an unreadable or mis-rooted walk must not read as
    // "no second declaration anywhere".
    assert!(
        scanned > 500,
        "the walk read only {scanned} files: it is not seeing the workspace"
    );
    found
}

/// The owner declares it, and the gate can see that it does. Without this a
/// walk that matched nothing at all would pass every assertion below.
#[test]
fn the_gate_sees_the_owner() {
    let found = declarations(&workspace_root());
    assert!(
        found.contains(OWNER),
        "the gate must see {OWNER} declare the macro; it found {found:#?}"
    );
}

/// Library code has exactly one declaration. A crate that wants a catalog
/// enum re-exports the macro; it does not re-declare it.
#[test]
fn library_code_declares_the_macro_once() {
    let root = workspace_root();
    let in_src: BTreeSet<String> = declarations(&root)
        .into_iter()
        .filter(|rel| rel.contains("/src/"))
        .collect();
    assert_eq!(
        in_src,
        BTreeSet::from([OWNER.to_owned()]),
        "closed_enum! must be declared once under a crate's src/, in {OWNER}"
    );
}

/// No test file declares its own copy beyond the ones named above.
#[test]
fn no_unnamed_test_local_copy() {
    let root = workspace_root();
    let allowed: BTreeSet<String> = KNOWN_TEST_LOCAL
        .iter()
        .map(|s| (*s).to_owned())
        .chain(std::iter::once(OWNER.to_owned()))
        .collect();
    let found = declarations(&root);
    let extra: Vec<&String> = found.difference(&allowed).collect();
    assert!(
        extra.is_empty(),
        "these files declare their own closed_enum! — re-export \
         engenho_substrate::closed_enum instead: {extra:#?}"
    );
}
