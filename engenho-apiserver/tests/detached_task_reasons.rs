//! Every detached task in this crate names who it serves.
//!
//! The enforcement is `disallowed-methods` in `engenho-apiserver/clippy.toml`:
//! the task-spawning methods are banned, so the only way to keep one is an
//! `#[expect(clippy::disallowed_methods, reason = "…")]` that says what the
//! task is for. That is a lint gate, not a type — a detached task is still
//! spellable; what is no longer possible is an *unexplained* one passing
//! `-D clippy::disallowed_methods`.
//!
//! This file is the half of the pairing `cargo test` can run. It fails if the
//! ban is quietly dropped from the config, and it fails if a call site lands
//! without a stated reason — the two ways the property rots. Between them and
//! `unfulfilled_lint_expectations` (which turns a deleted config entry into a
//! warning on every attribute that relied on it), neither half can drift
//! alone.
//!
//! The scan deliberately reads the source text rather than the lint output:
//! `cargo test` cannot invoke clippy, and a gate that needs a second tool to
//! be run is a gate nobody runs.

use std::fs;
use std::path::{Path, PathBuf};

/// The paths `clippy.toml` must ban, spelled as the config spells them.
///
/// Quoted, because `tokio::task::spawn` is a prefix of
/// `tokio::task::spawn_blocking` and a bare substring test would accept the
/// longer entry as evidence of the shorter one.
const BANNED: &[&str] = &[
    "\"tokio::spawn\"",
    "\"tokio::task::spawn\"",
    "\"tokio::task::spawn_blocking\"",
    "\"tokio::task::JoinSet::spawn\"",
];

/// How far back from a call site an attribute may sit and still cover it.
const ATTR_LOOKBACK: usize = 8;

/// The shortest reason that counts as having said something.
const MIN_REASON: usize = 12;

fn crate_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// The call-site needles, assembled at compile time so this file does not
/// match its own scan.
fn needles() -> [String; 2] {
    [
        concat!("spawn", "(").to_string(),
        concat!("spawn_blocking", "(").to_string(),
    ]
}

fn rust_files(root: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// True when the lines above a call site carry an `#[expect]` for the ban
/// whose `reason` actually says something.
fn covered_by_reason(window: &[&str]) -> bool {
    let text = window.join("\n");
    let Some(attr_start) = text.rfind("#[expect(") else {
        return false;
    };
    let attr = &text[attr_start..];
    if !attr.contains("clippy::disallowed_methods") {
        return false;
    }
    let Some(reason_at) = attr.find("reason = \"") else {
        return false;
    };
    let rest = &attr[reason_at + "reason = \"".len()..];
    let Some(end) = rest.find('"') else {
        return false;
    };
    rest[..end].trim().len() >= MIN_REASON
}

/// A source line that is only a comment cannot be a call site.
fn is_comment(line: &str) -> bool {
    let t = line.trim_start();
    t.starts_with("//") || t.starts_with("/*") || t.starts_with('*')
}

#[test]
fn the_config_still_bans_detached_tasks() {
    let config = crate_dir().join("clippy.toml");
    let text =
        fs::read_to_string(&config).unwrap_or_else(|e| panic!("read {}: {e}", config.display()));
    assert!(
        text.contains("disallowed-methods"),
        "clippy.toml no longer declares disallowed-methods, so every \
         #[expect(clippy::disallowed_methods)] in this crate is unfulfilled"
    );
    for path in BANNED {
        assert!(
            text.contains(path),
            "clippy.toml no longer bans {path}: a detached task can land \
             without saying what it serves"
        );
    }
    // A ban with no reason teaches the next author nothing. Count over the
    // settings only: the comment block above them quotes an attribute, and a
    // whole-file count would read that quotation as a fifth entry.
    let settings: Vec<&str> = text
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect();
    let settings = settings.join("\n");
    let entries = settings.matches("path = ").count();
    let reasons = settings.matches("reason = ").count();
    assert_eq!(
        entries, reasons,
        "every banned path must carry the reason a reader gets when they trip it"
    );
}

#[test]
fn every_spawn_site_states_what_the_task_serves() {
    let dir = crate_dir();
    let mut files = Vec::new();
    rust_files(&dir.join("src"), &mut files);
    rust_files(&dir.join("tests"), &mut files);
    files.sort();

    let needles = needles();
    let mut sites: Vec<String> = Vec::new();
    let mut bare: Vec<String> = Vec::new();

    for file in &files {
        let Ok(text) = fs::read_to_string(file) else {
            continue;
        };
        let lines: Vec<&str> = text.lines().collect();
        for (i, line) in lines.iter().enumerate() {
            if is_comment(line) || !needles.iter().any(|n| line.contains(n.as_str())) {
                continue;
            }
            let rel = file
                .strip_prefix(&dir)
                .unwrap_or(file)
                .display()
                .to_string();
            let at = format!("{rel}:{}", i + 1);
            sites.push(at.clone());
            let from = i.saturating_sub(ATTR_LOOKBACK);
            if !covered_by_reason(&lines[from..i]) {
                bare.push(at);
            }
        }
    }

    // Non-vacuous: the scan must reach the two serve pumps, which are the
    // real production call sites. A scan that finds nothing would otherwise
    // pass while enforcing nothing.
    let in_server = sites.iter().filter(|s| s.contains("server.rs")).count();
    assert!(
        in_server >= 2,
        "the scan reached {in_server} call sites in src/server.rs, expected the \
         plaintext and TLS serve pumps — the scan, not the code, is broken \
         (found overall: {sites:?})"
    );

    assert!(
        bare.is_empty(),
        "these tasks are detached without saying what they serve — add \
         #[expect(clippy::disallowed_methods, reason = \"…\")] above each, or \
         give the task an owner: {bare:?}"
    );
}
