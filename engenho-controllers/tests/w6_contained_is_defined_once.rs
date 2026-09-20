//! `contained` is defined in ONE place in this workspace, and any copy that
//! outlives that promise is named here rather than discovered later (W6).
//!
//! ## Why this test exists at all
//!
//! `tests/w6_contained_is_exported.rs` pins the other half: `contained` is
//! reachable from outside this crate, so a second crate never has to copy it
//! for want of visibility. That is a type — narrow the export and this
//! crate's own test suite stops compiling.
//!
//! It cannot see a copy, though. Nothing inside `engenho-controllers` can:
//! a duplicate body in another crate compiles, passes its own tests, and
//! says nothing. That is the failure mode worth gating, because the two
//! bodies answer "is a panic on a LATER poll caught" independently and drift
//! apart silently — each copy's tests only ever exercise its own.
//!
//! So this file reads the workspace off disk and counts the definitions.
//!
//! ## What it asserts, and what it deliberately does not
//!
//! Asserted: `contained` is defined exactly once under
//! `engenho-controllers/src/contain.rs`, and every OTHER definition in any
//! crate's `src/` is one this file names in `KNOWN_OUTSTANDING_COPIES` and
//! that carries the `pending-dedup: contained` marker at its site.
//!
//! The ledger is SUBSET, not equality, and that direction is the whole
//! point: a copy leaving the list is the debt being paid and stays green,
//! so the lane that finally deletes one does not break this crate's suite.
//! A copy ARRIVING without a ledger row is the regression, and it is red.
//!
//! Not asserted: that the ledger is empty. It is not, today —
//! `engenho-runtime/src/rebind.rs` still carries the copy, and deleting it
//! belongs to a lane that owns `engenho-runtime/`. Writing "exactly one,
//! no exceptions" here would pin a fact that is not true yet, which is a
//! worse test than one that says plainly how much debt is outstanding.
//!
//! ## Tier
//!
//! A gate, not a type. Rust has no way to say "this function has no twin",
//! so this is a test that reads source text — it catches a copy, it does not
//! make one unrepresentable. The scanner is therefore proven on its own
//! inputs at the bottom of this file: a check that silently matched nothing
//! would pass forever while copies multiplied.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

/// The one home `contained` is allowed to have, relative to the workspace
/// root.
const CANONICAL: &str = "engenho-controllers/src/contain.rs";

/// Copies of `contained` that are known, marked, and waiting on a lane that
/// owns the crate they live in.
///
/// `engenho-runtime/src/rebind.rs` copied the body line for line back when
/// `contain::contained` was `pub(crate)` and could not be imported. The
/// export half of that is now done; deleting the copy is the rest, and it
/// is a one-line `use` when the runtime lane takes it.
///
/// Subset semantics: shrinking this list is green, growing it is a decision
/// someone has to write down here.
const KNOWN_OUTSTANDING_COPIES: [&str; 1] = ["engenho-runtime/src/rebind.rs"];

/// The marker an outstanding copy must carry at its site, so a reader who
/// lands on the body learns it is debt without having to find this file.
const MARKER: &str = "pending-dedup: contained";

// ── the scanner ───────────────────────────────────────────────────────────

fn is_word(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// A raw string literal starting at `i`: `r"`, `r#"`, `br##"`, … Returns the
/// hash count, which is what its terminator has to match.
fn raw_string_hashes(b: &[u8], i: usize) -> Option<usize> {
    if i > 0 && is_word(b[i - 1]) {
        return None;
    }
    let mut j = i;
    if b.get(j) == Some(&b'b') {
        j += 1;
    }
    if b.get(j) != Some(&b'r') {
        return None;
    }
    j += 1;
    let mut hashes = 0usize;
    while b.get(j) == Some(&b'#') {
        hashes += 1;
        j += 1;
    }
    if b.get(j) == Some(&b'"') {
        Some(hashes)
    } else {
        None
    }
}

/// Replace every comment and string/char literal with spaces, keeping every
/// newline so line numbers still line up.
///
/// This is what stops a doc comment that *mentions* `fn contained` — this
/// file's own prose, for one — from reading as a definition of it.
///
/// Ambiguity is resolved toward keeping code rather than blanking it: a `'`
/// that is not plainly a one-char literal is treated as a lifetime tick and
/// copied through. Blanking too much would hide a real copy, which is the
/// direction that makes this gate lie.
fn code_only(src: &str) -> String {
    /// A blanked byte, with newlines kept so line numbers survive.
    fn blank(out: &mut Vec<u8>, byte: u8) {
        out.push(if byte == b'\n' { b'\n' } else { b' ' });
    }

    let b = src.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(b.len());
    let mut i = 0usize;

    while i < b.len() {
        // `// …` to end of line.
        if b[i] == b'/' && b.get(i + 1) == Some(&b'/') {
            while i < b.len() && b[i] != b'\n' {
                blank(&mut out, b[i]);
                i += 1;
            }
            continue;
        }
        // `/* … */`, which nests in Rust.
        if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
            let mut depth = 0usize;
            while i < b.len() {
                if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    out.push(b' ');
                    out.push(b' ');
                    i += 2;
                    continue;
                }
                if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    out.push(b' ');
                    out.push(b' ');
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                    continue;
                }
                blank(&mut out, b[i]);
                i += 1;
            }
            continue;
        }
        // `r"…"`, `r#"…"#`, `br##"…"##`.
        if let Some(hashes) = raw_string_hashes(b, i) {
            while i < b.len() && b[i] != b'"' {
                blank(&mut out, b[i]);
                i += 1;
            }
            blank(&mut out, b[i]);
            i += 1;
            while i < b.len() {
                if b[i] == b'"' {
                    let closed = (1..=hashes).all(|k| b.get(i + k) == Some(&b'#'));
                    if closed {
                        out.extend(std::iter::repeat_n(b' ', hashes + 1));
                        i += hashes + 1;
                        break;
                    }
                }
                blank(&mut out, b[i]);
                i += 1;
            }
            continue;
        }
        // `"…"`, with escapes.
        if b[i] == b'"' {
            blank(&mut out, b[i]);
            i += 1;
            while i < b.len() {
                if b[i] == b'\\' {
                    blank(&mut out, b[i]);
                    if i + 1 < b.len() {
                        blank(&mut out, b[i + 1]);
                    }
                    i += 2;
                    continue;
                }
                let done = b[i] == b'"';
                blank(&mut out, b[i]);
                i += 1;
                if done {
                    break;
                }
            }
            continue;
        }
        // `'x'` / `'\n'` only. Anything else beginning with `'` is a
        // lifetime, and is copied through.
        if b[i] == b'\'' {
            let literal = if b.get(i + 1) == Some(&b'\\') {
                (2..8).find(|&k| b.get(i + k) == Some(&b'\''))
            } else {
                (b.get(i + 2) == Some(&b'\'')).then_some(2)
            };
            if let Some(end) = literal {
                for k in 0..=end {
                    blank(&mut out, b[i + k]);
                }
                i += end + 1;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }

    String::from_utf8(out).expect("blanking replaces whole byte ranges, so this stays UTF-8")
}

/// The 1-based lines on which this source DEFINES `contained` — that is,
/// where the token `fn` is immediately followed by the token `contained`.
///
/// Token adjacency, not a text match, is what separates a definition from
/// `contained(fut).await`, from `engenho_controllers::contained`, and from
/// `let contained = …`; and it holds across whatever whitespace or line
/// break a formatter puts between `fn` and the name.
fn definition_lines(src: &str) -> Vec<usize> {
    let code = code_only(src);
    let b = code.as_bytes();
    let mut lines = Vec::new();
    let mut line = 1usize;
    let mut after_fn = false;
    let mut i = 0usize;

    while i < b.len() {
        if b[i] == b'\n' {
            line += 1;
            i += 1;
            continue;
        }
        if is_word(b[i]) {
            let start = i;
            while i < b.len() && is_word(b[i]) {
                i += 1;
            }
            let token = &code[start..i];
            if after_fn && token == "contained" {
                lines.push(line);
            }
            after_fn = token == "fn";
            continue;
        }
        i += 1;
    }
    lines
}

/// Where the workspace defines `contained`, and how much of the workspace
/// the scan actually read.
///
/// `files_read` is the denominator. A site list is only as good as the set
/// of files it came from, and zero files read would otherwise look exactly
/// like zero copies found.
#[derive(Debug)]
struct Sites {
    /// `(path relative to the workspace root, 1-based line)`, sorted.
    at: Vec<(String, usize)>,
    files_read: usize,
    crates_read: usize,
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("engenho-controllers sits one level under the workspace root")
        .to_path_buf()
}

fn rust_sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read {}: {e}", dir.display()))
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

/// Every `*/src/**/*.rs` under the workspace root, scanned for definitions.
///
/// Crates are found by walking the root for directories that have a `src/`,
/// the same way `tests/reason_emitters.rs` and `tests/node_lease_reads.rs`
/// find them, so a crate added to the workspace is covered without anyone
/// remembering to add it here.
fn scan_workspace(root: &Path) -> Sites {
    let mut crates: Vec<PathBuf> = fs::read_dir(root)
        .expect("workspace root")
        .map(|e| e.expect("dir entry").path().join("src"))
        .filter(|src| src.is_dir())
        .collect();
    crates.sort();

    let mut at = Vec::new();
    let mut files_read = 0usize;
    for src in &crates {
        let mut files = Vec::new();
        rust_sources(src, &mut files);
        for file in files {
            let text = fs::read_to_string(&file)
                .unwrap_or_else(|e| panic!("read {}: {e}", file.display()));
            files_read += 1;
            let rel = file
                .strip_prefix(root)
                .expect("under the root")
                .to_string_lossy()
                .replace('\\', "/");
            for line in definition_lines(&text) {
                at.push((rel.clone(), line));
            }
        }
    }
    at.sort();
    Sites {
        at,
        files_read,
        crates_read: crates.len(),
    }
}

// ── the gate ──────────────────────────────────────────────────────────────

#[test]
fn contained_is_defined_once_and_only_in_contain_rs() {
    let sites = scan_workspace(&workspace_root());

    // Positive control. Every assertion below is about what the scan found,
    // so a scan that read nothing, or that read the workspace and matched
    // nothing, must fail loudly here rather than report a clean workspace.
    assert!(
        sites.crates_read > 10 && sites.files_read > 100,
        "this scan read {} files across {} crates, which is not a plausible \
         view of the engenho workspace. Every check in this file is a claim \
         about the files it read, so an under-read scan reports `contained` \
         as un-copied when it simply never looked.",
        sites.files_read,
        sites.crates_read
    );

    let canonical: Vec<usize> = sites
        .at
        .iter()
        .filter(|(path, _)| path == CANONICAL)
        .map(|(_, line)| *line)
        .collect();
    assert_eq!(
        canonical.len(),
        1,
        "{CANONICAL} must define `contained` exactly once; the scan found it \
         on lines {canonical:?}. If the definition moved, move {CANONICAL} \
         with it — and if the scan found none at all, the matcher below is \
         broken and every other check in this file is vacuous."
    );
}

#[test]
fn no_copy_of_contained_exists_outside_the_outstanding_ledger() {
    let sites = scan_workspace(&workspace_root());
    let ledger: BTreeSet<&str> = KNOWN_OUTSTANDING_COPIES.into_iter().collect();

    let unledgered: Vec<String> = sites
        .at
        .iter()
        .filter(|(path, _)| path != CANONICAL && !ledger.contains(path.as_str()))
        .map(|(path, line)| format!("{path}:{line}"))
        .collect();

    assert!(
        unledgered.is_empty(),
        "these define their own `contained` rather than importing \
         `engenho_controllers::contained`:\n  {}\n\
         A second body is a second answer to \"is a panic on a LATER poll \
         caught\", and the two drift apart in silence because each one's \
         tests only exercise itself. Import the one in {CANONICAL} — it is \
         `pub` precisely so that this is a `use` line — or, if the copy \
         genuinely cannot go yet, add it to KNOWN_OUTSTANDING_COPIES in this \
         file with the marker `{MARKER}` at its site, so the debt is counted \
         instead of invisible.",
        unledgered.join("\n  ")
    );
}

#[test]
fn an_outstanding_copy_says_at_its_own_site_that_it_is_debt() {
    let root = workspace_root();
    let sites = scan_workspace(&root);

    for rel in KNOWN_OUTSTANDING_COPIES {
        // Subset semantics: a ledger row whose copy is already gone is the
        // debt paid, and is not a failure. Only a copy that is still there
        // has to carry its marker.
        if !sites.at.iter().any(|(path, _)| path == rel) {
            continue;
        }
        let text = fs::read_to_string(root.join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}"));
        assert!(
            text.contains(MARKER),
            "{rel} still defines its own `contained` but no longer says \
             `{MARKER}` at the site. The marker is how a reader who lands on \
             that body learns it is a scheduled deletion rather than the real \
             implementation; without it the copy reads as load-bearing."
        );
    }
}

// ── the scanner itself ────────────────────────────────────────────────────
// The gate above is a text match, and a text match that quietly stopped
// matching would stay green while copies multiplied. These prove it still
// sees a definition, and still declines the things that merely look like
// one.

#[test]
fn a_copy_of_the_signature_is_seen() {
    let src = "pub async fn contained<F: Future>(fut: F) -> Result<F::Output, PanicMessage> {\n}\n";
    assert_eq!(definition_lines(src), vec![1]);
}

#[test]
fn a_private_copy_is_seen_too() {
    let src = "use std::future::Future;\n\nasync fn contained<F>(f: F) {}\n";
    assert_eq!(
        definition_lines(src),
        vec![3],
        "the copy this gate exists for is private to its crate"
    );
}

#[test]
fn a_definition_split_across_lines_is_still_seen() {
    let src = "pub async fn\n    contained<F: Future>(fut: F) {}\n";
    assert_eq!(
        definition_lines(src),
        vec![2],
        "`fn` and the name are adjacent TOKENS; whatever whitespace or line \
         break a formatter puts between them must not hide a copy"
    );
}

#[test]
fn a_call_site_is_not_a_definition() {
    let src = "let out = contained(fut).await?;\nengenho_controllers::contained(f);\n";
    assert_eq!(definition_lines(src), Vec::<usize>::new());
}

#[test]
fn a_doc_comment_naming_the_function_is_not_a_definition() {
    let src = "/// See [`contained`]; do not write `async fn contained` twice.\n\
               //! pending-dedup: async fn contained\n\
               // async fn contained\n";
    assert_eq!(
        definition_lines(src),
        Vec::<usize>::new(),
        "this file's own prose names the shape it is looking for"
    );
}

#[test]
fn a_block_comment_naming_the_function_is_not_a_definition() {
    let src = "/* async fn contained /* nested */ still a comment */\nfn other() {}\n";
    assert_eq!(definition_lines(src), Vec::<usize>::new());
}

#[test]
fn a_string_literal_naming_the_function_is_not_a_definition() {
    let src = "const NEEDLE: &str = \"async fn contained\";\n\
               const RAW: &str = r#\"async fn contained\"#;\n";
    assert_eq!(definition_lines(src), Vec::<usize>::new());
}

#[test]
fn a_lifetime_does_not_swallow_the_code_after_it() {
    let src = "fn f<'a>(x: &'a str) -> &'a str { x }\nasync fn contained<F>(f: F) {}\n";
    assert_eq!(
        definition_lines(src),
        vec![2],
        "a `'` that opens a lifetime must not be read as an unterminated char \
         literal — blanking to the next `'` would erase the copy below it"
    );
}

#[test]
fn a_name_that_merely_starts_with_contained_is_not_it() {
    let src = "fn contained_ticks() {}\nfn uncontained() {}\n";
    assert_eq!(definition_lines(src), Vec::<usize>::new());
}
