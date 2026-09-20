//! The vendored OpenAPI v3 documents are parsed in ONE place, and every
//! crate that still parses them for itself is named here rather than
//! discovered later.
//!
//! ## Why this test exists at all
//!
//! `engenho_types::openapi_v3::INDEX` is the lowered form: components by
//! name, roots by `(group, version, kind)`, `$ref` resolution with a hop
//! budget. It is `pub`, and it is built once per process, so no crate has to
//! parse a document for want of a shared answer.
//!
//! Nothing in the type system says so. A second crate can call
//! `serde_json::from_str` on `openapi_v3::SERVED`, compile, pass its own
//! suite, and say nothing — and then there are two readings of what `$ref`
//! means, two ideas of which component is a kind's root, and megabytes of
//! JSON parsed twice. The two readings drift apart in silence, because each
//! one's tests only ever exercise itself. That is the failure worth gating,
//! so this file reads the workspace off disk and counts the parsers.
//!
//! ## What it asserts, and what it deliberately does not
//!
//! Asserted: every `*/src/**/*.rs` outside `engenho-types` that both names
//! `openapi_v3` and parses JSON is a file this test names in
//! [`KNOWN_OUTSTANDING_PARSERS`].
//!
//! The ledger is SUBSET, not equality, and that direction is the point: a
//! parser leaving the list is the debt being paid and stays green, so the
//! lane that finally deletes one does not break this crate's suite. A
//! parser ARRIVING without a ledger row is the regression, and it is red.
//!
//! Not asserted: that the ledger is empty. It is not, today. Moving
//! `engenho-store` and `engenho-apiserver` onto `INDEX` is a change to
//! crates this lane does not own; writing "exactly one parser, no
//! exceptions" here would pin a fact that is not true yet, which is a worse
//! test than one that says plainly how much debt is outstanding.
//!
//! Also not asserted: that an outstanding parser carries a marker at its
//! own site. Adding one means editing those crates, which is the same
//! boundary. The ledger below is the whole record for now.
//!
//! ## Tier
//!
//! A gate, not a type. Rust has no way to say "no other crate parses these
//! bytes", so this is a test that reads source text: it catches a second
//! parser, it does not make one unrepresentable. The matcher is therefore
//! proven on its own inputs at the bottom of this file — a check that had
//! quietly stopped matching would pass forever while parsers multiplied.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

/// The crate that owns the parse. Its `src/` is not scanned: `openapi_v3.rs`
/// is where `serde_json::from_str` over a vendored body is supposed to be.
const OWNER: &str = "engenho-types";

/// Files that still parse a vendored document for themselves, waiting on a
/// lane that owns the crate they live in.
///
/// - `engenho-store/src/patch_apply.rs` re-parses a whole group document on
///   every strategic-merge cache miss, to find a kind's root component and
///   walk `$ref`s to a field's `x-kubernetes-*` extensions. `INDEX.root` and
///   `INDEX.deref` answer both, and the per-miss parse goes with them.
/// - `engenho-apiserver/src/field_validation/schema.rs` parses all of
///   `SERVED` again to lower its validation shapes. It can lower from
///   `INDEX.component` instead.
///
/// Subset semantics: shrinking this list is green, growing it is a decision
/// someone has to write down here.
const KNOWN_OUTSTANDING_PARSERS: [&str; 2] = [
    "engenho-store/src/patch_apply.rs",
    "engenho-apiserver/src/field_validation/schema.rs",
];

/// Naming the module is how a file reaches the vendored bytes, whether it
/// spells the item `SERVED`, `document_for`, or imports them.
const DOCUMENT_MARKER: &str = "openapi_v3";

/// Turning those bytes into a `Value` is the duplicated act itself. Both
/// spellings are matched because `serde_json::from_str(x)` and
/// `from_str::<Value>(x)` are the same parse wearing different syntax.
const PARSE_MARKERS: [&str; 2] = ["serde_json::from_str", "from_str::<"];

// ── the matcher ───────────────────────────────────────────────────────────

/// Replace every comment and string literal with spaces, keeping newlines so
/// line numbers survive.
///
/// This is what stops a doc comment that *describes* parsing `openapi_v3`
/// from reading as a parse of it — the two crates below will grow exactly
/// such comments when they migrate.
///
/// Char literals are deliberately left alone. A `'` is a lifetime far more
/// often than a literal in this workspace, and blanking to the next `'`
/// would erase real code; a one-char literal cannot contain either marker
/// anyway, so leaving it in costs nothing.
fn code_only(src: &str) -> String {
    /// A blanked byte, with newlines kept.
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
                    out.extend_from_slice(b"  ");
                    i += 2;
                    continue;
                }
                if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    out.extend_from_slice(b"  ");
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
        // `r"…"`, `r#"…"#`, `r##"…"##`, and the `b`-prefixed forms.
        if let Some(hashes) = raw_string_hashes(b, i) {
            while i < b.len() && b[i] != b'"' {
                blank(&mut out, b[i]);
                i += 1;
            }
            blank(&mut out, b[i]);
            i += 1;
            while i < b.len() {
                if b[i] == b'"' && (1..=hashes).all(|k| b.get(i + k) == Some(&b'#')) {
                    out.extend(std::iter::repeat_n(b' ', hashes + 1));
                    i += hashes + 1;
                    break;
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
        out.push(b[i]);
        i += 1;
    }

    String::from_utf8(out).expect("blanking replaces whole byte ranges, so this stays UTF-8")
}

/// A raw string literal starting at `i`: `r"`, `r#"`, `br##"`, … Returns the
/// hash count, which is what its terminator has to match.
fn raw_string_hashes(b: &[u8], i: usize) -> Option<usize> {
    if i > 0 && (b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_') {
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
    (b.get(j) == Some(&b'"')).then_some(hashes)
}

/// Does this source both reach the vendored documents and parse JSON?
fn parses_a_vendored_document(src: &str) -> bool {
    let code = code_only(src);
    code.contains(DOCUMENT_MARKER) && PARSE_MARKERS.iter().any(|m| code.contains(m))
}

// ── the scan ──────────────────────────────────────────────────────────────

/// Which files parse a vendored document, and how much of the workspace the
/// scan actually read.
///
/// `files_read` is the denominator. A file list is only as good as the set
/// of files it came from, and zero files read would otherwise look exactly
/// like zero parsers found.
#[derive(Debug)]
struct Scan {
    /// Paths relative to the workspace root, sorted.
    parsers: Vec<String>,
    files_read: usize,
    crates_read: usize,
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("engenho-types sits one level under the workspace root")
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

/// Every `*/src/**/*.rs` under the workspace root except the owner's.
///
/// Crates are found by walking the root for directories that have a `src/`,
/// so a crate added to the workspace is covered without anyone remembering
/// to add it here.
fn scan_workspace(root: &Path) -> Scan {
    let mut crates: Vec<PathBuf> = fs::read_dir(root)
        .expect("workspace root")
        .map(|e| e.expect("dir entry").path())
        .filter(|dir| dir.file_name().is_some_and(|n| n != OWNER))
        .map(|dir| dir.join("src"))
        .filter(|src| src.is_dir())
        .collect();
    crates.sort();

    let mut parsers = Vec::new();
    let mut files_read = 0usize;
    for src in &crates {
        let mut files = Vec::new();
        rust_sources(src, &mut files);
        for file in files {
            let text = fs::read_to_string(&file)
                .unwrap_or_else(|e| panic!("read {}: {e}", file.display()));
            files_read += 1;
            if parses_a_vendored_document(&text) {
                parsers.push(
                    file.strip_prefix(root)
                        .expect("under the root")
                        .to_string_lossy()
                        .replace('\\', "/"),
                );
            }
        }
    }
    parsers.sort();
    Scan {
        parsers,
        files_read,
        crates_read: crates.len(),
    }
}

// ── the gate ──────────────────────────────────────────────────────────────

#[test]
fn no_crate_parses_a_vendored_document_outside_the_outstanding_ledger() {
    let scan = scan_workspace(&workspace_root());

    // Positive control on the denominator. Every assertion here is about
    // the files the scan read, so an under-read scan reports a clean
    // workspace when it simply never looked.
    assert!(
        scan.crates_read > 10 && scan.files_read > 100,
        "this scan read {} files across {} crates, which is not a plausible \
         view of the engenho workspace",
        scan.files_read,
        scan.crates_read
    );

    let ledger: BTreeSet<&str> = KNOWN_OUTSTANDING_PARSERS.into_iter().collect();
    let unledgered: Vec<&String> = scan
        .parsers
        .iter()
        .filter(|path| !ledger.contains(path.as_str()))
        .collect();

    assert!(
        unledgered.is_empty(),
        "these parse a vendored OpenAPI v3 document for themselves rather \
         than reading `engenho_types::openapi_v3::INDEX`:\n  {}\n\
         A second parse is a second answer to what `$ref` resolves to and \
         which component is a kind's root, and the two drift apart in \
         silence because each one's tests only exercise itself — on top of \
         re-parsing megabytes of attested JSON that are already lowered. \
         Use `INDEX.root` / `INDEX.component` / `INDEX.deref`; it is `pub` \
         and process-wide precisely so that this is a `use` line. If the \
         parse genuinely cannot go yet, add the file to \
         KNOWN_OUTSTANDING_PARSERS in this test with the reason, so the \
         debt is counted instead of invisible.",
        unledgered
            .iter()
            .map(|p| p.as_str())
            .collect::<Vec<_>>()
            .join("\n  ")
    );
}

// ── the matcher itself ────────────────────────────────────────────────────
// The gate above is a text match, and a text match that quietly stopped
// matching would stay green while parsers multiplied. These prove it still
// sees a parse, and still declines the things that merely look like one.

#[test]
fn a_parse_of_the_served_table_is_seen() {
    let src = "for doc in engenho_types::openapi_v3::SERVED {\n\
               match serde_json::from_str::<Value>(doc.body) { _ => () }\n}\n";
    assert!(parses_a_vendored_document(src));
}

#[test]
fn a_parse_of_one_group_document_is_seen() {
    let src = "let body = engenho_types::openapi_v3::document_for(g, v)?;\n\
               let doc: Value = serde_json::from_str(body).ok()?;\n";
    assert!(parses_a_vendored_document(src));
}

#[test]
fn an_imported_spelling_is_seen_too() {
    let src = "use engenho_types::openapi_v3::SERVED;\n\
               use serde_json::from_str;\n\
               let d: Value = from_str::<Value>(SERVED[0].body).unwrap();\n";
    assert!(
        parses_a_vendored_document(src),
        "importing the item rather than spelling the path must not hide the \
         parse — the module name is still there"
    );
}

#[test]
fn serving_a_document_verbatim_is_not_a_parse() {
    // `engenho-apiserver/src/router.rs` hands the bytes to the client
    // untouched. That is the ONE right use of `document_for`, and a gate
    // that flagged it would teach people to ignore this test.
    let src = "match engenho_types::openapi_v3::document_for(group, version) {\n\
               Some(body) => Ok(body.into_response()),\n\
               None => Err(ApiError::NotFound),\n}\n";
    assert!(!parses_a_vendored_document(src));
}

#[test]
fn parsing_something_that_is_not_a_vendored_document_is_not_it() {
    let src = "let patch: Value = serde_json::from_str(&body)?;\n";
    assert!(!parses_a_vendored_document(src));
}

#[test]
fn a_doc_comment_describing_the_old_parse_is_not_a_parse() {
    let src = "//! This used to `serde_json::from_str` an `openapi_v3` document.\n\
               /// See [`openapi_v3::INDEX`] — no `serde_json::from_str` here.\n\
               /* openapi_v3 serde_json::from_str /* nested */ still a comment */\n\
               fn f() {}\n";
    assert!(
        !parses_a_vendored_document(src),
        "the crates on the ledger will grow exactly this comment when they \
         migrate, and it must not keep them on the ledger forever"
    );
}

#[test]
fn a_string_literal_naming_the_shape_is_not_a_parse() {
    let src = "const A: &str = \"openapi_v3\";\n\
               const B: &str = r#\"serde_json::from_str\"#;\n\
               const C: &str = r##\"openapi_v3 serde_json::from_str\"##;\n";
    assert!(!parses_a_vendored_document(src));
}

#[test]
fn a_lifetime_does_not_swallow_the_code_after_it() {
    let src = "fn f<'a>(x: &'a str) -> &'a str { x }\n\
               let d: Value = serde_json::from_str(openapi_v3::SERVED[0].body).unwrap();\n";
    assert!(
        parses_a_vendored_document(src),
        "a `'` opening a lifetime must not be read as an unterminated \
         literal — blanking to the next `'` would erase the parse below it"
    );
}
