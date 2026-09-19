//! A crate-local `clippy.toml` REPLACES the workspace root's — it does not
//! extend it. clippy resolves exactly one config per crate, the first found
//! walking up from that crate's manifest, so every setting the root declares
//! is silently dropped for a crate that ships its own file.
//!
//! Three crates ship one: `engenho/`, `engenho-kubelet/` and, since the
//! spawn fence (T2.6/T0.4), `engenho-controllers/`. Each says in a comment
//! "the root carries no settings today; if it ever gains some, copy them
//! here". A comment binds nothing: the root can gain a key and all three
//! crates lose it with no build output at all.
//!
//! This is that comment as a gate. It fails naming the key and the file the
//! moment the root declares something a crate-local file does not re-declare
//! — which is exactly what T0.4 does when it lands the workspace gating set.
//!
//! It also fails if any of the four files contains a line the scanner cannot
//! classify, rather than under-reporting a key it failed to see.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// What a scan of one clippy.toml produced.
///
/// There is no arm that means "no keys found" for a file the scanner did not
/// understand: an unreadable line is `Unclassifiable`, never an empty key set.
#[derive(Debug, PartialEq, Eq)]
enum Scan {
    /// The top-level keys the file declares, in sorted order.
    Keys(BTreeSet<String>),
    /// A line at top level that is neither blank, a comment, a `[section]`
    /// header nor a `key = …` binding. The scan reports it instead of
    /// guessing, because guessing here under-reports a shadowed key.
    Unclassifiable { line: usize, text: String },
}

/// Strip a `#` comment and report the net bracket depth change, ignoring
/// both inside double-quoted strings.
fn strip_comment(line: &str) -> (String, i32) {
    let mut out = String::new();
    let mut depth = 0i32;
    let mut in_string = false;
    let mut escaped = false;
    for c in line.chars() {
        if in_string {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            continue;
        }
        match c {
            '#' => break,
            '"' => {
                in_string = true;
                out.push(c);
            }
            '[' | '{' => {
                depth += 1;
                out.push(c);
            }
            ']' | '}' => {
                depth -= 1;
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    (out, depth)
}

/// The top-level keys a clippy.toml declares.
fn scan(source: &str) -> Scan {
    let mut keys = BTreeSet::new();
    let mut depth = 0i32;
    for (idx, raw) in source.lines().enumerate() {
        let (code, delta) = strip_comment(raw);
        let trimmed = code.trim();
        let was_top_level = depth == 0;
        depth += delta;
        if !was_top_level || trimmed.is_empty() {
            continue;
        }
        if let Some((lhs, _)) = trimmed.split_once('=') {
            let key = lhs.trim().trim_matches('"');
            if !key.is_empty()
                && key
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
            {
                keys.insert(key.to_owned());
                continue;
            }
        }
        // A `[section]` header opened and closed on one line, with nothing
        // else on it: TOML-legal, declares no key of its own.
        if trimmed.starts_with('[') && trimmed.ends_with(']') && delta == 0 {
            continue;
        }
        return Scan::Unclassifiable {
            line: idx + 1,
            text: trimmed.to_owned(),
        };
    }
    Scan::Keys(keys)
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("engenho-controllers sits one level under the workspace root")
        .to_path_buf()
}

fn keys_of(path: &Path) -> BTreeSet<String> {
    let source =
        std::fs::read_to_string(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    match scan(&source) {
        Scan::Keys(keys) => keys,
        Scan::Unclassifiable { line, text } => panic!(
            "{}:{line}: this scanner cannot classify `{text}`, so it cannot promise it saw \
             every top-level key in this file. Teach `scan` this shape before trusting the \
             shadowing check below.",
            path.display()
        ),
    }
}

/// Every crate that ships its own clippy.toml, relative to the workspace root.
const CRATE_LOCAL: [&str; 3] = [
    "engenho/clippy.toml",
    "engenho-kubelet/clippy.toml",
    "engenho-controllers/clippy.toml",
];

#[test]
fn no_crate_local_clippy_toml_silently_drops_a_root_setting() {
    let root = workspace_root();
    let root_keys = keys_of(&root.join("clippy.toml"));

    let mut shadowed: Vec<String> = Vec::new();
    for rel in CRATE_LOCAL {
        let path = root.join(rel);
        assert!(
            path.exists(),
            "{rel} is named in CRATE_LOCAL but is not on disk; a crate-local clippy.toml was \
             deleted or moved without updating this list, and this check now covers less than \
             it claims"
        );
        let local = keys_of(&path);
        for key in root_keys.difference(&local) {
            shadowed.push(format!("{rel} does not re-declare root key `{key}`"));
        }
    }

    assert!(
        shadowed.is_empty(),
        "a crate-local clippy.toml replaces the root config rather than extending it, so each \
         of these crates is running WITHOUT a setting the workspace root declares:\n  {}\n\
         Copy the key into that file (T0.4 says to declare the gating set in every clippy.toml), \
         or delete the crate-local file if the root's set now covers it.",
        shadowed.join("\n  ")
    );
}

#[test]
fn the_spawn_fence_is_declared_where_this_crate_reads_it() {
    let path = workspace_root().join("engenho-controllers/clippy.toml");
    assert!(
        keys_of(&path).contains("disallowed-methods"),
        "engenho-controllers/clippy.toml is what clippy reads for this crate; without a \
         `disallowed-methods` key the spawn fence is not configured, and the `#[expect]` on \
         ControllerRuntime::spawn silently becomes an unfulfilled expectation instead of a gate"
    );
}

// ── the scanner itself ────────────────────────────────────────────────────
// The two checks above are vacuous while the root declares nothing, so the
// property they rely on is proven here against inputs that do declare things.

#[test]
fn a_root_key_a_crate_local_file_lacks_is_reported() {
    let root = scan("disallowed-methods = []\ndisallowed-macros = []\n");
    let local = scan("disallowed-methods = []\n");
    let (Scan::Keys(root), Scan::Keys(local)) = (root, local) else {
        panic!("both inputs are plain key bindings")
    };
    let missing: Vec<&String> = root.difference(&local).collect();
    assert_eq!(missing, vec!["disallowed-macros"]);
}

#[test]
fn a_comments_only_file_declares_no_keys() {
    assert_eq!(
        scan("# disallowed-methods = [\"tokio::spawn\"]\n\n#   still a comment\n"),
        Scan::Keys(BTreeSet::new())
    );
}

#[test]
fn a_key_inside_a_multi_line_array_is_not_a_top_level_key() {
    let toml = "disallowed-methods = [\n  { path = \"tokio::spawn\", reason = \"no\" },\n]\n";
    let Scan::Keys(keys) = scan(toml) else {
        panic!("this is a well-formed array binding")
    };
    assert_eq!(
        keys.into_iter().collect::<Vec<_>>(),
        vec!["disallowed-methods".to_owned()],
        "`path` and `reason` are array-element fields, not settings the root could shadow"
    );
}

#[test]
fn a_hash_inside_a_string_does_not_start_a_comment() {
    let Scan::Keys(keys) = scan("msg = \"a # inside a string\"\nother = 1\n") else {
        panic!("both lines are key bindings")
    };
    assert_eq!(keys.len(), 2, "the `#` must not have truncated the file");
}

#[test]
fn an_unreadable_line_refuses_instead_of_reporting_an_empty_key_set() {
    assert_eq!(
        scan("disallowed-methods = []\nthis is not toml\n"),
        Scan::Unclassifiable {
            line: 2,
            text: "this is not toml".to_owned()
        }
    );
}
