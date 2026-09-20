//! T0.4 / T2.7 — every task this crate starts says what ends it.
//!
//! T0.4 bans every way to spawn a task or thread so that the tasks a process
//! runs are a CATALOG rather than whatever the code happened to call. This
//! crate starts two tasks that are deliberately NOT supervised children —
//! they are pumps scoped to one client request — plus one in its own test
//! harness. The ban is what forces each of them to state its scope at the
//! call site instead of being indistinguishable from a leak.
//!
//! | behaviour | pinned by | tier |
//! |---|---|---|
//! | a spawn with no stated reason does not compile clean | `clippy.toml`'s `disallowed-methods` + `#[expect(…, reason = …)]` | ci-gate (clippy) |
//! | every spawn in `src/` states which scope ends it, from a closed list | `every_spawn_states_the_scope_that_ends_it` | test gate over the source |
//! | the scanner behind that gate sees spawns, and only real ones | `the_spawn_scanner_flags_*` | test |
//! | the clippy leg cannot be dropped without the test noticing | `the_ban_lists_every_spawn_path` | test gate over `clippy.toml` |
//!
//! What is only CAUGHT, not impossible: a spawn is still a plain function
//! call, so nothing in the type system stops one being written. Two
//! independent gates catch it — clippy's ban (which fires on the call) and
//! the scan below (which fires on the missing reason, without needing clippy
//! to run) — and the `#[expect]` spelling means deleting the ban turns all
//! three sites into `unfulfilled_lint_expectations` rather than silently
//! un-gating the crate. Classifying a genuinely unbounded task as a
//! request-scoped pump is still possible; that part is review.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

// =================================================================
// The catalog: what ends a task this crate starts
// =================================================================

/// What ends a task started outside engenho's supervised `Child` catalog.
///
/// ★ There is deliberately no arm for "the life of the process". A task that
/// outlives every request IS a supervised child and belongs in that catalog
/// (T0.4), not behind an exception here — so a spawn whose stated reason
/// claims no bound has no arm to be classified under, and the gate below
/// fails until it either gains a bound or moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Ends {
    /// One watch id, on a multiplexed watch stream. Ended by a client cancel
    /// (abort-then-await) or by the stream's hang-up.
    WatchId,
    /// One gRPC watch stream. Ended when the client hangs up and the response
    /// channel closes.
    GrpcStream,
    /// One test, standing in for a task the harness cannot get otherwise.
    TestHarness,
}

impl Ends {
    /// Every arm, so the check below can prove none has gone unused.
    const ALL: &'static [Ends] = &[Ends::WatchId, Ends::GrpcStream, Ends::TestHarness];

    /// The prefix a site's stated reason must open with to be classified as
    /// this scope. The prose after it is free, and is where the site says how
    /// that scope is actually enforced.
    fn prefix(self) -> &'static str {
        match self {
            Ends::WatchId => "request-scoped pump: lives for one watch id",
            Ends::GrpcStream => "request-scoped pump: lives for one gRPC watch stream",
            Ends::TestHarness => "test-scoped pump:",
        }
    }

    /// The scope a reason claims, if it claims one this list knows.
    fn of(reason: &str) -> Option<Ends> {
        Ends::ALL
            .iter()
            .copied()
            .find(|e| reason.starts_with(e.prefix()))
    }
}

/// The spawn paths `clippy.toml` must ban — T0.4's gating set, in the
/// spellings clippy resolves.
const BANNED_PATHS: &[&str] = &[
    "tokio::spawn",
    "tokio::task::spawn",
    "tokio::task::spawn_blocking",
    "tokio::task::spawn_local",
    "tokio::task::JoinSet::spawn",
    "tokio::runtime::Handle::spawn",
    "std::thread::spawn",
];

/// How those paths are spelled in source. The scan is over text, so it looks
/// for call spellings rather than resolved paths; `.spawn(` covers the
/// method-call forms (`JoinSet`, `Handle`) and deliberately over-reaches to
/// any `spawn` method, which only ever makes the gate stricter.
const SPAWN_SPELLINGS: &[&str] = &[
    "tokio::spawn(",
    "task::spawn(",
    "spawn_blocking(",
    "spawn_local(",
    "thread::spawn(",
    ".spawn(",
];

// =================================================================
// The scan
// =================================================================

/// A spawn call site and the reason stated on it, if any.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Site {
    /// 1-based line in the scanned text.
    line: usize,
    /// The trimmed source line the spawn is on.
    text: String,
    /// The `reason = "…"` of an `#[expect(clippy::disallowed_methods, …)]`
    /// attached to the statement this spawn is part of.
    reason: Option<String>,
}

/// Where in a Rust source [`blanked`] currently is.
#[derive(Clone, Copy)]
enum St {
    Code,
    /// A `//` comment, to end of line.
    Line,
    /// A `/* */` comment, at this nesting depth.
    Block(u32),
    /// A string or char literal, ended by this delimiter.
    Quoted(char),
    /// A raw string with this many `#`.
    Raw(usize),
}

/// Replace every comment and string/char literal with spaces, keeping line
/// structure, so the line scan below cannot be fooled by a spawn written
/// inside prose or a fixture string.
fn blanked(src: &str) -> String {
    let b: Vec<char> = src.chars().collect();
    let mut out = String::with_capacity(src.len());
    let mut st = St::Code;
    let mut i = 0usize;
    let keep = |out: &mut String, c: char| out.push(if c == '\n' { '\n' } else { ' ' });
    while i < b.len() {
        let c = b[i];
        let next = b.get(i + 1).copied();
        match st {
            St::Code => {
                if c == '/' && next == Some('/') {
                    st = St::Line;
                    keep(&mut out, c);
                } else if c == '/' && next == Some('*') {
                    st = St::Block(1);
                    keep(&mut out, c);
                } else if c == 'r' && matches!(next, Some('"' | '#')) {
                    // A raw string, if the hashes are followed by a quote.
                    let mut h = 0usize;
                    while b.get(i + 1 + h) == Some(&'#') {
                        h += 1;
                    }
                    if b.get(i + 1 + h) == Some(&'"') {
                        st = St::Raw(h);
                        for _ in 0..=(1 + h) {
                            keep(&mut out, ' ');
                        }
                        i += 1 + h;
                    } else {
                        out.push(c);
                    }
                } else if c == '"' {
                    st = St::Quoted('"');
                    keep(&mut out, c);
                } else if c == '\''
                    && (next == Some('\\') || b.get(i + 2) == Some(&'\''))
                    && next != Some('\'')
                {
                    // A char literal (`'a'`, `'\n'`), not a lifetime (`'a`).
                    st = St::Quoted('\'');
                    keep(&mut out, c);
                } else {
                    out.push(c);
                }
            }
            St::Line => {
                if c == '\n' {
                    st = St::Code;
                }
                keep(&mut out, c);
            }
            St::Block(d) => {
                if c == '/' && next == Some('*') {
                    st = St::Block(d + 1);
                    keep(&mut out, c);
                    keep(&mut out, ' ');
                    i += 1;
                } else if c == '*' && next == Some('/') {
                    st = if d == 1 { St::Code } else { St::Block(d - 1) };
                    keep(&mut out, c);
                    keep(&mut out, ' ');
                    i += 1;
                } else {
                    keep(&mut out, c);
                }
            }
            St::Quoted(end) => {
                if c == '\\' {
                    keep(&mut out, c);
                    if let Some(n) = next {
                        keep(&mut out, n);
                        i += 1;
                    }
                } else {
                    if c == end {
                        st = St::Code;
                    }
                    keep(&mut out, c);
                }
            }
            St::Raw(h) => {
                if c == '"' && (0..h).all(|k| b.get(i + 1 + k) == Some(&'#')) {
                    st = St::Code;
                    for _ in 0..=h {
                        keep(&mut out, ' ');
                    }
                    i += h;
                } else {
                    keep(&mut out, c);
                }
            }
        }
        i += 1;
    }
    out
}

/// The stated reason attached to the statement `spawn_line` (0-based) is part
/// of, read from the ORIGINAL lines so the reason text survives blanking.
///
/// The walk upward crosses only continuation lines of the same statement: a
/// blank line, a finished statement (`;`), or a block boundary ends it, so an
/// `#[expect]` written above some other statement never blesses a spawn.
fn stated_reason(raw: &[&str], blank: &[&str], spawn_line: usize) -> Option<String> {
    let mut i = spawn_line;
    for _ in 0..12 {
        i = i.checked_sub(1)?;
        let t = blank[i].trim();
        if t.ends_with(")]") {
            // An attribute block: collect up to its opening `#[`.
            let mut j = i;
            while !raw[j].trim_start().starts_with("#[") {
                j = j.checked_sub(1)?;
            }
            let attr = raw[j..=i].join(" ");
            if !attr.contains("clippy::disallowed_methods") {
                return None;
            }
            let after = attr.split_once("reason")?.1;
            let open = after.find('"')? + 1;
            let close = open + after[open..].find('"')?;
            return Some(after[open..close].to_string());
        }
        if t.is_empty() || t.ends_with(';') || t.ends_with('{') || t.ends_with('}') {
            return None;
        }
    }
    None
}

/// Every spawn call site in `src`, with the reason stated on it.
fn spawn_sites(src: &str) -> Vec<Site> {
    let blanked_src = blanked(src);
    let raw: Vec<&str> = src.lines().collect();
    let blank: Vec<&str> = blanked_src.lines().collect();
    let mut out = Vec::new();
    for (n, line) in blank.iter().enumerate() {
        if SPAWN_SPELLINGS.iter().any(|s| line.contains(s)) {
            out.push(Site {
                line: n + 1,
                text: raw.get(n).unwrap_or(&"").trim().to_string(),
                reason: stated_reason(&raw, &blank, n),
            });
        }
    }
    out
}

/// This crate's own sources, as `(path, text)`.
fn crate_sources() -> Vec<(String, String)> {
    fn walk(dir: &Path, out: &mut Vec<(String, String)>) {
        let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
            .expect("read src")
            .map(|e| e.expect("dir entry").path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let text = std::fs::read_to_string(&path).expect("read source");
                out.push((path.display().to_string(), text));
            }
        }
    }
    let mut out = Vec::new();
    walk(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut out);
    out
}

// =================================================================
// The gates
// =================================================================

#[test]
fn every_spawn_states_the_scope_that_ends_it() {
    let sources = crate_sources();
    let found: Vec<(String, Site)> = sources
        .iter()
        .flat_map(|(path, text)| {
            spawn_sites(text)
                .into_iter()
                .map(move |s| (path.clone(), s))
        })
        .collect();

    // The scan must reach the crate at all: a scanner that saw nothing would
    // pass every check below vacuously. Three sites on 2026-09-19 — two watch
    // pumps and the test harness's stand-in for the gRPC stream task.
    assert!(
        !found.is_empty(),
        "the scan found no spawn at all in engenho-etcd/src; either the scanner's \
         spellings ({SPAWN_SPELLINGS:?}) no longer match the source, or the sites moved"
    );

    let unstated: Vec<&(String, Site)> = found.iter().filter(|(_, s)| s.reason.is_none()).collect();
    assert!(
        unstated.is_empty(),
        "a task is started with no stated scope: {unstated:#?}. A supervised task belongs \
         in engenho's Child catalog (T0.4); a request-scoped pump carries \
         #[expect(clippy::disallowed_methods, reason = \"…\")] on its statement, opening \
         with one of {:?}",
        Ends::ALL.iter().map(|e| e.prefix()).collect::<Vec<_>>()
    );

    let unclassified: Vec<&(String, Site)> = found
        .iter()
        .filter(|(_, s)| s.reason.as_deref().and_then(Ends::of).is_none())
        .collect();
    assert!(
        unclassified.is_empty(),
        "a spawn states a reason that claims no scope this crate knows: {unclassified:#?}. \
         There is no arm for a task that runs for the life of the process — that is a \
         supervised child, not an exception"
    );

    let used: BTreeSet<Ends> = found
        .iter()
        .filter_map(|(_, s)| s.reason.as_deref().and_then(Ends::of))
        .collect();
    let stale: Vec<Ends> = Ends::ALL
        .iter()
        .copied()
        .filter(|e| !used.contains(e))
        .collect();
    assert!(
        stale.is_empty(),
        "Ends names scopes no spawn claims any more: {stale:?}. Delete the arm rather than \
         leaving a classification nothing is classified under"
    );
}

/// The scanner's positive and negative controls, on a source written to trip
/// every way a text scan of this shape goes wrong.
#[test]
fn the_spawn_scanner_flags_exactly_the_real_spawns_and_their_reasons() {
    const SRC: &str = r##"
        // A comment mentioning tokio::spawn( must not be flagged.
        /* Nor a block one: tokio::spawn( and /* nested */ tokio::spawn( */
        fn fixtures() -> (&'static str, &'static str) {
            let s = "tokio::spawn( inside a string";
            let r = r#"tokio::spawn( inside a raw string"#;
            (s, r)
        }

        fn bare() {
            tokio::spawn(work());
        }

        fn stated() {
            #[expect(
                clippy::disallowed_methods,
                reason = "request-scoped pump: lives for one watch id, and then does not"
            )]
            tokio::spawn(work());
        }

        fn multi_line_statement() {
            #[expect(clippy::disallowed_methods, reason = "test-scoped pump: one call")]
            map.insert(
                key,
                tokio::spawn(work()),
            );
        }

        fn wrong_lint() {
            #[expect(clippy::needless_pass_by_value, reason = "unrelated")]
            tokio::spawn(work());
        }

        fn separated_by_a_blank_line() {
            #[expect(clippy::disallowed_methods, reason = "request-scoped pump: not this one")]
            let _ = other();

            tokio::spawn(work());
        }

        fn method_forms() {
            set.spawn(work());
            std::thread::spawn(work);
        }
"##;

    let sites = spawn_sites(SRC);
    let flagged: Vec<(&str, Option<&str>)> = sites
        .iter()
        .map(|s| (s.text.as_str(), s.reason.as_deref()))
        .collect();

    // Positive: the seven real spawns, each paired with the reason that is
    // genuinely attached to its statement — and nothing from a comment, a
    // string or a raw string.
    let expected: Vec<(&str, Option<&str>)> = vec![
        ("tokio::spawn(work());", None),
        (
            "tokio::spawn(work());",
            Some("request-scoped pump: lives for one watch id, and then does not"),
        ),
        ("tokio::spawn(work()),", Some("test-scoped pump: one call")),
        ("tokio::spawn(work());", None),
        ("tokio::spawn(work());", None),
        ("set.spawn(work());", None),
        ("std::thread::spawn(work);", None),
    ];
    assert_eq!(
        flagged, expected,
        "the scanner did not flag exactly the real spawns with their own reasons"
    );
}

#[test]
fn the_ban_lists_every_spawn_path() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("clippy.toml");
    let text = std::fs::read_to_string(&path).expect("engenho-etcd/clippy.toml");

    // The crate opts INTO the ban by shipping its own clippy.toml, because a
    // crate-local one REPLACES the workspace root's rather than extending it.
    assert!(
        text.contains("disallowed-methods"),
        "engenho-etcd/clippy.toml no longer declares disallowed-methods; without it the \
         #[expect(clippy::disallowed_methods, …)] at each spawn is unfulfilled and the \
         crate is un-gated"
    );
    let missing: Vec<&&str> = BANNED_PATHS
        .iter()
        .filter(|p| {
            let quoted_start = text.find(&["\"", p, "\""].concat());
            quoted_start.is_none()
        })
        .collect();
    assert!(
        missing.is_empty(),
        "engenho-etcd/clippy.toml does not ban every way to start a task (T0.4): {missing:?} \
         are missing from {}",
        path.display()
    );
    // Every ban states why, so a reader hitting it learns where the task
    // belongs instead of just that it is forbidden.
    let entries: Vec<&str> = text
        .lines()
        .filter(|l| l.trim_start().starts_with("{ path ="))
        .collect();
    assert!(
        entries.len() >= BANNED_PATHS.len(),
        "{} ban entries for {} paths in {}",
        entries.len(),
        BANNED_PATHS.len(),
        path.display()
    );
    let unreasoned: Vec<&&str> = entries
        .iter()
        .filter(|l| !l.contains("reason = \"") || l.contains("reason = \"\""))
        .collect();
    assert!(
        unreasoned.is_empty(),
        "a banned path states no reason, so a reader hitting it learns only that it is \
         forbidden, not where the task belongs: {unreasoned:?}"
    );
}
