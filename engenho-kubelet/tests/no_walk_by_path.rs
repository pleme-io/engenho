//! engenho runs as root and pods write directories it walks. A walk that opens
//! each step by path can be led out by a link put there in between, so there
//! is one walk, [`engenho_substrate::held::Held`], which cannot.
//!
//! What this holds is that nobody reads a directory by path without saying
//! here why no pod writes it, and that nobody removes a tree by path at all:
//! the standard library goes down it by recursion, and a pod says how deep it
//! is. It reads the source, so it holds the spellings `read_dir(` and
//! `remove_dir_all(` and not what a dependency does.

use std::collections::BTreeMap;
use std::path::Path;

/// Each file that reads directories by path, how often, and who writes them.
const NO_POD_WRITES_THESE: &[(&str, usize, &str)] = &[
    (
        "engenho-cni/src/config.rs",
        1,
        "the node's own network configuration",
    ),
    ("engenho-cni/src/ipam.rs", 1, "engenho's leases"),
    (
        "engenho-csi/src/localpath.rs",
        2,
        "the driver's records, and whether a target is empty",
    ),
    (
        "engenho-csi/src/registry.rs",
        1,
        "the sockets drivers register with",
    ),
    (
        "engenho-kubelet/src/cgroup.rs",
        1,
        "the kernel's cgroup tree",
    ),
    (
        "engenho-kubelet/src/closure_store.rs",
        1,
        "engenho's garbage collector roots",
    ),
    (
        "engenho-kubelet/src/csi_materializer.rs",
        1,
        "engenho's notes of what it published",
    ),
    (
        "engenho-kubelet/src/log_file.rs",
        1,
        "the logs the runtime and engenho write",
    ),
    (
        "engenho-kubelet/src/native_backend.rs",
        1,
        "the programs of a store path",
    ),
    (
        "engenho-kubelet/src/native_survival.rs",
        1,
        "engenho's records of what outlives it",
    ),
    (
        "engenho-kubelet/src/pins.rs",
        1,
        "the places held for a mount, which only root enters",
    ),
    (
        "engenho-kubelet/src/pod_link.rs",
        1,
        "the names of the networks engenho made",
    ),
    (
        "engenho-kubelet/src/pod_names.rs",
        1,
        "whom engenho told each pod to ask",
    ),
    (
        "engenho-kubelet/src/pod_plugins.rs",
        1,
        "engenho's records of what the plugins linked",
    ),
    (
        "engenho-kubelet/src/pod_volume.rs",
        1,
        "the directories engenho made for pods: one writes in its own, never beside it",
    ),
    (
        "engenho-runtime/src/census/source.rs",
        2,
        "a copy of a store",
    ),
    ("engenho-runtime/src/impl_census.rs", 1, "the source tree"),
    (
        "engenho-runtime/src/node_manifests.rs",
        1,
        "the node's declared files",
    ),
    (
        "engenho-unit/src/credentials.rs",
        1,
        "the unit's declared credentials",
    ),
];

fn sources(dir: &Path, found: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, found);
        } else if path.extension().is_some_and(|e| e == "rs")
            && !path
                .file_stem()
                .is_some_and(|s| s.to_string_lossy().ends_with("tests"))
        {
            found.push(path);
        }
    }
}

/// A file without its test modules. What comes behind one ships too.
fn shipped(text: &str) -> String {
    let mut out = String::new();
    let mut lines = text.lines().peekable();
    while let Some(line) = lines.next() {
        if !(line.starts_with("#[cfg(") && line.contains("test")) {
            out.push_str(line);
            out.push('\n');
            continue;
        }
        // Its other attributes, and then what it is of.
        let mut of = String::new();
        for next in lines.by_ref() {
            of.push_str(next);
            of.push('\n');
            if next.starts_with(|c: char| c.is_ascii_alphabetic()) {
                break;
            }
        }
        let item = of.lines().last().unwrap_or_default();
        if !item.starts_with("mod ") {
            out.push_str(&of);
        } else if !item.ends_with(['}', ';']) {
            // To its end, which is the first brace that begins a line.
            for next in lines.by_ref() {
                if next.starts_with('}') {
                    break;
                }
            }
        }
    }
    out
}

#[test]
fn only_test_modules_are_left_out() {
    let text = "a();\n#[cfg(test)]\n#[allow(\n    x\n)]\nmod tests {\n    fn t() {\n        \
                b();\n    }\n}\nfn ships() {\n    c();\n}\n#[cfg(all(test, unix))]\nmod \
                more {\n    d();\n}\n#[cfg(any(test, feature = \"f\"))]\nfn e() {}\nf();\n";
    let left = shipped(text);
    for (what, stays) in [
        ("a()", true),
        ("b()", false),
        ("c()", true),
        ("d()", false),
        ("e()", true),
        ("f()", true),
    ] {
        assert_eq!(left.contains(what), stays, "{what} in {left}");
    }
}

/// How often each shipped file of these members says `what`.
fn said_in(members: &[&str], what: &str) -> BTreeMap<String, usize> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut said = BTreeMap::new();
    for member in members {
        let mut files = Vec::new();
        sources(&root.join(format!("engenho-{member}/src")), &mut files);
        assert!(!files.is_empty(), "{member}");
        for file in files {
            let text = std::fs::read_to_string(&file).unwrap();
            let shipped = shipped(&text);
            let times = shipped
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .filter(|line| line.contains(what))
                .count();
            if times > 0 {
                let name = file.strip_prefix(root).unwrap().to_string_lossy();
                said.insert(name.into_owned(), times);
            }
        }
    }
    said
}

#[test]
fn a_directory_is_read_by_path_only_where_no_pod_writes_it() {
    let known: BTreeMap<String, usize> = NO_POD_WRITES_THESE
        .iter()
        .map(|(file, times, _)| ((*file).to_owned(), *times))
        .collect();
    let members = ["cni", "controllers", "csi", "kubelet", "runtime", "unit"];
    assert_eq!(
        said_in(&members, "fs::read_dir("),
        known,
        "walk it with Held, or say here why no pod writes it"
    );
}

#[test]
fn no_tree_a_pod_may_have_made_is_removed_by_recursion() {
    let members = ["cni", "controllers", "csi", "kubelet", "unit"];
    let found: Vec<String> = said_in(&members, "remove_dir_all(").into_keys().collect();
    let known = ["engenho-unit/src/credentials.rs"];
    assert_eq!(found, known, "remove it with held::remove_tree");
}
