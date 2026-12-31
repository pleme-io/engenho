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

/// The lines of a file before its first test module.
fn shipped(text: &str) -> &str {
    let tests = text
        .match_indices("#[cfg(")
        .find(|(at, _)| {
            let rest = &text[*at..];
            let (cfg, after) = rest.split_once('\n').unwrap_or((rest, ""));
            cfg.contains("test")
                && after
                    .lines()
                    .find(|line| line.starts_with(|c: char| c.is_ascii_alphabetic()))
                    .is_some_and(|line| line.starts_with("mod "))
        })
        .map_or(text.len(), |(at, _)| at);
    &text[..tests]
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
            let times = shipped(&text)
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
