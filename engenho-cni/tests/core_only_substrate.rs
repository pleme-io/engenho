//! The substrate edge this crate keeps: the tokio-free CORE, never the leaf.
//!
//! This crate takes exactly one thing from engenho's substrate —
//! `impl_error_kind!` — and that macro is defined in `engenho-substrate-core`,
//! whose whole promise is its dependency set: no async runtime, no
//! `serde_yaml`, none of the ledger / derivation / materialization surface
//! (`engenho-substrate-core/tests/tokio_free.rs` holds that promise).
//!
//! The leaf `engenho-substrate` re-exports the core whole, so naming the leaf
//! compiles exactly as well and links all of it for one macro. That is the
//! regression this file exists to catch: which of the two a call site reached
//! through is invisible at the call site, and the resulting build-closure
//! difference shows up nowhere but the manifest.
//!
//! ## Tier, stated plainly
//!
//! A test, not a type. Nothing makes the leaf edge unrepresentable — a
//! manifest may still declare it — and this file turns red when one does. The
//! same file appears in `engenho-cni` and `engenho-csi` byte for byte, because
//! a gate only binds on `cargo test -p <that crate>`: a copy in each is what
//! makes each crate's own test run catch its own regression. A third core-only
//! crate is when this earns a shared harness rather than a third copy.

use std::process::Command;

use serde_json::Value;

/// The tokio-bearing leaf, which this crate does not depend on.
const LEAF: &str = "engenho-substrate";

/// The tokio-free core, where `impl_error_kind!` is defined.
const CORE: &str = "engenho-substrate-core";

/// THE GATE.
#[test]
fn takes_the_substrate_core_and_not_the_leaf() {
    let me = env!("CARGO_PKG_NAME");
    let deps = normal_dependencies(me);

    assert!(
        !deps.iter().any(|d| d == LEAF),
        "{me} declares a normal dependency on {LEAF}, the tokio-bearing leaf. \
         It needs only `impl_error_kind!`, which {CORE} defines; name {CORE} \
         instead. Declared normal dependencies: {deps:?}"
    );
    assert!(
        deps.iter().any(|d| d == CORE),
        "{me} no longer depends on {CORE}, so the assertion above is checking \
         nothing. Declared normal dependencies: {deps:?}"
    );
}

/// The package names this crate declares as NORMAL (linked) dependencies, as
/// cargo itself reads the manifests: workspace inheritance already applied,
/// and a renamed dependency reported under its real package name — so neither
/// `{ workspace = true }` nor a `package = ` rename can hide an edge. Dev and
/// build dependencies are not linked into anything and do not count.
fn normal_dependencies(package: &str) -> Vec<String> {
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let out = Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--no-deps",
            "--offline",
            "--format-version",
            "1",
            "--manifest-path",
            manifest,
        ])
        .output()
        .expect("run cargo metadata");
    assert!(
        out.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let metadata: Value = serde_json::from_slice(&out.stdout).expect("cargo metadata prints JSON");

    let packages = metadata["packages"]
        .as_array()
        .expect("cargo metadata lists packages");
    let mine = packages
        .iter()
        .find(|p| p["name"].as_str() == Some(package))
        .unwrap_or_else(|| panic!("{package} is absent from its own workspace metadata"));

    let mut deps: Vec<String> = mine["dependencies"]
        .as_array()
        .into_iter()
        .flatten()
        // `kind` is null for a normal dependency, "dev" or "build" otherwise.
        .filter(|d| d["kind"].is_null())
        .filter_map(|d| d["name"].as_str())
        .map(str::to_owned)
        .collect();
    deps.sort();
    deps
}
