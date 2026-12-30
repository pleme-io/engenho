//! # engenho-types
//!
//! The typed Kubernetes resource catalog for engenho.
//!
//! Every Kubernetes kind is a
//! `#[derive(KubeResource, TataraDomain)]` struct mechanically emitted by
//! `forge-gen` from upstream `OpenAPI` v3 (Pillar 12 — generation over
//! composition). The non-negotiable rule of this crate: **no hand-authored
//! resource types**. If you reach for a hand-written struct, you are
//! violating the prime directive — extend the generator instead.
//!
//! ## Crate layout (target)
//!
//! ```text
//! engenho-types/
//! ├── src/
//! │   ├── lib.rs                 (this file — module roots + invariants)
//! │   ├── kind.rs                (trait KubeResource — the typed contract)
//! │   ├── meta.rs                (ObjectMeta, ListMeta, TypeMeta)
//! │   ├── api.rs                 (GroupVersionKind, GroupVersionResource)
//! │   ├── core_v1/               (generated — Pod, Service, Namespace, …)
//! │   ├── apps_v1/               (generated — Deployment, ReplicaSet, …)
//! │   ├── rbac_v1/               (generated — Role, ClusterRole, …)
//! │   ├── networking_v1/         (generated — NetworkPolicy, Ingress, …)
//! │   ├── storage_v1/            (generated — StorageClass, …)
//! │   ├── coordination_v1/       (generated — Lease, …)
//! │   ├── apiextensions_v1/      (generated — CustomResourceDefinition)
//! │   └── …                      (~16 generated kind groups total)
//! ├── vendor/
//! │   └── openapi/v1.34.0/       (BLAKE3-attested upstream schemas)
//! └── tests/
//!     ├── openapi_roundtrip.rs   (each kind ↔ openapi-spec/v3/*.json)
//!     ├── bit_repro.rs           (forge-gen regenerate == tree source)
//!     └── lisp_authoring.rs      (TataraDomain round-trip per kind)
//! ```
//!
//! ## Status — M0.0
//!
//! Crate scaffold only. The first kind (Pod) lands in M0.0.1 as a
//! hand-authored target shape, validated by `tests/openapi_roundtrip.rs`
//! against `vendor/openapi/v1.34.0/api__v1_openapi.json` — that hand-author
//! is **the generator's bullseye**, the byte-for-byte target that
//! `forge-gen --backend kube-resource` must emit by M0.0.3. The kind itself
//! is then deleted from the tree and replaced by the generator's output.
//!
//! ## Ship gate
//!
//! Engenho ships ONLY when Sonobuoy `--mode=certified-conformance`
//! passes on Kubernetes 1.34 with zero skips. Until M4 lands, the kasou
//! and kikai bridge runs k3s v1.34 in production locally and supplies the
//! operator kubectl experience while engenho catches up.

// A doc link to an item that does not exist is a comment naming code that
// is not there (plan class D). This makes `cargo doc` refuse one. Tier: a
// gate only where rustdoc runs; plain builds and tests never read it.
#![deny(rustdoc::broken_intra_doc_links)]
#![warn(clippy::pedantic)]
#![allow(clippy::module_name_repetitions)]

pub mod api;
pub mod api_face;
pub mod auth;
pub mod birth;
pub mod client;
pub mod consistency_tier;
pub mod curated_enums;
pub mod defaulting;
pub mod egress;
pub mod error;
#[allow(
    rustdoc::broken_intra_doc_links,
    clippy::doc_lazy_continuation,
    clippy::doc_link_with_quotes,
    clippy::doc_markdown,
    rustdoc::bare_urls,
    clippy::wildcard_imports,
    reason = "generated from upstream OpenAPI descriptions, whose `[x]`-style text is prose, not links"
)]
pub mod generated_v1_34;
pub mod host_ports;
pub mod informer;
pub mod kind;
pub mod meta;
pub mod name;
pub mod nix_image;
pub mod nomad_v1;
pub mod openapi_v3;
pub mod patch;
pub mod pod;
pub mod pod_resources;
pub mod primitives;
pub mod spec_int;
pub mod state_class;
pub mod stream_protocol;
pub mod time;
pub mod translator;
pub mod watch;
pub mod written;

pub use api_face::{ApiFace, Flavour, KubeVersion};
pub use consistency_tier::{CONSISTENCY_TIER_ANNOTATION, ConsistencyTier, tier_from_metadata};
pub use spec_int::SpecInt;

/// The single Kubernetes API surface version this engenho build vendors,
/// as a `vMAJOR.MINOR.PATCH` string: the version of [`ApiFace::VENDORED`].
/// EVERY surface that reports a Kubernetes version (the apiserver's
/// `/version` endpoint, the kubelet's probe `User-Agent`, conformance
/// gating) reads it from an [`ApiFace`] so they can never drift from the
/// vendored `OpenAPI` schemas under `vendor/openapi/v1.34.0/` or the
/// generated kinds in [`generated_v1_34`].
///
/// The ship gate is Kubernetes 1.34
/// conformance — this const is the compile-time anchor for that surface.
pub const KUBE_VERSION: &str = ApiFace::VENDORED.version().git_version();

/// The Kubernetes `major` version component kubectl negotiates against
/// (`version.Info.major`). Derived from [`KUBE_VERSION`] but exposed as a
/// const so `/version` emits it without re-parsing.
pub const KUBE_VERSION_MAJOR: &str = ApiFace::VENDORED.version().major();

/// The Kubernetes `minor` version component (`version.Info.minor`).
pub const KUBE_VERSION_MINOR: &str = ApiFace::VENDORED.version().minor();

#[cfg(test)]
mod kube_version_tests {
    use super::{KUBE_VERSION, KUBE_VERSION_MAJOR, KUBE_VERSION_MINOR};

    #[test]
    fn version_components_agree_with_full_string() {
        // The drift guard: the major/minor consts MUST be exactly the
        // pieces of KUBE_VERSION. If someone bumps the vendored surface
        // they bump all three in lockstep or this fails. Built by
        // concatenation (no format!) per the ★★ TYPED EMISSION rule.
        let rebuilt = ["v", KUBE_VERSION_MAJOR, ".", KUBE_VERSION_MINOR, ".0"].concat();
        assert_eq!(KUBE_VERSION, rebuilt);
    }
}

// Generated kind modules land below this line. M0.0.1 introduces core_v1::Pod
// as the proof-of-pipeline; M0.0.3 replaces it with generator output; M0.0.4
// scales to ~150 kinds across ~16 groups.

#[cfg(test)]
mod tests {
    #[test]
    fn workspace_compiles() {
        // Placeholder. M0.0 trivially passes; meaningful tests come with
        // the first generated kind. The point of this test is to detect
        // workspace breakage during scaffolding, not to verify behaviour.
    }
}
