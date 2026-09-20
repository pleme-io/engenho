//! The URL algebra of [`Subresource`] — its path segment, and the segment
//! read back.
//!
//! [`Subresource`] itself is emitted into `generated_v1_34/catalog.rs`, so it
//! carries the closed variant set and nothing else. The segment each variant
//! occupies in `<plural>/<name>/<segment>` is a fact about the Kubernetes URL
//! space, not about the vendored schema, and it was being re-spelled by every
//! consumer that needed it: the RBAC census matched the four variants to four
//! literals of its own, and the apiserver's discovery emitter wrote a fifth,
//! sixth, seventh and eighth copy inside `format!` templates. Four independent
//! spellings of one closed mapping is four chances to disagree, and a
//! disagreement is silent — a wrong segment still type-checks, still renders,
//! and only shows up as a 404 against a real client.
//!
//! So the mapping lives once, here, as an inherent impl beside the generated
//! enum rather than inside it: a regenerate rewrites `catalog.rs` wholesale
//! and would carry no hand-written logic through, while this module survives
//! and its `match` still has to name every variant. That exhaustiveness is the
//! real guarantee — a variant the codegen adds does not compile until its
//! segment is named here, so the catalog can never grow a subresource that has
//! no URL.
//!
//! What this does NOT make impossible: a segment spelled *wrongly*. The
//! mapping is a value, and a value can be wrong. `tests/subresource_segment.rs`
//! is the gate that catches it.

use crate::generated_v1_34::catalog::Subresource;

impl Subresource {
    /// Every subresource the catalog can declare, in declaration order.
    ///
    /// Exhaustive by construction: the [`segment`](Self::segment) `match`
    /// refuses to compile until a new variant is named, and
    /// `tests/subresource_segment.rs` pins that this slice lists every
    /// variant and lists each exactly once.
    pub const ALL: &'static [Self] = &[Self::Status, Self::Scale, Self::Log, Self::Token];

    /// The URL segment this subresource occupies in
    /// `…/<plural>/<name>/<segment>`.
    ///
    /// These are the upstream Kubernetes segments, verbatim and lowercase —
    /// what `kubectl scale` puts on the wire is `deployments/<name>/scale`.
    /// Exhaustive: a subresource the catalog adds does not compile until it
    /// is named here.
    #[must_use]
    pub const fn segment(self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::Scale => "scale",
            Self::Log => "log",
            Self::Token => "token",
        }
    }

    /// The subresource a URL segment names, or [`None`] if no subresource
    /// does.
    ///
    /// The inverse of [`segment`](Self::segment) and exact: matching is
    /// case-sensitive and whole-string, because the request path is. `None`
    /// is the honest answer for a path that names no subresource engenho
    /// serves — it is a finding about the request, never an error to
    /// paper over with a default variant.
    #[must_use]
    pub fn from_segment(segment: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|sub| sub.segment() == segment)
    }
}

impl core::fmt::Display for Subresource {
    /// Renders as the URL segment — the one text a subresource has.
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(self.segment())
    }
}
