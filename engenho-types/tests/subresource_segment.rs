//! The URL segment of every [`Subresource`], pinned.
//!
//! `Subresource::segment` is the single spelling of the `<plural>/<name>/<seg>`
//! tail — the RBAC census, the apiserver's discovery rows, and the router all
//! read it instead of writing their own literal. Exhaustiveness is already a
//! compile error (the `match` names every variant), so what remains falsifiable
//! is the VALUE: a segment can be spelled wrongly and everything still builds.
//! A wrong segment is silent at every layer — discovery advertises it, the
//! router registers it, and the only witness is a real client getting a 404 on
//! a resource the cluster claims to serve.
//!
//! These tests are that witness, moved earlier. They assert what a caller
//! observes — the text on the wire and the round trip back — never how the
//! mapping is implemented.

use engenho_types::generated_v1_34::{RESOURCE_CATALOG, Subresource};

/// Every variant, named one at a time.
///
/// This is the coverage forcing-function: a variant added to the generated
/// enum makes the `match` below non-exhaustive, so `ALL` cannot quietly fall
/// behind the catalog.
fn every_variant() -> Vec<Subresource> {
    let named = vec![
        Subresource::Status,
        Subresource::Scale,
        Subresource::Log,
        Subresource::Token,
    ];
    for sub in &named {
        match sub {
            Subresource::Status | Subresource::Scale | Subresource::Log | Subresource::Token => {}
        }
    }
    named
}

#[test]
fn all_lists_every_variant_exactly_once() {
    let named = every_variant();
    assert_eq!(
        Subresource::ALL,
        named.as_slice(),
        "Subresource::ALL must list every variant, in declaration order"
    );
    let unique: std::collections::HashSet<_> = Subresource::ALL.iter().collect();
    assert_eq!(
        unique.len(),
        Subresource::ALL.len(),
        "Subresource::ALL must not repeat a variant"
    );
}

#[test]
fn each_subresource_renders_its_upstream_url_segment() {
    // The upstream Kubernetes segments, verbatim. These are not ours to
    // choose: `kubectl scale deploy/x` puts `deployments/x/scale` on the
    // wire, and a cluster that serves anything else is not the same API.
    assert_eq!(Subresource::Status.segment(), "status");
    assert_eq!(Subresource::Scale.segment(), "scale");
    assert_eq!(Subresource::Log.segment(), "log");
    assert_eq!(Subresource::Token.segment(), "token");
}

#[test]
fn segments_are_distinct() {
    // Two subresources sharing a segment would make the URL ambiguous and
    // `from_segment` arbitrary — one of them would become unreachable.
    let segments: std::collections::HashSet<&str> =
        Subresource::ALL.iter().map(|s| s.segment()).collect();
    assert_eq!(
        segments.len(),
        Subresource::ALL.len(),
        "each subresource must own a distinct URL segment"
    );
}

#[test]
fn from_segment_inverts_segment_for_every_variant() {
    for sub in every_variant() {
        assert_eq!(
            Subresource::from_segment(sub.segment()),
            Some(sub),
            "{sub:?}: the segment it renders must read back as itself"
        );
    }
}

#[test]
fn from_segment_refuses_anything_that_is_not_a_segment() {
    // A path tail naming no subresource is a finding about the request, not
    // a variant to guess at. Typo, wrong case, empty, and a prefix of a real
    // segment all resolve to nothing.
    for not_a_segment in ["scal", "scales", "Status", "STATUS", "", "/", "spec", "sta"] {
        assert_eq!(
            Subresource::from_segment(not_a_segment),
            None,
            "{not_a_segment:?} names no subresource"
        );
    }
}

#[test]
fn display_renders_the_segment() {
    // One Display, and it is the wire text — so an error message or a path
    // built from a subresource cannot disagree with the route it names.
    for sub in every_variant() {
        assert_eq!(sub.to_string(), sub.segment(), "{sub:?}");
    }
}

#[test]
fn every_catalogued_subresource_has_a_segment_that_reads_back() {
    // The catalog is the set actually served. Walk it rather than the enum,
    // so the round trip is pinned for the subresources engenho really routes.
    let mut seen = 0_usize;
    for d in RESOURCE_CATALOG {
        for sub in d.subresources {
            assert!(
                !sub.segment().is_empty(),
                "{}: {sub:?} must have a URL segment",
                d.kind
            );
            assert_eq!(
                Subresource::from_segment(sub.segment()),
                Some(*sub),
                "{}: {sub:?} must read back from its own segment",
                d.kind
            );
            seen += 1;
        }
    }
    assert!(
        seen > 0,
        "the catalog must declare at least one subresource — a vacuous pass here \
         would hide a segment that no longer round-trips"
    );
}
