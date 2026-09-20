//! Whether a kubelet backend may be constructed is answerable from the crate
//! root, and the two halves of that answer still agree.
//!
//! ## What was missing
//!
//! `construction_refusal` and the backend-choice enum it takes were reachable
//! only as `engenho_kubelet::config_bridge::{…}`. Every other decision the
//! crate makes is re-exported at the root, so a consumer asking the crate's
//! most load-bearing pre-boot question — may this node run pods on the backend
//! it was configured with? — had to know which private-looking module the
//! answer lived in. `engenho-runtime` spells the long path twice for exactly
//! this reason.
//!
//! ## What these tests pin
//!
//!   (a) the question is answerable through the crate root, and its answer is
//!       still that `cri` is refused while the CRI backend drops part of a Pod
//!       and that every backend a node runs today is not;
//!   (b) the kubelet's refusal from EVIDENCE (this crate's gap list) and the
//!       config's refusal by POLICY (`selection_refusal`, decided from the
//!       kind alone) agree for every kind — step 2 of the three-step CRI lift
//!       documented on `cri_backend::UNSUPPORTED`. Emptying the gap list
//!       without lifting the config's arm turns this red, which is the point:
//!       the two must move in one commit.
//!
//! These assert the answer a consumer gets, not how the module is laid out.

use engenho_kubelet::{KubeletBackendKind, construction_refusal};

/// Every kind, listed so a new backend has to be placed here to compile.
///
/// The wildcard-free `match` is the forcing function: a sixth variant does
/// not build until someone decides which side of the refusal it is on.
fn every_kind() -> [KubeletBackendKind; 5] {
    let every = [
        KubeletBackendKind::Cri,
        KubeletBackendKind::PodmanApi,
        KubeletBackendKind::Podman,
        KubeletBackendKind::Fake,
        KubeletBackendKind::Native,
    ];
    for kind in every {
        match kind {
            KubeletBackendKind::Cri
            | KubeletBackendKind::PodmanApi
            | KubeletBackendKind::Podman
            | KubeletBackendKind::Fake
            | KubeletBackendKind::Native => {}
        }
    }
    every
}

#[test]
fn the_crate_root_answers_whether_a_backend_may_be_constructed() {
    let refused = construction_refusal(KubeletBackendKind::Cri)
        .expect("`cri` is refused while the CRI backend still drops part of a Pod");
    let named = refused.to_string();
    assert!(
        named.contains("cri") && named.contains("pending-cri"),
        "the refusal must name the backend and the debt, got: {named}"
    );

    for kind in every_kind() {
        if matches!(kind, KubeletBackendKind::Cri) {
            continue;
        }
        assert!(
            construction_refusal(kind).is_none(),
            "{kind:?} is a backend a node runs today and must not be refused"
        );
    }
}

#[test]
fn the_root_refusal_and_the_configs_own_refusal_agree_for_every_kind() {
    // `selection_refusal` is an inherent method on the same type the root
    // re-exports: one backend-choice enum, two places that decide, held equal.
    for kind in every_kind() {
        assert_eq!(
            kind.selection_refusal().is_some(),
            construction_refusal(kind).is_some(),
            "{kind:?}: the config (selection_refusal) and the kubelet \
             (construction_refusal) disagree on whether a node may select it"
        );
    }
}
