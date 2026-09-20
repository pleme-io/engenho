//! Retired claims (rt-17): sentences a comment once stated truly, which the
//! code has since stopped doing.
//!
//! A stale comment is the quietest defect in the tree. It compiles, every
//! test stays green, and it is read as fact by the next person — who then
//! designs against a shape that is not there. Nothing else in the build
//! notices, because a comment has no call site.
//!
//! So the retired sentence itself becomes the thing that is checked. Each row
//! below names an exact phrase that was removed, the file it was removed from,
//! and what the code does instead; the scan fails if the phrase returns
//! anywhere in the scanned sources — a copy-paste into a neighbouring file is
//! caught as surely as an edit that reverts the original.
//!
//! Tier-honest: this is a SOURCE SCAN, a gate and not a type. It can only
//! refuse the exact wording that was wrong before. It cannot stop someone
//! writing a fresh false claim in fresh words. The two tests beneath it do
//! better where the claim is mechanically checkable: they hold the corrected
//! comments against the code they describe, so the comment and the code have
//! to drift together or not at all.

/// One sentence that was true once, where it lived, and what replaced it.
struct Retired {
    /// The exact text that must not come back.
    phrase: &'static str,
    /// The file the claim was removed from.
    file: &'static str,
    /// What the code does instead — reported when the phrase returns.
    truth: &'static str,
}

/// Every source this scan reads, by workspace-relative path.
///
/// `include_str!` embeds them at compile time, so the scan reads the same
/// bytes the compiler read and needs no filesystem at run time. This file
/// lives under `tests/` and is deliberately not in the list: it holds the
/// retired phrases as data, and scanning itself would trip on every row.
const SOURCES: &[(&str, &str)] = &[
    (
        "engenho-runtime/src/runtime.rs",
        include_str!("../src/runtime.rs"),
    ),
    (
        "engenho-runtime/src/dormant.rs",
        include_str!("../src/dormant.rs"),
    ),
    (
        "engenho-cluster-config/src/renderer.rs",
        include_str!("../../engenho-cluster-config/src/renderer.rs"),
    ),
];

const RETIRED: &[Retired] = &[
    Retired {
        phrase: "THREE `backend.start`",
        file: "engenho-runtime/src/runtime.rs",
        truth: "there is ONE `ContainerRuntime::start` call site in the kubelet, inside \
                `Kubelet::launch` (T2.4); first starts, restarts and init containers all \
                come through it, and `engenho-kubelet/clippy.toml` disallows the method \
                everywhere else",
    },
    Retired {
        phrase: "Put/DeleteRange/Txn are absent",
        file: "engenho-runtime/src/runtime.rs",
        truth: "Put, DeleteRange, Txn and Compact are SERVED and answered `Unimplemented` \
                with the reason in the message; absent would be the transport's bare \
                `Unimplemented`, which reads as a gap rather than a boundary",
    },
    Retired {
        phrase: "`FakeVerifier`'s allow-when-no-policy",
        file: "engenho-runtime/src/dormant.rs",
        truth: "`FakeVerifier` refuses a kind nobody pinned with `VerifyError::Unsupported`; \
                a PASS receipt for a check that never ran has no code path (T5.6)",
    },
    Retired {
        phrase: "defguest daemon-supervision form",
        file: "engenho-cluster-config/src/renderer.rs",
        truth: "the engenho-native config surface is `engenho_config::EngenhoConfig`, a \
                shikumi-backed tiered YAML surface, plus the runtime's closed `Child` \
                catalog in `engenho-runtime/src/child.rs` (T2.6)",
    },
    Retired {
        phrase: "is a `todo!()` panic",
        file: "engenho-cluster-config/src/renderer.rs",
        truth: "`EngenhoNativeRenderer` returns empty from every render method and never \
                panics",
    },
];

#[test]
fn a_retired_claim_does_not_come_back() {
    let mut returned: Vec<String> = Vec::new();
    for row in RETIRED {
        for (path, source) in SOURCES {
            if source.contains(row.phrase) {
                returned.push(
                    [
                        "\n  ",
                        path,
                        " says again: ",
                        row.phrase,
                        "\n    (retired from ",
                        row.file,
                        "; in fact ",
                        row.truth,
                        ")",
                    ]
                    .concat(),
                );
            }
        }
    }
    assert!(
        returned.is_empty(),
        "a comment states something the code no longer does:{}",
        returned.concat()
    );
}

// ── The two claims that can be checked against the code they describe ────

const KUBELET: &str = include_str!("../../engenho-kubelet/src/kubelet.rs");
const KUBELET_CLIPPY: &str = include_str!("../../engenho-kubelet/clippy.toml");
const RUNTIME: &str = include_str!("../src/runtime.rs");

/// `build_backend`'s comment says a reachability claim injected into the
/// backend reaches every container start, because every start funnels through
/// `Kubelet::launch`. That is only true while `launch` holds the sole call.
///
/// This is what the retired "THREE `backend.start`" sentence used to be about,
/// and it is the half of the claim a phrase scan cannot see: someone can add a
/// second start site without ever touching the comment.
#[test]
fn every_container_start_still_funnels_through_kubelet_launch() {
    const LAUNCH: &str = "    async fn launch(";
    const START: &str = "self.backend.start(";

    assert_eq!(
        KUBELET.matches(START).count(),
        1,
        "the kubelet calls the backend's start from more than one place, so a fact \
         injected into the backend is no longer the only way to reach every start — \
         `build_backend`'s comment in engenho-runtime/src/runtime.rs describes the \
         one-call-site shape and would be wrong"
    );

    let launch = KUBELET
        .find(LAUNCH)
        .expect("Kubelet::launch is the sanctioned start site");
    let site = KUBELET
        .find(START)
        .expect("the kubelet starts containers somewhere");
    assert!(
        launch < site,
        "the one backend start call moved above `Kubelet::launch`"
    );
    let between = &KUBELET[launch + LAUNCH.len()..site];
    assert!(
        !between.contains("\n    fn ") && !between.contains("\n    async fn "),
        "another method now sits between `Kubelet::launch` and the one backend start \
         call, so the start no longer happens inside `launch` and no longer takes a \
         `StartPermit`"
    );

    assert!(
        KUBELET_CLIPPY.contains("engenho_kubelet::backend::ContainerRuntime::start"),
        "the lint that keeps a second start site from being added quietly is gone from \
         engenho-kubelet/clippy.toml"
    );
}

/// `serve_etcd_facade`'s doc says which etcd services the façade mounts and
/// which it does not. Mounting one more — Lease, Cluster or Auth — would make
/// the doc wrong and, worse, would advertise a surface with no implementation
/// behind it to every tool that probes the endpoint.
#[test]
fn the_facade_mounts_exactly_the_services_its_doc_names() {
    let body = facade_body();

    for mounted in [
        "kv_server::KvServer",
        "watch_server::WatchServer",
        "maintenance_server::MaintenanceServer",
    ] {
        assert!(
            body.contains(mounted),
            "`serve_etcd_facade`'s doc says {mounted} is served, and it is not mounted"
        );
    }

    for unmounted in ["LeaseServer", "ClusterServer", "AuthServer"] {
        assert!(
            !body.contains(unmounted),
            "`serve_etcd_facade` mounts {unmounted}, which its doc says is not mounted; \
             either mount it with an implementation behind it or correct the doc"
        );
    }
}

/// The body of `serve_etcd_facade`, from its signature to the next item.
fn facade_body() -> &'static str {
    const SIGNATURE: &str = "async fn serve_etcd_facade(";
    let from = RUNTIME
        .find(SIGNATURE)
        .expect("runtime.rs defines serve_etcd_facade");
    let rest = &RUNTIME[from..];
    // Items in this file start at column zero, so the first "\n}\n" closes it.
    let until = rest.find("\n}\n").map_or(rest.len(), |end| end + 2);
    &rest[..until]
}
