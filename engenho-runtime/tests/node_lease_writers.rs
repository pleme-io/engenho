//! Who writes this node's Lease, and whether the runtime's prose still says
//! so (rt-13, the runtime half of T1.3c).
//!
//! Since I9 the Lease has a child of its own
//! ([`engenho_runtime`]'s `Child::NodeLease`), and the kubelet still renews
//! the same Lease at the top of its tick. Two writers, and the runtime says
//! so in two places: the `pending-node-lease: kubelet-renewal` bullet in
//! `src/node_lease.rs` and the sentence under `KUBELET_READS` in
//! `src/runtime.rs` that says the Lease is among the things the kubelet
//! writes.
//!
//! Deleting the kubelet's renewal is the kubelet crate's half, and it lands
//! in a lane of its own. What this file exists to stop is the half-landing:
//! the renewal goes, and these two sentences stay behind describing a second
//! writer that no longer exists. Prose has no call site, so nothing else in
//! the build would notice.
//!
//! So the claim is not read off the kubelet's source — it is OBSERVED. A real
//! [`Kubelet`] over a real store is ticked once on an idle node, and whether
//! a Lease appears at that node's key is the fact both sentences are held
//! against, in both directions:
//!
//! | the kubelet's tick | the two sentences | verdict |
//! |---|---|---|
//! | writes the Lease | present | green — two writers, said out loud |
//! | writes the Lease | gone | red — the doc claims one writer and there are two |
//! | writes nothing | present | red — T1.3c landed; delete both sentences |
//! | writes nothing | gone | green — one writer, said out loud |
//!
//! ## Tier
//!
//! A GATE, not a type. Rust cannot hold a comment to a behaviour, so this is
//! a test that observes the behaviour and greps our own two sentences. It
//! catches those two sentences going stale in either direction; it cannot
//! stop a third sentence stating the same thing in fresh words elsewhere.
//! Nothing here became unrepresentable.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::Controller;
use engenho_controllers::node_lease::{RENEW_INTERVAL, lease_key};
use engenho_kubelet::{ContainerRuntime, FakeBackend, Kubelet, TestClock};
use engenho_store::{InProcessRouter, StoreMesh, default_config};

const NODE: &str = "node-A";

/// engenho-runtime's own two sources, embedded at compile time: the scan
/// reads the same bytes the compiler read, and needs no filesystem.
const NODE_LEASE: &str = include_str!("../src/node_lease.rs");
const RUNTIME: &str = include_str!("../src/runtime.rs");

/// The Tier bullet in `src/node_lease.rs` that says the kubelet is a second
/// writer of this Lease.
const PENDING_NOTE: &str = "pending-node-lease: kubelet-renewal";

/// The sentence under `KUBELET_READS` in `src/runtime.rs` that says the
/// Lease is among the things the kubelet's tick writes.
const KUBELET_WRITES_THE_LEASE: &str = "The Lease and Node are also what it writes";

/// A single-voter in-process store that has reached leadership.
async fn store(name: &str) -> Arc<StoreMesh> {
    let cfg = default_config(name).expect("the default store config builds");
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), InProcessRouter::new(), cfg)
            .await
            .expect("the store starts"),
    );
    store
        .initialize_singleton()
        .await
        .expect("the single voter initializes");
    assert!(
        store.wait_for_leadership(Duration::from_secs(5)).await,
        "the single voter leads"
    );
    store
}

/// A real kubelet for [`NODE`] over `store`, reading `clock`.
///
/// The backend is the crate's own fake: this node runs no containers, which
/// is the idle node the Lease question is asked on.
fn kubelet(store: &Arc<StoreMesh>, clock: &TestClock) -> Kubelet {
    let backend: Arc<dyn ContainerRuntime> = Arc::new(FakeBackend::new());
    Kubelet::new(Arc::clone(store), backend, NODE).with_clock(clock.as_clock())
}

/// This node's Lease `renewTime` as the store has it, absent until something
/// writes one.
async fn renew_time(store: &StoreMesh) -> Option<String> {
    store
        .get(&lease_key(NODE))
        .await?
        .pointer("/spec/renewTime")?
        .as_str()
        .map(str::to_owned)
}

/// Every `renewTime` this node's Lease held while the kubelet ticked once a
/// second for `span`: one entry per write it made.
///
/// `renewTime` is a `MicroTime`, so two renewals are never the same string
/// and no write is lost to deduplication.
async fn kubelet_lease_writes(span: Duration) -> Vec<String> {
    let store = store("kubelet-lease-writes").await;
    let clock = TestClock::new();
    let kubelet = kubelet(&store, &clock);
    let step = Duration::from_secs(1);

    let mut writes: Vec<String> = Vec::new();
    let mut last = None;
    let mut elapsed = Duration::ZERO;
    while elapsed < span {
        kubelet.tick().await.expect("an idle tick does not fail");
        let now = renew_time(&store).await;
        if now != last {
            writes.extend(now.clone());
            last = now;
        }
        clock.advance(step);
        elapsed += step;
    }
    writes
}

/// Does a kubelet tick write this node's Lease? Observed, not read off its
/// source: one tick on an idle node over an empty store.
async fn a_kubelet_tick_writes_the_lease() -> bool {
    let store = store("kubelet-lease-writer").await;
    let clock = TestClock::new();
    assert_eq!(
        renew_time(&store).await,
        None,
        "HARNESS PRECONDITION: nothing has written this node's Lease yet"
    );
    kubelet(&store, &clock)
        .tick()
        .await
        .expect("an idle tick does not fail");
    renew_time(&store).await.is_some()
}

/// The two sentences and the kubelet agree about how many writers this
/// node's Lease has.
#[tokio::test]
async fn the_runtimes_prose_says_exactly_what_the_kubelet_does_with_the_lease() {
    let writes = a_kubelet_tick_writes_the_lease().await;

    assert_eq!(
        NODE_LEASE.contains(PENDING_NOTE),
        writes,
        "engenho-runtime/src/node_lease.rs and the kubelet disagree about the Lease's \
         writers. A kubelet tick wrote this node's Lease: {writes}. The `{PENDING_NOTE}` \
         Tier bullet is there: {}. If the tick no longer writes, T1.3c has landed — delete \
         that bullet, the lease child is the only writer. If it does write and the bullet \
         is gone, the Lease has two writers and the doc says it has one.",
        NODE_LEASE.contains(PENDING_NOTE)
    );

    assert_eq!(
        RUNTIME.contains(KUBELET_WRITES_THE_LEASE),
        writes,
        "engenho-runtime/src/runtime.rs and the kubelet disagree about the Lease's \
         writers. A kubelet tick wrote this node's Lease: {writes}. `KUBELET_READS`'s doc \
         still says \"{KUBELET_WRITES_THE_LEASE}\": {}. If the tick no longer writes, \
         reword it: the kubelet writes only the Node, and is woken by the lease child's \
         renewal.",
        RUNTIME.contains(KUBELET_WRITES_THE_LEASE)
    );
}

/// An idle node's Lease is written at the renew cadence, never per tick.
///
/// Twenty-five seconds of once-a-second ticks: exactly one write per
/// [`RENEW_INTERVAL`] — three — which is the lease child's own cadence. A
/// kubelet that renewed on every tick would make every idle reconcile a store
/// write and advance the revision forever, the hot loop the cadence exists to
/// stop; twenty-five writes instead of three.
///
/// The expectation is DERIVED from the same observation the test above holds
/// the prose against, so it is exact on both sides of T1.3c and vacuous on
/// neither: three writes while the kubelet still renews, and zero — asserted,
/// not merely tolerated — once it stops.
#[tokio::test]
async fn an_idle_nodes_lease_is_written_only_at_the_renew_cadence() {
    let span = Duration::from_secs(25);
    let cadence = usize::try_from(span.as_secs().div_ceil(RENEW_INTERVAL.as_secs()))
        .expect("the cadence fits a usize");
    assert_eq!(
        cadence, 3,
        "HARNESS PRECONDITION: 25 s over a 10 s interval"
    );

    let expected = if a_kubelet_tick_writes_the_lease().await {
        cadence
    } else {
        0
    };
    let writes = kubelet_lease_writes(span).await;
    assert_eq!(
        writes.len(),
        expected,
        "an idle node's Lease was written {} times in {span:?}, not {expected}: {writes:?}",
        writes.len()
    );

    let distinct: BTreeSet<&String> = writes.iter().collect();
    assert_eq!(
        distinct.len(),
        writes.len(),
        "two renewals carried the same renewTime, so writes were counted short: {writes:?}"
    );
}
