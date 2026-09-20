//! store-07 — the store counts the writes that LANDED, and names who made
//! them.
//!
//! What is pinned here is not "a counter exists". It is the one distinction
//! the detector is for: a controller that rewrites an object every tick and
//! a controller that writes the same bytes every tick look IDENTICAL from
//! the controller's own side — both report changed-nothing, because the
//! counter that would tell them apart is the one the bug is in. They differ
//! at the store, and only by OUTCOME: the first consumes a revision and
//! wakes every watcher, the second is `Unchanged` and does nothing at all.
//!
//! So the suite drives real proposals through a real mesh and asserts the
//! store separates them — plus that the row carries the OBJECT and the
//! CONTROLLER, since a rate with neither names no suspect and no evidence.
//!
//! The window is 60 seconds wide and this runs in milliseconds, so every
//! write a test makes is inside it: no sleeping, no clock control, and no
//! dependence on how fast the machine is.

use std::time::Duration;

use engenho_store::{
    InProcessRouter, Reason, ResourceCommand, ResourceKey, ResourceOp, StoreMesh, UNSCOPED,
    WINDOW_BUDGET, default_config, scoped,
};

fn pod_key(name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", name)
}

/// A Put whose body carries `generation`, so consecutive values differ.
fn put(name: &str, generation: u64) -> ResourceCommand {
    ResourceCommand::Put {
        key: pod_key(name),
        value: serde_json::json!({"spec": {"image": "img", "generation": generation}}),
        expected: None,
        reason: Reason::Controller,
    }
}

async fn leading_mesh(cluster: &str) -> StoreMesh {
    let mesh = StoreMesh::start(
        1,
        "in-process://1".into(),
        InProcessRouter::new(),
        default_config(cluster).expect("config"),
    )
    .await
    .expect("start");
    mesh.initialize_singleton().await.expect("initialize");
    assert!(
        mesh.wait_for_leadership(Duration::from_secs(5)).await,
        "a sole voter must lead before it can be written to"
    );
    mesh
}

/// Over-budget writes that CHANGE the object are reported, and the row says
/// which object and which controller.
#[tokio::test]
async fn a_controller_that_rewrites_one_object_every_tick_is_named() {
    let mesh = leading_mesh("engenho-store-store07-changed").await;

    scoped("ping", async {
        for generation in 0..=u64::from(WINDOW_BUDGET) {
            let applied = mesh.propose(put("churner", generation)).await.expect("put");
            assert!(
                applied.op.is_landed_change(),
                "each Put carries a new body, so each one must land"
            );
        }
    })
    .await;

    let rates = mesh.propose_rates();
    assert_eq!(rates.rows.len(), 1, "one object, one controller, one row");
    assert_eq!(
        rates.rows[0].key,
        pod_key("churner"),
        "the row must name the OBJECT — a rate without one is a suspect with no evidence"
    );
    assert_eq!(rates.rows[0].controller, "ping");
    assert_eq!(rates.rows[0].landed_writes, WINDOW_BUDGET + 1);
    assert_eq!(
        rates.untracked_writes, 0,
        "the table had room, so the rows are the whole truth"
    );

    mesh.terminate().await.expect("terminate");
}

/// The SAME number of writes of the SAME bytes is a settled reconciler, and
/// it must produce no row at all. This is the half that the naive detector
/// — count every proposal — gets wrong, and it is the half that matters:
/// firing here would accuse exactly the controllers that are working.
#[tokio::test]
async fn a_controller_that_rewrites_identical_bytes_is_not_named() {
    let mesh = leading_mesh("engenho-store-store07-unchanged").await;

    scoped("ping", async {
        // The first write creates the object; every one after it is byte
        // identical, so the state machine answers `Unchanged`.
        let created = mesh.propose(put("settled", 0)).await.expect("put");
        assert_eq!(created.op, ResourceOp::Created);
        for _ in 0..=u64::from(WINDOW_BUDGET) {
            let applied = mesh.propose(put("settled", 0)).await.expect("put");
            assert_eq!(
                applied.op,
                ResourceOp::Unchanged,
                "an identical Put consumes no revision and fires no event"
            );
        }
    })
    .await;

    let rates = mesh.propose_rates();
    assert!(
        rates.rows.is_empty(),
        "a reconciler that changes nothing must not be reported as churning: {:?}",
        rates.rows
    );
    assert_eq!(
        rates.untracked_writes, 0,
        "and the silence must be a real silence, not a full table"
    );

    mesh.terminate().await.expect("terminate");
}

/// A write made outside any scope is attributed to a NAME, `unscoped` — it
/// is neither dropped nor folded into whichever controller ran last.
#[tokio::test]
async fn a_write_outside_a_scope_is_attributed_to_unscoped() {
    let mesh = leading_mesh("engenho-store-store07-unscoped").await;

    for generation in 0..=u64::from(WINDOW_BUDGET) {
        mesh.propose(put("anonymous", generation))
            .await
            .expect("put");
    }

    let rates = mesh.propose_rates();
    assert_eq!(rates.rows.len(), 1);
    assert_eq!(rates.rows[0].controller, UNSCOPED);
    assert_eq!(rates.rows[0].key, pod_key("anonymous"));

    mesh.terminate().await.expect("terminate");
}

/// Two controllers writing the same object are two rows. Merging them would
/// leave the loudest question — WHICH controller — unanswered at exactly
/// the moment it is being asked.
#[tokio::test]
async fn two_controllers_on_one_object_are_two_rows() {
    let mesh = leading_mesh("engenho-store-store07-two").await;

    let mut generation = 0u64;
    for name in ["alpha", "beta"] {
        let start = generation;
        scoped(name, async {
            for g in start..=start + u64::from(WINDOW_BUDGET) {
                mesh.propose(put("shared", g)).await.expect("put");
            }
        })
        .await;
        generation += u64::from(WINDOW_BUDGET) + 1;
    }

    let rates = mesh.propose_rates();
    let mut named: Vec<&str> = rates.rows.iter().map(|row| row.controller).collect();
    named.sort_unstable();
    assert_eq!(named, ["alpha", "beta"]);
    assert!(rates.rows.iter().all(|row| row.key == pod_key("shared")));

    mesh.terminate().await.expect("terminate");
}

/// Writes under the budget are not reported. Without this the suite would
/// pass on a detector that reports everything, which names every object in
/// the cluster and therefore none of them.
#[tokio::test]
async fn a_reconciler_inside_its_budget_is_quiet() {
    let mesh = leading_mesh("engenho-store-store07-budget").await;

    scoped("ping", async {
        for generation in 0..u64::from(WINDOW_BUDGET) {
            mesh.propose(put("busy", generation)).await.expect("put");
        }
    })
    .await;

    let rates = mesh.propose_rates();
    assert!(
        rates.rows.is_empty(),
        "exactly the budget is the last quiet value: {:?}",
        rates.rows
    );
    assert_eq!(rates.tracked, 1, "it is counted, just not reported");

    mesh.terminate().await.expect("terminate");
}
