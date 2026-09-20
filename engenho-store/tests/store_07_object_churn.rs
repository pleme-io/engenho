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

use engenho_store::command::TxnOp;
use engenho_store::{
    CHURN_BUDGET, InProcessRouter, Reason, ResourceCommand, ResourceKey, ResourceOp, StoreMesh,
    UNSCOPED, default_config, scoped,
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
        for generation in 0..=u64::from(CHURN_BUDGET) {
            let applied = mesh.propose(put("churner", generation)).await.expect("put");
            assert!(
                applied.op.is_landed_change(),
                "each Put carries a new body, so each one must land"
            );
        }
    })
    .await;

    let report = mesh.object_churn();
    assert_eq!(report.rows.len(), 1, "one object, one controller, one row");
    assert_eq!(
        report.rows[0].key,
        pod_key("churner"),
        "the row must name the OBJECT — a rate without one is a suspect with no evidence"
    );
    assert_eq!(report.rows[0].controller, "ping");
    assert_eq!(report.rows[0].landed_writes, CHURN_BUDGET + 1);
    assert_eq!(
        report.untracked_writes, 0,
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
        for _ in 0..=u64::from(CHURN_BUDGET) {
            let applied = mesh.propose(put("settled", 0)).await.expect("put");
            assert_eq!(
                applied.op,
                ResourceOp::Unchanged,
                "an identical Put consumes no revision and fires no event"
            );
        }
    })
    .await;

    let report = mesh.object_churn();
    assert!(
        report.rows.is_empty(),
        "a reconciler that changes nothing must not be reported as churning: {:?}",
        report.rows
    );
    assert_eq!(
        (report.untracked_writes, report.multi_key_writes),
        (0, 0),
        "and the silence must be a REAL silence — neither a full table nor \
         a write the detector could not key"
    );

    mesh.terminate().await.expect("terminate");
}

/// A write made outside any scope is attributed to a NAME, `unscoped` — it
/// is neither dropped nor folded into whichever controller ran last.
#[tokio::test]
async fn a_write_outside_a_scope_is_attributed_to_unscoped() {
    let mesh = leading_mesh("engenho-store-store07-unscoped").await;

    for generation in 0..=u64::from(CHURN_BUDGET) {
        mesh.propose(put("anonymous", generation))
            .await
            .expect("put");
    }

    let report = mesh.object_churn();
    assert_eq!(report.rows.len(), 1);
    assert_eq!(report.rows[0].controller, UNSCOPED);
    assert_eq!(report.rows[0].key, pod_key("anonymous"));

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
            for g in start..=start + u64::from(CHURN_BUDGET) {
                mesh.propose(put("shared", g)).await.expect("put");
            }
        })
        .await;
        generation += u64::from(CHURN_BUDGET) + 1;
    }

    let report = mesh.object_churn();
    let mut named: Vec<&str> = report.rows.iter().map(|row| row.controller).collect();
    named.sort_unstable();
    assert_eq!(named, ["alpha", "beta"]);
    assert!(report.rows.iter().all(|row| row.key == pod_key("shared")));

    mesh.terminate().await.expect("terminate");
}

/// Writes under the budget are not reported. Without this the suite would
/// pass on a detector that reports everything, which names every object in
/// the cluster and therefore none of them.
#[tokio::test]
async fn a_reconciler_inside_its_budget_is_quiet() {
    let mesh = leading_mesh("engenho-store-store07-budget").await;

    scoped("ping", async {
        for generation in 0..u64::from(CHURN_BUDGET) {
            mesh.propose(put("busy", generation)).await.expect("put");
        }
    })
    .await;

    let report = mesh.object_churn();
    assert!(
        report.rows.is_empty(),
        "exactly the budget is the last quiet value: {:?}",
        report.rows
    );
    assert_eq!(report.tracked, 1, "it is counted, just not reported");

    mesh.terminate().await.expect("terminate");
}

/// A real transaction through a real mesh lands a write that NO row can
/// carry — it touches two objects, so there is no single one to key a row
/// by. It must still be counted, in its own field.
///
/// Without this the store would answer a cluster whose writes are all
/// transactional with empty rows and zero misses, which reads as a quiet
/// cluster. That is absence rendered as a verdict, and it is the failure
/// mode this whole report shape exists to refuse.
#[tokio::test]
async fn a_transaction_is_counted_where_no_row_can_carry_it() {
    let mesh = leading_mesh("engenho-store-store07-txn").await;

    scoped("txn-writer", async {
        for generation in 0..=u64::from(CHURN_BUDGET) {
            let txn = ResourceCommand::Txn {
                compares: Vec::new(),
                success: vec![
                    TxnOp::Put {
                        key: pod_key("left"),
                        value: serde_json::json!({"spec": {"generation": generation}}),
                    },
                    TxnOp::Put {
                        key: pod_key("right"),
                        value: serde_json::json!({"spec": {"generation": generation}}),
                    },
                ],
                failure: Vec::new(),
                reason: Reason::Controller,
            };
            let applied = mesh.propose(txn).await.expect("txn");
            assert!(
                applied.op.is_landed_change(),
                "an unconditional Txn whose branch writes must land"
            );
        }
    })
    .await;

    let report = mesh.object_churn();
    assert!(
        report.rows.is_empty(),
        "a transaction names no single object, so it can never be a row: {:?}",
        report.rows
    );
    assert_eq!(
        report.multi_key_writes,
        u64::from(CHURN_BUDGET) + 1,
        "but the writes are counted, so empty rows are not read as silence"
    );
    assert_eq!(
        report.untracked_writes, 0,
        "and an unkeyable write is not a full table — the two silences \
         have different fixes"
    );

    mesh.terminate().await.expect("terminate");
}
