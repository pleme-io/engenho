use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{
    FjallStore, InProcessRouter, ResourceKey, Revision, StoreMesh, StoreShape, default_config,
};
use openraft::storage::RaftLogStorage;
use openraft::{Config, SnapshotPolicy};

const BOUND: Duration = Duration::from_secs(30);
const WRITES: usize = 200;

fn key(i: usize) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", format!("pod-{i:03}"))
}

fn put(i: usize, round: usize) -> ResourceCommand {
    ResourceCommand::put(
        key(i),
        serde_json::json!({"spec": {"round": round}}),
        Reason::Operator,
    )
}

fn purging() -> Arc<Config> {
    Arc::new(Config {
        snapshot_policy: SnapshotPolicy::LogsSinceLast(20),
        max_in_snapshot_log_to_keep: 0,
        purge_batch_size: 1,
        ..default_config("store-records").unwrap().as_ref().clone()
    })
}

fn addr(id: u64) -> String {
    format!("in-process://{id}")
}

async fn start(id: u64, router: &InProcessRouter, dir: &Path, shape: StoreShape) -> StoreMesh {
    StoreMesh::start_durable_with(id, addr(id), router.clone(), purging(), dir, shape)
        .await
        .unwrap()
}

async fn everything(
    mesh: &StoreMesh,
) -> (
    Vec<(ResourceKey, engenho_store::ResourceValue)>,
    engenho_store::Revision,
) {
    mesh.list_at_revision("", "v1", "Pod", None).await
}

async fn last_purged(dir: &Path) -> Option<u64> {
    let mut store = FjallStore::open_with(dir, StoreShape::Records).unwrap();
    let state = store.get_log_state().await.unwrap();
    state.last_purged_log_id.map(|id| id.index)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_of_records_outlives_its_purged_log_and_changes_form_both_ways() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("store");
    let mut mesh = start(1, &InProcessRouter::new(), &dir, StoreShape::Image).await;
    mesh.initialize_if_fresh().await.unwrap();
    assert!(mesh.wait_for_leadership(BOUND).await);
    let mut head = 0;
    for (round, shape) in [
        StoreShape::Records,
        StoreShape::Records,
        StoreShape::Image,
        StoreShape::Records,
    ]
    .into_iter()
    .enumerate()
    {
        for i in 0..WRITES {
            head = mesh.propose(put(i, round)).await.unwrap().revision;
        }
        let before = everything(&mesh).await;
        assert_eq!(before.1, Revision(head));
        mesh.terminate().await.unwrap();
        mesh = start(1, &InProcessRouter::new(), &dir, shape).await;
        assert!(mesh.wait_for_leadership(BOUND).await);
        assert_eq!(everything(&mesh).await, before, "opened as {shape:?}");
        assert_eq!(mesh.image_tripwire().await.unwrap().total(), 0);
    }
    mesh.terminate().await.unwrap();
    assert!(last_purged(&dir).await > Some(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_voter_that_missed_a_purged_log_is_given_the_records() {
    for late in [StoreShape::Records, StoreShape::Image] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = |id: u64| tmp.path().join(id.to_string());
        let router = InProcessRouter::new();
        let mut nodes = Vec::new();
        for id in 1..=2 {
            nodes.push(start(id, &router, &dir(id), StoreShape::Records).await);
        }
        nodes[0]
            .initialize_with_voters((1..=3).map(|id| (id, addr(id))).collect())
            .await
            .unwrap();
        let leader = tokio::time::timeout(BOUND, async {
            loop {
                for (at, node) in nodes.iter().enumerate() {
                    if node.is_leader().await {
                        return at;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let mut head = 0;
        for i in 0..WRITES {
            head = nodes[leader].propose(put(i, 0)).await.unwrap().revision;
        }

        let third = start(3, &router, &dir(3), late).await;
        assert!(third.wait_for_revision(Revision(head), BOUND).await);
        let held = everything(&nodes[leader]).await;
        assert_eq!(held.0.len(), WRITES);
        assert_eq!(everything(&third).await, held);

        let leader_dir = dir(u64::try_from(leader).unwrap() + 1);
        third.terminate().await.unwrap();
        for node in nodes {
            node.terminate().await.unwrap();
        }
        assert!(
            last_purged(&leader_dir).await > Some(1),
            "HARNESS: the log must be gone, or the third voter was never sent the records"
        );
    }
}
