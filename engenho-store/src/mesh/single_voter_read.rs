use std::time::Duration;

use crate::testing::Cluster;
use crate::{Reason, ResourceCommand, ResourceKey, Revision};

const ELECT: Duration = Duration::from_secs(10);
const READ_WAIT: Duration = Duration::from_millis(300);

fn put() -> ResourceCommand {
    ResourceCommand::Put {
        key: ResourceKey::namespaced("", "v1", "ConfigMap", "default", "x"),
        value: serde_json::json!({"data": {"k": "v"}}),
        expected: None,
        reason: Reason::Operator,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_voter_leader_reads_linearizably_while_its_raft_core_stalls() {
    let cluster = Cluster::start("single-voter-read", 1).await.unwrap();
    let leader = cluster.leader(ELECT).await.expect("the single voter leads");
    let node = cluster.node(leader);
    let written = node.propose(put()).await.unwrap();
    let (stalled, read) = tokio::join!(
        node.raft
            .with_raft_state(|_| std::thread::sleep(READ_WAIT * 3)),
        async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            node.linearizable_revision(READ_WAIT).await
        },
    );
    stalled.expect("the raft core ran the stall");
    assert_eq!(read, Ok(Revision(written.revision)));
    cluster.terminate().await.unwrap();
}
