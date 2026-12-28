use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use engenho_store::{FjallStore, InProcessRouter, StoreMesh, default_config};
use openraft::Config;
use openraft::storage::RaftLogStorage;
use serde::{Deserialize, Serialize};

mod sized;
use sized::{all_of, key, ms, pod, put_of, shape};

const SIZES: &str = "ENGENHO_STORE_CATCH_UP_SIZES";
const CHILD: &str = "ENGENHO_STORE_CATCH_UP_CHILD";
const DEFAULT_SIZES: &str = "10000";
const SMALLEST: usize = 10_000;
const PHASE: Duration = Duration::from_secs(15);
const BOUND: Duration = Duration::from_secs(600);

#[derive(Debug, Serialize, Deserialize)]
struct Writes {
    seconds: f64,
    count: usize,
    p50_ms: f64,
    p99_ms: f64,
    max_ms: f64,
}

#[derive(Debug, Serialize, Deserialize)]
struct CatchUp {
    shape: String,
    objects: usize,
    object_bytes: usize,
    voter_missing: Writes,
    voter_catching_up: Writes,
    all_present: Writes,
    /// How often a write found nobody who leads, and was asked again.
    asked_again: usize,
}

/// The members a writer knows. It writes to who leads, as a client does, and a
/// leader may change under it.
struct Writer<'a> {
    members: Vec<&'a StoreMesh>,
    asked_again: &'a AtomicUsize,
}

impl Writer<'_> {
    async fn put(&self, i: usize, round: usize) -> Duration {
        let started = Instant::now();
        loop {
            for member in &self.members {
                if member.is_leader().await && member.propose(put_of(i, round)).await.is_ok() {
                    return started.elapsed();
                }
            }
            self.asked_again.fetch_add(1, Ordering::Relaxed);
            assert!(started.elapsed() < BOUND, "nobody took the write of {i}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

fn addr(id: u64) -> String {
    format!("in-process://{id}")
}

fn keeps_no_log_behind_a_snapshot() -> Arc<Config> {
    Arc::new(Config {
        max_in_snapshot_log_to_keep: 0,
        ..default_config("store-catch-up").unwrap().as_ref().clone()
    })
}

async fn start(id: u64, router: &InProcessRouter, dir: &Path) -> StoreMesh {
    StoreMesh::start_durable_with(
        id,
        addr(id),
        router.clone(),
        keeps_no_log_behind_a_snapshot(),
        dir,
        shape().1,
    )
    .await
    .unwrap()
}

async fn write_until(to: &Writer<'_>, objects: usize, round: usize, done: &AtomicBool) -> Writes {
    let started = Instant::now();
    let mut took = Vec::new();
    while took.is_empty() || !done.load(Ordering::Relaxed) {
        took.push(to.put(took.len() * 7919 % objects, round).await);
    }
    let seconds = started.elapsed().as_secs_f64();
    took.sort_unstable();
    Writes {
        seconds,
        count: took.len(),
        p50_ms: ms(took[took.len() / 2]),
        p99_ms: ms(took[took.len() * 99 / 100]),
        max_ms: ms(took[took.len() - 1]),
    }
}

async fn write_for(to: &Writer<'_>, objects: usize, round: usize, time: Duration) -> Writes {
    let done = AtomicBool::new(false);
    let (writes, ()) = tokio::join!(write_until(to, objects, round, &done), async {
        tokio::time::sleep(time).await;
        done.store(true, Ordering::Relaxed);
    });
    writes
}

async fn last_purged(dir: &Path) -> Option<u64> {
    let mut store = FjallStore::open_with(dir, shape().1).unwrap();
    let state = store.get_log_state().await.unwrap();
    state.last_purged_log_id.map(|id| id.index)
}

async fn measure(objects: usize) -> CatchUp {
    let tmp = tempfile::tempdir().unwrap();
    let dir = |id: u64| tmp.path().join(id.to_string());
    let router = InProcessRouter::new();
    let first = start(1, &router, &dir(1)).await;
    let second = start(2, &router, &dir(2)).await;
    first
        .initialize_with_voters((1..=3).map(|id| (id, addr(id))).collect())
        .await
        .unwrap();
    let (leader, follower, leader_dir) = tokio::time::timeout(BOUND, async {
        loop {
            if first.is_leader().await {
                return (&first, &second, dir(1));
            }
            if second.is_leader().await {
                return (&second, &first, dir(2));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let asked_again = AtomicUsize::new(0);
    let mut to = Writer {
        members: vec![leader, follower],
        asked_again: &asked_again,
    };
    all_of(0..objects, |i| to.put(i, 0)).await;
    let voter_missing = write_for(&to, objects, 1, PHASE).await;

    let head = leader.current_revision().await;
    let third = start(3, &router, &dir(3)).await;
    to.members.push(&third);
    let done = AtomicBool::new(false);
    let (voter_catching_up, ()) = tokio::join!(write_until(&to, objects, 2, &done), async {
        let caught_up = third.wait_for_revision(head, BOUND).await;
        done.store(true, Ordering::Relaxed);
        assert!(caught_up, "the third voter never caught up");
    });

    let all_present = write_for(&to, objects, 3, PHASE).await;

    let mut head = leader.current_revision().await;
    for voter in [follower, &third] {
        head = head.max(voter.current_revision().await);
    }
    for voter in [leader, follower, &third] {
        assert!(voter.wait_for_revision(head, BOUND).await);
        let held = voter.list_at_revision("", "v1", "Pod", None).await.0;
        assert_eq!(held.len(), objects);
    }
    assert!(leader.get(&key(objects - 1)).await.is_some());

    third.terminate().await.unwrap();
    first.terminate().await.unwrap();
    second.terminate().await.unwrap();
    assert!(
        last_purged(&leader_dir).await > Some(1),
        "HARNESS: the log must be gone, or the third voter was never sent the whole state"
    );
    CatchUp {
        shape: shape().0,
        objects,
        object_bytes: serde_json::to_vec(&pod(objects - 1, 0)).unwrap().len(),
        voter_missing,
        voter_catching_up,
        all_present,
        asked_again: asked_again.into_inner(),
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run by the_store_says_how_long_a_late_voter_holds_its_writes, one process for each size"]
async fn one_size() {
    let asked = std::env::var(CHILD).unwrap();
    let (objects, answer) = asked.split_once(' ').unwrap();
    let said = measure(objects.parse().unwrap()).await;
    std::fs::write(answer, serde_json::to_vec(&said).unwrap()).unwrap();
}

#[test]
fn the_store_says_how_long_a_late_voter_holds_its_writes() {
    let sizes = std::env::var(SIZES).unwrap_or_else(|_| DEFAULT_SIZES.into());
    let sizes: Vec<usize> = sizes
        .split(',')
        .map(|s| s.trim().parse().unwrap())
        .collect();
    let answers = tempfile::tempdir().unwrap();
    for objects in sizes {
        assert!(
            objects >= SMALLEST,
            "{objects} objects write too little for the log to be purged"
        );
        let answer = answers.path().join(objects.to_string());
        let ran = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "one_size", "--ignored", "--nocapture"])
            .env(CHILD, format!("{objects} {}", answer.display()))
            .status()
            .unwrap();
        assert!(
            ran.success(),
            "a late voter was not given {objects} objects: {ran}"
        );
        let line = std::fs::read_to_string(&answer).unwrap();
        let said: CatchUp = serde_json::from_str(&line).unwrap();
        println!("STORE_CATCH_UP {line}");
        for phase in [said.voter_missing, said.voter_catching_up, said.all_present] {
            assert!(phase.count > 0 && phase.p50_ms <= phase.max_ms);
        }
    }
}
