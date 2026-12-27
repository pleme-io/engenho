use std::path::Path;
use std::time::{Duration, Instant};

use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, StoreShape, default_config};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::json;

const SIZES: &str = "ENGENHO_STORE_SIZES";
const SHAPE: &str = "ENGENHO_STORE_SHAPE";
const CHILD: &str = "ENGENHO_STORE_SIZE_CHILD";
const DEFAULT_SIZES: &str = "1000";
const SMALLEST: usize = 1000;
const WRITERS: usize = 64;
const SERIAL_WRITES: usize = 256;
const CONCURRENT_WRITES: usize = 2048;

#[derive(Debug, Serialize, Deserialize)]
struct StoreSize {
    shape: String,
    objects: usize,
    object_bytes: usize,
    fill_seconds: f64,
    write_p50_ms: f64,
    write_p99_ms: f64,
    write_max_ms: f64,
    writes_per_second: f64,
    get_us: f64,
    list_ms: f64,
    memory_mib: Option<f64>,
    memory_peak_mib: Option<f64>,
    disk_mib: f64,
    start_ms: f64,
    objects_after_start: usize,
}

fn key(i: usize) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Pod", "default", format!("pod-{i:07}"))
}

fn pod(i: usize, round: usize) -> serde_json::Value {
    let env: Vec<_> = (0..12)
        .map(|n| json!({ "name": format!("SETTING_{n}"), "value": format!("value-{i}-{n}") }))
        .collect();
    json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": format!("pod-{i:07}"),
            "namespace": "default",
            "labels": { "app": format!("app-{}", i % 100), "round": round.to_string() },
            "annotations": { "example.com/checksum": format!("{:064x}", i.wrapping_mul(0x9e37_79b9)) }
        },
        "spec": {
            "nodeName": format!("node-{}", i % 50),
            "containers": [{
                "name": "main",
                "image": format!("registry.example.com/team/app-{}:v1.{}", i % 100, i % 17),
                "env": env,
                "resources": {
                    "requests": { "cpu": "100m", "memory": "128Mi" },
                    "limits": { "cpu": "500m", "memory": "256Mi" }
                }
            }]
        },
        "status": {
            "phase": "Running",
            "podIP": format!("10.{}.{}.{}", i / 65536 % 256, i / 256 % 256, i % 256),
            "conditions": [
                { "type": "Ready", "status": "True", "lastTransitionTime": "2026-01-01T00:00:00Z" },
                { "type": "PodScheduled", "status": "True", "lastTransitionTime": "2026-01-01T00:00:00Z" }
            ]
        }
    })
}

async fn put(store: &StoreMesh, i: usize, round: usize) -> Duration {
    let command = ResourceCommand::Put {
        key: key(i),
        value: pod(i, round),
        expected: None,
        reason: Reason::Operator,
    };
    let started = Instant::now();
    store.propose(command).await.unwrap();
    started.elapsed()
}

async fn put_many(store: &StoreMesh, ids: impl Iterator<Item = usize>, round: usize) -> Duration {
    let started = Instant::now();
    futures::stream::iter(ids)
        .for_each_concurrent(WRITERS, |i| async move {
            put(store, i, round).await;
        })
        .await;
    started.elapsed()
}

async fn open(dir: &Path) -> StoreMesh {
    let store = StoreMesh::start_durable_with(
        1,
        "in-process://1".into(),
        InProcessRouter::new(),
        default_config("store-size").unwrap(),
        dir,
        shape().1,
    )
    .await
    .unwrap();
    store.initialize_if_fresh().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(120)).await);
    store
}

fn shape() -> (String, StoreShape) {
    let asked = std::env::var(SHAPE).unwrap_or_else(|_| "image".into());
    let shape = match asked.as_str() {
        "image" => StoreShape::Image,
        "records" => StoreShape::Records,
        other => panic!("{SHAPE} is image or records, not {other}"),
    };
    (asked, shape)
}

fn memory_mib(field: &str) -> Option<f64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with(field))?;
    let kib: f64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib / 1024.0)
}

fn bytes_under(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let meta = entry.metadata().unwrap();
            if meta.is_dir() {
                bytes_under(&entry.path())
            } else {
                meta.len()
            }
        })
        .sum()
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

async fn measure(objects: usize) -> StoreSize {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path()).await;

    let fill = put_many(&store, 0..objects, 0).await;

    let mut serial = Vec::with_capacity(SERIAL_WRITES);
    for n in 0..SERIAL_WRITES {
        serial.push(put(&store, n * 7919 % objects, 1).await);
    }
    serial.sort_unstable();

    let busy = put_many(
        &store,
        (0..CONCURRENT_WRITES).map(|n| n * 104_729 % objects),
        2,
    )
    .await;

    let started = Instant::now();
    for n in 0..1000 {
        assert!(store.get(&key(n * 7919 % objects)).await.is_some());
    }
    let get = started.elapsed() / 1000;

    let started = Instant::now();
    let listed = store
        .list_at_revision("", "v1", "Pod", Some("default"))
        .await
        .0;
    let list = started.elapsed();
    assert_eq!(listed.len(), objects);
    drop(listed);

    let memory = memory_mib("VmRSS:");
    let peak = memory_mib("VmHWM:");
    store.terminate().await.unwrap();
    let disk = bytes_under(dir.path());

    let started = Instant::now();
    let store = open(dir.path()).await;
    let start = started.elapsed();
    let after = store
        .list_at_revision("", "v1", "Pod", Some("default"))
        .await
        .0
        .len();
    store.terminate().await.unwrap();

    #[allow(clippy::cast_precision_loss)]
    StoreSize {
        shape: shape().0,
        objects,
        object_bytes: serde_json::to_vec(&pod(objects - 1, 0)).unwrap().len(),
        fill_seconds: fill.as_secs_f64(),
        write_p50_ms: ms(serial[SERIAL_WRITES / 2]),
        write_p99_ms: ms(serial[SERIAL_WRITES * 99 / 100]),
        write_max_ms: ms(serial[SERIAL_WRITES - 1]),
        writes_per_second: CONCURRENT_WRITES as f64 / busy.as_secs_f64(),
        get_us: ms(get) * 1000.0,
        list_ms: ms(list),
        memory_mib: memory,
        memory_peak_mib: peak,
        disk_mib: disk as f64 / (1024.0 * 1024.0),
        start_ms: ms(start),
        objects_after_start: after,
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run by the_store_says_how_fast_and_how_large_it_can_be, one process for each size"]
async fn one_size() {
    let asked = std::env::var(CHILD).unwrap();
    let (objects, answer) = asked.split_once(' ').unwrap();
    let said = measure(objects.parse().unwrap()).await;
    std::fs::write(answer, serde_json::to_vec(&said).unwrap()).unwrap();
}

#[test]
fn the_store_says_how_fast_and_how_large_it_can_be() {
    let sizes = std::env::var(SIZES).unwrap_or_else(|_| DEFAULT_SIZES.into());
    let sizes: Vec<usize> = sizes
        .split(',')
        .map(|s| s.trim().parse().unwrap())
        .collect();
    let answers = tempfile::tempdir().unwrap();
    for objects in sizes {
        assert!(
            objects >= SMALLEST,
            "{objects} objects is too few to measure"
        );
        let answer = answers.path().join(objects.to_string());
        let ran = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "one_size", "--ignored", "--nocapture"])
            .env(CHILD, format!("{objects} {}", answer.display()))
            .status()
            .unwrap();
        assert!(
            ran.success(),
            "the store did not hold {objects} objects: {ran}"
        );
        let line = std::fs::read_to_string(&answer).unwrap();
        let said: StoreSize = serde_json::from_str(&line).unwrap();
        println!("STORE_SIZE {line}");
        assert_eq!(said.objects_after_start, objects);
        assert!(said.object_bytes > 1024 && said.disk_mib > 0.0);
        assert!(said.write_p50_ms <= said.write_p99_ms && said.write_p99_ms <= said.write_max_ms);
        assert!(said.writes_per_second > 0.0 && said.start_ms > 0.0);
        assert_eq!(said.memory_mib.is_some(), cfg!(target_os = "linux"));
    }
}
