use std::path::Path;
use std::time::{Duration, Instant};

use engenho_store::{InProcessRouter, StoreMesh, default_config};
use serde::{Deserialize, Serialize};

mod sized;
use sized::{all_of, key, ms, pod, put_of, shape};

const SIZES: &str = "ENGENHO_STORE_SIZES";
const CHILD: &str = "ENGENHO_STORE_SIZE_CHILD";
const DEFAULT_SIZES: &str = "1000";
const SMALLEST: usize = 1000;
const SERIAL_WRITES: usize = 256;
const CONCURRENT_WRITES: usize = 2048;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoreSize {
    shape: String,
    objects: usize,
    object_bytes: usize,
    fill_seconds: f64,
    write_p50_ms: f64,
    write_p99_ms: f64,
    write_max_ms: f64,
    writes_per_second: f64,
    kib_written_per_write: Option<f64>,
    get_us: f64,
    list_ms: f64,
    memory_mib: Option<f64>,
    memory_peak_mib: Option<f64>,
    disk_mib: f64,
    start_ms: f64,
    objects_after_start: usize,
}

/// The worst a store may measure. What is counted (bytes, memory) sits close to
/// what was measured on 2026-12-28; what is timed is some five times wider,
/// because the machine that measures has other work.
#[derive(Clone, Copy, Debug)]
struct Limits {
    memory_mib: f64,
    memory_kib_per_object: f64,
    kib_written_per_write: f64,
    write_p50_ms: f64,
    write_p99_ms: f64,
    write_max_ms: f64,
    writes_per_second: f64,
    get_us: f64,
    start_ms: f64,
    start_us_per_object: f64,
}

const RECORDS: Limits = Limits {
    memory_mib: 220.0,
    memory_kib_per_object: 48.0,
    kib_written_per_write: 24.0,
    write_p50_ms: 8.0,
    write_p99_ms: 30.0,
    write_max_ms: 200.0,
    writes_per_second: 120.0,
    get_us: 100.0,
    start_ms: 500.0,
    start_us_per_object: 150.0,
};

const IMAGE: Limits = Limits {
    memory_mib: 280.0,
    memory_kib_per_object: 56.0,
    kib_written_per_write: 2048.0,
    write_max_ms: 10_000.0,
    start_us_per_object: 250.0,
    ..RECORDS
};

/// What a store is held to. A build without optimisation is not what ships, and
/// it runs beside every other test, so its times say nothing; what it counts does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Held {
    ToItsCounts,
    ToItsTimesToo,
}

impl Held {
    const fn of_this_build() -> Self {
        if cfg!(debug_assertions) {
            Self::ToItsCounts
        } else {
            Self::ToItsTimesToo
        }
    }
}

impl StoreSize {
    fn worse_than(&self, limits: &Limits, held: Held) -> Vec<String> {
        #[allow(clippy::cast_precision_loss)]
        let objects = self.objects as f64;
        let memory = limits.memory_mib + limits.memory_kib_per_object * objects / 1024.0;
        let start = limits.start_ms + limits.start_us_per_object * objects / 1000.0;
        let counted = [
            ("memory_peak_mib", self.memory_peak_mib, memory),
            (
                "kib_written_per_write",
                self.kib_written_per_write,
                limits.kib_written_per_write,
            ),
        ];
        let timed = [
            ("write_p50_ms", Some(self.write_p50_ms), limits.write_p50_ms),
            ("write_p99_ms", Some(self.write_p99_ms), limits.write_p99_ms),
            ("write_max_ms", Some(self.write_max_ms), limits.write_max_ms),
            ("get_us", Some(self.get_us), limits.get_us),
            ("start_ms", Some(self.start_ms), start),
        ];
        let times = held == Held::ToItsTimesToo;
        let slow = (times && self.writes_per_second < limits.writes_per_second).then(|| {
            let least = limits.writes_per_second;
            format!(
                "writes_per_second {} is under {least}",
                self.writes_per_second
            )
        });
        counted
            .into_iter()
            .chain(timed.into_iter().filter(|_| times))
            .filter_map(|(name, said, limit)| {
                let said = said?;
                (said > limit).then(|| format!("{name} {said} is over {limit}"))
            })
            .chain(slow)
            .collect()
    }
}

fn limits(shape: &str) -> &'static Limits {
    match shape {
        "image" => &IMAGE,
        "records" => &RECORDS,
        other => panic!("no limits for {other}"),
    }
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

fn memory_mib(field: &str) -> Option<f64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with(field))?;
    let kib: f64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib / 1024.0)
}

fn bytes_written() -> Option<u64> {
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    let line = io.lines().find(|l| l.starts_with("wchar:"))?;
    line.split_whitespace().nth(1)?.parse().ok()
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

async fn put(store: &StoreMesh, i: usize, round: usize) -> Duration {
    let command = put_of(i, round);
    let started = Instant::now();
    store.propose(command).await.unwrap();
    started.elapsed()
}

async fn measure(objects: usize) -> StoreSize {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path()).await;

    let fill = all_of(0..objects, |i| put(&store, i, 0)).await;

    let mut serial = Vec::with_capacity(SERIAL_WRITES);
    let written = bytes_written();
    for n in 0..SERIAL_WRITES {
        serial.push(put(&store, n * 7919 % objects, 1).await);
    }
    serial.sort_unstable();
    let written = written
        .zip(bytes_written())
        .map(|(before, after)| after - before);

    let busy = all_of((0..CONCURRENT_WRITES).map(|n| n * 104_729 % objects), |i| {
        put(&store, i, 2)
    })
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
        kib_written_per_write: written.map(|w| w as f64 / 1024.0 / SERIAL_WRITES as f64),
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
        let worse = said.worse_than(limits(&said.shape), Held::of_this_build());
        assert!(worse.is_empty(), "{objects} objects: {worse:?}");
    }
}

#[test]
fn a_slower_store_is_refused_before_it_ships() {
    let good = StoreSize {
        shape: "records".into(),
        objects: 100_000,
        object_bytes: 1219,
        fill_seconds: 175.2,
        write_p50_ms: 1.66,
        write_p99_ms: 3.96,
        write_max_ms: 6.37,
        writes_per_second: 483.0,
        kib_written_per_write: Some(12.0),
        get_us: 19.1,
        list_ms: 1601.0,
        memory_mib: Some(4069.0),
        memory_peak_mib: Some(4079.0),
        disk_mib: 172.0,
        start_ms: 3145.0,
        objects_after_start: 100_000,
    };
    assert!(good.worse_than(&RECORDS, Held::ToItsTimesToo).is_empty());
    type Harm = (&'static str, fn(&mut StoreSize));
    let harms: [Harm; 8] = [
        ("memory_peak_mib", |s| s.memory_peak_mib = Some(5000.0)),
        ("kib_written_per_write", |s| {
            s.kib_written_per_write = Some(60.0);
        }),
        ("write_p50_ms", |s| s.write_p50_ms = 10.0),
        ("write_p99_ms", |s| s.write_p99_ms = 61.0),
        ("write_max_ms", |s| s.write_max_ms = 1685.0),
        ("writes_per_second", |s| s.writes_per_second = 61.0),
        ("get_us", |s| s.get_us = 1000.0),
        ("start_ms", |s| s.start_ms = 20_000.0),
    ];
    for (name, harm) in harms {
        let mut bad = good.clone();
        harm(&mut bad);
        let worse = bad.worse_than(limits("records"), Held::ToItsTimesToo);
        assert_eq!(worse.len(), 1, "{name}: {worse:?}");
        assert!(worse[0].starts_with(name), "{worse:?}");
        let counts = ["memory_peak_mib", "kib_written_per_write"].contains(&name);
        let worse = bad.worse_than(limits("records"), Held::ToItsCounts);
        assert_eq!(!worse.is_empty(), counts, "{name}: {worse:?}");
    }
}
