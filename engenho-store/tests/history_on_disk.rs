use std::path::Path;
use std::time::Duration;

use engenho_store::{
    ChangeKind, ChangeSignal, InProcessRouter, Reason, ResourceCommand, ResourceKey, Revision,
    StoreMesh, StoreOptions, StoreShape, WatchGone, WatchOpts, default_config,
};
use serde_json::json;

const BOUND: Duration = Duration::from_secs(30);
const LONG: Duration = Duration::from_secs(300);

fn key(kind: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", kind, "default", name)
}

async fn start(dir: &Path, shape: StoreShape, history: Duration) -> StoreMesh {
    let options = StoreOptions {
        shape,
        history,
        ..StoreOptions::default()
    };
    let mesh = StoreMesh::start_durable_with(
        1,
        "in-process://1".into(),
        InProcessRouter::new(),
        default_config("history").unwrap(),
        dir,
        options,
    )
    .await
    .unwrap();
    mesh.initialize_if_fresh().await.unwrap();
    assert!(mesh.wait_for_leadership(BOUND).await);
    mesh
}

async fn put(mesh: &StoreMesh, kind: &str, name: &str, value: &str) -> Revision {
    let body = json!({"data": {"k": value}});
    let put = ResourceCommand::put(key(kind, name), body, Reason::Operator);
    Revision(mesh.propose(put).await.unwrap().revision)
}

fn from(from: Revision, sees_light: bool) -> WatchOpts {
    WatchOpts {
        sees_light,
        ..WatchOpts::live_tail(from, 64)
    }
}

type Seen = (String, ChangeKind, Option<String>, Option<String>);

async fn next(mesh: &StoreMesh, opts: WatchOpts, n: usize) -> Vec<Seen> {
    let mut watch = mesh.watch_from(opts).await.unwrap();
    let mut seen = Vec::new();
    while seen.len() < n {
        let signal = tokio::time::timeout(BOUND, watch.next_change())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let ChangeSignal::Change(change) = signal {
            let k = |value: &serde_json::Value| value["data"]["k"].as_str().map(str::to_owned);
            seen.push((
                change.key.name.clone(),
                change.kind,
                k(&change.value),
                change.prior.as_ref().and_then(k),
            ));
        }
    }
    seen
}

fn some(text: &str) -> Option<String> {
    Some(text.into())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_watch_goes_on_after_a_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("store");
    let mesh = start(&dir, StoreShape::Records, LONG).await;
    put(&mesh, "ConfigMap", "a", "1").await;
    let last_seen = put(&mesh, "Secret", "s", "bm90LW9uLXRoZS1kaXNr").await;
    put(&mesh, "ConfigMap", "a", "2").await;
    put(&mesh, "Secret", "s", "bmV3").await;
    let gone = ResourceCommand::delete(key("ConfigMap", "a"), Reason::Operator);
    mesh.propose(gone).await.unwrap();
    mesh.terminate().await.unwrap();

    for restart in 0..2 {
        let mesh = start(&dir, StoreShape::Records, LONG).await;
        let mut want = vec![
            ("a".to_owned(), ChangeKind::Put, some("2"), some("1")),
            (
                "s".into(),
                ChangeKind::Put,
                some("bmV3"),
                some("bm90LW9uLXRoZS1kaXNr"),
            ),
            ("a".into(), ChangeKind::Delete, some("2"), some("2")),
        ];
        want.extend((0..restart).map(|n| (format!("later-{n}"), ChangeKind::Put, some("x"), None)));
        for sees_light in [false, true] {
            assert_eq!(
                next(&mesh, from(last_seen, sees_light), want.len()).await,
                want
            );
        }
        put(&mesh, "ConfigMap", &format!("later-{restart}"), "x").await;
        mesh.terminate().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_is_older_than_the_declared_time_is_listed_again() {
    let short = Duration::from_millis(1);
    for (shape, history, goes_on) in [
        (StoreShape::Records, LONG, true),
        (StoreShape::Records, short, false),
        (StoreShape::Records, Duration::ZERO, false),
        (StoreShape::Image, LONG, false),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("store");
        let mesh = start(&dir, shape, history).await;
        let last_seen = put(&mesh, "ConfigMap", "a", "1").await;
        put(&mesh, "ConfigMap", "a", "2").await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        put(&mesh, "ConfigMap", "a", "3").await;
        mesh.terminate().await.unwrap();

        let mesh = start(&dir, shape, history).await;
        let watch = mesh.watch_from(from(last_seen, false)).await;
        let refused = matches!(watch, Err(WatchGone::CompactedTooOld { .. }));
        assert_eq!(refused, !goes_on, "{shape:?} {history:?}");
        mesh.terminate().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_engenho_that_kept_no_history_leaves_no_gap_in_it() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("store");
    let mut last_seen = Revision::ZERO;
    for (n, history) in [LONG, Duration::ZERO, LONG].into_iter().enumerate() {
        let mesh = start(&dir, StoreShape::Records, history).await;
        if n < 2 {
            last_seen = put(&mesh, "ConfigMap", &format!("map-{n}"), "1").await;
            put(&mesh, "ConfigMap", &format!("next-{n}"), "1").await;
        } else {
            let watch = mesh.watch_from(from(last_seen, false)).await;
            assert!(matches!(watch, Err(WatchGone::CompactedTooOld { .. })));
        }
        mesh.terminate().await.unwrap();
    }
}
