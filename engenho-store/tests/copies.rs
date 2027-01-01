use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use engenho_store::copies::{self, CopyFailed, Directory, Place, StoreCopy};
use engenho_store::{
    InProcessRouter, Reason, ResourceCommand, ResourceKey, Revision, StoreError, StoreMesh,
    StoreShape, default_config, keys_dir_for,
};
use serde_json::{Value, json};

const BOUND: Duration = Duration::from_secs(30);
const OBJECTS: usize = 400;
const PIECE: usize = 16 * 1024;
const ME: &str = "in-process://1";

fn key(kind: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", kind, "default", name)
}

fn nth(n: usize) -> ResourceKey {
    key("ConfigMap", &format!("map-{:04}", n % OBJECTS))
}

/// Long enough that no sealed text holds it by chance.
const SECRET: &str = "YSBzZWNyZXQgdGhhdCBubyBjb3B5IG1heSBzYXk=";

fn put(key: ResourceKey, value: Value) -> ResourceCommand {
    ResourceCommand::put(key, value, Reason::Operator)
}

fn write(n: usize) -> ResourceCommand {
    put(
        nth(n),
        json!({"data": {"n": n.to_string(), "fill": "x".repeat(300)}}),
    )
}

async fn start(dir: &Path, shape: StoreShape) -> StoreMesh {
    let mesh = StoreMesh::start_durable_with(
        1,
        ME.into(),
        InProcessRouter::new(),
        default_config("copies").unwrap(),
        dir,
        shape,
    )
    .await
    .unwrap();
    mesh.initialize_if_fresh().await.unwrap();
    assert!(mesh.wait_for_leadership(BOUND).await);
    mesh
}

async fn come_back(
    dir: &Path,
    place: &dyn Place,
    copy: &StoreCopy,
) -> Result<Revision, CopyFailed> {
    copies::come_back(dir, StoreShape::Records, place, copy, (1, ME.into())).await
}

/// A place far away: it takes a piece only once more writes have landed.
struct Far {
    place: Directory,
    written: Arc<AtomicU64>,
}

#[async_trait::async_trait]
impl Place for Far {
    async fn put(&self, name: &str, bytes: Vec<u8>) -> io::Result<()> {
        let before = self.written.load(Ordering::SeqCst);
        tokio::time::timeout(BOUND, async {
            while self.written.load(Ordering::SeqCst) < before + 5 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .map_err(|_| io::Error::other("no write lands while a copy is taken"))?;
        self.place.put(name, bytes).await
    }

    async fn get(&self, name: &str) -> io::Result<Vec<u8>> {
        self.place.get(name).await
    }

    async fn names(&self) -> io::Result<Vec<String>> {
        self.place.names().await
    }

    async fn remove(&self, name: &str) -> io::Result<()> {
        self.place.remove(name).await
    }
}

fn far(tmp: &tempfile::TempDir) -> Directory {
    let far = tmp.path().join("far");
    std::fs::create_dir_all(&far).unwrap();
    Directory(far)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_of_the_store_is_taken_while_writes_go_on() {
    for shape in [StoreShape::Records, StoreShape::Image] {
        let tmp = tempfile::tempdir().unwrap();
        let mesh = Arc::new(start(&tmp.path().join("store"), shape).await);
        let mut said = Vec::new();
        for n in 0..OBJECTS {
            let done = mesh.propose(write(n)).await.unwrap();
            said.push((Revision(done.revision), n));
        }
        let written = Arc::new(AtomicU64::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let writer = tokio::spawn({
            let (mesh, written, stop) = (mesh.clone(), written.clone(), stop.clone());
            async move {
                for n in OBJECTS.. {
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    let done = mesh.propose(write(n)).await.unwrap();
                    said.push((Revision(done.revision), n));
                    written.fetch_add(1, Ordering::SeqCst);
                }
                said
            }
        });
        let place = Far {
            place: far(&tmp),
            written: written.clone(),
        };
        let copy = mesh.copy_to(&place, 1, PIECE).await.unwrap();
        let head = mesh.current_revision().await;
        stop.store(true, Ordering::SeqCst);
        let said = writer.await.unwrap();

        assert_eq!(copy.holds.objects, OBJECTS);
        assert!(copy.holds.revision < head, "{shape:?}");
        let pieces = place.names().await.unwrap().len();
        assert!(pieces > 5, "{pieces}");
        assert_eq!(copies::copies(&place).await.unwrap(), [copy.clone()]);

        let expected: BTreeMap<ResourceKey, usize> = said
            .iter()
            .filter(|(revision, _)| *revision <= copy.holds.revision)
            .map(|(_, n)| (nth(*n), *n))
            .collect();
        let dir = tmp.path().join("again");
        let (from, to) = (keys_dir_for(&tmp.path().join("store")), keys_dir_for(&dir));
        std::fs::create_dir(&to).unwrap();
        for key in std::fs::read_dir(from).unwrap() {
            let key = key.unwrap();
            std::fs::copy(key.path(), to.join(key.file_name())).unwrap();
        }
        come_back(&dir, &place.place, &copy).await.unwrap();
        let again = start(&dir, StoreShape::Records).await;
        for (key, n) in &expected {
            let held = again.get(key).await.unwrap();
            assert_eq!(
                held["data"]["n"],
                n.to_string(),
                "{shape:?} {}",
                key.label()
            );
        }
        again.terminate().await.unwrap();
        Arc::try_unwrap(mesh)
            .ok()
            .unwrap()
            .terminate()
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_came_back_goes_on_above_every_number_it_gave() {
    let tmp = tempfile::tempdir().unwrap();
    let (dir, place) = (tmp.path().join("store"), far(&tmp));
    let mesh = start(&dir, StoreShape::Records).await;
    mesh.propose(write(1)).await.unwrap();
    mesh.propose(put(key("Secret", "door"), json!({"data": {"k": SECRET}})))
        .await
        .unwrap();
    let copy = mesh.copy_to(&place, 7, PIECE).await.unwrap();
    let after = mesh.propose(write(2)).await.unwrap().revision;
    mesh.terminate().await.unwrap();
    for name in place.names().await.unwrap() {
        let bytes = place.get(&name).await.unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains(SECRET), "{name}");
    }

    let taken = come_back(&dir, &place, &copy).await.unwrap_err();
    assert!(taken.to_string().contains("already"), "{taken}");
    let keys = keys_dir_for(&dir);
    let kept = tmp.path().join("keys");
    std::fs::rename(&keys, &kept).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    let no_key = come_back(&dir, &place, &copy).await.unwrap_err();
    assert!(
        matches!(
            no_key,
            CopyFailed::Store(StoreError::SecretUnreadable { .. })
        ),
        "{no_key}"
    );
    assert!(!dir.exists() && !keys.exists(), "nothing was made");
    std::fs::rename(&kept, &keys).unwrap();

    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("half"), b"an earlier try").unwrap();
    std::fs::write(tmp.path().join("store.coming-back"), b"").unwrap();
    assert!(copies::holds_nothing(&dir));
    let from = come_back(&dir, &place, &copy).await.unwrap();
    assert!(from > Revision(after));
    assert!(!copies::holds_nothing(&dir) && !dir.join("half").exists());

    for _ in 0..2 {
        let mesh = start(&dir, StoreShape::Records).await;
        assert!(mesh.current_revision().await >= from);
        assert_eq!(
            mesh.get(&key("Secret", "door")).await.unwrap()["data"]["k"],
            SECRET
        );
        assert!(mesh.get(&nth(1)).await.is_some());
        assert!(mesh.get(&nth(2)).await.is_none(), "it came after the copy");
        assert!(Revision(mesh.propose(write(3)).await.unwrap().revision) > from);
        mesh.terminate().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_came_back_never_gives_a_number_or_a_uid_twice() {
    let tmp = tempfile::tempdir().unwrap();
    let (dir, place) = (tmp.path().join("store"), far(&tmp));
    let mesh = start(&dir, StoreShape::Records).await;
    mesh.propose(write(1)).await.unwrap();
    let copy = mesh.copy_to(&place, 7, PIECE).await.unwrap();
    let mut lives = vec![mesh];
    let (mut numbers, mut uids) = (Vec::new(), std::collections::BTreeSet::new());
    for _ in 0..4 {
        let mesh = match lives.pop() {
            Some(first) => first,
            None => {
                come_back(&dir, &place, &copy).await.unwrap();
                start(&dir, StoreShape::Records).await
            }
        };
        numbers.push(mesh.propose(write(2)).await.unwrap().revision);
        let held = mesh.get(&nth(2)).await.unwrap();
        uids.insert(held["metadata"]["uid"].as_str().unwrap().to_owned());
        mesh.terminate().await.unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
    assert!(numbers.is_sorted_by(|a, b| a < b), "{numbers:?}");
    assert_eq!(uids.len(), numbers.len(), "{uids:?}");
    assert_eq!(copies::copies(&place).await.unwrap(), [copy]);
    assert_eq!(copies::thin(&place, 1).await.unwrap(), 0);
    let said = |names: Vec<String>| names.iter().filter(|n| n.starts_with("came-back/")).count();
    assert_eq!(said(place.names().await.unwrap()), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_whole_copies_count_and_the_oldest_go() {
    let tmp = tempfile::tempdir().unwrap();
    let place = far(&tmp);
    assert!(copies::copies(&place).await.unwrap().is_empty());
    assert_eq!(copies::thin(&place, 2).await.unwrap(), 0);
    let mesh = start(&tmp.path().join("store"), StoreShape::Records).await;
    mesh.propose(write(1)).await.unwrap();
    place
        .put("0000000000002-1/000000", b"cut off".to_vec())
        .await
        .unwrap();
    let mut taken = Vec::new();
    for at in [1, 3, 4, 5] {
        taken.push(mesh.copy_to(&place, at, PIECE).await.unwrap());
    }
    place
        .put("0000000000009-1/000000", b"on its way".to_vec())
        .await
        .unwrap();
    assert_eq!(copies::copies(&place).await.unwrap(), taken);
    assert_eq!(copies::thin(&place, 2).await.unwrap(), 3);
    assert_eq!(copies::copies(&place).await.unwrap(), taken[2..]);
    let names = place.names().await.unwrap();
    assert!(
        names.contains(&"0000000000009-1/000000".into()),
        "{names:?}"
    );
    assert_eq!(names.len(), 5, "{names:?}");

    let last = taken.pop().unwrap();
    let piece = [&last.name, "/000000"].concat();
    place.put(&piece, b"{}\n".to_vec()).await.unwrap();
    let broken = come_back(&tmp.path().join("again"), &place, &last)
        .await
        .unwrap_err();
    assert!(broken.to_string().contains(&last.name), "{broken}");

    let whole = [&last.name, "/whole.json"].concat();
    place
        .put(&whole, br#"{"copy":2,"by":"9.9.9","rows":[]}"#.to_vec())
        .await
        .unwrap();
    let newer = copies::copies(&place).await.unwrap_err();
    assert!(newer.to_string().contains("engenho 9.9.9"), "{newer}");
    mesh.terminate().await.unwrap();
}
