//! `VolumeSnapshotController` — snapshot and restore for local-path volumes.
//!
//! ## Why this exists
//!
//! `snapshot.storage.k8s.io/v1` is not part of Kubernetes proper: upstream
//! ships it as CRDs plus the external-snapshotter controller, and every CSI
//! driver implements the actual copy. engenho serves CRDs and owns a
//! local-path provisioner ([`crate::pv_binder`]), so the honest local
//! implementation is to own the snapshot half of that same provisioner rather
//! than to pretend a CSI driver is present.
//!
//! The concrete driver: a PITR drill is snapshot → restore → verify, and the
//! restore vector on a real cluster is a CSI `VolumeSnapshot`. Without this,
//! that whole shape is unrunnable here and the drill logic can only ever be
//! exercised against a cloud.
//!
//! ## What it does, each tick
//!
//! For every `VolumeSnapshot` not yet `status.readyToUse`:
//!
//!   1. Resolve `spec.source.persistentVolumeClaimName` → the PVC in the same
//!      namespace → its bound PV → that PV's `hostPath.path`.
//!   2. Copy that directory to `<snapshot_root>/<ns>-<name>`.
//!   3. Create the `VolumeSnapshotContent` describing it.
//!   4. Stamp `status` — `readyToUse`, `boundVolumeSnapshotContentName`,
//!      `creationTime`, `restoreSize`.
//!
//! ## What it deliberately does NOT do
//!
//! **It does not quiesce.** The copy is of a live directory, so a writer
//! mid-write yields a torn file exactly as an un-quiesced disk snapshot does.
//! That is stated rather than hidden: a caller who needs consistency stops the
//! workload first (the same discipline camelot's real drill uses, where MySQL
//! is scaled to 0 so the volume is cold). Claiming crash-consistency we do not
//! implement would be the worse failure.
//!
//! **It snapshots ONLY local-path volumes.** A PV with no `hostPath` is
//! skipped with a typed note, never reported ready — a snapshot that claims
//! success while copying nothing is precisely the "ten clean receipts, real
//! residue underneath" failure the PITR programme already recorded once.
//!
//! ## The filesystem seam
//!
//! Every host effect sits behind [`SnapshotEnv`], so the controller is
//! unit-testable without touching a disk ([`FakeSnapshotEnv`]).

use engenho_substrate::errands::Errands;
use engenho_substrate::held::{Held, Limits, VolumeLimits, remove_tree};
use std::sync::Arc;

use async_trait::async_trait;
use engenho_store::{
    StoreMesh,
    command::{Reason, ResourceCommand},
    resource::ResourceKey,
};
use serde_json::{Value, json};

use crate::controller::{Controller, ReconcileOutcome, ReconcileReport};
use crate::error::ControllerError;
use crate::reads::{DeclaresReads, Reads, gvk};
use crate::status::write_part;

/// The snapshot API group.
pub const SNAPSHOT_GROUP: &str = "snapshot.storage.k8s.io";
/// The served version.
pub const SNAPSHOT_VERSION: &str = "v1";
/// The driver name stamped into a `VolumeSnapshotContent`, matching the
/// provisioner that owns the underlying directory.
pub const SNAPSHOT_DRIVER: &str = "engenho.io/local-path";

/// The host-effect seam — the side-effecting half of snapshotting.
///
/// Mirrors [`crate::pv_binder::ProvisionerEnv`] deliberately: one trait, only
/// the effects, so the reconcile logic is pure and testable.
pub trait SnapshotEnv: Send + Sync {
    /// Recursively copy `src` to `dst`, replacing `dst` if it exists, and
    /// say how many bytes that was.
    ///
    /// # Errors
    ///
    /// A human-readable message on any failure. A failed copy leaves the
    /// snapshot NOT ready — never ready-with-no-data.
    fn copy_tree(&self, src: &str, dst: &str) -> Result<u64, String>;

    /// Whether a path exists (used to refuse a snapshot of a missing source
    /// rather than creating an empty one).
    fn exists(&self, path: &str) -> bool;
}

/// The real filesystem implementation.
#[derive(Debug, Clone, Copy, Default)]
pub struct HostSnapshotEnv {
    /// How far it follows what a pod wrote.
    pub limits: VolumeLimits,
}

impl SnapshotEnv for HostSnapshotEnv {
    fn copy_tree(&self, src: &str, dst: &str) -> Result<u64, String> {
        let dst = std::path::Path::new(dst);
        remove_tree(dst, &self.limits.only_time()).map_err(|e| e.to_string())?;
        let copied = copy_dir_recursive(std::path::Path::new(src), dst, &self.limits.from_now());
        if copied.is_err() {
            // Half a copy is no snapshot, and may be as large as the whole.
            let _ = remove_tree(dst, &self.limits.only_time());
        }
        copied.map_err(|e| e.to_string())
    }

    fn exists(&self, path: &str) -> bool {
        std::path::Path::new(path).exists()
    }
}

/// Copy a directory with everything in it, and say how many bytes that was.
/// A pod may be writing `src`, so it is walked held, and no further than
/// `limits`.
///
/// # Errors
///
/// The first entry that is not read or written, or a tree beyond `limits`.
pub fn copy_dir_recursive(
    src: &std::path::Path,
    dst: &std::path::Path,
    limits: &Limits,
) -> std::io::Result<u64> {
    std::fs::create_dir_all(dst)?;
    Held::root(src)?.copy_into(&Held::root(dst)?, limits)
}

/// How long a snapshot that could not be taken is left before the next try.
const TRIED_AGAIN_AFTER: std::time::Duration = std::time::Duration::from_secs(60);

/// The snapshot controller.
pub struct VolumeSnapshotController {
    store: Arc<StoreMesh>,
    /// Root under which snapshot copies live:
    /// `<snapshot_root>/<snapshot-ns>-<snapshot-name>`.
    snapshot_root: String,
    env: Arc<dyn SnapshotEnv>,
    /// Each with what it was a copy of, and for whom.
    copies: Errands<(String, Result<u64, String>)>,
}

impl VolumeSnapshotController {
    /// Build the controller over a store, a snapshot root, and a host seam.
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, snapshot_root: String, env: Arc<dyn SnapshotEnv>) -> Self {
        Self {
            store,
            snapshot_root,
            env,
            copies: Errands::default(),
        }
    }

    /// The directory a given snapshot's data lives in, derived from a root.
    ///
    /// Free of `self` so it is testable without standing up a store — the
    /// path derivation is the part with a rule in it (namespacing), and a
    /// helper that needs a whole cluster to test is a helper nobody tests.
    #[must_use]
    pub fn snapshot_path_in(root: &str, namespace: &str, name: &str) -> String {
        [root.trim_end_matches('/'), "/", namespace, "_", name].concat()
    }

    /// The directory this controller stores a given snapshot's data in.
    #[must_use]
    pub fn snapshot_path(&self, namespace: &str, name: &str) -> String {
        Self::snapshot_path_in(&self.snapshot_root, namespace, name)
    }

    /// Is this snapshot already done? Idempotence: a ready snapshot is never
    /// re-copied, so a tick over a settled cluster performs no host effect.
    fn is_ready(snap: &Value) -> bool {
        snap.get("status")
            .and_then(|s| s.get("readyToUse"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    /// Whether it could not be taken a moment ago.
    fn failed_lately(snap: &Value) -> bool {
        snap.pointer("/status/error/time")
            .and_then(Value::as_str)
            .and_then(engenho_types::time::age_since_rfc3339)
            .is_some_and(|age| age < TRIED_AGAIN_AFTER)
    }
}

/// The snapshots it takes, and the claim and volume each one copies. The
/// `VolumeSnapshotContent` it writes is output, not input.
impl DeclaresReads for VolumeSnapshotController {
    fn reads(&self) -> Reads {
        Reads::of(&[
            gvk(SNAPSHOT_GROUP, SNAPSHOT_VERSION, "VolumeSnapshot"),
            gvk("", "v1", "PersistentVolumeClaim"),
            gvk("", "v1", "PersistentVolume"),
        ])
    }
}

#[async_trait]
impl Controller for VolumeSnapshotController {
    fn name(&self) -> &'static str {
        "volume-snapshot"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let snaps = self
            .store
            .list(SNAPSHOT_GROUP, SNAPSHOT_VERSION, "VolumeSnapshot", None)
            .await;
        let pvcs = self
            .store
            .list("", "v1", "PersistentVolumeClaim", None)
            .await;
        let pvs = self.store.list("", "v1", "PersistentVolume", None).await;

        let mut report = ReconcileReport::default();
        report.objects_examined = snaps.len();

        for (key, snap) in &snaps {
            if Self::is_ready(snap) || Self::failed_lately(snap) {
                report.objects_skipped += 1;
                continue;
            }
            let ns = key.namespace.as_deref().unwrap_or("default");
            let name = &key.name;

            // ── Resolve source PVC → PV → hostPath ───────────────────────
            let Some(pvc_name) = snap
                .get("spec")
                .and_then(|s| s.get("source"))
                .and_then(|s| s.get("persistentVolumeClaimName"))
                .and_then(Value::as_str)
            else {
                report.objects_skipped += 1;
                report.note = Some(
                    "a VolumeSnapshot with no spec.source.persistentVolumeClaimName cannot be \
                     resolved; pre-provisioned content sources are not served"
                        .to_string(),
                );
                continue;
            };
            let Some((_, pvc)) = pvcs
                .iter()
                .find(|(k, _)| k.namespace.as_deref() == Some(ns) && k.name == pvc_name)
            else {
                report.objects_skipped += 1;
                continue;
            };
            let Some(volume_name) = pvc
                .get("spec")
                .and_then(|s| s.get("volumeName"))
                .and_then(Value::as_str)
            else {
                // An unbound PVC has nothing to copy. Left not-ready.
                report.objects_skipped += 1;
                continue;
            };
            let Some((_, pv)) = pvs
                .iter()
                .find(|(k, pv)| k.name == volume_name && !crate::pv_binder::is_anothers(pv, pvc))
            else {
                report.objects_skipped += 1;
                continue;
            };
            let Some(src) = pv
                .get("spec")
                .and_then(|s| s.get("hostPath"))
                .and_then(|h| h.get("path"))
                .and_then(Value::as_str)
            else {
                // Not a local-path volume. Skipped with a NOTE rather than
                // marked ready — a snapshot that copies nothing must never
                // report success.
                report.objects_skipped += 1;
                report.note = Some(
                    "only local-path (hostPath) volumes can be snapshotted by this controller; \
                     the source PV has no hostPath and was left not-ready"
                        .to_string(),
                );
                continue;
            };
            if !self.env.exists(src) {
                report.objects_skipped += 1;
                continue;
            }

            // ── Copy ─────────────────────────────────────────────────────
            let dst = self.snapshot_path(ns, name);
            self.store.still_held().await?;
            let uid = snap.pointer("/metadata/uid").and_then(Value::as_str);
            let of = format!("{src} for {}", uid.unwrap_or_default());
            let copy = {
                let (env, src, dst) = (self.env.clone(), src.to_owned(), dst.clone());
                let of = of.clone();
                move || (of, env.copy_tree(&src, &dst))
            };
            let size = match self.copies.run(ns, &dst, copy).await {
                None => {
                    report.objects_skipped += 1;
                    report.note = Some(format!("{ns}/{name} is still being copied"));
                    continue;
                }
                // Of one that had this name before.
                Some(Ok((made_of, _))) if made_of != of => {
                    report.objects_skipped += 1;
                    report.note = Some(format!("{ns}/{name} is copied anew"));
                    continue;
                }
                Some(Ok((_, Ok(size)))) => size,
                Some(Ok((_, Err(why))) | Err(why)) => {
                    // This one alone, and said where it is read.
                    let message = format!("the volume is not copied: {why}");
                    let part = json!({ "status": {
                        "readyToUse": false,
                        "error": {
                            "message": message,
                            "time": engenho_types::time::now_rfc3339_utc()
                        }
                    } });
                    report.record(write_part(&self.store, key, snap, part).await?);
                    continue;
                }
            };

            // ── The VolumeSnapshotContent ────────────────────────────────
            // A namespace and a name joined by a hyphen are not one snapshot's.
            let own = snap.pointer("/metadata/uid").and_then(Value::as_str);
            let content_name = own.map_or_else(
                || ["snapcontent-", ns, ".", name].concat(),
                |uid| ["snapcontent-", uid].concat(),
            );
            let api_version = [SNAPSHOT_GROUP, "/", SNAPSHOT_VERSION].concat();
            let content = json!({
                "apiVersion": api_version,
                "kind": "VolumeSnapshotContent",
                "metadata": { "name": content_name },
                "spec": {
                    "driver": SNAPSHOT_DRIVER,
                    "deletionPolicy": "Delete",
                    "source": { "volumeHandle": volume_name },
                    "volumeSnapshotRef": {
                        "name": name,
                        "namespace": ns,
                    },
                },
                "status": {
                    "readyToUse": true,
                    "restoreSize": size,
                    "snapshotHandle": dst.clone(),
                },
            });
            self.store
                .propose(ResourceCommand::Put {
                    key: ResourceKey::cluster_scoped(
                        SNAPSHOT_GROUP,
                        SNAPSHOT_VERSION,
                        "VolumeSnapshotContent",
                        content_name.clone(),
                    ),
                    value: content,
                    expected: None,
                    reason: Reason::Controller,
                })
                .await?;

            // ── Stamp the snapshot's status ──────────────────────────────
            let part = json!({ "status": {
                "readyToUse": true,
                "boundVolumeSnapshotContentName": content_name,
                "creationTime": engenho_types::time::now_rfc3339_utc(),
                "restoreSize": size,
                "error": null,
            } });
            report.record(write_part(&self.store, key, snap, part).await?);
        }

        Ok(report.into())
    }
}

/// Deterministic mock [`SnapshotEnv`] — records every copy it was asked to
/// make and never touches a disk. The trait IS the testability contract.
#[derive(Default)]
pub struct FakeSnapshotEnv {
    copies: std::sync::Mutex<Vec<(String, String)>>,
    /// Paths the fake reports as existing. Empty ⇒ everything exists, which
    /// keeps the common case terse; push a path to test the missing-source
    /// refusal.
    missing: std::sync::Mutex<Vec<String>>,
}

impl FakeSnapshotEnv {
    /// The `(src, dst)` copies requested, in order.
    #[must_use]
    pub fn copies(&self) -> Vec<(String, String)> {
        self.copies.lock().unwrap().clone()
    }

    /// Mark a path as absent, so [`SnapshotEnv::exists`] reports false for it.
    pub fn mark_missing(&self, path: &str) {
        self.missing.lock().unwrap().push(path.to_string());
    }
}

impl SnapshotEnv for FakeSnapshotEnv {
    fn copy_tree(&self, src: &str, dst: &str) -> Result<u64, String> {
        self.copies
            .lock()
            .unwrap()
            .push((src.to_string(), dst.to_string()));
        Ok(0)
    }

    fn exists(&self, path: &str) -> bool {
        !self.missing.lock().unwrap().iter().any(|p| p == path)
    }
}

#[cfg(all(test, unix))]
mod a_copy {
    #[test]
    fn of_a_volume_carries_its_links_and_not_what_they_point_to() {
        let at = std::env::temp_dir().join(format!("engenho-links-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&at);
        let (host, src, dst) = (at.join("host"), at.join("src"), at.join("dst"));
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(&host, b"of the host").unwrap();
        std::fs::write(src.join("mine"), b"mine").unwrap();
        std::os::unix::fs::symlink(&host, src.join("link")).unwrap();
        super::copy_dir_recursive(&src, &dst, &super::Limits::DEFAULT).unwrap();
        assert_eq!(std::fs::read(dst.join("mine")).unwrap(), b"mine");
        assert_eq!(std::fs::read_link(dst.join("link")).unwrap(), host);
        std::fs::remove_dir_all(&at).unwrap();
    }
}

#[cfg(test)]
mod snapshot_paths {
    use super::*;

    const ROOT: &str = "/data/snapshots";

    #[test]
    fn a_snapshot_path_is_namespaced_so_two_namespaces_cannot_collide() {
        // Without the namespace in the path, `a/snap` and `b/snap` would share
        // one directory and the second snapshot would silently overwrite the
        // first — two clusters' worth of data behind one name.
        assert_ne!(
            VolumeSnapshotController::snapshot_path_in(ROOT, "team-a", "nightly"),
            VolumeSnapshotController::snapshot_path_in(ROOT, "team-b", "nightly")
        );
        assert_ne!(
            VolumeSnapshotController::snapshot_path_in(ROOT, "team", "a-nightly"),
            VolumeSnapshotController::snapshot_path_in(ROOT, "team-a", "nightly")
        );
    }

    #[test]
    fn the_path_is_rooted_where_configured() {
        assert!(
            VolumeSnapshotController::snapshot_path_in(ROOT, "default", "s")
                .starts_with("/data/snapshots/")
        );
    }

    #[test]
    fn a_trailing_slash_on_the_root_does_not_double_up() {
        assert!(
            !VolumeSnapshotController::snapshot_path_in("/data/snapshots/", "default", "s")
                .contains("//")
        );
    }

    #[test]
    fn a_ready_snapshot_is_not_recopied() {
        // Idempotence: without this a settled cluster would re-copy every
        // snapshot on every tick, which is unbounded disk IO proportional to
        // uptime rather than to change.
        let ready = json!({"status": {"readyToUse": true}});
        assert!(VolumeSnapshotController::is_ready(&ready));
    }

    /// ★ NEGATIVE CONTROL. `readyToUse` absent or false must both read as
    /// not-ready; treating a missing status as ready would skip the copy and
    /// leave an empty snapshot marked good.
    #[test]
    fn an_unfinished_snapshot_reads_as_not_ready() {
        assert!(!VolumeSnapshotController::is_ready(&json!({})));
        assert!(!VolumeSnapshotController::is_ready(&json!({"status": {}})));
        assert!(!VolumeSnapshotController::is_ready(
            &json!({"status": {"readyToUse": false}})
        ));
    }

    #[test]
    fn the_fake_env_reports_missing_paths_as_absent() {
        let env = FakeSnapshotEnv::default();
        assert!(env.exists("/anything"));
        env.mark_missing("/gone");
        assert!(!env.exists("/gone"));
        assert!(env.exists("/still-here"));
    }
}

#[cfg(test)]
mod ticks {
    use super::*;
    use std::time::Duration;

    /// One volume cannot be copied and one takes its time.
    #[derive(Default)]
    struct Volumes(FakeSnapshotEnv);

    impl SnapshotEnv for Volumes {
        fn copy_tree(&self, src: &str, dst: &str) -> Result<u64, String> {
            self.0.copy_tree(src, dst)?;
            match src {
                "/deep" => Err("it is deeper than 2048 directories".into()),
                "/slow" => {
                    std::thread::sleep(Duration::from_secs(3));
                    Ok(7)
                }
                _ => Ok(5),
            }
        }
        fn exists(&self, _: &str) -> bool {
            true
        }
    }

    fn snapshot_key(name: &str) -> ResourceKey {
        ResourceKey::namespaced(
            SNAPSHOT_GROUP,
            SNAPSHOT_VERSION,
            "VolumeSnapshot",
            "a",
            name,
        )
    }

    async fn put(store: &StoreMesh, key: ResourceKey, value: Value) {
        let put = ResourceCommand::put(key, value, Reason::Operator);
        store.propose(put).await.unwrap();
    }

    async fn takes(store: &StoreMesh, name: &str, claim: &str, uid: &str) {
        let value = json!({
            "apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot",
            "metadata": {"name": name, "namespace": "a", "uid": uid},
            "spec": {"source": {"persistentVolumeClaimName": claim}}
        });
        put(store, snapshot_key(name), value).await;
    }

    #[tokio::test]
    async fn one_volume_that_is_refused_or_slow_keeps_no_other_from_its_snapshot() {
        use engenho_store::{InProcessRouter, default_config};
        let cfg = default_config("controllers-volume-snapshot").unwrap();
        let mesh = StoreMesh::start(1, "in-process://1".into(), InProcessRouter::new(), cfg);
        let store = Arc::new(mesh.await.unwrap());
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        for name in ["deep", "good", "slow"] {
            let claim = json!({"metadata": {"name": name, "namespace": "a", "uid": name},
                "spec": {"volumeName": name}, "status": {"phase": "Bound"}});
            let volume = json!({"metadata": {"name": name}, "spec": {
                "hostPath": {"path": format!("/{name}")},
                "claimRef": {"namespace": "a", "name": name, "uid": name}}});
            let key = ResourceKey::namespaced("", "v1", "PersistentVolumeClaim", "a", name);
            put(&store, key, claim).await;
            let key = ResourceKey::cluster_scoped("", "v1", "PersistentVolume", name);
            put(&store, key, volume).await;
            takes(&store, name, name, name).await;
        }
        let env = Arc::new(Volumes::default());
        let takes_them = VolumeSnapshotController::new(store.clone(), "/s".into(), env.clone());
        let status = async |name: &str| {
            let snapshot = store.get(&snapshot_key(name)).await.unwrap();
            snapshot.get("status").cloned().unwrap_or_default()
        };
        let begun = std::time::Instant::now();
        takes_them.tick().await.unwrap();
        assert!(begun.elapsed() < Duration::from_secs(3), "nobody waited");
        assert_eq!(status("good").await["readyToUse"], true);
        assert_eq!(status("slow").await, Value::Null);
        let deep = status("deep").await;
        assert_eq!(deep["readyToUse"], false);
        let why = deep["error"]["message"].as_str().unwrap();
        assert!(why.contains("deeper than 2048"), "{why}");

        // Another takes the name while the copy is under way: what is made of
        // the first volume is never the second's.
        takes(&store, "slow", "good", "another").await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        takes_them.tick().await.unwrap();
        assert_eq!(status("slow").await, Value::Null);
        takes_them.tick().await.unwrap();
        assert_eq!(status("slow").await["restoreSize"], 5);
        let copies = env.0.copies();
        let times = |src: &str| copies.iter().filter(|(from, _)| from == src).count();
        assert_eq!(times("/deep"), 1, "it is not tried again at once");
        assert_eq!((times("/slow"), times("/good")), (1, 2));
    }
}
