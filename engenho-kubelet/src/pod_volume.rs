//! Pod-volume resolution — the TYPED-SPEC + INTERPRETER TRIPLET for the
//! `emptyDir` / `configMap` / `secret` volume classes.
//!
//! This module is DISTINCT from [`crate::volume`] (the PVC / CSI storage
//! brick): that one owns `PersistentVolumeClaim` sources with an
//! independent lifecycle; THIS one owns the three *pod-lifetime* ephemeral
//! sources the kubelet materializes at pod-start and bind-mounts into the
//! pod's containers. No overlap, no fork.
//!
//! ## The triplet
//!
//! 1. **Typed border** — [`PodVolumeSource`] (one populated arm per
//!    Volume; >1 arm is rejected as [`VolumeResolveError::MultipleSources`])
//!    + [`ResolvedMount`] / [`MountSource`] (the thing stamped onto
//!    [`crate::backend::ContainerSpec::mounts`]) + [`VolumeResolveError`].
//! 2. **Pure resolver / interpreter** — [`resolve_pod_volumes`], which
//!    maps `(pod.spec.volumes[] + fetched ConfigMap/Secret data)` →
//!    a `BTreeMap<volName, MountSource>`. Mockable side effects (file
//!    writes, `podman volume create`) live behind the
//!    [`VolumeMaterializer`] trait — the trait IS the testability
//!    contract, so the WHOLE resolution is unit-testable WITHOUT real
//!    podman (the [`FakeVolumeMaterializer`]).
//! 3. **Working materializer** — [`PodmanVolumeMaterializer`] writes the
//!    decoded files under a `$HOME`-rooted data dir + creates a podman
//!    named volume for emptyDir. (The `$HOME` root is the ONE host-specific
//!    knob; the podman machine auto-shares `$HOME` but NOT `/tmp`, so the
//!    data root must live under `$HOME` for the bind mount to resolve.)
//!
//! ## No silent wrong answers
//!
//! A referenced configMap/secret that does not exist (and is not marked
//! `optional`) returns a typed [`VolumeResolveError`] whose
//! [`VolumeResolveError::pending_reason`] maps to a K8s-style
//! `containerStatuses[].state.waiting.reason` — the kubelet keeps the pod
//! `Pending` with that reason (e.g. `ConfigMapNotFound`), NEVER a fake
//! `Running` and NEVER a crash. There is no `todo!()` / `panic!()` /
//! placeholder `Ok` anywhere in the resolution path; every typed-deferred
//! source (hostPath / PVC / projected / downwardAPI) returns its own typed
//! Pending reason rather than mis-serving.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use engenho_substrate::errands::Errands;
use engenho_substrate::held::{Held, Limits, VolumeLimits};
use engenho_types::generated_v1_34::core_v1::{ConfigMap, Secret};
use engenho_types::generated_v1_34::{
    EmptyDirVolumeSource, KeyToPath, SecretVolumeSource, Volume, VolumeMount,
};

/// Where a [`ResolvedMount`] sources its bytes from on the host.
///
/// Each arm says two things: what the runtime binds ([`Self::bind_source`])
/// and what tearing the pod down owes ([`teardown_obligation`]). Both are
/// exhaustive matches, so a new arm cannot land without deciding either.
///
/// ── ★ WHO OWNS THE DIRECTORY IS PART OF THE TYPE ─────────────────────────
/// This used to be one `HostDir(PathBuf)` arm for both a directory the
/// kubelet WROTE (configMap / secret / projected / `ServiceAccount` files) and
/// a directory the POD named (`hostPath`). The two need opposite teardowns —
/// the first must be removed with the pod or every secret it ever held
/// stays on disk; the second must never be removed, because it is the
/// user's data — and one arm could not say which it held. So neither was
/// ever removed.
///
///   * [`MountSource::Materialized`] — written by a [`VolumeMaterializer`];
///     only this module can build a [`MaterializedDir`], and it is removed
///     on teardown.
///   * [`MountSource::UserHostPath`] — named by the pod; never removed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MountSource {
    /// A host directory a pod's `hostPath` volume named, admitted by the
    /// node's [`HostPathPolicy`]. The kubelet does not own it and NEVER
    /// removes it. Read-write by default, as upstream mounts `hostPath`.
    UserHostPath(PathBuf),
    /// A host directory a [`VolumeMaterializer`] wrote the pod's files into
    /// (configMap / secret / projected, and the `ServiceAccount` projection).
    /// Default read-only (K8s semantics). Removed when the pod is torn down.
    ///
    /// Never deserialized: a `MaterializedDir` read back from bytes would be
    /// a path nobody materialized, and teardown removes it.
    #[serde(skip_deserializing)]
    Materialized(MaterializedDir),
    /// An absolute host-filesystem directory bind-mounted from a podman
    /// named volume's Mountpoint. emptyDir sourced via the volume-inspect
    /// path (see `ensure_empty_dir`) — default read-write. Distinct from
    /// `Materialized` so the RO default doesn't spill onto workload emptyDir
    /// mounts.
    EmptyDirHostDir(PathBuf),
    /// A named podman volume (created via `podman volume create`).
    /// emptyDir sources — default read-write, shared across the pod.
    NamedVolume(String),
    /// A bound-PVC backing directory bind-mounted from the PV's node-local
    /// `hostPath`/`local` source, or from the target a CSI driver published
    /// — `-v <pv path>:<mountPath>`. Read-write by default (a PVC is
    /// read-write unless the volume/volumeMount forces read-only);
    /// `read_only` carries the `persistentVolumeClaim.readOnly` flag (forces
    /// RO regardless of the volumeMount).
    PvcHostDir {
        /// Absolute host path of the bound PV's `hostPath`/`local` source dir.
        path: PathBuf,
        /// `persistentVolumeClaim.readOnly` — forces the mount read-only.
        read_only: bool,
    },
}

pub use materialized::MaterializedDir;

/// The one place a [`MaterializedDir`] can be built.
///
/// A private module with a `pub(super)` constructor: only `pod_volume` — the
/// module the materializers live in — can call it, and the compiler says so
/// (`E0624`) anywhere else. Teardown removes a `MaterializedDir` outright, so
/// a path that could be wrapped by anyone would be a path anyone could have
/// deleted.
mod materialized {
    use serde::Serialize;
    use std::path::{Path, PathBuf};

    /// A directory a [`super::VolumeMaterializer`] wrote a pod's files into,
    /// and so a directory the kubelet owns and removes on teardown.
    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
    pub struct MaterializedDir(PathBuf);

    impl MaterializedDir {
        /// Wrap a directory a materializer in this module just wrote.
        pub(super) fn written_at(dir: PathBuf) -> Self {
            Self(dir)
        }

        /// Where it is on the host.
        #[must_use]
        pub fn path(&self) -> &Path {
            &self.0
        }
    }
}

/// What a container runtime binds for a [`MountSource`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindSource<'a> {
    /// A host path, bind-mounted.
    Path(&'a Path),
    /// A runtime-managed named volume.
    Volume(&'a str),
}

impl MountSource {
    /// What the runtime binds for this source. The ONE mapping every backend
    /// reads, so a new arm is decided here once rather than at each backend.
    #[must_use]
    pub fn bind_source(&self) -> BindSource<'_> {
        match self {
            Self::UserHostPath(p) | Self::EmptyDirHostDir(p) => BindSource::Path(p),
            Self::Materialized(dir) => BindSource::Path(dir.path()),
            Self::PvcHostDir { path, .. } => BindSource::Path(path),
            Self::NamedVolume(name) => BindSource::Volume(name),
        }
    }
}

/// What tearing down one of a pod's volumes owes, once every container that
/// mounted it is gone. Recorded on the kubelet's pod record at start and
/// discharged by its delete cleanup.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum VolumeTeardown {
    /// Remove a directory a materializer wrote.
    RemoveMaterialized(MaterializedDir),
    /// Remove the storage backing the emptyDir `volume`
    /// ([`VolumeMaterializer::remove_empty_dir`]).
    RemoveEmptyDir {
        /// The pod's logical volume name (`spec.volumes[i].name`).
        volume: String,
        /// The `metadata.uid` of the pod incarnation that ensured it.
        pod_uid: String,
    },
    /// Release whatever was published for the claim mounted as `volume`
    /// ([`VolumeMaterializer::unpublish_csi`]). A node-local PV was never
    /// published, so this is a no-op for it; the PV's own reclaim owns its
    /// directory.
    ReleaseClaim {
        /// The pod's logical volume name (`spec.volumes[i].name`).
        volume: String,
        /// The `metadata.uid` of the pod incarnation that published it.
        pod_uid: String,
    },
}

/// The teardown the volume `volume`, resolved to `source`, owes.
///
/// Exhaustive over [`MountSource`] with no wildcard, so a new source kind is
/// a compile error (`E0004`) here until someone decides what removing it
/// means. `None` is a decision, not a default: a `hostPath` belongs to the
/// user.
#[must_use]
pub fn teardown_obligation(
    pod_uid: &str,
    volume: &str,
    source: &MountSource,
) -> Option<VolumeTeardown> {
    match source {
        MountSource::UserHostPath(_) => None,
        MountSource::Materialized(dir) => Some(VolumeTeardown::RemoveMaterialized(dir.clone())),
        MountSource::EmptyDirHostDir(_) | MountSource::NamedVolume(_) => {
            Some(VolumeTeardown::RemoveEmptyDir {
                volume: volume.to_string(),
                pod_uid: pod_uid.to_string(),
            })
        }
        MountSource::PvcHostDir { .. } => Some(VolumeTeardown::ReleaseClaim {
            volume: volume.to_string(),
            pod_uid: pod_uid.to_string(),
        }),
    }
}

/// Every teardown a resolved `volName → MountSource` map owes.
#[must_use]
pub fn teardowns_of(
    pod_uid: &str,
    resolved: &BTreeMap<String, MountSource>,
) -> std::collections::BTreeSet<VolumeTeardown> {
    resolved
        .iter()
        .filter_map(|(volume, source)| teardown_obligation(pod_uid, volume, source))
        .collect()
}

/// One fully-resolved mount: the materialized source + the container's
/// `mountPath` + read-only flag + optional subPath. Stamped onto
/// [`crate::backend::ContainerSpec::mounts`] by `pod_to_container_specs`
/// after resolution; [`crate::backend::PodmanBackend::run_argv`] turns each
/// into a `-v` argv pair. A pod with no volumes produces an empty
/// `Vec<ResolvedMount>` → byte-identical argv to before this brick.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedMount {
    /// Materialized host source (a dir/file path or a named volume).
    pub source: MountSource,
    /// Path inside the container the source mounts at (`volumeMount.mountPath`).
    pub mount_path: String,
    /// Mount read-only (`-v src:dst:ro`). configMap/secret default to
    /// read-only (K8s semantics); emptyDir is read-write.
    pub read_only: bool,
    /// `volumeMount.subPath` — the single-element subdir/file the container
    /// sees. Folded into the host source path at materialize time when
    /// easy; carried here for diagnostics + future complex-subPath handling.
    pub sub_path: Option<String>,
}

/// What a runtime binds for one [`ResolvedMount`], `subPath` already applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BoundSource {
    /// A host path: the source directory, or the file or directory a
    /// `subPath` names inside it.
    Path(String),
    /// A runtime-managed named volume. A `subPath` has no host path to join
    /// against here and is left recorded on the mount.
    Volume(String),
}

impl ResolvedMount {
    /// The source every backend binds for this mount.
    ///
    /// A `subPath` binds the file or directory it names inside the volume, not
    /// the whole volume: a file-shaped `mountPath` with the whole configMap
    /// directory bound over it reads `Is a directory`. Kubernetes reads the
    /// `subPath` as relative to the volume, so a leading `/` is dropped.
    #[must_use]
    pub fn bound_source(&self) -> BoundSource {
        match self.source.bind_source() {
            BindSource::Volume(name) => BoundSource::Volume(name.to_string()),
            BindSource::Path(path) => {
                let source = path.display().to_string();
                let sub = self
                    .sub_path
                    .as_deref()
                    .map(|s| s.trim_start_matches('/'))
                    .filter(|s| !s.is_empty());
                BoundSource::Path(match sub {
                    Some(sub) => format!("{}/{sub}", source.trim_end_matches('/')),
                    None => source,
                })
            }
        }
    }
}

/// The typed volume source the resolver dispatches on — exactly one
/// populated arm per [`Volume`]. Built by [`PodVolumeSource::from_volume`],
/// which rejects a Volume carrying >1 source arm as
/// [`VolumeResolveError::MultipleSources`] (K8s forbids it).
///
/// IN-SCOPE arms ([`ConfigMap`](PodVolumeSource::ConfigMap) /
/// [`Secret`](PodVolumeSource::Secret) / [`EmptyDir`](PodVolumeSource::EmptyDir))
/// are live-provable on this host. The DEFERRED arms each carry a typed
/// Pending reason (never a fake success):
///
///   * [`PodVolumeSource::DownwardApi`] → `"DownwardApiUnsupported"`
///   * [`PodVolumeSource::Projected`] → `"ProjectedUnsupported"`
///   * [`PodVolumeSource::HostPath`] → `"HostPathUnsupported"` (host-fs
///     exposure risk; deferred until an explicit allowlist lands)
///
/// The [`PodVolumeSource::Pvc`] arm is LIVE: it resolves the PVC's bound PV
/// (via the `fetch` seam) to the PV's node-local `hostPath`/`local` source
/// path and produces a [`MountSource::PvcHostDir`]. An unbound PVC keeps the
/// pod Pending (`"PvcNotBound"`); a PVC bound to a PV with an unsupported
/// source class (CSI/nfs/…) keeps it Pending (`"PvcSourceUnsupported"`) —
/// never a fake mount. See [`crate::volume`] for the CSI-style storage trait
/// (independent lifecycle).
///
/// `PartialEq` only (not `Eq`): the `items: Vec<KeyToPath>` payload mirrors
/// the upstream `KeyToPath` struct, which derives `PartialEq` but not `Eq`.
#[derive(Clone, Debug, PartialEq)]
pub enum PodVolumeSource {
    /// `configMap` — keys of `.data` (+ base64 `.binaryData`) → files.
    ConfigMap {
        /// Referenced `ConfigMap` name (`configMap.name`).
        name: String,
        /// `optional == true` ⇒ a missing source materializes empty.
        optional: bool,
        /// `items[]` `KeyToPath` subset; empty ⇒ all of `.data`/`.binaryData`.
        items: Vec<KeyToPath>,
    },
    /// `secret` — keys of `.data` (base64-decoded) → files.
    Secret {
        /// Referenced `Secret` name (`secret.secretName`).
        name: String,
        /// `optional == true` ⇒ a missing source materializes empty.
        optional: bool,
        /// `items[]` `KeyToPath` subset; empty ⇒ all of `.data`.
        items: Vec<KeyToPath>,
    },
    /// `emptyDir` — a per-pod scratch volume shared across containers.
    EmptyDir {
        /// `medium` (`""` = node default; `Memory` = tmpfs — typed-deferred
        /// nuance: served as a disk-backed named volume with a note).
        medium: Option<String>,
    },
    /// `downwardAPI` — typed-deferred (`"DownwardApiUnsupported"`).
    DownwardApi,
    /// `projected` — one mount assembled from SEVERAL sources, merged into a
    /// single directory. configMap and secret arms are served; the remaining
    /// arms stay typed-deferred and say which one they are.
    ///
    /// This is the shape a secret-bearing config arrives in: a `ConfigMap`
    /// carrying the plain conf plus a Secret carrying the encrypted half,
    /// projected together so the consumer sees one directory. Serving only
    /// the `ConfigMap` half — which is what refusing the whole volume forces a
    /// caller to do — silently drops the secret file.
    Projected {
        /// `projected.sources[]`, in declaration order.
        sources: Vec<engenho_types::generated_v1_34::types::VolumeProjection>,
    },
    /// `persistentVolumeClaim` — resolved to the bound PV's node-local
    /// `hostPath`/`local` source dir (a [`MountSource::PvcHostDir`]). An unbound
    /// PVC / unsupported-source PV stay Pending (never a fake mount).
    Pvc {
        /// Referenced `PersistentVolumeClaim` name (`persistentVolumeClaim.claimName`),
        /// in the pod's namespace.
        claim_name: String,
        /// `persistentVolumeClaim.readOnly` — forces the mount read-only.
        read_only: bool,
    },
    /// `hostPath` — served ONLY for a path an explicit [`HostPathPolicy`]
    /// permits. Denied by default (`"HostPathUnsupported"`), because a pod
    /// that can name any host path can name `/`.
    HostPath { path: String },
}

impl PodVolumeSource {
    /// Project a typed [`Volume`] into its single populated source arm.
    ///
    /// # Errors
    ///
    /// [`VolumeResolveError::MultipleSources`] when more than one source
    /// field is populated; [`VolumeResolveError::NoSource`] when none is
    /// (a malformed Volume — never silently treated as empty).
    pub fn from_volume(vol: &Volume) -> Result<Self, VolumeResolveError> {
        // Count the populated source arms; >1 is illegal per K8s. We only
        // need to DISPATCH on the in-scope + named-deferred arms — any other
        // populated source field still counts toward the >1 guard via the
        // `populated` tally so we never silently pick one of two.
        let mut found: Option<PodVolumeSource> = None;
        let mut populated = 0usize;

        if let Some(cm) = &vol.config_map {
            populated += 1;
            found = Some(PodVolumeSource::ConfigMap {
                name: cm.name.clone().unwrap_or_default(),
                optional: cm.optional.unwrap_or(false),
                items: cm.items.clone(),
            });
        }
        if let Some(sec) = &vol.secret {
            populated += 1;
            found = Some(secret_arm(sec));
        }
        if let Some(ed) = &vol.empty_dir {
            populated += 1;
            found = Some(empty_dir_arm(ed));
        }
        if vol.downward_api.is_some() {
            populated += 1;
            found = Some(PodVolumeSource::DownwardApi);
        }
        if let Some(p) = &vol.projected {
            populated += 1;
            found = Some(PodVolumeSource::Projected {
                sources: p.sources.clone(),
            });
        }
        if let Some(pvc) = &vol.persistent_volume_claim {
            populated += 1;
            found = Some(PodVolumeSource::Pvc {
                claim_name: pvc.claim_name.clone(),
                read_only: pvc.read_only.unwrap_or(false),
            });
        }
        if let Some(hp) = vol.host_path.as_ref() {
            populated += 1;
            // The path is CARRIED now. It used to be discarded here, which
            // made the deferral permanent by construction: nothing downstream
            // could have honoured a hostPath even once a policy existed.
            found = Some(PodVolumeSource::HostPath {
                path: hp.path.clone(),
            });
        }

        if populated > 1 {
            return Err(VolumeResolveError::MultipleSources {
                vol: vol.name.clone(),
            });
        }
        found.ok_or_else(|| VolumeResolveError::NoSource {
            vol: vol.name.clone(),
        })
    }
}

fn secret_arm(sec: &SecretVolumeSource) -> PodVolumeSource {
    PodVolumeSource::Secret {
        name: sec.secret_name.clone().unwrap_or_default(),
        optional: sec.optional.unwrap_or(false),
        items: sec.items.clone(),
    }
}

fn empty_dir_arm(ed: &EmptyDirVolumeSource) -> PodVolumeSource {
    PodVolumeSource::EmptyDir {
        medium: ed.medium.clone(),
    }
}

/// Typed volume-resolution failures. Each maps to a K8s-style pod-Pending
/// `waiting.reason` via [`VolumeResolveError::pending_reason`] so a missing
/// or unsupported source surfaces mechanically — never a fake Running, a
/// crash, or a silent empty mount.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum VolumeResolveError {
    /// A referenced `ConfigMap` is absent + not `optional`. Pending reason
    /// `"ConfigMapNotFound"`.
    #[error("configMap not found: {name}")]
    ConfigMapNotFound {
        /// The missing `ConfigMap`'s name.
        name: String,
    },
    /// A referenced `Secret` is absent + not `optional`. Pending reason
    /// `"SecretNotFound"`.
    #[error("secret not found: {name}")]
    SecretNotFound {
        /// The missing Secret's name.
        name: String,
    },
    /// A listed `items[].key` is absent from a present source + the source
    /// is not `optional`. Pending reason `"InvalidVolumeKey"`.
    #[error("key {key:?} not found in {src}")]
    KeyNotFound {
        /// `<kind>/<name>` of the source the key was looked up in.
        src: String,
        /// The missing key.
        key: String,
    },
    /// A Volume populated >1 source arm (K8s forbids it). Pending reason
    /// `"InvalidVolumeSource"`.
    #[error("volume {vol} declares multiple sources")]
    MultipleSources {
        /// The offending volume's name.
        vol: String,
    },
    /// A Volume populated NO recognized source arm. Pending reason
    /// `"InvalidVolumeSource"`.
    #[error("volume {vol} declares no source")]
    NoSource {
        /// The offending volume's name.
        vol: String,
    },
    /// A typed-deferred source class (hostPath / projected / downwardAPI /
    /// emptyDir medium nuance). Carries the named K8s-style Pending reason
    /// verbatim — the source is NOT served, surfaced honestly rather than
    /// mis-materialized.
    #[error("volume {vol} uses unsupported source ({reason})")]
    Unsupported {
        /// The offending volume's name.
        vol: String,
        /// The typed Pending reason (e.g. `"HostPathUnsupported"`).
        reason: &'static str,
    },
    /// A `persistentVolumeClaim` volume references a PVC that is not yet
    /// `Bound` (absent, `status.phase != Bound`, or no `spec.volumeName`).
    /// The pod waits — like the `ConfigMapNotFound` path — until the
    /// PV/PVC binder converges it. Pending reason `"PvcNotBound"`.
    #[error("PVC not bound: {claim} (vol {vol})")]
    PvcNotBound {
        /// The offending volume's name.
        vol: String,
        /// The referenced claim name (in the pod's namespace).
        claim: String,
    },
    /// A `persistentVolumeClaim` is bound to a CSI PV, but this kubelet has
    /// no CSI plane wired (or the named driver never registered). Pending
    /// reason `"CsiUnavailable"` — distinct from `PvcSourceUnsupported`,
    /// which means engenho cannot serve the source class AT ALL. This one
    /// says the class is supported and THIS node cannot serve it, which is
    /// a completely different thing for an operator to act on.
    #[error("PVC volume {vol} needs CSI driver {driver}, which is not available on this node")]
    CsiUnavailable {
        /// The offending volume's name.
        vol: String,
        /// The driver the PV names.
        driver: String,
    },

    /// The volume is not at this machine yet. Pending reason
    /// `"VolumeNotAttached"`; its `VolumeAttachment` says why.
    #[error("volume {vol} is not attached to this machine yet")]
    NotAttached {
        /// The offending volume's name.
        vol: String,
    },
    /// A `persistentVolumeClaim` is `Bound` but its PV carries a source class
    /// the kubelet can't mount node-locally (CSI / NFS / cloud disk / …; only
    /// `hostPath` + `local` are served). Pending reason
    /// `"PvcSourceUnsupported"` — never a fake mount.
    #[error("PVC {claim} bound PV {pv} has unsupported source (vol {vol})")]
    PvcSourceUnsupported {
        /// The offending volume's name.
        vol: String,
        /// The referenced claim name.
        claim: String,
        /// The bound PV's name.
        pv: String,
    },
    /// The materializer's host-side work (mkdir / file write / `podman
    /// volume create`) failed. Pending reason `"VolumeMaterializeError"`.
    #[error("materialize: {0}")]
    Materialize(String),
    /// A string of the pod, or of an object it names, would lead out of the
    /// directory it is joined to. Pending reason `"InvalidVolumePath"`.
    #[error("{what} {said:?} leads out of its directory")]
    LeadsOut {
        /// What the string is.
        what: &'static str,
        /// The string.
        said: String,
    },
    /// Removing a directory a materializer wrote failed for a reason other
    /// than it already being gone. Raised only by teardown, which runs for a
    /// pod that is being deleted, never for one waiting to start.
    #[error("remove materialized directory {}: {detail}", path.display())]
    RemoveMaterialized {
        /// The directory that could not be removed.
        path: PathBuf,
        /// What the host said.
        detail: String,
    },
}

impl VolumeResolveError {
    /// The K8s-style `containerStatuses[].state.waiting.reason` this error
    /// surfaces on the pod. Stable strings — operators (and the live
    /// `kubectl get pod`) read these exactly.
    #[must_use]
    pub fn pending_reason(&self) -> &'static str {
        match self {
            VolumeResolveError::ConfigMapNotFound { .. } => "ConfigMapNotFound",
            VolumeResolveError::SecretNotFound { .. } => "SecretNotFound",
            VolumeResolveError::KeyNotFound { .. } => "InvalidVolumeKey",
            VolumeResolveError::MultipleSources { .. } | VolumeResolveError::NoSource { .. } => {
                "InvalidVolumeSource"
            }
            VolumeResolveError::Unsupported { reason, .. } => reason,
            VolumeResolveError::PvcNotBound { .. } => "PvcNotBound",
            VolumeResolveError::PvcSourceUnsupported { .. } => "PvcSourceUnsupported",
            VolumeResolveError::CsiUnavailable { .. } => "CsiUnavailable",
            VolumeResolveError::NotAttached { .. } => "VolumeNotAttached",
            VolumeResolveError::Materialize(_) => "VolumeMaterializeError",
            VolumeResolveError::LeadsOut { .. } => "InvalidVolumePath",
            VolumeResolveError::RemoveMaterialized { .. } => "VolumeTeardownError",
        }
    }
}

engenho_substrate::impl_error_kind! {
    VolumeResolveError {
        { ConfigMapNotFound { .. } } => "config_map_not_found",
        { SecretNotFound { .. } } => "secret_not_found",
        { KeyNotFound { .. } } => "key_not_found",
        { MultipleSources { .. } } => "multiple_sources",
        { NoSource { .. } } => "no_source",
        { Unsupported { .. } } => "unsupported",
        { PvcNotBound { .. } } => "pvc_not_bound",
        { PvcSourceUnsupported { .. } } => "pvc_source_unsupported",
        { CsiUnavailable { .. } } => "csi_unavailable",
        { NotAttached { .. } } => "not_attached",
        (Materialize(_)) => "materialize",
        { LeadsOut { .. } } => "leads_out",
        { RemoveMaterialized { .. } } => "remove_materialized",
    }
}

/// The materializer seam — the side-effecting half of the resolver, behind
/// a trait so resolution is unit-testable WITHOUT real podman. The real
/// [`PodmanVolumeMaterializer`] writes files + creates named volumes; the
/// [`FakeVolumeMaterializer`] records what it was asked to do + returns
/// deterministic [`MountSource`]s.
///
/// The two methods are the ONLY host effects volume resolution performs:
///
///   * [`materialize_files`](VolumeMaterializer::materialize_files) — write
///     a `(filename → bytes)` set into a per-pod-per-volume host dir, return
///     the [`MountSource::Materialized`] to bind-mount. configMap + secret share
///     this (secret decodes before calling; the materializer sees raw bytes).
///   * [`ensure_empty_dir`](VolumeMaterializer::ensure_empty_dir) —
///     idempotently create a per-pod-volume named volume, return the
///     [`MountSource::NamedVolume`]. Shared across the pod's containers.
/// The standard path upstream mounts a pod's `ServiceAccount` credentials at.
///
/// `kube-rs`, client-go and every other in-cluster client look here and
/// nowhere else. `Config::incluster()` reads `namespace` first, then `token`,
/// then `ca.crt` — which is why an engenho pod with the service env set but
/// no files reports `ReadDefaultNamespace(NotFound)` rather than a token
/// error.
pub const SA_MOUNT_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

/// Supplies the files for a pod's projected `ServiceAccount` volume.
///
/// A SEAM, not a concrete type, because issuing a token needs the cluster's
/// ed25519 signing key which lives in `engenho-apiserver` — and
/// `engenho-kubelet` does not depend on it, deliberately. The runtime holds
/// both and implements this; tests inject a fake.
///
/// Returning `None` means this pod gets NO `ServiceAccount` projection, the
/// honest state for a runtime with no signing key. It must never mean
/// "project an empty token": a zero-byte token file is WORSE than an absent
/// one, because the client stops looking for a kubeconfig and then fails
/// authentication instead of falling back.
#[async_trait]
pub trait ServiceAccountProjector: Send + Sync {
    /// The files to place at [`SA_MOUNT_PATH`] — upstream projects exactly
    /// `token`, `ca.crt` and `namespace`.
    ///
    /// # Errors
    ///
    /// Any failure to mint a token. Surfaces as the pod-Pending reason, never
    /// a silent skip — a pod that cannot get its identity must not reach
    /// Running and then fail every API call it makes.
    async fn project(
        &self,
        namespace: &str,
        service_account: &str,
        pod_name: &str,
        pod_uid: &str,
    ) -> Result<Option<BTreeMap<String, Vec<u8>>>, String>;

    /// How long a token this projector mints stays valid, when it mints one.
    ///
    /// ── ★ WHY THE PROJECTOR OWNS THIS AND THE KUBELET DERIVES FROM IT ─────
    /// The kubelet must rewrite the projected token before it expires, so the
    /// refresh cadence is a FUNCTION of the lifetime. Written as a second
    /// constant in the kubelet the two are free to drift, and the drift is
    /// silent in the worst direction: shorten the lifetime (or lengthen the
    /// cadence) and every long-lived pod starts taking 401s an hour after it
    /// started, with nothing in the kubelet's own state looking wrong. This
    /// is the repo's type-strict-modeling rule applied to a cadence — one
    /// typed source, every consumer a derived projection of it.
    ///
    /// `None` means nothing is projected, so nothing needs refreshing. It
    /// must never mean "refresh never" for a projector that DOES mint: that
    /// is precisely the expired-token state this method exists to prevent.
    fn token_lifetime(&self) -> Option<std::time::Duration> {
        None
    }

    /// What tokens are signed with now. When it changes, every pod is given a
    /// new token at once.
    fn signed_with(&self) -> Vec<u8> {
        Vec::new()
    }
}

/// A projector that supplies nothing — the honest default for a kubelet with
/// no signing key wired.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoServiceAccountProjection;

#[async_trait]
impl ServiceAccountProjector for NoServiceAccountProjection {
    async fn project(
        &self,
        _namespace: &str,
        _service_account: &str,
        _pod_name: &str,
        _pod_uid: &str,
    ) -> Result<Option<BTreeMap<String, Vec<u8>>>, String> {
        Ok(None)
    }
}

#[async_trait]
pub trait VolumeMaterializer: Send + Sync {
    /// Stable identifier (telemetry).
    fn name(&self) -> &'static str;

    /// Materialize `files` (`filename → bytes`) for `volume` of pod
    /// `<namespace>/<pod>` into a host dir; return the [`MountSource`] to
    /// bind-mount read-only into each referencing container.
    ///
    /// # Errors
    ///
    /// [`VolumeResolveError::Materialize`] on any host-side failure (mkdir /
    /// write) — surfaces as the pod-Pending reason, never a silent skip.
    async fn materialize_files(
        &self,
        namespace: &str,
        pod: &str,
        pod_uid: &str,
        volume: &str,
        files: &BTreeMap<String, Vec<u8>>,
    ) -> Result<MountSource, VolumeResolveError>;

    /// Idempotently ensure a named volume backs the emptyDir `volume` of pod
    /// `<namespace>/<pod>`; return the [`MountSource::NamedVolume`] every
    /// referencing container shares read-write.
    ///
    /// # Errors
    ///
    /// [`VolumeResolveError::Materialize`] on `podman volume create` failure.
    async fn ensure_empty_dir(
        &self,
        namespace: &str,
        pod: &str,
        pod_uid: &str,
        volume: &str,
    ) -> Result<MountSource, VolumeResolveError>;

    /// Ask a CSI driver to publish `req`'s volume for pod
    /// `<namespace>/<pod>`, returning the [`MountSource`] to bind-mount.
    ///
    /// ★ THE DEFAULT REFUSES BY NAME rather than returning a plausible
    /// path. A materializer with no CSI wiring genuinely cannot mount a CSI
    /// volume, and the failure modes of the alternatives are both bad: an
    /// empty dir would present as a silently-empty volume (data loss that
    /// looks like an application bug), and a panic would take the kubelet
    /// down for one misconfigured pod. A typed Pending keeps the pod
    /// waiting with a reason an operator can read.
    ///
    /// # Errors
    ///
    /// [`VolumeResolveError::CsiUnavailable`] when this materializer has no
    /// CSI plane; whatever the driver returned otherwise.
    async fn publish_csi(
        &self,
        _namespace: &str,
        _pod: &str,
        _pod_uid: &str,
        volume: &str,
        req: &CsiPublishRequest,
    ) -> Result<MountSource, VolumeResolveError> {
        Err(VolumeResolveError::CsiUnavailable {
            vol: volume.to_string(),
            driver: req.driver.clone(),
        })
    }

    /// The pod-delete counterpart of
    /// [`publish_csi`](VolumeMaterializer::publish_csi).
    ///
    /// An already-unpublished volume is SUCCESS: teardown runs on a path
    /// that may already have partially completed, and an error here would
    /// wedge pod deletion behind a volume that is already gone.
    ///
    /// # Errors
    ///
    /// Whatever the driver returned. The default is a no-op success,
    /// because a materializer that never published has nothing to undo.
    async fn unpublish_csi(
        &self,
        _namespace: &str,
        _pod: &str,
        _pod_uid: &str,
        _volume: &str,
    ) -> Result<(), VolumeResolveError> {
        Ok(())
    }

    /// Unpublish what was published for a pod that is not in `here`: one that
    /// went before a container of it started has nobody else to say so.
    async fn unpublish_all_but(&self, _here: &std::collections::BTreeSet<String>) {}

    /// Remove what was written for a pod whose uid is not in `here`: nobody is
    /// left who owes its removal. Required, for what `remove_materialized` is
    /// required for.
    async fn remove_all_but(&self, here: &std::collections::BTreeSet<String>);

    /// Idempotently remove the named volume backing the emptyDir `volume` of
    /// pod `<namespace>/<pod>` — the pod-delete counterpart of
    /// [`ensure_empty_dir`](VolumeMaterializer::ensure_empty_dir). emptyDir is
    /// pod-lifetime scratch, so its named volume is reaped alongside the pod's
    /// containers (after they stop+remove). An already-absent volume is
    /// SUCCESS (idempotent — a re-run never errors).
    ///
    /// # Errors
    ///
    /// [`VolumeResolveError::Materialize`] on a `podman volume rm` failure that
    /// is NOT "no such volume" (a genuine host error the cleanup must retry).
    async fn remove_empty_dir(
        &self,
        namespace: &str,
        pod: &str,
        pod_uid: &str,
        volume: &str,
    ) -> Result<(), VolumeResolveError>;

    /// Remove a directory [`materialize_files`](VolumeMaterializer::materialize_files)
    /// wrote — the pod-delete counterpart, run once every container that
    /// mounted it is gone. Already absent is SUCCESS: teardown re-runs after a
    /// partial failure.
    ///
    /// Required, not defaulted: a materializer that delegates
    /// `materialize_files` must delegate this too, and a default would let it
    /// forget silently — every secret it ever wrote would stay on disk.
    ///
    /// # Errors
    ///
    /// [`VolumeResolveError::RemoveMaterialized`] on a removal that failed
    /// for any reason other than the directory already being gone.
    async fn remove_materialized(&self, dir: &MaterializedDir) -> Result<(), VolumeResolveError>;
}

/// Read the typed `Vec<Volume>` from a Pod's raw `spec.volumes` JSON. Absent
/// / empty ⇒ `Ok(vec![])` (the no-volume fast path). A present-but-malformed
/// `spec.volumes` (not an array of Volume objects) is a typed deserialization
/// error mapped to [`VolumeResolveError::Materialize`] so the pod surfaces it
/// rather than silently dropping the volumes.
///
/// # Errors
///
/// [`VolumeResolveError::Materialize`] if `spec.volumes` is present but does
/// not deserialize into `Vec<Volume>` (typed-emission-aligned: we go through
/// the EXISTING engenho-types `Volume` struct, not ad-hoc field plucking).
pub fn pod_volumes(pod: &Value) -> Result<Vec<Volume>, VolumeResolveError> {
    let Some(vols) = pod.get("spec").and_then(|s| s.get("volumes")) else {
        return Ok(Vec::new());
    };
    if vols.is_null() {
        return Ok(Vec::new());
    }
    let volumes = serde_json::from_value::<Vec<Volume>>(vols.clone())
        .map_err(|e| VolumeResolveError::Materialize(format!("parse spec.volumes: {e}")))?;
    for volume in &volumes {
        one_name("volume name", &volume.name)?;
    }
    Ok(volumes)
}

/// `said`, when it is one name in a directory.
pub(crate) fn one_name<'a>(
    what: &'static str,
    said: &'a str,
) -> Result<&'a str, VolumeResolveError> {
    if engenho_types::inside::is_one_name(said) {
        return Ok(said);
    }
    Err(VolumeResolveError::LeadsOut {
        what,
        said: said.to_owned(),
    })
}

/// Read the typed `Vec<VolumeMount>` from a container's raw `volumeMounts`
/// JSON. Absent ⇒ empty (the container mounts nothing).
///
/// # Errors
///
/// [`VolumeResolveError::Materialize`] if `volumeMounts` is present but does
/// not deserialize into `Vec<VolumeMount>`.
pub fn container_volume_mounts(container: &Value) -> Result<Vec<VolumeMount>, VolumeResolveError> {
    let Some(vms) = container.get("volumeMounts") else {
        return Ok(Vec::new());
    };
    if vms.is_null() {
        return Ok(Vec::new());
    }
    serde_json::from_value::<Vec<VolumeMount>>(vms.clone())
        .map_err(|e| VolumeResolveError::Materialize(format!("parse volumeMounts: {e}")))
}

#[cfg(test)]
mod host_path_policy_tests {
    use super::HostPathPolicy;
    use std::path::Path;

    /// Deny-all is the default, and it is what every existing caller gets.
    #[test]
    fn nothing_is_permitted_by_default() {
        let p = HostPathPolicy::deny_all();
        assert!(!p.permits(Path::new("/Users/x/data")));
        assert!(!p.permits(Path::new("/")));
        assert_eq!(p, HostPathPolicy::default());
    }

    /// The positive control: an allowed prefix really does permit, or every
    /// refusal below proves nothing.
    #[test]
    fn a_path_under_an_allowed_prefix_is_permitted() {
        let p = HostPathPolicy::allowing(["/Users/x/.local/share"]);
        assert!(p.permits(Path::new("/Users/x/.local/share/pangea-pg")));
        assert!(p.permits(Path::new("/Users/x/.local/share")));
    }

    /// ★ Component-wise, not string-wise. `/Users/x/.local/share-evil` shares
    /// a STRING prefix with the allowed directory but is a different place.
    #[test]
    fn a_sibling_sharing_a_string_prefix_is_not_permitted() {
        let p = HostPathPolicy::allowing(["/Users/x/.local/share"]);
        assert!(
            !p.permits(Path::new("/Users/x/.local/share-evil/data")),
            "a plain string prefix check would accept this"
        );
    }

    /// ★ `..` can start inside a prefix and end outside it.
    #[test]
    fn a_path_that_climbs_out_of_its_prefix_is_not_permitted() {
        let p = HostPathPolicy::allowing(["/Users/x/.local/share"]);
        assert!(!p.permits(Path::new("/Users/x/.local/share/../../../etc/shadow")));
    }

    /// A relative path resolves against a working directory nobody declared.
    #[test]
    fn a_relative_path_is_not_permitted() {
        let p = HostPathPolicy::allowing(["/Users/x/.local/share"]);
        assert!(!p.permits(Path::new("Users/x/.local/share/data")));
    }

    /// Allowing `/` permits everything, which is a policy someone may choose
    /// — it must not silently be treated as deny-all.
    #[test]
    fn allowing_root_really_does_permit_everything() {
        let p = HostPathPolicy::allowing(["/"]);
        assert!(p.permits(Path::new("/etc/shadow")));
    }

    #[test]
    fn what_is_engenhos_own_is_permitted_to_nobody_whatever_is_allowed() {
        let at = tempfile::tempdir().unwrap();
        let at = at.path().canonicalize().unwrap();
        for dir in [
            "data/control",
            "data/pods/a",
            "data/local-path/v",
            "manifests",
            "free",
        ] {
            std::fs::create_dir_all(at.join(dir)).unwrap();
        }
        let led = [("by", "manifests"), ("free/key", "data/control")];
        for (link, to) in led {
            std::os::unix::fs::symlink(at.join(to), at.join(link)).unwrap();
        }
        for allowed in [Path::new("/"), &at] {
            let p = HostPathPolicy::allowing([allowed])
                .never([at.join("data"), at.join("by")])
                .but([at.join("data/pods")])
                .but_of_a_volume(at.join("data/local-path"));
            for (path, may) in [
                ("", false),
                ("manifests", false),
                ("manifests/x.yaml", false),
                ("by", false),
                ("data", false),
                ("data/control", false),
                ("data/not/yet", false),
                ("data/pods", true),
                ("data/pods/a", true),
                ("data/local-path/v", false),
                ("free", true),
                ("free/key", false),
                ("free/key/not/yet", false),
                ("free/not/yet", true),
            ] {
                let path = at.join(path);
                assert_eq!(p.permits(&path), may, "{}", path.display());
                assert_eq!(p.settled(&path).is_ok(), may, "{}", path.display());
            }
            assert!(!at.join("data/not").exists(), "nothing is made to find out");
            assert!(!p.permits(Path::new("/")));
            assert!(!p.is_unconfined());
            assert!(p.permits_a_volume(&at.join("data/local-path/v")));
            for path in ["data/local-path", "data/control", "by", "free/key"] {
                assert!(!p.permits_a_volume(&at.join(path)), "{path}");
            }
        }
    }
}

/// Which host paths a pod may mount directly.
///
/// ## Why this is a policy and not a boolean
///
/// A pod that can name any host path can name `/`, and a `hostPath` mount is
/// the one volume source with no namespace, no quota and no owner — which is
/// why this crate deferred the source entirely rather than serve it. The
/// deferral was always meant to end with an allowlist; this is it.
///
/// [`deny_all`](Self::deny_all) is the default everywhere, so nothing that
/// exists today changes behaviour: a node opts IN by naming prefixes.
///
/// Three things are required of a permitted path, and each closes a way the
/// check could be true while the mount is wrong:
///   * **absolute** — a relative path resolves against a working directory
///     nobody declared;
///   * **no `..` component** — `/allowed/../etc` starts inside a prefix and
///     ends outside it;
///   * **a COMPONENT-WISE prefix match** — plain string prefixing would let
///     `/allowed-evil` pass for the prefix `/allowed`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostPathPolicy {
    allowed: Vec<PathBuf>,
    #[serde(default)]
    never: Vec<PathBuf>,
    #[serde(default)]
    but: Vec<PathBuf>,
    #[serde(default)]
    but_of_a_volume: Vec<PathBuf>,
}

impl HostPathPolicy {
    /// Permit nothing. The default, and today's behaviour.
    #[must_use]
    pub fn deny_all() -> Self {
        Self::default()
    }

    /// Permit any path at or below one of `prefixes`.
    #[must_use]
    pub fn allowing<I, P>(prefixes: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<PathBuf>,
    {
        Self {
            allowed: prefixes.into_iter().map(Into::into).collect(),
            ..Self::default()
        }
    }

    /// Permit nothing in one of `places`, nor what one of them is in, whatever
    /// is allowed.
    #[must_use]
    pub fn never(mut self, places: impl IntoIterator<Item = PathBuf>) -> Self {
        for place in places {
            // Under its other name too.
            self.never.extend([led_to(&place), place]);
        }
        self
    }

    /// Permit what is allowed in `places`, though they are in one that is not.
    #[must_use]
    pub fn but(mut self, places: impl IntoIterator<Item = PathBuf>) -> Self {
        for place in places {
            self.but.extend([led_to(&place), place]);
        }
        self
    }

    /// Permit `place` to a `PersistentVolume`: that is where engenho makes
    /// them.
    #[must_use]
    pub fn but_of_a_volume(mut self, place: PathBuf) -> Self {
        self.but_of_a_volume.extend([led_to(&place), place]);
        self
    }

    /// Whether `path`, which has no link in it, holds what is engenho's own.
    fn is_own(&self, path: &Path) -> bool {
        !self.but.iter().any(|but| path.starts_with(but))
            && self
                .never
                .iter()
                .any(|own| path.starts_with(own) || own.starts_with(path))
    }

    /// Whether a `PersistentVolume` may be `path`.
    #[must_use]
    pub fn permits_a_volume(&self, path: &Path) -> bool {
        let made_here = |path: &Path| {
            self.but_of_a_volume
                .iter()
                .any(|but| path != but && path.starts_with(but))
        };
        [path.to_owned(), led_to(path)]
            .iter()
            .all(|path| made_here(path) || !self.is_own(path))
    }

    /// Whether `path` is a permitted place itself, and below no other: what is
    /// below one, a pod that mounts it writes.
    #[must_use]
    pub fn names_no_less(&self, path: &Path) -> bool {
        self.allowed.iter().any(|p| p == path)
            && !self
                .allowed
                .iter()
                .any(|p| p != path && path.starts_with(p))
    }

    /// Whether every path is permitted, so that a link leads to nothing that
    /// is not.
    #[must_use]
    pub fn is_unconfined(&self) -> bool {
        self.never.is_empty() && self.allowed.iter().any(|p| p == Path::new("/"))
    }

    /// Where a permitted `path` is now with no link in it, made when it is
    /// missing.
    ///
    /// # Errors
    ///
    /// It is not permitted, or a link in it leads out of what is.
    pub(crate) fn settled(&self, path: &Path) -> std::io::Result<PathBuf> {
        let refused = || std::io::Error::other(format!("{} is not permitted", path.display()));
        let climbs = |c| matches!(c, std::path::Component::ParentDir);
        if !path.is_absolute() || path.components().any(climbs) {
            return Err(refused());
        }
        let within = self
            .allowed
            .iter()
            .filter(|p| path.starts_with(p))
            .max_by_key(|p| p.components().count())
            .ok_or_else(refused)?;
        if std::fs::symlink_metadata(within).is_err() {
            std::fs::create_dir_all(within)?;
        }
        let real = within.canonicalize()?;
        let rel = path.strip_prefix(within).map_err(|_| refused())?;
        // Looked at before anything is made there, and again where it led.
        if self.is_own(&led_to(path)) {
            return Err(refused());
        }
        let settled = if rel.as_os_str().is_empty() {
            real
        } else {
            let settled = settle_sub_path(&real, &rel.to_string_lossy())
                .map_err(|e| std::io::Error::other(e.to_string()))?
                .ok_or_else(refused)?;
            real.join(settled)
        };
        if self.is_own(&settled) {
            return Err(refused());
        }
        Ok(settled)
    }

    /// Is `path` mountable under this policy?
    #[must_use]
    pub fn permits(&self, path: &Path) -> bool {
        if !path.is_absolute() {
            return false;
        }
        if path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return false;
        }
        // `starts_with` on Path is COMPONENT-WISE, which is the point: the
        // string form would accept `/allowed-evil` for the prefix `/allowed`.
        self.leads_nowhere_else(path) && !self.is_own(path) && !self.is_own(&led_to(path))
    }

    /// Whether what is at `path` now, links followed, is permitted too. A pod
    /// that may write below a permitted prefix may put a link there.
    fn leads_nowhere_else(&self, path: &Path) -> bool {
        self.allowed
            .iter()
            .filter(|allowed| path.starts_with(allowed))
            .any(|allowed| {
                let Ok(within) = allowed.canonicalize() else {
                    return true;
                };
                path.ancestors()
                    .take_while(|at| at.starts_with(allowed))
                    .find(|at| std::fs::symlink_metadata(at).is_ok())
                    .is_none_or(|at| at.canonicalize().is_ok_and(|to| to.starts_with(&within)))
            })
    }
}

/// Where `path` leads now, as far as it exists, the links followed.
fn led_to(path: &Path) -> PathBuf {
    path.ancestors()
        .find_map(|at| {
            let rest = path.strip_prefix(at).ok()?;
            Some(at.canonicalize().ok()?.join(rest))
        })
        .unwrap_or_else(|| path.to_owned())
}

/// The PURE resolver / interpreter — fetch the referenced ConfigMaps/Secrets
/// (via `fetch`), materialize each volume's source (via `materializer`), and
/// return a `volName → MountSource` map.
///
/// `fetch` is the in-process store read seam: `fetch(kind, name) → Option<Value>`
/// where `kind` is `"ConfigMap"` or `"Secret"`. The kubelet passes a closure
/// over `self.store.get(ResourceKey::namespaced(...))` — the SAME read the
/// kubelet already does for Services; no new store mechanism.
///
/// Empty / absent `spec.volumes` ⇒ `Ok(empty map)` (the no-volume fast path —
/// the caller then stamps `mounts: vec![]` and gets byte-identical behavior to
/// before this brick).
///
/// # Errors
///
/// Any [`VolumeResolveError`]: a missing non-optional source, a missing
/// non-optional key, a multi/no-source volume, a typed-deferred source, or a
/// materializer failure. The caller maps the error's
/// [`VolumeResolveError::pending_reason`] onto every container's
/// `waiting.reason` and keeps the pod Pending.
/// The files one `projected.sources[]` entry contributes.
///
/// Serves the two arms a real config is assembled from — `configMap` and
/// `secret` — by reusing the SAME `configmap_files` / `secret_files` readers
/// the standalone volumes use, so a key read through a projection and the
/// same key read through a plain volume cannot disagree.
///
/// Every other arm is typed-deferred and NAMES ITSELF in the reason, because
/// "`ProjectedUnsupported`" sent a reader to the wrong place: the volume was
/// refused wholesale when only one of its sources was actually unserved.
///
/// `serviceAccountToken` is deferred here deliberately rather than
/// half-served: the kubelet already projects a pod's SA credentials at
/// [`SA_MOUNT_PATH`] through [`ServiceAccountProjector`], which needs the
/// cluster signing key this module does not hold. Minting one here would
/// need that seam threaded through the resolver; refusing is honest, and the
/// automatic projection already covers the case every in-cluster client uses.
///
/// # Errors
///
/// A missing non-optional source, a missing key, or an unserved arm.
fn projection_files<F>(
    proj: &engenho_types::generated_v1_34::types::VolumeProjection,
    vol_name: &str,
    fetch: &F,
) -> Result<BTreeMap<String, Vec<u8>>, VolumeResolveError>
where
    F: Fn(&str, &str) -> Option<Value>,
{
    if let Some(cm) = &proj.config_map {
        let name = cm.name.clone().unwrap_or_default();
        return match fetch("ConfigMap", &name) {
            Some(raw) => {
                let parsed: ConfigMap = serde_json::from_value(raw).map_err(|e| {
                    VolumeResolveError::Materialize(format!("parse ConfigMap {name}: {e}"))
                })?;
                configmap_files(&name, &parsed, &cm.items)
            }
            None if cm.optional.unwrap_or(false) => Ok(BTreeMap::new()),
            None => Err(VolumeResolveError::ConfigMapNotFound { name }),
        };
    }
    if let Some(sec) = &proj.secret {
        let name = sec.name.clone().unwrap_or_default();
        return match fetch("Secret", &name) {
            Some(raw) => {
                // Turbofish rather than a `let parsed: Secret =` annotation:
                // the blockSecrets pre-commit rule reads `Secret = <long>` as a
                // credential assignment. Same type, no false positive, and the
                // gate keeps its teeth for the case it is actually for.
                let parsed = serde_json::from_value::<Secret>(raw).map_err(|e| {
                    VolumeResolveError::Materialize(format!("parse Secret {name}: {e}"))
                })?;
                secret_files(&name, &parsed, &sec.items)
            }
            None if sec.optional.unwrap_or(false) => Ok(BTreeMap::new()),
            None => Err(VolumeResolveError::SecretNotFound { name }),
        };
    }
    // Name the specific arm — a generic "projected unsupported" made the
    // whole volume look unserved when one source was.
    let reason = if proj.service_account_token.is_some() {
        "ProjectedServiceAccountTokenUnsupported (the kubelet's automatic          SA projection at SA_MOUNT_PATH covers the in-cluster-client case)"
    } else if proj.downward_api.is_some() {
        "ProjectedDownwardApiUnsupported"
    } else if proj.cluster_trust_bundle.is_some() {
        "ProjectedClusterTrustBundleUnsupported"
    } else {
        "ProjectedSourceEmptyOrUnknown"
    };
    Err(VolumeResolveError::Materialize(format!(
        "projected volume {vol_name:?}: {reason}"
    )))
}

pub async fn resolve_pod_volumes<F>(
    pod: &Value,
    namespace: &str,
    pod_name: &str,
    fetch: F,
    materializer: &dyn VolumeMaterializer,
) -> Result<BTreeMap<String, MountSource>, VolumeResolveError>
where
    F: Fn(&str, &str) -> Option<Value>,
{
    // Deny-all, so every existing caller keeps exactly today's behaviour. A
    // node that wants hostPath calls the `_with_policy` form and says which
    // prefixes — opting IN, never inheriting.
    resolve_pod_volumes_with_policy(
        pod,
        namespace,
        pod_name,
        fetch,
        materializer,
        &HostPathPolicy::deny_all(),
    )
    .await
}

/// As [`resolve_pod_volumes`], plus the [`HostPathPolicy`] that decides
/// whether a `hostPath` volume resolves or keeps the pod Pending.
///
/// A separate constructor rather than a changed signature: the ~28 existing
/// call sites keep working and keep denying, which is the behaviour they were
/// written against.
///
/// # Errors
/// As [`resolve_pod_volumes`].
pub async fn resolve_pod_volumes_with_policy<F>(
    pod: &Value,
    namespace: &str,
    pod_name: &str,
    fetch: F,
    materializer: &dyn VolumeMaterializer,
    host_path_policy: &HostPathPolicy,
) -> Result<BTreeMap<String, MountSource>, VolumeResolveError>
where
    F: Fn(&str, &str) -> Option<Value>,
{
    let volumes = pod_volumes(pod)?;
    let pod_uid = pod
        .pointer("/metadata/uid")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let mut out: BTreeMap<String, MountSource> = BTreeMap::new();

    for vol in &volumes {
        let source = PodVolumeSource::from_volume(vol)?;
        let mount_source = match source {
            PodVolumeSource::ConfigMap {
                name,
                optional,
                items,
            } => {
                let fetched = fetch("ConfigMap", &name);
                let files = match fetched {
                    Some(raw) => {
                        let cm: ConfigMap = serde_json::from_value(raw).map_err(|e| {
                            VolumeResolveError::Materialize(format!("parse ConfigMap {name}: {e}"))
                        })?;
                        configmap_files(&name, &cm, &items)?
                    }
                    None if optional => BTreeMap::new(),
                    None => {
                        return Err(VolumeResolveError::ConfigMapNotFound { name });
                    }
                };
                materializer
                    .materialize_files(namespace, pod_name, pod_uid, &vol.name, &files)
                    .await?
            }
            PodVolumeSource::Secret {
                name,
                optional,
                items,
            } => {
                let fetched = fetch("Secret", &name);
                let files = match fetched {
                    Some(raw) => {
                        let sec: Secret = serde_json::from_value(raw).map_err(|e| {
                            VolumeResolveError::Materialize(format!("parse Secret {name}: {e}"))
                        })?;
                        secret_files(&name, &sec, &items)?
                    }
                    None if optional => BTreeMap::new(),
                    None => {
                        return Err(VolumeResolveError::SecretNotFound { name });
                    }
                };
                materializer
                    .materialize_files(namespace, pod_name, pod_uid, &vol.name, &files)
                    .await?
            }
            PodVolumeSource::EmptyDir { medium } => {
                // medium:Memory is served as a disk-backed named volume — the
                // SHARING semantics are correct; the tmpfs-backing is the
                // typed-deferred nuance (named here, not silently mis-served).
                if medium.as_deref() == Some("Memory") {
                    tracing::debug!(
                        volume = %vol.name,
                        "emptyDir medium:Memory served as disk-backed named volume (tmpfs deferred)"
                    );
                }
                materializer
                    .ensure_empty_dir(namespace, pod_name, pod_uid, &vol.name)
                    .await?
            }
            PodVolumeSource::DownwardApi => {
                return Err(VolumeResolveError::Unsupported {
                    vol: vol.name.clone(),
                    reason: "DownwardApiUnsupported",
                });
            }
            PodVolumeSource::Projected { sources } => {
                // Merge every source's files into ONE map, then materialize
                // once — a projected volume is a single directory, not N
                // mounts. Declaration order is preserved, and a path claimed
                // twice is a typed error rather than a last-writer-wins
                // surprise: upstream rejects it at validation, and silently
                // picking one would make WHICH file a pod reads depend on
                // source ordering.
                let mut merged: BTreeMap<String, Vec<u8>> = BTreeMap::new();
                for proj in &sources {
                    let files = projection_files(proj, &vol.name, &fetch)?;
                    for (path, bytes) in files {
                        if merged.contains_key(&path) {
                            return Err(VolumeResolveError::Materialize(format!(
                                "projected volume {:?}: path {path:?} is claimed by more than one \
                                 source — upstream rejects this at validation, and choosing one \
                                 would make the pod's view depend on source order",
                                vol.name
                            )));
                        }
                        merged.insert(path, bytes);
                    }
                }
                materializer
                    .materialize_files(namespace, pod_name, pod_uid, &vol.name, &merged)
                    .await?
            }
            PodVolumeSource::Pvc {
                claim_name,
                read_only,
            } => match resolve_pvc_volume(&vol.name, &claim_name, read_only, &fetch)? {
                PvcBacking::HostDir(MountSource::PvcHostDir { path, .. })
                    if !host_path_policy.permits_a_volume(&path) =>
                {
                    return Err(VolumeResolveError::Unsupported {
                        vol: vol.name.clone(),
                        reason: "HostPathIsEngenhos",
                    });
                }
                PvcBacking::HostDir(source) => source,
                // The side effect lives HERE, alongside the other
                // materializations, not inside the pure resolver.
                PvcBacking::Csi(req) => {
                    materializer
                        .publish_csi(namespace, pod_name, pod_uid, &vol.name, &req)
                        .await?
                }
            },
            PodVolumeSource::HostPath { path } => {
                if host_path_policy.permits(Path::new(&path)) {
                    // The POD's directory, not ours: never removed.
                    MountSource::UserHostPath(PathBuf::from(path))
                } else {
                    // Denied, and Pending — never a fake mount, and never a
                    // quiet substitution of some other directory.
                    return Err(VolumeResolveError::Unsupported {
                        vol: vol.name.clone(),
                        reason: "HostPathUnsupported",
                    });
                }
            }
        };
        out.insert(vol.name.clone(), mount_source);
    }

    Ok(out)
}

/// The bytes of a value of a `Secret` or of `binaryData`. Line breaks in it
/// are passed over, as upstream passes over them.
///
/// # Errors
///
/// What else is no base64.
pub(crate) fn from_base64(text: &str) -> Result<Vec<u8>, base64::DecodeError> {
    let one_line: String = text.chars().filter(|c| !matches!(c, '\r' | '\n')).collect();
    base64::engine::general_purpose::STANDARD.decode(one_line)
}

/// Select the `(filename → bytes)` set a configMap volume materializes:
/// every key of `.data` (UTF-8) + `.binaryData` (base64-decoded), OR — when
/// `items[]` is set — only those listed keys, each renamed to its
/// `KeyToPath.path`. A listed key absent from BOTH maps is
/// [`VolumeResolveError::KeyNotFound`] (we don't know whether the caller
/// marked it optional at the key level — the source-level optional already
/// short-circuited a fully-missing source upstream).
fn configmap_files(
    name: &str,
    cm: &ConfigMap,
    items: &[KeyToPath],
) -> Result<BTreeMap<String, Vec<u8>>, VolumeResolveError> {
    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    if items.is_empty() {
        for (k, v) in &cm.data {
            files.insert(k.clone(), v.clone().into_bytes());
        }
        for (k, v) in &cm.binary_data {
            let bytes = from_base64(v).map_err(|e| {
                VolumeResolveError::Materialize(format!(
                    "decode binaryData[{k}] of ConfigMap {name}: {e}"
                ))
            })?;
            files.insert(k.clone(), bytes);
        }
    } else {
        for it in items {
            let path = if it.path.is_empty() {
                it.key.clone()
            } else {
                it.path.clone()
            };
            if let Some(v) = cm.data.get(&it.key) {
                files.insert(path, v.clone().into_bytes());
            } else if let Some(v) = cm.binary_data.get(&it.key) {
                let bytes = from_base64(v).map_err(|e| {
                    VolumeResolveError::Materialize(format!(
                        "decode binaryData[{}] of ConfigMap {name}: {e}",
                        it.key
                    ))
                })?;
                files.insert(path, bytes);
            } else {
                return Err(VolumeResolveError::KeyNotFound {
                    src: format!("ConfigMap/{name}"),
                    key: it.key.clone(),
                });
            }
        }
    }
    Ok(files)
}

/// Select the `(filename → bytes)` set a secret volume materializes: every
/// key of `.data` base64-DECODED (per K8s, secret `.data` is base64), OR —
/// when `items[]` is set — only those listed keys renamed to their
/// `KeyToPath.path`. `.stringData` is NEVER read (write-only per the type).
fn secret_files(
    name: &str,
    sec: &Secret,
    items: &[KeyToPath],
) -> Result<BTreeMap<String, Vec<u8>>, VolumeResolveError> {
    let decode = |key: &str, v: &str| -> Result<Vec<u8>, VolumeResolveError> {
        from_base64(v).map_err(|e| {
            VolumeResolveError::Materialize(format!("decode data[{key}] of Secret {name}: {e}"))
        })
    };
    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    if items.is_empty() {
        for (k, v) in &sec.data {
            files.insert(k.clone(), decode(k, v)?);
        }
    } else {
        for it in items {
            let path = if it.path.is_empty() {
                it.key.clone()
            } else {
                it.path.clone()
            };
            match sec.data.get(&it.key) {
                Some(v) => {
                    files.insert(path, decode(&it.key, v)?);
                }
                None => {
                    return Err(VolumeResolveError::KeyNotFound {
                        src: format!("Secret/{name}"),
                        key: it.key.clone(),
                    });
                }
            }
        }
    }
    Ok(files)
}

/// What the kubelet must ask a CSI driver for, to make one PV visible on
/// this node.
///
/// ★ EVERY FIELD HERE IS LOAD-BEARING AND COMES OFF THE PV, NOT A DEFAULT.
/// `volume_handle` is the driver's own id for the volume and is what
/// `NodePublishVolume` keys on — inventing it, or reusing the PV name,
/// publishes the wrong volume or nothing at all. `volume_attributes` is the
/// opaque bag `CreateVolume` returned and the driver expects back verbatim;
/// dropping it is how a mount succeeds against the wrong backend path.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CsiPublishRequest {
    /// `spec.csi.driver` — which registered driver to call.
    pub driver: String,
    /// `spec.csi.volumeHandle` — the driver's id for this volume.
    pub volume_handle: String,
    /// `spec.csi.fsType`, when the PV names one.
    pub fs_type: Option<String>,
    /// `spec.csi.volumeAttributes`, passed back to the driver verbatim.
    pub volume_attributes: BTreeMap<String, String>,
    /// Read-only, from EITHER `spec.csi.readOnly` or the pod's
    /// `persistentVolumeClaim.readOnly`. Either one alone forces it: a
    /// volume declared read-only by the PV must not become writable
    /// because the pod forgot to say so.
    pub read_only: bool,
}

/// How a bound PV is backed on this node.
///
/// Introduced so `resolve_pvc_volume` stays PURE: deciding that a PV is CSI
/// is a computation, and CALLING the driver is a side effect. Collapsing
/// them would put a gRPC call inside the one function every volume test
/// exercises without a driver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PvcBacking {
    /// A node-local `hostPath`/`local` directory: bind-mount it directly.
    HostDir(MountSource),
    /// A CSI volume: the driver must publish it before it can be mounted.
    Csi(CsiPublishRequest),
}

/// Resolve a `persistentVolumeClaim` volume to its bound PV's node-local
/// source dir, producing a [`MountSource::PvcHostDir`].
///
/// The resolution honors the PV/PVC binder's contract (commit 69c5415): a
/// dynamically-provisioned local-path PV carries `spec.hostPath.path =
/// <data_dir>/local-path/<ns>-<name>`; a statically-authored PV may carry
/// either `spec.hostPath.path` or `spec.local.path`. We read whichever is
/// present (preferring `hostPath`). The kubelet does NOT re-`mkdir` the dir —
/// the binder's `HostProvisionerEnv` created it at provision time, and a
/// statically-authored hostPath/local PV's path is the operator's contract;
/// re-ensuring it here would mask a genuinely-missing volume.
///
/// `fetch` is the SAME `(kind, name) → Option<Value>` store seam the
/// configMap/secret arms use — the kubelet pre-fetches the PVC (namespaced)
/// and the bound PV (cluster-scoped) into the lookup map; tests pass a
/// closure over in-memory objects (no real cluster).
///
/// # Errors
///
///   * [`VolumeResolveError::PvcNotBound`] — the PVC is absent, not `Bound`,
///     or has no `spec.volumeName` (the pod waits, like `ConfigMapNotFound`).
///   * [`VolumeResolveError::PvcNotBound`] — the bound PV named by the PVC is
///     itself absent from the store (binder hasn't created/written it yet).
///   * [`VolumeResolveError::PvcSourceUnsupported`] — the bound PV carries a
///     source class engenho serves through no plane at all (NFS, a cloud
///     disk), or a `csi` source missing its driver/handle. Never a fake
///     mount. A well-formed `csi` source is NOT this error any more: it
///     returns [`PvcBacking::Csi`] for the caller to publish.
fn resolve_pvc_volume<F>(
    vol_name: &str,
    claim_name: &str,
    pvc_read_only: bool,
    fetch: &F,
) -> Result<PvcBacking, VolumeResolveError>
where
    F: Fn(&str, &str) -> Option<Value>,
{
    let not_bound = || VolumeResolveError::PvcNotBound {
        vol: vol_name.to_string(),
        claim: claim_name.to_string(),
    };

    // 1. GET the PVC (in the pod's namespace) — absent ⇒ Pending (waits).
    let pvc = fetch("PersistentVolumeClaim", claim_name).ok_or_else(not_bound)?;

    // 2. PVC must be Bound with a spec.volumeName naming its PV.
    let phase = pvc
        .get("status")
        .and_then(|s| s.get("phase"))
        .and_then(Value::as_str);
    if phase != Some("Bound") {
        return Err(not_bound());
    }
    let pv_name = pvc
        .get("spec")
        .and_then(|s| s.get("volumeName"))
        .and_then(Value::as_str)
        .filter(|n| !n.is_empty())
        .ok_or_else(not_bound)?;

    // 3. GET the bound PV (cluster-scoped) — absent ⇒ still Pending (the
    //    binder may not have written it yet; converges on a later tick).
    let pv = fetch("PersistentVolume", pv_name).ok_or_else(not_bound)?;
    if engenho_controllers::pv_binder::is_anothers(&pv, &pvc) {
        return Err(not_bound());
    }

    // 4. Extract the node-local source path. Only hostPath + local are
    //    served; any other source class is a typed Pending (never faked).
    let spec = pv.get("spec");
    let host_path = spec
        .and_then(|s| s.get("hostPath"))
        .and_then(|h| h.get("path"))
        .and_then(Value::as_str);
    let local_path = spec
        .and_then(|s| s.get("local"))
        .and_then(|l| l.get("path"))
        .and_then(Value::as_str);

    if let Some(path) = host_path.or(local_path) {
        return Ok(PvcBacking::HostDir(MountSource::PvcHostDir {
            path: PathBuf::from(path),
            read_only: pvc_read_only,
        }));
    }

    // A `csi` source is not "unsupported" any more — it is the whole point
    // of the CSI contract. The driver publishes it; the kubelet bind-mounts
    // whatever path comes back.
    if let Some(csi) = spec.and_then(|s| s.get("csi")) {
        let driver = csi
            .get("driver")
            .and_then(Value::as_str)
            .filter(|d| !d.is_empty());
        let handle = csi
            .get("volumeHandle")
            .and_then(Value::as_str)
            .filter(|h| !h.is_empty());
        // A csi source missing either field is MALFORMED, not unsupported.
        // Publishing with an empty handle would ask the driver for "the
        // volume named nothing", and drivers differ on whether that is an
        // error or a silently-wrong mount.
        let (Some(driver), Some(volume_handle)) = (driver, handle) else {
            return Err(VolumeResolveError::PvcSourceUnsupported {
                vol: vol_name.to_string(),
                claim: claim_name.to_string(),
                pv: pv_name.to_string(),
            });
        };
        let mut volume_attributes = BTreeMap::new();
        if let Some(attrs) = csi.get("volumeAttributes").and_then(Value::as_object) {
            for (k, v) in attrs {
                if let Some(v) = v.as_str() {
                    volume_attributes.insert(k.clone(), v.to_string());
                }
            }
        }
        return Ok(PvcBacking::Csi(CsiPublishRequest {
            driver: driver.to_string(),
            volume_handle: volume_handle.to_string(),
            fs_type: csi
                .get("fsType")
                .and_then(Value::as_str)
                .filter(|f| !f.is_empty())
                .map(ToString::to_string),
            volume_attributes,
            // EITHER source of read-only forces it. A PV the cluster
            // declared read-only must not become writable because the pod
            // did not repeat the claim.
            read_only: pvc_read_only
                || csi
                    .get("readOnly")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
        }));
    }

    Err(VolumeResolveError::PvcSourceUnsupported {
        vol: vol_name.to_string(),
        claim: claim_name.to_string(),
        pv: pv_name.to_string(),
    })
}

/// Build the per-container [`ResolvedMount`] list from a container's
/// `volumeMounts[]` + the resolved `volName → MountSource` map.
///
/// A `volumeMount` naming a volume absent from `resolved` is a typed
/// [`VolumeResolveError::NoSource`] (an invalid pod — a mount references a
/// volume the pod never declared); the caller skips the pod. configMap +
/// secret sources default read-only; emptyDir (a [`MountSource::NamedVolume`])
/// defaults read-write — `volumeMount.readOnly == true` forces read-only
/// either way. `subPath`, when present and easy, is folded into the host
/// source path at materialize time by the caller; here it is recorded so the
/// argv builder / future complex handling sees it.
///
/// # Errors
///
/// [`VolumeResolveError::NoSource`] if a `volumeMount.name` has no resolved
/// volume.
pub fn container_mounts(
    container: &Value,
    resolved: &BTreeMap<String, MountSource>,
) -> Result<Vec<ResolvedMount>, VolumeResolveError> {
    let mounts = container_volume_mounts(container)?;
    let mut out = Vec::with_capacity(mounts.len());
    for vm in &mounts {
        let Some(source) = resolved.get(&vm.name) else {
            return Err(VolumeResolveError::NoSource {
                vol: vm.name.clone(),
            });
        };
        // configMap/secret are Materialized + default read-only; emptyDir
        // is a NamedVolume OR EmptyDirHostDir + default read-write; a
        // hostPath (UserHostPath) is read-write as upstream mounts it; a
        // bound-PVC (PvcHostDir) defaults read-write but the PVC-source
        // `readOnly` flag forces read-only. An explicit
        // volumeMount.readOnly:true forces read-only in every case.
        let (source_ro, source_default_ro) = match source {
            MountSource::Materialized(_) => (false, true),
            MountSource::UserHostPath(_) => (false, false),
            MountSource::EmptyDirHostDir(_) => (false, false),
            MountSource::NamedVolume(_) => (false, false),
            MountSource::PvcHostDir { read_only, .. } => (*read_only, false),
        };
        let read_only = vm.read_only.unwrap_or(false) || source_ro || source_default_ro;
        out.push(ResolvedMount {
            source: source.clone(),
            mount_path: vm.mount_path.clone(),
            read_only,
            sub_path: vm.sub_path.clone(),
        });
    }
    Ok(out)
}

/// Create each mount's `subPath` inside its volume when it is missing, as
/// upstream's kubelet does before it starts a container (`makeMounts`:
/// `SafeMakeDir(subPath, volumePath, perm)`, `perm` the volume root's own
/// mode), so `subPath: alertmanager-db` on a fresh emptyDir is a directory
/// rather than a path the runtime cannot stat.
///
/// Only a volume whose root is a directory on this host is touched; a root
/// that lives elsewhere (a podman machine guest) is left to the runtime. An
/// existing subPath, file or directory, is left as it is.
///
/// # Errors
///
/// [`VolumeResolveError::Materialize`] for a subPath that climbs out of its
/// volume (`..`) or a directory that cannot be created.
pub fn prepare_sub_paths(
    mounts: Vec<ResolvedMount>,
) -> Result<Vec<ResolvedMount>, VolumeResolveError> {
    mounts
        .into_iter()
        .map(|mount| {
            let BindSource::Path(root) = mount.source.bind_source() else {
                return Ok(mount);
            };
            let Some(sub) = mount
                .sub_path
                .as_deref()
                .map(|sub| sub.trim_start_matches('/'))
                .filter(|sub| !sub.is_empty())
            else {
                return Ok(mount);
            };
            let settled = settle_sub_path(root, sub)?;
            Ok(ResolvedMount {
                sub_path: settled.or(mount.sub_path),
                ..mount
            })
        })
        .collect()
}

/// `sub` below `root` with no link in it, made when it is missing. A link
/// inside the volume is followed as upstream follows it, and refused when it
/// leads out: the pod writes the volume, so it chooses where a link points.
/// `None` when `root` is no directory on this host.
fn settle_sub_path(root: &Path, sub: &str) -> Result<Option<String>, VolumeResolveError> {
    use engenho_types::inside::stays_inside;
    let leads_out = || VolumeResolveError::LeadsOut {
        what: "subPath",
        said: sub.to_owned(),
    };
    if !stays_inside(sub) {
        return Err(leads_out());
    }
    let Some(meta) = std::fs::metadata(root)
        .ok()
        .filter(std::fs::Metadata::is_dir)
    else {
        return Ok(None);
    };
    let failed = |e: std::io::Error| {
        VolumeResolveError::Materialize(format!("subPath {sub} in {}: {e}", root.display()))
    };
    let real = root.canonicalize().map_err(failed)?;
    let mut at = real.clone();
    for part in Path::new(sub).components() {
        let next = at.join(part);
        at = match std::fs::symlink_metadata(&next) {
            Ok(is) if is.is_symlink() => next.canonicalize().map_err(failed)?,
            _ => next,
        };
        if !at.starts_with(&real) {
            return Err(leads_out());
        }
    }
    let settled: Vec<&str> = at
        .strip_prefix(&real)
        .into_iter()
        .flat_map(Path::components)
        .filter_map(|c| c.as_os_str().to_str())
        .collect();
    if !at.exists() {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o7777;
        let mut held = Held::root(&real).map_err(failed)?;
        for part in &settled {
            held = held.below_with(part, mode).map_err(failed)?;
        }
    }
    Ok(Some(settled.join("/")))
}

// =================================================================
// PodmanVolumeMaterializer — the real host-side materializer
// =================================================================

/// The production [`VolumeMaterializer`]: writes decoded files under a
/// $HOME-rooted data dir + creates podman named volumes for emptyDir.
///
/// ## Why $HOME (the ONE host-specific knob)
///
/// The applehv podman machine auto-shares the user's $HOME but does NOT
/// share `/tmp` (live-probed: `-v /tmp/...:...` fails with `statfs: no such
/// directory`). So configMap/secret files MUST live under $HOME for the bind
/// mount to resolve. The data root defaults to
/// `$HOME/.local/share/engenho/volumes` (overridable via
/// [`PodmanVolumeMaterializer::with_data_root`]).
pub struct PodmanVolumeMaterializer {
    /// Binary name or path of the podman CLI (default `podman`).
    binary: String,
    /// Host data root under which per-pod-per-volume dirs are written.
    /// Defaults to `$HOME/.local/share/engenho/volumes`.
    data_root: PathBuf,
    /// Cached answer to "is the podman service remote (a VM)?" — asked once
    /// per materializer, because it decides [`Mountpoint`] classification and
    /// cannot change under a running podman connection.
    service_is_remote: tokio::sync::OnceCell<bool>,
    /// What backs an `emptyDir`: a podman volume, or a host directory under
    /// [`data_root`](Self::data_root) for a node with no container runtime.
    empty_dirs: EmptyDirBacking,
    limits: VolumeLimits,
    removals: Errands<Result<(), VolumeResolveError>>,
}

/// What backs an `emptyDir` volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EmptyDirBacking {
    /// A podman named volume, resolved to its mountpoint.
    #[default]
    PodmanVolume,
    /// A host directory `<data_root>/<ns>_<pod>_<uid>/empty-<volume>`, for a native
    /// node, which has no podman to create a volume with.
    HostDir,
}

impl Default for PodmanVolumeMaterializer {
    fn default() -> Self {
        Self {
            binary: "podman".to_string(),
            data_root: default_data_root(),
            service_is_remote: tokio::sync::OnceCell::new(),
            empty_dirs: EmptyDirBacking::PodmanVolume,
            limits: VolumeLimits::default(),
            removals: Errands::default(),
        }
    }
}

/// Default host data root: `$HOME/.local/share/engenho/volumes`. Falls back
/// to a relative `./engenho/volumes` only if `$HOME` is unset (never panics).
fn default_data_root() -> PathBuf {
    let home = std::env::var_os("HOME").map_or_else(|| PathBuf::from("."), PathBuf::from);
    home.join(".local")
        .join("share")
        .join("engenho")
        .join("volumes")
}

/// A filesystem path valid on **this host**.
///
/// The newtype exists only because [`GuestPath`] is not one, and until
/// 2026-09-17 nothing in the type system said so. `HostPath` is the only one
/// of the pair that implements [`AsRef`]`<`[`Path`](std::path::Path)`>`, so a
/// host filesystem call cannot be handed a path that lives inside a VM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostPath(PathBuf);

impl HostPath {
    /// Assert that `p` is valid on this host.
    #[must_use]
    pub fn new(p: impl Into<PathBuf>) -> Self {
        Self(p.into())
    }

    /// Borrow as a plain path, for a host syscall.
    #[must_use]
    pub fn as_path(&self) -> &std::path::Path {
        &self.0
    }
}

impl AsRef<std::path::Path> for HostPath {
    fn as_ref(&self) -> &std::path::Path {
        &self.0
    }
}

/// A filesystem path valid **only inside the container runtime's VM**.
///
/// ★ MEASURED 2026-09-17, and this type is the fix for it. On macOS
/// `podman volume inspect --format {{.Mountpoint}}` returns
/// `/var/home/core/.local/share/containers/storage/volumes/<vol>/_data` — a
/// path inside the podman machine. `ensure_empty_dir` turned that string into
/// a plain `PathBuf` and called [`std::fs::set_permissions`] on it FROM THE
/// HOST. Result: `ENOENT`, **29,489 times**, the pod stuck `Pending` on
/// `VolumeMaterializeError`, and nothing anywhere naming the host/VM boundary
/// as the cause. The chmod itself was correct and well-justified (upstream
/// kubelet creates every emptyDir `0777`); what was missing was the type.
///
/// Deliberately NO `AsRef<Path>` impl: passing a guest path to a host
/// filesystem call is a **compile error**, not a runtime surprise. Red-run
/// 2026-09-17 against a deliberately-broken call —
/// `open_empty_dir_to_every_uid(&GuestPath::new(..))` — gives
/// `error[E0308]: mismatched types, expected &HostPath, found &GuestPath`
/// (`cargo check` rc=101). E0308 and not E0277: the parameter is a concrete
/// `&HostPath`, so it never reaches a trait bound. The tier is
/// honest — this is parse-boundary construction, not truly unrepresentable:
/// nothing stops someone writing `HostPath::new(guest_string)`, so the
/// classification lives in exactly one place ([`Mountpoint::classify`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuestPath(PathBuf);

impl GuestPath {
    /// Assert that `p` is valid inside the runtime's guest, not here.
    #[must_use]
    pub fn new(p: impl Into<PathBuf>) -> Self {
        Self(p.into())
    }

    /// The path **as the guest sees it** — for handing back to the runtime,
    /// never to a host syscall.
    #[must_use]
    pub fn as_guest_str(&self) -> std::borrow::Cow<'_, str> {
        self.0.to_string_lossy()
    }
}

/// Where a path the container runtime reported is actually valid.
///
/// One value decides it — whether the runtime's service is remote — so the
/// decision is made once, here, instead of being re-guessed per call site.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mountpoint {
    /// The runtime runs on this host; its paths are ours.
    Host(HostPath),
    /// The runtime runs in a VM; its paths exist only there.
    Guest(GuestPath),
}

impl Mountpoint {
    /// Classify a runtime-reported mountpoint.
    ///
    /// `service_is_remote` is the whole decision: a podman machine on macOS is
    /// remote, a Linux podman is not.
    #[must_use]
    pub fn classify(raw: impl Into<PathBuf>, service_is_remote: bool) -> Self {
        if service_is_remote {
            Self::Guest(GuestPath::new(raw))
        } else {
            Self::Host(HostPath::new(raw))
        }
    }

    /// The path to hand back to the **runtime** for a bind mount.
    ///
    /// Both arms are valid for that purpose, which is exactly why the bug was
    /// invisible: the bind mount worked all along: podman resolves a guest
    /// path inside its own VM. Only the host-side chmod was wrong.
    #[must_use]
    pub fn as_runtime_path(&self) -> PathBuf {
        match self {
            Self::Host(h) => h.0.clone(),
            Self::Guest(g) => g.0.clone(),
        }
    }
}

#[allow(
    clippy::disallowed_methods,
    reason = "the podman CLI is a node tool, not a pod's process"
)]
impl PodmanVolumeMaterializer {
    /// The mode every `emptyDir` host directory is widened to. Upstream
    /// kubelet's `pkg/volume/empty_dir/empty_dir.go` uses exactly this value;
    /// see [`open_empty_dir_to_every_uid`](Self::open_empty_dir_to_every_uid).
    const EMPTY_DIR_MODE: u32 = 0o777;

    /// New materializer with the host's `podman` from `$PATH` + the default
    /// `$HOME`-rooted data root.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Builder: override the podman binary path (other fields default).
    #[must_use]
    pub fn with_binary(binary: impl Into<String>) -> Self {
        Self {
            binary: binary.into(),
            ..Self::default()
        }
    }

    /// Builder: override the host data root (the $HOME-shared dir under which
    /// configMap/secret files are written).
    #[must_use]
    pub fn with_data_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.data_root = root.into();
        self
    }

    /// This one, following what a pod wrote no further than `limits`.
    #[must_use]
    pub fn within(mut self, limits: VolumeLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Builder: back every `emptyDir` with a host directory instead of a
    /// podman volume.
    #[must_use]
    pub fn with_empty_dirs(mut self, backing: EmptyDirBacking) -> Self {
        self.empty_dirs = backing;
        self
    }

    /// The host dir backing an `emptyDir` when [`EmptyDirBacking::HostDir`]:
    /// `<data_root>/<ns>_<pod>_<uid>/empty-<volume>`.
    fn empty_dir_host_dir(
        &self,
        namespace: &str,
        pod: &str,
        pod_uid: &str,
        volume: &str,
    ) -> PathBuf {
        self.data_root
            .join(pod_dir_name(namespace, pod, pod_uid))
            .join(format!("empty-{volume}"))
    }

    fn legacy_empty_dir_host_dir(&self, namespace: &str, pod: &str, volume: &str) -> PathBuf {
        self.data_root
            .join(format!("{namespace}_{pod}"))
            .join(format!("empty-{volume}"))
    }

    /// The name of the pod's directory and of the volume's in it, when each
    /// is one name.
    fn names<'a>(
        namespace: &str,
        pod: &str,
        pod_uid: &str,
        volume: &'a str,
    ) -> Result<(String, &'a str), VolumeResolveError> {
        let pod_dir = pod_dir_name(namespace, pod, pod_uid);
        one_name("pod", &pod_dir)?;
        Ok((pod_dir, one_name("volume name", volume)?))
    }

    fn pod_dir(&self, name: &str) -> std::io::Result<Held> {
        std::fs::create_dir_all(&self.data_root)?;
        let root = Held::root(&self.data_root)?;
        // Its names are of pods, and what is below is their credentials:
        // whoever is not told the name does not find it.
        root.open_to(0o711)?;
        root.below(name)
    }

    /// Remove `<data_root>/<pod>/<volume>`, and the pod's directory with its
    /// last volume. Any other path is not this materializer's and is refused;
    /// what is gone already is success.
    ///
    /// The pod wrote it, so it is removed beside whoever asks, and whoever asks
    /// while that is under way is told so.
    async fn remove_dir_of_a_pod(&self, dir: &Path) -> Result<(), VolumeResolveError> {
        let key = dir.to_string_lossy();
        // `<namespace>_<pod>_<uid>`, and a namespace has no `_`.
        let namespace = dir
            .parent()
            .and_then(Path::file_name)
            .and_then(|pod| pod.to_str()?.split('_').next())
            .unwrap_or_default();
        let remove = {
            let (root, dir, limits) = (self.data_root.clone(), dir.to_owned(), self.limits);
            move || Self::remove_dir_of(&root, &dir, &limits.only_time())
        };
        let failed = |detail: String| VolumeResolveError::RemoveMaterialized {
            path: dir.to_path_buf(),
            detail,
        };
        match self.removals.run(namespace, &key, remove).await {
            None => Err(failed("it is still being removed".to_owned())),
            Some(done) => done.unwrap_or_else(|why| Err(failed(why))),
        }
    }

    fn remove_dir_of(root: &Path, dir: &Path, limits: &Limits) -> Result<(), VolumeResolveError> {
        let failed = |detail: String| VolumeResolveError::RemoveMaterialized {
            path: dir.to_path_buf(),
            detail,
        };
        let mut below = dir
            .strip_prefix(root)
            .into_iter()
            .flat_map(Path::components)
            .map(|c| c.as_os_str().to_str().unwrap_or_default());
        let (Some(pod), Some(volume), None) = (below.next(), below.next(), below.next()) else {
            return Err(failed("it is not a volume of a pod here".to_owned()));
        };
        one_name("pod", pod)?;
        one_name("volume name", volume)?;
        let removed = Held::root(root)
            .and_then(|root| root.held(pod))
            .and_then(|pod| pod.remove(volume, limits));
        match removed {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(failed(e.to_string())),
            _ => remove_if_empty(&root.join(pod)),
        }
    }

    /// `podman machine ssh sudo chmod 0777 <guest path>` argv (pure,
    /// unit-assertable).
    ///
    /// The chmod has to happen where the directory exists. On a podman machine
    /// that is inside the VM, so it goes through the runtime rather than
    /// through this process's own filesystem.
    #[must_use]
    pub fn guest_chmod_argv(dir: &GuestPath) -> Vec<String> {
        vec![
            "machine".to_string(),
            "ssh".to_string(),
            "sudo".to_string(),
            "chmod".to_string(),
            format!("{:o}", Self::EMPTY_DIR_MODE),
            dir.as_guest_str().into_owned(),
        ]
    }

    /// Is the podman service remote (i.e. a VM)? Asked once and cached.
    ///
    /// ★ Fails CLOSED. If podman cannot answer, this returns a typed error
    /// rather than guessing `false`: guessing `false` is precisely the old
    /// behaviour, and it produced 29,489 silent `ENOENT`s. An error names the
    /// cause once; a wrong guess hides it forever.
    async fn service_is_remote(&self) -> Result<bool, VolumeResolveError> {
        self.service_is_remote
            .get_or_try_init(|| async {
                let out = tokio::process::Command::new(&self.binary)
                    .args(["info", "--format", "{{.Host.ServiceIsRemote}}"])
                    .output()
                    .await
                    .map_err(|e| {
                        VolumeResolveError::Materialize(format!("podman info spawn: {e}"))
                    })?;
                if !out.status.success() {
                    let stderr = String::from_utf8_lossy(&out.stderr);
                    return Err(VolumeResolveError::Materialize(format!(
                        "podman info (path locality undecidable, refusing to guess): {stderr}"
                    )));
                }
                Ok(String::from_utf8_lossy(&out.stdout).trim() == "true")
            })
            .await
            .copied()
    }

    /// Widen a guest-side emptyDir to `0777`, inside the guest.
    async fn open_guest_empty_dir_to_every_uid(
        &self,
        dir: &GuestPath,
    ) -> Result<(), VolumeResolveError> {
        let out = tokio::process::Command::new(&self.binary)
            .args(Self::guest_chmod_argv(dir))
            .output()
            .await
            .map_err(|e| {
                VolumeResolveError::Materialize(format!("podman machine ssh chmod spawn: {e}"))
            })?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            return Err(VolumeResolveError::Materialize(format!(
                "chmod {:o} {} (in guest): {stderr}",
                Self::EMPTY_DIR_MODE,
                dir.as_guest_str()
            )));
        }
        Ok(())
    }

    /// `podman volume create <name>` argv (pure, unit-assertable).
    #[must_use]
    pub fn volume_create_argv(name: &str) -> Vec<String> {
        vec!["volume".to_string(), "create".to_string(), name.to_string()]
    }

    /// `podman volume rm <name>` argv (pure, unit-assertable). Used by
    /// [`remove_empty_dir`](VolumeMaterializer::remove_empty_dir) at pod-delete.
    #[must_use]
    pub fn volume_rm_argv(name: &str) -> Vec<String> {
        vec!["volume".to_string(), "rm".to_string(), name.to_string()]
    }

    /// The deterministic emptyDir named-volume name:
    /// `engenho-empty-<ns>_<pod>_<uid>_<volume>`.
    #[must_use]
    pub fn empty_dir_volume_name(
        namespace: &str,
        pod: &str,
        pod_uid: &str,
        volume: &str,
    ) -> String {
        format!(
            "engenho-empty-{}_{volume}",
            pod_dir_name(namespace, pod, pod_uid)
        )
    }

    fn legacy_empty_dir_volume_name(namespace: &str, pod: &str, volume: &str) -> String {
        format!("engenho-empty-{namespace}_{pod}_{volume}")
    }

    async fn volume_exists(&self, name: &str) -> bool {
        tokio::process::Command::new(&self.binary)
            .args(["volume", "exists", name])
            .output()
            .await
            .is_ok_and(|out| out.status.success())
    }

    async fn volume_rm(&self, name: &str) -> Result<bool, VolumeResolveError> {
        let argv = Self::volume_rm_argv(name);
        let out = tokio::process::Command::new(&self.binary)
            .args(&argv)
            .output()
            .await
            .map_err(|e| VolumeResolveError::Materialize(format!("podman volume rm spawn: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if !stderr.contains("no such volume") && !stderr.contains("not found") {
                return Err(VolumeResolveError::Materialize(format!(
                    "podman volume rm {name}: {stderr}"
                )));
            }
            return Ok(false);
        }
        Ok(true)
    }

    /// Widen an emptyDir's host directory to `0777`.
    ///
    /// **This is a world-fact about Kubernetes, not a preference.** Upstream
    /// kubelet creates every `emptyDir` with perm `0777`
    /// (`pkg/volume/empty_dir/empty_dir.go` — `perm os.FileMode = 0777`,
    /// applied by both `MkdirAll` and an explicit `Chmod`), precisely so a
    /// container running as an arbitrary non-root UID can write into it. A
    /// pod does not get to ask for that: no field in `EmptyDirVolumeSource`
    /// controls the mode, so every workload in the ecosystem is written
    /// assuming it.
    ///
    /// `podman volume create` makes its `_data` dir `0755 root:root`, so
    /// inheriting podman's default silently breaks any pod with a
    /// `runAsUser` — and it breaks it at *runtime*, inside the container, as
    /// an errno the kubelet never sees. Measured 2026-09-15 on rio: Flux's
    /// source-controller (`runAsUser: 65534`) reported
    /// `failed to create temporary working directory: mkdir /tmp/...:
    /// permission denied` and the `GitRepository` never synced, while the pod
    /// itself stayed `Running` and the kubelet reported success.
    ///
    /// Not a security regression relative to Kubernetes: the directory is a
    /// per-pod-per-volume podman volume whose parent
    /// (`/var/lib/containers/storage/volumes`) is `0700 root:root`, so `0777`
    /// on the leaf is reachable only from inside the pod that owns it —
    /// exactly kubelet's own posture.
    fn open_empty_dir_to_every_uid(dir: &HostPath) -> Result<(), VolumeResolveError> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(Self::EMPTY_DIR_MODE))
                .map_err(|e| {
                    VolumeResolveError::Materialize(format!(
                        "chmod {:o} {}: {e}",
                        Self::EMPTY_DIR_MODE,
                        dir.as_path().display()
                    ))
                })?;
        }
        #[cfg(not(unix))]
        {
            let _ = dir;
        }
        Ok(())
    }
}

#[allow(
    clippy::disallowed_methods,
    reason = "the podman CLI is a node tool, not a pod's process"
)]
#[async_trait]
impl VolumeMaterializer for PodmanVolumeMaterializer {
    fn name(&self) -> &'static str {
        "podman-volume"
    }

    async fn materialize_files(
        &self,
        namespace: &str,
        pod: &str,
        pod_uid: &str,
        volume: &str,
        files: &BTreeMap<String, Vec<u8>>,
    ) -> Result<MountSource, VolumeResolveError> {
        let (pod_dir, volume) = Self::names(namespace, pod, pod_uid, volume)?;
        if let Some(said) = files
            .keys()
            .find(|path| !engenho_types::inside::stays_inside(path))
        {
            return Err(VolumeResolveError::LeadsOut {
                what: "file path",
                said: said.clone(),
            });
        }
        let dir = self.data_root.join(&pod_dir).join(volume);
        // An EMPTY volume (optional source missing) is still a directory to
        // bind. Each file is written aside and renamed.
        let held = self
            .pod_dir(&pod_dir)
            .and_then(|pod_dir| pod_dir.below(volume))
            .map_err(|e| {
                VolumeResolveError::Materialize(format!("mkdir {}: {e}", dir.display()))
            })?;
        for (path, bytes) in files {
            held.write(path, bytes).map_err(|e| {
                VolumeResolveError::Materialize(format!("write {}/{path}: {e}", dir.display()))
            })?;
        }
        Ok(MountSource::Materialized(MaterializedDir::written_at(dir)))
    }

    async fn ensure_empty_dir(
        &self,
        namespace: &str,
        pod: &str,
        pod_uid: &str,
        volume: &str,
    ) -> Result<MountSource, VolumeResolveError> {
        if self.empty_dirs == EmptyDirBacking::HostDir {
            let (pod_dir, _) = Self::names(namespace, pod, pod_uid, volume)?;
            let dir = self.empty_dir_host_dir(namespace, pod, pod_uid, volume);
            adopt_legacy_dir(
                &self.legacy_empty_dir_host_dir(namespace, pod, volume),
                &dir,
            )?;
            self.pod_dir(&pod_dir)
                .and_then(|pod_dir| pod_dir.below(&format!("empty-{volume}")))
                .and_then(|held| held.open_to(Self::EMPTY_DIR_MODE))
                .map_err(|e| {
                    VolumeResolveError::Materialize(format!("mkdir {}: {e}", dir.display()))
                })?;
            return Ok(MountSource::EmptyDirHostDir(dir));
        }
        let mut vol_name = Self::empty_dir_volume_name(namespace, pod, pod_uid, volume);
        let legacy = Self::legacy_empty_dir_volume_name(namespace, pod, volume);
        if !self.volume_exists(&vol_name).await && self.volume_exists(&legacy).await {
            vol_name = legacy;
        }
        // `podman volume create` is idempotent in effect: creating an
        // existing volume returns its name with exit 0. We tolerate a
        // benign "already exists" stderr the same way ensure_network does.
        let argv = Self::volume_create_argv(&vol_name);
        let out = tokio::process::Command::new(&self.binary)
            .args(&argv)
            .output()
            .await
            .map_err(|e| {
                VolumeResolveError::Materialize(format!("podman volume create spawn: {e}"))
            })?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if !stderr.contains("already exists") && !stderr.contains("in use") {
                return Err(VolumeResolveError::Materialize(format!(
                    "podman volume create {vol_name}: {stderr}"
                )));
            }
        }
        // Resolve the named volume to its on-disk mountpoint and emit a
        // host-path bind (`EmptyDirHostDir`) rather than a NamedVolume. Measured 2026-09-10:
        // libpod's container-create API, given `Type: volume, Source: <name>`
        // and no `Name` field, records `Type: bind, Source: <name>` in the
        // container's Mounts, and crun then fails to start the container with
        // `mount <name>: No such device` — because there is no host device at
        // a path called <name>. `podman run -v <name>:<dest>` (CLI) resolves
        // to the same Mountpoint below and mounts as a bind, which works.
        // Emitting a bind of the Mountpoint here reuses the bind path and
        // sidesteps the API mismatch entirely.
        let out = tokio::process::Command::new(&self.binary)
            .args([
                "volume",
                "inspect",
                &vol_name,
                "--format",
                "{{.Mountpoint}}",
            ])
            .output()
            .await
            .map_err(|e| {
                VolumeResolveError::Materialize(format!("podman volume inspect spawn: {e}"))
            })?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            return Err(VolumeResolveError::Materialize(format!(
                "podman volume inspect {vol_name}: {stderr}"
            )));
        }
        let mountpoint = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if mountpoint.is_empty() {
            return Err(VolumeResolveError::Materialize(format!(
                "podman volume inspect {vol_name}: empty Mountpoint"
            )));
        }
        // Classify ONCE, here, by the only thing that decides it. Before this
        // existed the string became a bare PathBuf and the host chmod below
        // ran against a path inside the VM (29,489 ENOENTs, pod Pending).
        let where_valid =
            Mountpoint::classify(PathBuf::from(&mountpoint), self.service_is_remote().await?);
        match &where_valid {
            Mountpoint::Host(dir) => Self::open_empty_dir_to_every_uid(dir)?,
            Mountpoint::Guest(dir) => self.open_guest_empty_dir_to_every_uid(dir).await?,
        }
        Ok(MountSource::EmptyDirHostDir(where_valid.as_runtime_path()))
    }

    async fn remove_empty_dir(
        &self,
        namespace: &str,
        pod: &str,
        pod_uid: &str,
        volume: &str,
    ) -> Result<(), VolumeResolveError> {
        if self.empty_dirs == EmptyDirBacking::HostDir {
            let dir = self.empty_dir_host_dir(namespace, pod, pod_uid, volume);
            return self.remove_dir_of_a_pod(&dir).await;
        }
        if self
            .volume_rm(&Self::empty_dir_volume_name(
                namespace, pod, pod_uid, volume,
            ))
            .await?
        {
            return Ok(());
        }
        self.volume_rm(&Self::legacy_empty_dir_volume_name(namespace, pod, volume))
            .await
            .map(|_| ())
    }

    async fn remove_materialized(&self, dir: &MaterializedDir) -> Result<(), VolumeResolveError> {
        self.remove_dir_of_a_pod(dir.path()).await
    }

    async fn remove_all_but(&self, here: &std::collections::BTreeSet<String>) {
        // Listed before anything else is written here, so that what is removed
        // beside the next pass is never a pod that came since.
        let left: Vec<String> = std::fs::read_dir(&self.data_root)
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .filter(|dir| uid_of_pod_dir(dir).is_some_and(|uid| !here.contains(uid)))
            .collect();
        if left.is_empty() {
            return;
        }
        let (root, limits, many) = (self.data_root.clone(), self.limits, left.len());
        let remove = move || {
            let mut kept = None;
            for dir in &left {
                let removed =
                    Held::root(&root).and_then(|root| root.remove(dir, &limits.only_time()));
                if let Err(why) = removed {
                    kept.get_or_insert(format!("{dir}: {why}"));
                }
            }
            kept.map_or(Ok(()), |why| Err(VolumeResolveError::Materialize(why)))
        };
        match self.removals.run("", "all-but", remove).await {
            None => {}
            Some(Ok(Ok(()))) => tracing::info!(many, "removed what was left of pods that are gone"),
            Some(Ok(Err(why))) => {
                tracing::debug!(%why, "what is left of a pod that is gone stays for now");
            }
            Some(Err(why)) => tracing::debug!(%why, "what is left of pods that are gone stays"),
        }
    }
}

/// The per-pod-incarnation directory name every materializer lays a pod's
/// host state under: `<ns>_<pod>_<uid>`. The uid is what separates two pods
/// that share a name across a delete and recreate.
#[must_use]
pub fn pod_dir_name(namespace: &str, pod: &str, pod_uid: &str) -> String {
    format!("{namespace}_{pod}_{pod_uid}")
}

/// The uid in a name [`pod_dir_name`] gave. No namespace and no pod has a `_`
/// in its name, so a directory of any other name is not one.
fn uid_of_pod_dir(dir: &str) -> Option<&str> {
    let mut parts = dir.splitn(3, '_');
    let named = |part: Option<&str>| part.is_some_and(|part| !part.is_empty());
    (named(parts.next()) && named(parts.next()))
        .then(|| parts.next())
        .flatten()
        .filter(|uid| !uid.is_empty())
}

fn adopt_legacy_dir(legacy: &Path, dir: &Path) -> Result<(), VolumeResolveError> {
    if dir.exists() || !legacy.is_dir() {
        return Ok(());
    }
    if let Some(parent) = dir.parent() {
        std::fs::create_dir_all(parent).map_err(|e| {
            VolumeResolveError::Materialize(format!("mkdir {}: {e}", parent.display()))
        })?;
    }
    std::fs::rename(legacy, dir).map_err(|e| {
        VolumeResolveError::Materialize(format!(
            "adopt {} as {}: {e}",
            legacy.display(),
            dir.display()
        ))
    })?;
    if let Some(legacy_pod_dir) = legacy.parent() {
        remove_if_empty(legacy_pod_dir)?;
    }
    Ok(())
}

/// Remove `dir` if it is empty. Not empty (another volume of the pod is still
/// there) or already gone is success.
fn remove_if_empty(dir: &Path) -> Result<(), VolumeResolveError> {
    match std::fs::remove_dir(dir) {
        Ok(()) => Ok(()),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::DirectoryNotEmpty
            ) =>
        {
            Ok(())
        }
        Err(e) => Err(VolumeResolveError::RemoveMaterialized {
            path: dir.to_path_buf(),
            detail: e.to_string(),
        }),
    }
}

// =================================================================
// FakeVolumeMaterializer — deterministic mock for unit tests
// =================================================================

/// Deterministic mock [`VolumeMaterializer`] — records every
/// `(volName → filename → bytes)` it was asked to materialize + every
/// emptyDir it was asked to ensure, and returns deterministic
/// [`MountSource`]s (`Materialized("/fake/<vol>")` / `NamedVolume("fake-<vol>")`).
/// The trait IS the testability contract: resolution is fully exercised with
/// ZERO real podman + ZERO host filesystem.
#[derive(Default)]
pub struct FakeVolumeMaterializer {
    inner: tokio::sync::Mutex<FakeMatState>,
}

#[derive(Default)]
struct FakeMatState {
    /// `volume → (filename → bytes)` the materializer was asked to write.
    files: BTreeMap<String, BTreeMap<String, Vec<u8>>>,
    /// emptyDir volumes the materializer was asked to ensure.
    empty_dirs: Vec<String>,
    /// emptyDir volumes the materializer was asked to remove (delete path).
    removed_empty_dirs: Vec<String>,
    /// Materialized directories the materializer was asked to remove
    /// (delete path).
    removed_materialized: Vec<PathBuf>,
    /// The uids it was last told are here.
    here: std::collections::BTreeSet<String>,
}

impl FakeVolumeMaterializer {
    /// Fresh empty mock.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The `(filename → bytes)` set recorded for `volume`, if any.
    pub async fn files_for(&self, volume: &str) -> Option<BTreeMap<String, Vec<u8>>> {
        self.inner.lock().await.files.get(volume).cloned()
    }

    /// The list of emptyDir volumes the mock was asked to ensure (in call
    /// order).
    pub async fn ensured_empty_dirs(&self) -> Vec<String> {
        self.inner.lock().await.empty_dirs.clone()
    }

    /// The list of emptyDir volumes the mock was asked to remove (in call
    /// order) — the pod-delete cleanup surface.
    pub async fn removed_empty_dirs(&self) -> Vec<String> {
        self.inner.lock().await.removed_empty_dirs.clone()
    }

    /// The materialized directories the mock was asked to remove (in call
    /// order) — the pod-delete cleanup surface for configMap / secret /
    /// projected / `ServiceAccount` files.
    pub async fn removed_materialized(&self) -> Vec<PathBuf> {
        self.inner.lock().await.removed_materialized.clone()
    }

    /// The uids of the pods that were last said to be here.
    pub async fn told_here(&self) -> std::collections::BTreeSet<String> {
        self.inner.lock().await.here.clone()
    }
}

#[async_trait]
impl VolumeMaterializer for FakeVolumeMaterializer {
    fn name(&self) -> &'static str {
        "fake-volume"
    }

    async fn materialize_files(
        &self,
        _namespace: &str,
        _pod: &str,
        _pod_uid: &str,
        volume: &str,
        files: &BTreeMap<String, Vec<u8>>,
    ) -> Result<MountSource, VolumeResolveError> {
        self.inner
            .lock()
            .await
            .files
            .insert(volume.to_string(), files.clone());
        Ok(MountSource::Materialized(MaterializedDir::written_at(
            PathBuf::from(format!("/fake/{volume}")),
        )))
    }

    async fn ensure_empty_dir(
        &self,
        _namespace: &str,
        _pod: &str,
        _pod_uid: &str,
        volume: &str,
    ) -> Result<MountSource, VolumeResolveError> {
        self.inner.lock().await.empty_dirs.push(volume.to_string());
        Ok(MountSource::NamedVolume(format!("fake-{volume}")))
    }

    async fn remove_empty_dir(
        &self,
        _namespace: &str,
        _pod: &str,
        _pod_uid: &str,
        volume: &str,
    ) -> Result<(), VolumeResolveError> {
        self.inner
            .lock()
            .await
            .removed_empty_dirs
            .push(volume.to_string());
        Ok(())
    }

    async fn remove_materialized(&self, dir: &MaterializedDir) -> Result<(), VolumeResolveError> {
        self.inner
            .lock()
            .await
            .removed_materialized
            .push(dir.path().to_path_buf());
        Ok(())
    }

    async fn remove_all_but(&self, here: &std::collections::BTreeSet<String>) {
        self.inner.lock().await.here.clone_from(here);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn b64(s: &str) -> String {
        base64::engine::general_purpose::STANDARD.encode(s.as_bytes())
    }

    #[test]
    fn a_wrapped_base64_is_read() {
        assert_eq!(from_base64("aGVs\r\nbG8=\n").unwrap(), b"hello");
        assert!(from_base64("not base64").is_err());
    }

    #[test]
    fn error_pending_reasons_are_stable() {
        assert_eq!(
            VolumeResolveError::ConfigMapNotFound { name: "x".into() }.pending_reason(),
            "ConfigMapNotFound"
        );
        assert_eq!(
            VolumeResolveError::SecretNotFound { name: "x".into() }.pending_reason(),
            "SecretNotFound"
        );
        assert_eq!(
            VolumeResolveError::KeyNotFound {
                src: "ConfigMap/x".into(),
                key: "k".into()
            }
            .pending_reason(),
            "InvalidVolumeKey"
        );
        assert_eq!(
            VolumeResolveError::Unsupported {
                vol: "v".into(),
                reason: "HostPathUnsupported"
            }
            .pending_reason(),
            "HostPathUnsupported"
        );
        // kind() (the impl_error_kind surface) is independent + stable.
        assert_eq!(
            VolumeResolveError::ConfigMapNotFound { name: "x".into() }.kind(),
            "config_map_not_found"
        );
    }

    #[test]
    fn from_volume_rejects_multiple_sources() {
        let vol: Volume = serde_json::from_value(json!({
            "name": "v",
            "configMap": { "name": "cm" },
            "emptyDir": {}
        }))
        .unwrap();
        let err = PodVolumeSource::from_volume(&vol).unwrap_err();
        assert!(matches!(err, VolumeResolveError::MultipleSources { .. }));
    }

    #[test]
    fn from_volume_dispatches_each_arm() {
        let cm: Volume = serde_json::from_value(json!({
            "name": "v", "configMap": { "name": "cm", "optional": true }
        }))
        .unwrap();
        assert!(matches!(
            PodVolumeSource::from_volume(&cm).unwrap(),
            PodVolumeSource::ConfigMap { optional: true, .. }
        ));
        let sec: Volume = serde_json::from_value(json!({
            "name": "v", "secret": { "secretName": "s" }
        }))
        .unwrap();
        assert!(matches!(
            PodVolumeSource::from_volume(&sec).unwrap(),
            PodVolumeSource::Secret { .. }
        ));
        let ed: Volume = serde_json::from_value(json!({
            "name": "v", "emptyDir": {}
        }))
        .unwrap();
        assert!(matches!(
            PodVolumeSource::from_volume(&ed).unwrap(),
            PodVolumeSource::EmptyDir { .. }
        ));
        let hp: Volume = serde_json::from_value(json!({
            "name": "v", "hostPath": { "path": "/etc" }
        }))
        .unwrap();
        // The PATH must survive parsing now. It used to be discarded, which
        // made the deferral permanent by construction.
        assert_eq!(
            PodVolumeSource::from_volume(&hp).unwrap(),
            PodVolumeSource::HostPath {
                path: "/etc".to_string()
            }
        );
    }

    #[tokio::test]
    async fn configmap_data_keys_become_files() {
        let pod = json!({
            "spec": { "volumes": [ { "name": "cfg", "configMap": { "name": "cm" } } ] }
        });
        let cm = json!({
            "kind": "ConfigMap", "apiVersion": "v1",
            "metadata": { "name": "cm" },
            "data": { "greeting": "hello", "other": "world" }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = |kind: &str, name: &str| -> Option<Value> {
            if kind == "ConfigMap" && name == "cm" {
                Some(cm.clone())
            } else {
                None
            }
        };
        let map = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap();
        assert_eq!(
            map.get("cfg"),
            Some(&MountSource::Materialized(MaterializedDir::written_at(
                PathBuf::from("/fake/cfg")
            )))
        );
        let files = mat.files_for("cfg").await.unwrap();
        assert_eq!(files.get("greeting"), Some(&b"hello".to_vec()));
        assert_eq!(files.get("other"), Some(&b"world".to_vec()));
    }

    #[tokio::test]
    async fn secret_data_is_base64_decoded_before_materialize() {
        let pod = json!({
            "spec": { "volumes": [ { "name": "sec", "secret": { "secretName": "s" } } ] }
        });
        let secret = json!({
            "kind": "Secret", "apiVersion": "v1",
            "metadata": { "name": "s" },
            "data": { "token": b64("s3cr3t-value") }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = |kind: &str, name: &str| -> Option<Value> {
            if kind == "Secret" && name == "s" {
                Some(secret.clone())
            } else {
                None
            }
        };
        resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap();
        // Proves the decode happened — the materializer saw the DECODED bytes.
        let files = mat.files_for("sec").await.unwrap();
        assert_eq!(files.get("token"), Some(&b"s3cr3t-value".to_vec()));
    }

    #[test]
    fn volume_create_and_rm_argv_are_exact() {
        assert_eq!(
            PodmanVolumeMaterializer::volume_create_argv("v"),
            vec!["volume".to_string(), "create".to_string(), "v".to_string()]
        );
        assert_eq!(
            PodmanVolumeMaterializer::volume_rm_argv("v"),
            vec!["volume".to_string(), "rm".to_string(), "v".to_string()]
        );
    }

    #[test]
    fn empty_dir_volume_name_is_deterministic() {
        assert_eq!(
            PodmanVolumeMaterializer::empty_dir_volume_name("default", "p1", "u1", "scratch"),
            "engenho-empty-default_p1_u1_scratch"
        );
    }

    #[tokio::test]
    async fn fake_records_remove_empty_dir_calls() {
        let mat = FakeVolumeMaterializer::new();
        mat.ensure_empty_dir("default", "p1", "u1", "scratch")
            .await
            .unwrap();
        assert!(mat.removed_empty_dirs().await.is_empty());
        mat.remove_empty_dir("default", "p1", "u1", "scratch")
            .await
            .unwrap();
        assert_eq!(mat.removed_empty_dirs().await, vec!["scratch".to_string()]);
    }

    #[tokio::test]
    async fn a_native_node_backs_an_empty_dir_with_a_host_dir_and_no_podman() {
        let root =
            std::env::temp_dir().join(format!("engenho-native-empty-{}", std::process::id()));
        let m = PodmanVolumeMaterializer::with_binary("/nonexistent/podman")
            .with_data_root(&root)
            .with_empty_dirs(EmptyDirBacking::HostDir);
        let src = m
            .ensure_empty_dir("ns", "pod", "u1", "data")
            .await
            .expect("host dir");
        let MountSource::EmptyDirHostDir(dir) = src else {
            panic!("not a host dir: {src:?}");
        };
        assert!(
            dir.starts_with(&root),
            "{} outside {}",
            dir.display(),
            root.display()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&dir)
                .expect("exists")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o777, "an emptyDir must be writable by any uid");
        }
        m.remove_empty_dir("ns", "pod", "u1", "data")
            .await
            .expect("removed");
        assert!(!dir.exists(), "{} survived removal", dir.display());
        assert!(
            !dir.parent().expect("pod dir").exists(),
            "the empty pod dir survived"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_podman_node_still_asks_podman_for_an_empty_dir() {
        let m = PodmanVolumeMaterializer::with_binary("/nonexistent/podman");
        let err = m
            .ensure_empty_dir("ns", "pod", "u1", "data")
            .await
            .expect_err("no podman");
        assert!(err.to_string().contains("podman volume create"), "{err}");
    }

    #[tokio::test]
    async fn empty_dir_yields_named_volume() {
        let pod = json!({
            "spec": { "volumes": [ { "name": "scratch", "emptyDir": {} } ] }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = |_k: &str, _n: &str| None;
        let map = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap();
        assert_eq!(
            map.get("scratch"),
            Some(&MountSource::NamedVolume("fake-scratch".into()))
        );
        assert_eq!(mat.ensured_empty_dirs().await, vec!["scratch".to_string()]);
    }

    #[tokio::test]
    async fn missing_non_optional_configmap_errors() {
        let pod = json!({
            "spec": { "volumes": [ { "name": "cfg", "configMap": { "name": "absent" } } ] }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = |_k: &str, _n: &str| None;
        let err = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap_err();
        assert_eq!(err.pending_reason(), "ConfigMapNotFound");
        assert!(matches!(err, VolumeResolveError::ConfigMapNotFound { .. }));
    }

    #[tokio::test]
    async fn missing_optional_configmap_materializes_empty() {
        let pod = json!({
            "spec": { "volumes": [ { "name": "cfg", "configMap": { "name": "absent", "optional": true } } ] }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = |_k: &str, _n: &str| None;
        let map = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap();
        assert_eq!(
            map.get("cfg"),
            Some(&MountSource::Materialized(MaterializedDir::written_at(
                PathBuf::from("/fake/cfg")
            )))
        );
        // Materialized with NO files (empty volume).
        assert_eq!(mat.files_for("cfg").await.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn no_volumes_is_empty_map() {
        let pod = json!({ "spec": { "containers": [] } });
        let mat = FakeVolumeMaterializer::new();
        let fetch = |_k: &str, _n: &str| None;
        let map = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap();
        assert!(map.is_empty());
    }

    #[test]
    fn container_mounts_maps_read_only_defaults() {
        let mut resolved = BTreeMap::new();
        resolved.insert(
            "cfg".to_string(),
            MountSource::Materialized(MaterializedDir::written_at(PathBuf::from("/fake/cfg"))),
        );
        resolved.insert(
            "scratch".to_string(),
            MountSource::NamedVolume("fake-scratch".into()),
        );
        let container = json!({
            "name": "c",
            "volumeMounts": [
                { "name": "cfg", "mountPath": "/etc/cfg" },
                { "name": "scratch", "mountPath": "/data" }
            ]
        });
        let mounts = container_mounts(&container, &resolved).unwrap();
        assert_eq!(mounts.len(), 2);
        // configMap (Materialized) defaults read-only.
        let cfg = mounts.iter().find(|m| m.mount_path == "/etc/cfg").unwrap();
        assert!(cfg.read_only);
        // emptyDir (NamedVolume) defaults read-write.
        let scratch = mounts.iter().find(|m| m.mount_path == "/data").unwrap();
        assert!(!scratch.read_only);
    }

    #[test]
    fn container_mounts_rejects_unknown_volume() {
        let resolved = BTreeMap::new();
        let container = json!({
            "name": "c",
            "volumeMounts": [ { "name": "ghost", "mountPath": "/x" } ]
        });
        let err = container_mounts(&container, &resolved).unwrap_err();
        assert!(matches!(err, VolumeResolveError::NoSource { .. }));
    }

    #[test]
    fn configmap_items_subset_and_rename() {
        let cm: ConfigMap = serde_json::from_value(json!({
            "metadata": { "name": "cm" },
            "data": { "a": "AAA", "b": "BBB" }
        }))
        .unwrap();
        let items = vec![KeyToPath {
            key: "a".into(),
            path: "renamed-a".into(),
            mode: None,
        }];
        let files = configmap_files("cm", &cm, &items).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files.get("renamed-a"), Some(&b"AAA".to_vec()));
    }

    // ── PVC → bound PV → node-local hostPath resolution ───────────────

    /// `fetch` closure over a set of (kind, name) → Value objects — the same
    /// seam the kubelet pre-fetch builds, here in-memory (no cluster).
    fn pvc_fetch(
        objs: Vec<(&'static str, &'static str, Value)>,
    ) -> impl Fn(&str, &str) -> Option<Value> {
        move |kind: &str, name: &str| {
            objs.iter()
                .find(|(k, n, _)| *k == kind && *n == name)
                .map(|(_, _, v)| v.clone())
        }
    }

    #[tokio::test]
    async fn a_claim_that_names_the_volume_of_another_is_given_nothing() {
        let pod = json!({ "spec": { "volumes": [
            { "name": "data", "persistentVolumeClaim": { "claimName": "mine" } }
        ] } });
        let fetch = pvc_fetch(vec![
            (
                "PersistentVolumeClaim",
                "mine",
                json!({
                    "metadata": { "name": "mine", "namespace": "ns", "uid": "u" },
                    "spec": { "volumeName": "pv" }, "status": { "phase": "Bound" }
                }),
            ),
            (
                "PersistentVolume",
                "pv",
                json!({ "spec": {
                    "hostPath": { "path": "/theirs" },
                    "claimRef": { "namespace": "other", "name": "mine", "uid": "v" }
                } }),
            ),
        ]);
        let refused = resolve_pod_volumes(&pod, "ns", "p", fetch, &FakeVolumeMaterializer::new())
            .await
            .unwrap_err();
        assert_eq!(refused.pending_reason(), "PvcNotBound");
    }

    #[tokio::test]
    async fn a_claim_is_not_given_what_is_engenhos_own() {
        let pod = json!({ "spec": { "volumes": [
            { "name": "data", "persistentVolumeClaim": { "claimName": "mine" } }
        ] } });
        let policy = HostPathPolicy::deny_all()
            .never(["/data".into()])
            .but_of_a_volume("/data/local-path".into());
        for (path, why) in [
            ("/data/local-path/mine", None),
            ("/srv/mine", None),
            ("/data/pki", Some("HostPathIsEngenhos")),
            ("/", Some("HostPathIsEngenhos")),
        ] {
            let claim = json!({ "metadata": { "name": "mine", "namespace": "ns" },
                "spec": { "volumeName": "pv" }, "status": { "phase": "Bound" } });
            let volume = json!({ "spec": { "hostPath": { "path": path } } });
            let fetch = pvc_fetch(vec![
                ("PersistentVolumeClaim", "mine", claim),
                ("PersistentVolume", "pv", volume),
            ]);
            let mat = FakeVolumeMaterializer::new();
            let given =
                resolve_pod_volumes_with_policy(&pod, "ns", "p", fetch, &mat, &policy).await;
            assert_eq!(given.err().map(|e| e.pending_reason()), why, "{path}");
        }
    }

    #[tokio::test]
    async fn pvc_bound_to_local_path_pv_resolves_to_hostdir() {
        let pod = json!({
            "spec": { "volumes": [
                { "name": "data", "persistentVolumeClaim": { "claimName": "myclaim" } }
            ] }
        });
        // Bound PVC → PV "pvc-xyz"; PV carries the binder's hostPath.
        let pvc = json!({
            "kind": "PersistentVolumeClaim",
            "metadata": { "name": "myclaim", "namespace": "default" },
            "spec": { "volumeName": "pvc-xyz" },
            "status": { "phase": "Bound" }
        });
        let pv = json!({
            "kind": "PersistentVolume",
            "metadata": { "name": "pvc-xyz" },
            "spec": { "hostPath": { "path": "/data/local-path/default-myclaim" } }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = pvc_fetch(vec![
            ("PersistentVolumeClaim", "myclaim", pvc),
            ("PersistentVolume", "pvc-xyz", pv),
        ]);
        let map = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap();
        assert_eq!(
            map.get("data"),
            Some(&MountSource::PvcHostDir {
                path: PathBuf::from("/data/local-path/default-myclaim"),
                read_only: false,
            })
        );
        // The container sees the PV path at its mountPath, default read-write.
        let container = json!({
            "name": "c",
            "volumeMounts": [ { "name": "data", "mountPath": "/var/data" } ]
        });
        let mounts = container_mounts(&container, &map).unwrap();
        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].mount_path, "/var/data");
        assert!(!mounts[0].read_only); // PVC defaults read-write
    }

    #[tokio::test]
    async fn pvc_bound_to_local_source_pv_resolves() {
        // A statically-authored PV may use `spec.local.path` instead of hostPath.
        let pod = json!({
            "spec": { "volumes": [
                { "name": "data", "persistentVolumeClaim": { "claimName": "c" } }
            ] }
        });
        let pvc = json!({
            "spec": { "volumeName": "pv-local" }, "status": { "phase": "Bound" }
        });
        let pv = json!({
            "spec": { "local": { "path": "/mnt/disks/ssd1" } }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = pvc_fetch(vec![
            ("PersistentVolumeClaim", "c", pvc),
            ("PersistentVolume", "pv-local", pv),
        ]);
        let map = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap();
        assert_eq!(
            map.get("data"),
            Some(&MountSource::PvcHostDir {
                path: PathBuf::from("/mnt/disks/ssd1"),
                read_only: false,
            })
        );
    }

    #[tokio::test]
    async fn unbound_pvc_stays_pending_not_mounted() {
        let pod = json!({
            "spec": { "volumes": [
                { "name": "data", "persistentVolumeClaim": { "claimName": "pending" } }
            ] }
        });
        // PVC present but not Bound (no volumeName, phase=Pending).
        let pvc = json!({
            "spec": {}, "status": { "phase": "Pending" }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = pvc_fetch(vec![("PersistentVolumeClaim", "pending", pvc)]);
        let err = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap_err();
        assert_eq!(err.pending_reason(), "PvcNotBound");
        assert!(matches!(err, VolumeResolveError::PvcNotBound { .. }));
    }

    #[tokio::test]
    async fn absent_pvc_stays_pending() {
        let pod = json!({
            "spec": { "volumes": [
                { "name": "data", "persistentVolumeClaim": { "claimName": "ghost" } }
            ] }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = pvc_fetch(vec![]); // PVC not in store
        let err = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap_err();
        assert_eq!(err.pending_reason(), "PvcNotBound");
    }

    #[tokio::test]
    async fn bound_pvc_with_absent_pv_stays_pending() {
        let pod = json!({
            "spec": { "volumes": [
                { "name": "data", "persistentVolumeClaim": { "claimName": "c" } }
            ] }
        });
        let pvc = json!({
            "spec": { "volumeName": "pv-missing" }, "status": { "phase": "Bound" }
        });
        let mat = FakeVolumeMaterializer::new();
        // PVC says Bound but the PV is not in the store yet.
        let fetch = pvc_fetch(vec![("PersistentVolumeClaim", "c", pvc)]);
        let err = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap_err();
        assert_eq!(err.pending_reason(), "PvcNotBound");
    }

    #[tokio::test]
    async fn a_csi_pv_now_says_csi_unavailable_not_source_unsupported() {
        // BEHAVIOUR CHANGE, deliberate. Before the CSI contract landed a
        // CSI-backed PV was `PvcSourceUnsupported` — "engenho cannot serve
        // this source class". That is no longer true: the class IS served,
        // and what is missing is a CSI plane on THIS node. The two are
        // completely different things for an operator to act on, which is
        // why they are different reasons rather than one shared string.
        let pod = json!({
            "spec": { "volumes": [
                { "name": "data", "persistentVolumeClaim": { "claimName": "c" } }
            ] }
        });
        let pvc = json!({
            "spec": { "volumeName": "pv-csi" }, "status": { "phase": "Bound" }
        });
        let pv = json!({
            "spec": { "csi": { "driver": "ebs.csi.aws.com", "volumeHandle": "vol-123" } }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = pvc_fetch(vec![
            ("PersistentVolumeClaim", "c", pvc),
            ("PersistentVolume", "pv-csi", pv),
        ]);
        let err = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap_err();
        assert_eq!(err.pending_reason(), "CsiUnavailable");
        // And it names the driver, so an operator knows WHICH one to deploy.
        assert!(err.to_string().contains("ebs.csi.aws.com"), "{err}");
    }

    #[tokio::test]
    async fn a_genuinely_unservable_source_class_still_says_so() {
        // The `PvcSourceUnsupported` path must not have been lost: an NFS
        // PV is a source class engenho serves through no plane at all.
        let pod = json!({
            "spec": { "volumes": [
                { "name": "data", "persistentVolumeClaim": { "claimName": "c" } }
            ] }
        });
        let pvc = json!({
            "spec": { "volumeName": "pv-nfs" }, "status": { "phase": "Bound" }
        });
        let pv = json!({
            "spec": { "nfs": { "server": "10.0.0.1", "path": "/exports/x" } }
        });
        let mat = FakeVolumeMaterializer::new();
        let fetch = pvc_fetch(vec![
            ("PersistentVolumeClaim", "c", pvc),
            ("PersistentVolume", "pv-nfs", pv),
        ]);
        let err = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap_err();
        assert_eq!(err.pending_reason(), "PvcSourceUnsupported");
    }

    #[tokio::test]
    async fn a_csi_pv_missing_its_handle_is_malformed_not_publishable() {
        // Publishing with an empty handle asks the driver for "the volume
        // named nothing"; drivers differ on whether that errors or mounts
        // something wrong, and neither is acceptable.
        let pod = json!({
            "spec": { "volumes": [
                { "name": "data", "persistentVolumeClaim": { "claimName": "c" } }
            ] }
        });
        let pvc = json!({
            "spec": { "volumeName": "pv-csi" }, "status": { "phase": "Bound" }
        });
        let pv = json!({ "spec": { "csi": { "driver": "ebs.csi.aws.com" } } });
        let mat = FakeVolumeMaterializer::new();
        let fetch = pvc_fetch(vec![
            ("PersistentVolumeClaim", "c", pvc),
            ("PersistentVolume", "pv-csi", pv),
        ]);
        let err = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap_err();
        assert_eq!(err.pending_reason(), "PvcSourceUnsupported");
    }

    #[tokio::test]
    async fn pvc_read_only_propagates_to_mount() {
        let pod = json!({
            "spec": { "volumes": [
                { "name": "data", "persistentVolumeClaim": { "claimName": "c", "readOnly": true } }
            ] }
        });
        let pvc = json!({
            "spec": { "volumeName": "pv1" }, "status": { "phase": "Bound" }
        });
        let pv = json!({ "spec": { "hostPath": { "path": "/data/ro" } } });
        let mat = FakeVolumeMaterializer::new();
        let fetch = pvc_fetch(vec![
            ("PersistentVolumeClaim", "c", pvc),
            ("PersistentVolume", "pv1", pv),
        ]);
        let map = resolve_pod_volumes(&pod, "default", "p1", fetch, &mat)
            .await
            .unwrap();
        assert_eq!(
            map.get("data"),
            Some(&MountSource::PvcHostDir {
                path: PathBuf::from("/data/ro"),
                read_only: true,
            })
        );
        // readOnly on the PVC source forces the mount read-only even though
        // the volumeMount itself didn't request it.
        let container = json!({
            "name": "c",
            "volumeMounts": [ { "name": "data", "mountPath": "/var/data" } ]
        });
        let mounts = container_mounts(&container, &map).unwrap();
        assert!(mounts[0].read_only);
    }

    #[tokio::test]
    async fn volume_mount_read_only_forces_ro_on_writable_pvc() {
        // PVC is RW, but the volumeMount declares readOnly:true → RO mount.
        let mut resolved = BTreeMap::new();
        resolved.insert(
            "data".to_string(),
            MountSource::PvcHostDir {
                path: PathBuf::from("/data/rw"),
                read_only: false,
            },
        );
        let container = json!({
            "name": "c",
            "volumeMounts": [ { "name": "data", "mountPath": "/var/data", "readOnly": true } ]
        });
        let mounts = container_mounts(&container, &resolved).unwrap();
        assert!(mounts[0].read_only);
    }

    #[test]
    fn pvc_pending_reasons_and_kinds_are_stable() {
        assert_eq!(
            VolumeResolveError::PvcNotBound {
                vol: "v".into(),
                claim: "c".into()
            }
            .pending_reason(),
            "PvcNotBound"
        );
        assert_eq!(
            VolumeResolveError::PvcSourceUnsupported {
                vol: "v".into(),
                claim: "c".into(),
                pv: "p".into()
            }
            .pending_reason(),
            "PvcSourceUnsupported"
        );
        assert_eq!(
            VolumeResolveError::PvcNotBound {
                vol: "v".into(),
                claim: "c".into()
            }
            .kind(),
            "pvc_not_bound"
        );
        assert_eq!(
            VolumeResolveError::PvcSourceUnsupported {
                vol: "v".into(),
                claim: "c".into(),
                pv: "p".into()
            }
            .kind(),
            "pvc_source_unsupported"
        );
    }

    #[test]
    fn from_volume_dispatches_pvc_arm() {
        let v: Volume = serde_json::from_value(json!({
            "name": "data", "persistentVolumeClaim": { "claimName": "myclaim", "readOnly": true }
        }))
        .unwrap();
        assert!(matches!(
            PodVolumeSource::from_volume(&v).unwrap(),
            PodVolumeSource::Pvc {
                read_only: true,
                ..
            }
        ));
    }

    #[test]
    fn configmap_items_missing_key_errors() {
        let cm: ConfigMap = serde_json::from_value(json!({
            "metadata": { "name": "cm" },
            "data": { "a": "AAA" }
        }))
        .unwrap();
        let items = vec![KeyToPath {
            key: "nope".into(),
            path: String::new(),
            mode: None,
        }];
        let err = configmap_files("cm", &cm, &items).unwrap_err();
        assert_eq!(err.pending_reason(), "InvalidVolumeKey");
    }
    /// An emptyDir a non-root container cannot write into is the defect this
    /// pins: podman hands back `0755 root:root`, kubelet promises `0777`.
    /// Red-run by setting the dir to 0755 first, so the assertion is about
    /// the chmod actually happening and not about a dir that was already
    /// permissive.
    #[cfg(unix)]
    #[test]
    fn an_empty_dir_is_writable_by_a_container_running_as_any_uid() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = std::env::temp_dir().join(format!(
            "engenho-emptydir-mode-{}-{}",
            std::process::id(),
            line!()
        ));
        std::fs::create_dir_all(&tmp).unwrap();
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            std::fs::metadata(&tmp).unwrap().permissions().mode() & 0o777,
            0o755,
            "negative control: the dir must start restrictive, or the gate is vacuous"
        );

        PodmanVolumeMaterializer::open_empty_dir_to_every_uid(&HostPath::new(&tmp)).unwrap();

        assert_eq!(
            std::fs::metadata(&tmp).unwrap().permissions().mode() & 0o777,
            0o777,
            "kubelet creates every emptyDir 0777; a runAsUser pod cannot write otherwise"
        );
        std::fs::remove_dir_all(&tmp).ok();
    }

    #[cfg(unix)]
    #[test]
    fn a_sub_path_missing_from_its_volume_is_created_with_the_volumes_mode() {
        use std::os::unix::fs::PermissionsExt;

        let root = std::env::temp_dir().join(format!(
            "engenho-subpath-{}-{}",
            std::process::id(),
            line!()
        ));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o777)).unwrap();
        std::fs::write(root.join("config.yaml"), b"k: v").unwrap();
        let mount = |sub: &str| ResolvedMount {
            source: MountSource::EmptyDirHostDir(root.clone()),
            mount_path: "/data".into(),
            read_only: false,
            sub_path: Some(sub.into()),
        };

        prepare_sub_paths(vec![
            mount("alertmanager-db"),
            mount("nested/deeper"),
            mount("config.yaml"),
        ])
        .unwrap();

        for dir in ["alertmanager-db", "nested", "nested/deeper"] {
            let meta = std::fs::metadata(root.join(dir)).unwrap();
            assert!(meta.is_dir(), "{dir}");
            assert_eq!(meta.permissions().mode() & 0o777, 0o777, "{dir}");
        }
        assert!(
            std::fs::metadata(root.join("config.yaml"))
                .unwrap()
                .is_file()
        );

        assert!(prepare_sub_paths(vec![mount("../escape")]).is_err());
        assert!(!root.parent().unwrap().join("escape").exists());

        let elsewhere = ResolvedMount {
            source: MountSource::EmptyDirHostDir(root.join("not-on-this-host")),
            ..mount("x")
        };
        prepare_sub_paths(vec![elsewhere]).unwrap();
        assert!(!root.join("not-on-this-host").exists());
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_link_in_a_volume_is_followed_inside_it_and_refused_when_it_leads_out() {
        let at = tempfile::tempdir().unwrap();
        let (host, root) = (at.path().join("host"), at.path().join("volume"));
        std::fs::create_dir_all(host.join("etc")).unwrap();
        std::fs::create_dir_all(root.join("real/deep")).unwrap();
        std::os::unix::fs::symlink(&host, root.join("out")).unwrap();
        std::os::unix::fs::symlink("real", root.join("in")).unwrap();
        std::os::unix::fs::symlink("nowhere", root.join("dangling")).unwrap();
        let settled = |sub: &str| {
            prepare_sub_paths(vec![ResolvedMount {
                source: MountSource::EmptyDirHostDir(root.clone()),
                mount_path: "/data".into(),
                read_only: false,
                sub_path: Some(sub.into()),
            }])
            .map(|mounts| mounts[0].sub_path.clone().unwrap())
        };
        assert_eq!(settled("in/deep").unwrap(), "real/deep");
        assert_eq!(settled("in/new").unwrap(), "real/new");
        assert!(root.join("real/new").is_dir());
        for sub in ["out", "out/etc", "out/new", "dangling", "dangling/x"] {
            assert!(settled(sub).is_err(), "{sub}");
        }
        assert!(!host.join("new").exists());
    }

    #[test]
    fn a_link_below_a_permitted_host_path_does_not_widen_it() {
        let at = tempfile::tempdir().unwrap();
        let (open, closed) = (at.path().join("open"), at.path().join("closed"));
        std::fs::create_dir_all(open.join("a")).unwrap();
        std::fs::create_dir_all(&closed).unwrap();
        std::os::unix::fs::symlink(&closed, open.join("link")).unwrap();
        let policy = HostPathPolicy::allowing([open.clone(), at.path().join("not/yet")]);
        assert!(policy.permits(&open.join("a")));
        assert!(policy.permits(&open.join("new/deeper")));
        assert!(policy.permits(&at.path().join("not/yet/x")));
        assert!(!policy.permits(&open.join("link")));
        assert!(!policy.permits(&open.join("link/x")));
        assert!(!policy.permits(&closed));
        let real = open.canonicalize().unwrap();
        assert_eq!(policy.settled(&open.join("a")).unwrap(), real.join("a"));
        assert_eq!(
            policy.settled(&open.join("new/x")).unwrap(),
            real.join("new/x")
        );
        assert!(real.join("new/x").is_dir());
        assert_eq!(policy.settled(&open).unwrap(), real);
        for out in [
            open.join("link"),
            open.join("link/x"),
            closed.clone(),
            open.join("../closed"),
        ] {
            assert!(policy.settled(&out).is_err(), "{}", out.display());
        }
        assert_eq!(std::fs::read_dir(&closed).unwrap().count(), 0);
    }

    /// Upstream refuses all of these at the API. A node refuses them too: an
    /// object stored before that rule existed still reaches it.
    #[tokio::test]
    async fn no_string_of_an_object_writes_or_removes_outside_the_volumes() {
        let at = tempfile::tempdir().unwrap();
        let (host, root) = (at.path().join("host"), at.path().join("volumes"));
        std::fs::create_dir_all(&host).unwrap();
        std::fs::write(host.join("keep"), b"mine").unwrap();
        let m = PodmanVolumeMaterializer::new()
            .with_data_root(&root)
            .with_empty_dirs(EmptyDirBacking::HostDir);
        let outside = host.to_str().unwrap();
        let file = |path: &str| BTreeMap::from([(path.to_owned(), b"no".to_vec())]);

        for volume in [outside, "../../host", "..", ""] {
            let written = m
                .materialize_files("ns", "p", "u", volume, &file("cron"))
                .await;
            assert!(written.is_err(), "{volume:?}");
            assert!(m.ensure_empty_dir("ns", "p", "u", volume).await.is_err());
            let pod = json!({ "spec": { "volumes": [{ "name": volume, "emptyDir": {} }] } });
            let refused = pod_volumes(&pod).unwrap_err();
            assert_eq!(refused.pending_reason(), "InvalidVolumePath");
        }
        for path in ["/cron", "../../../host/cron", "a/../../../../host/cron"] {
            let path = path.replacen(
                "/cron",
                &format!("{outside}/cron"),
                usize::from(path == "/cron"),
            );
            let written = m.materialize_files("ns", "p", "u", "v", &file(&path)).await;
            assert!(written.is_err(), "{path:?}");
        }
        for dir in [
            host.clone(),
            root.join("../host"),
            root.join("ns_p_u/../../host"),
        ] {
            let gone = m
                .remove_materialized(&MaterializedDir::written_at(dir.clone()))
                .await;
            assert!(gone.is_err(), "{}", dir.display());
        }
        assert_eq!(std::fs::read_dir(&host).unwrap().count(), 1);
        assert_eq!(std::fs::read(host.join("keep")).unwrap(), b"mine");
        for beside in std::fs::read_dir(at.path()).unwrap() {
            let name = beside.unwrap().file_name();
            assert!(name == "host" || name == "volumes", "{name:?}");
        }

        let MountSource::Materialized(dir) = m
            .materialize_files("ns", "p", "u", "v", &file("a/b"))
            .await
            .unwrap()
        else {
            panic!("a directory of files")
        };
        assert_eq!(std::fs::read(dir.path().join("a/b")).unwrap(), b"no");
        m.remove_materialized(&dir).await.unwrap();
        m.remove_materialized(&dir).await.unwrap();
        assert!(!root.join("ns_p_u").exists());
    }

    /// The whole defect in one assertion: a mountpoint reported by a REMOTE
    /// podman service is a guest path, and the host arm must not be selected
    /// for it. Before `Mountpoint` existed this string became a bare `PathBuf`
    /// and went straight to a host `chmod` — ENOENT, 29,489 times.
    #[test]
    fn a_remote_service_mountpoint_is_a_guest_path() {
        let raw = "/var/home/core/.local/share/containers/storage/volumes/v/_data";

        let remote = Mountpoint::classify(raw, true);
        assert!(
            matches!(remote, Mountpoint::Guest(_)),
            "a remote podman service reports paths inside its VM; got {remote:?}"
        );

        // Negative control: the same string from a LOCAL service is a host
        // path. Without this the test would pass if classify() always said
        // Guest, which would break every Linux node.
        let local = Mountpoint::classify(raw, false);
        assert!(
            matches!(local, Mountpoint::Host(_)),
            "a local podman service reports host paths; got {local:?}"
        );
    }

    /// Both arms still hand the runtime the same string — which is why the bug
    /// was invisible. The bind mount always worked; only the host chmod did not.
    #[test]
    fn both_localities_give_the_runtime_the_same_path() {
        let raw = "/var/lib/containers/storage/volumes/v/_data";
        assert_eq!(
            Mountpoint::classify(raw, true).as_runtime_path(),
            Mountpoint::classify(raw, false).as_runtime_path(),
            "the runtime resolves either one; the difference is only whether WE may touch it"
        );
    }

    /// The guest chmod goes through the runtime, with the same mode the host
    /// arm uses — not a hand-typed 777 that could drift from `EMPTY_DIR_MODE`.
    #[test]
    fn guest_chmod_argv_is_the_runtime_path_not_a_host_syscall() {
        let argv = PodmanVolumeMaterializer::guest_chmod_argv(&GuestPath::new("/var/home/core/x"));
        assert_eq!(
            argv,
            vec!["machine", "ssh", "sudo", "chmod", "777", "/var/home/core/x"],
            "got: {argv:?}"
        );
    }

    /// A missing directory must be a typed error, never a silent success —
    /// otherwise a broken volume reaches the container as a permission denial
    /// at runtime, which is exactly the failure mode being closed.
    #[cfg(unix)]
    #[test]
    fn widening_a_directory_that_is_not_there_is_a_typed_error() {
        let absent = std::env::temp_dir().join("engenho-emptydir-absent-1d0a7f2c");
        std::fs::remove_dir_all(&absent).ok();
        let err = PodmanVolumeMaterializer::open_empty_dir_to_every_uid(&HostPath::new(&absent))
            .expect_err("a missing emptyDir dir must not report success");
        let msg = format!("{err}");
        assert!(msg.contains("chmod"), "got: {msg}");
    }
}

#[cfg(test)]
mod projected_volumes {
    use super::{PodVolumeSource, VolumeResolveError, resolve_pod_volumes};
    use serde_json::{Value, json};

    /// The real shape: a `ConfigMap` carrying the plain conf plus a Secret
    /// carrying the encrypted half, projected into ONE directory. This is how
    /// an akeyless `secretsManager` service receives `<svc>.conf` +
    /// `<svc>-secret.conf`, and refusing the volume forces a caller to mount
    /// only the `ConfigMap` — which silently drops the secret file and the
    /// service starts with its secret config ABSENT.
    fn pod_with_projection() -> Value {
        json!({
            "metadata": {"name": "auth", "namespace": "restore"},
            "spec": {"volumes": [{
                "name": "conf",
                "projected": {"sources": [
                    {"configMap": {"name": "auth-configmap"}},
                    {"secret": {
                        "name": "auth-secret-conf"
                    }}
                ]}
            }]}
        })
    }

    fn fetch(kind: &str, name: &str) -> Option<Value> {
        match (kind, name) {
            ("ConfigMap", "auth-configmap") => Some(json!({
                "metadata": {"name": "auth-configmap"},
                "data": {"auth.conf": "db_host_name=live"}
            })),
            // base64 of a non-credential marker; the POINT is that the file
            // from the secret half arrives, not what it contains.
            ("Secret", "auth-secret-conf") => Some(json!({
                "metadata": {"name": "auth-secret-conf"},
                "data": {"auth-secret.conf": "Y29uZi1ib2R5"}
            })),
            _ => None,
        }
    }

    #[tokio::test]
    async fn a_configmap_and_a_secret_merge_into_one_mount() {
        let m = super::FakeVolumeMaterializer::new();
        let out = resolve_pod_volumes(&pod_with_projection(), "restore", "auth", fetch, &m)
            .await
            .expect("projected volume resolves");
        assert_eq!(out.len(), 1, "a projected volume is ONE mount, not N");
        let files = m.files_for("conf").await.expect("materialized");
        assert!(files.contains_key("auth.conf"), "configMap half missing");
        assert!(
            files.contains_key("auth-secret.conf"),
            "SECRET half missing — this is the defect the whole change exists to fix"
        );
        assert_eq!(files["auth-secret.conf"], b"conf-body".to_vec());
    }

    /// ★ NEGATIVE CONTROL. Without it the resolver could return a mount for
    /// anything and the merge assertion above would still pass.
    #[tokio::test]
    async fn a_missing_non_optional_source_is_an_error_not_an_empty_mount() {
        let pod = json!({
            "metadata": {"name": "auth", "namespace": "restore"},
            "spec": {"volumes": [{
                "name": "conf",
                "projected": {"sources": [{"secret": {
                    "name": "absent"
                }}]}
            }]}
        });
        let m = super::FakeVolumeMaterializer::new();
        let err = resolve_pod_volumes(&pod, "restore", "auth", fetch, &m)
            .await
            .expect_err("a missing secret must not materialize an empty mount");
        assert!(matches!(err, VolumeResolveError::SecretNotFound { .. }));
    }

    #[tokio::test]
    async fn an_optional_missing_source_contributes_nothing_and_does_not_fail() {
        let pod = json!({
            "metadata": {"name": "auth", "namespace": "restore"},
            "spec": {"volumes": [{
                "name": "conf",
                "projected": {"sources": [
                    {"configMap": {"name": "auth-configmap"}},
                    {"secret": {
                        "name": "absent", "optional": true
                    }}
                ]}
            }]}
        });
        let m = super::FakeVolumeMaterializer::new();
        resolve_pod_volumes(&pod, "restore", "auth", fetch, &m)
            .await
            .expect("optional-missing is not an error");
        let files = m.files_for("conf").await.expect("materialized");
        assert_eq!(files.len(), 1);
    }

    /// Two sources claiming one path is a validation error upstream. Picking
    /// one would make WHICH file the pod reads depend on source ordering.
    #[tokio::test]
    async fn a_path_claimed_twice_is_refused_not_silently_resolved() {
        let pod = json!({
            "metadata": {"name": "auth", "namespace": "restore"},
            "spec": {"volumes": [{
                "name": "conf",
                "projected": {"sources": [
                    {"configMap": {"name": "auth-configmap"}},
                    {"configMap": {"name": "auth-configmap"}}
                ]}
            }]}
        });
        let m = super::FakeVolumeMaterializer::new();
        let err = resolve_pod_volumes(&pod, "restore", "auth", fetch, &m)
            .await
            .expect_err("duplicate path must be refused");
        assert!(format!("{err}").contains("more than one"));
    }

    /// The deferred arms must NAME themselves — "`ProjectedUnsupported`" sent a
    /// reader to the wrong place by condemning the whole volume.
    #[tokio::test]
    async fn an_unserved_arm_says_which_arm_it_is() {
        let pod = json!({
            "metadata": {"name": "auth", "namespace": "restore"},
            "spec": {"volumes": [{
                "name": "conf",
                "projected": {"sources": [
                    {"serviceAccountToken": {"path": "token"}}
                ]}
            }]}
        });
        let m = super::FakeVolumeMaterializer::new();
        let err = resolve_pod_volumes(&pod, "restore", "auth", fetch, &m)
            .await
            .expect_err("serviceAccountToken projection is deferred");
        let msg = format!("{err}");
        assert!(msg.contains("ServiceAccountToken"), "got: {msg}");
    }

    #[test]
    fn from_volume_carries_the_sources_rather_than_discarding_them() {
        let vol: engenho_types::generated_v1_34::types::Volume = serde_json::from_value(json!({
            "name": "conf",
            "projected": {"sources": [{"configMap": {"name": "a"}}, {"secret": {
                "name": "b"
            }}]}
        }))
        .unwrap();
        match PodVolumeSource::from_volume(&vol).unwrap() {
            PodVolumeSource::Projected { sources } => assert_eq!(sources.len(), 2),
            other => panic!("expected Projected, got {other:?}"),
        }
    }
}

#[cfg(test)]
mod teardown_tests {
    use super::*;
    use serde_json::json;

    /// ★ T2.10: each source's teardown is DECIDED, and the two host-path
    /// kinds that used to share one arm get opposite answers: the kubelet's
    /// own files go, the user's directory stays.
    #[test]
    fn each_source_owes_its_own_teardown_and_a_host_path_owes_none() {
        assert_eq!(
            teardown_obligation("u1", "data", &MountSource::UserHostPath("/srv/data".into())),
            None,
            "a hostPath is the user's directory and is never removed"
        );
        let dir = MaterializedDir::written_at(PathBuf::from("/root/ns_p/cfg"));
        assert_eq!(
            teardown_obligation("u1", "cfg", &MountSource::Materialized(dir.clone())),
            Some(VolumeTeardown::RemoveMaterialized(dir))
        );
        for source in [
            MountSource::NamedVolume("engenho-empty-ns_p_scratch".into()),
            MountSource::EmptyDirHostDir("/var/lib/x/_data".into()),
        ] {
            assert_eq!(
                teardown_obligation("u1", "scratch", &source),
                Some(VolumeTeardown::RemoveEmptyDir {
                    volume: "scratch".into(),
                    pod_uid: "u1".into()
                })
            );
        }
        assert_eq!(
            teardown_obligation(
                "u1",
                "pv",
                &MountSource::PvcHostDir {
                    path: "/mnt/pv".into(),
                    read_only: false
                }
            ),
            Some(VolumeTeardown::ReleaseClaim {
                volume: "pv".into(),
                pod_uid: "u1".into()
            })
        );
    }

    /// A `Materialized` source cannot be read back from bytes: teardown
    /// removes it outright, so a deserialized one would be a path nobody
    /// materialized, queued for deletion.
    #[test]
    fn a_materialized_source_cannot_be_deserialized() {
        let forged = json!({ "Materialized": "/" });
        assert!(
            serde_json::from_value::<MountSource>(forged).is_err(),
            "deserializing a Materialized source must be refused"
        );
        // Control: the user's own kind round-trips.
        let user = MountSource::UserHostPath("/srv/data".into());
        let back: MountSource =
            serde_json::from_value(serde_json::to_value(&user).expect("serialize"))
                .expect("a hostPath source deserializes");
        assert_eq!(back, user);
    }

    /// A hostPath mounts read-write by default, as upstream mounts it; the
    /// kubelet's materialized files stay read-only by default.
    #[test]
    fn a_host_path_defaults_read_write_and_materialized_files_read_only() {
        let resolved: BTreeMap<String, MountSource> = [
            (
                "data".to_string(),
                MountSource::UserHostPath("/srv/data".into()),
            ),
            (
                "cfg".to_string(),
                MountSource::Materialized(MaterializedDir::written_at("/root/ns_p/cfg".into())),
            ),
        ]
        .into_iter()
        .collect();
        let container = json!({
            "name": "main",
            "volumeMounts": [
                { "name": "data", "mountPath": "/data" },
                { "name": "cfg", "mountPath": "/etc/cfg" }
            ]
        });
        let mounts = container_mounts(&container, &resolved).expect("mounts");
        assert!(!mounts[0].read_only, "hostPath is read-write by default");
        assert!(mounts[1].read_only, "configMap/secret files are read-only");
    }

    /// ★ T2.10, against the real filesystem: the production materializer
    /// removes what it wrote, then the pod's directory once it is empty —
    /// and a re-run (teardown retried after a partial failure) is success.
    #[tokio::test]
    async fn the_podman_materializer_removes_what_it_wrote_and_nothing_else() {
        let root = tempfile::tempdir().expect("tempdir");
        let m = PodmanVolumeMaterializer::new().with_data_root(root.path());
        let files: BTreeMap<String, Vec<u8>> = [("token".to_string(), b"s3cret".to_vec())]
            .into_iter()
            .collect();

        let MountSource::Materialized(secret) = m
            .materialize_files("ns", "p", "u1", "secret-vol", &files)
            .await
            .expect("materialize")
        else {
            panic!("materialize_files must produce a Materialized source");
        };
        let MountSource::Materialized(cfg) = m
            .materialize_files("ns", "p", "u1", "cfg-vol", &files)
            .await
            .expect("materialize")
        else {
            panic!("materialize_files must produce a Materialized source");
        };
        let pod_dir = root.path().join("ns_p_u1");
        assert!(secret.path().join("token").exists(), "control: written");

        m.remove_materialized(&secret).await.expect("remove");
        assert!(!secret.path().exists(), "the secret directory is gone");
        assert!(cfg.path().exists(), "a sibling volume is untouched");
        assert!(pod_dir.exists(), "the pod dir stays while it is not empty");

        m.remove_materialized(&cfg).await.expect("remove");
        assert!(!pod_dir.exists(), "the empty pod directory goes with it");
        assert!(
            root.path().exists(),
            "the data root itself is never removed"
        );

        m.remove_materialized(&cfg)
            .await
            .expect("removing what is already gone is success");
    }

    #[tokio::test]
    async fn what_is_left_of_pods_that_are_gone_is_removed_and_nothing_else() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().expect("tempdir");
        let m = PodmanVolumeMaterializer::new().with_data_root(root.path());
        let files: BTreeMap<String, Vec<u8>> = [("token".to_string(), b"s3cret".to_vec())].into();
        for (pod, uid) in [("gone", "u1"), ("here", "u2"), ("gone", "u3")] {
            m.materialize_files("ns", pod, uid, "kube-api-access", &files)
                .await
                .expect("written");
        }
        for of_no_pod in ["ns_before-uids", "ns_p_", "lost+found"] {
            std::fs::create_dir(root.path().join(of_no_pod)).expect("made");
        }
        m.remove_all_but(&["u2".to_owned()].into()).await;
        let mut left: Vec<_> = std::fs::read_dir(root.path())
            .expect("listed")
            .map(|e| {
                e.expect("an entry")
                    .file_name()
                    .into_string()
                    .expect("text")
            })
            .collect();
        left.sort();
        assert_eq!(
            left,
            ["lost+found", "ns_before-uids", "ns_here_u2", "ns_p_"]
        );
        let token = root.path().join("ns_here_u2/kube-api-access/token");
        assert_eq!(std::fs::read(token).expect("kept"), b"s3cret");
        let mode = std::fs::metadata(root.path()).expect("there").permissions();
        assert_eq!(mode.mode() & 0o777, 0o711, "nobody else lists the pods");
    }

    #[tokio::test]
    async fn a_recreated_pod_with_the_same_name_keeps_its_volumes_when_the_old_one_is_torn_down() {
        let root = tempfile::tempdir().expect("tempdir");
        let m = PodmanVolumeMaterializer::with_binary("/nonexistent/podman")
            .with_data_root(root.path())
            .with_empty_dirs(EmptyDirBacking::HostDir);
        let files: BTreeMap<String, Vec<u8>> =
            [("conf".to_string(), b"a".to_vec())].into_iter().collect();

        let MountSource::EmptyDirHostDir(old_data) = m
            .ensure_empty_dir("ns", "p", "uid-a", "data")
            .await
            .expect("ensure a")
        else {
            panic!("not a host dir");
        };
        let MountSource::Materialized(old_cfg) = m
            .materialize_files("ns", "p", "uid-a", "cfg", &files)
            .await
            .expect("materialize a")
        else {
            panic!("not materialized");
        };
        std::fs::write(old_data.join("bucket"), b"a").expect("write a");

        let MountSource::EmptyDirHostDir(new_data) = m
            .ensure_empty_dir("ns", "p", "uid-b", "data")
            .await
            .expect("ensure b")
        else {
            panic!("not a host dir");
        };
        let MountSource::Materialized(new_cfg) = m
            .materialize_files("ns", "p", "uid-b", "cfg", &files)
            .await
            .expect("materialize b")
        else {
            panic!("not materialized");
        };
        std::fs::write(new_data.join("bucket"), b"b").expect("write b");

        m.remove_empty_dir("ns", "p", "uid-a", "data")
            .await
            .expect("remove a");
        m.remove_materialized(&old_cfg).await.expect("remove a cfg");

        assert_eq!(
            std::fs::read(new_data.join("bucket")).expect("uid b's emptyDir survives"),
            b"b"
        );
        assert_eq!(
            std::fs::read(new_cfg.path().join("conf")).expect("uid b's configMap survives"),
            b"a"
        );
    }
}
