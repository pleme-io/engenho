//! What a pod's mount names, held still while a runtime mounts it.
//!
//! A runtime is told a path and opens it later. Between the two, a pod that
//! writes the volume of a `subPath`, or below a permitted `hostPath`, can put
//! a link where a directory was. So the path is opened here, one name at a
//! time and never through a link, and the open handle is bound to a place
//! only this node writes: the runtime mounts that. A runtime keeps a mount of
//! its own, so the place is given up once the container is started.
//!
//! Only a root engenho on Linux can bind. Any other refuses such a mount,
//! unless `runtime.unheld_mounts` says that the path will do. So does any for
//! a native container without mounts of its own: it uses the machine's paths
//! as they are, and there is no place to hold one.

use std::path::Path;

use engenho_config::UnheldMounts;
use serde::{Deserialize, Serialize};

use crate::backend::ContainerSpec;
use crate::error::KubeletError;
use crate::pod_volume::{HostPathPolicy, MountSource, ResolvedMount};

/// What a node permits of the host's paths, and what it does with a mount it
/// cannot hold still.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Paths {
    /// The host paths a pod may name.
    pub host: HostPathPolicy,
    /// A mount that a pod could move meanwhile.
    pub unheld: UnheldMounts,
}

/// The places held for one start. They go with this value.
#[derive(Debug, Default)]
pub struct Pinned {
    #[cfg(target_os = "linux")]
    at: Vec<std::path::PathBuf>,
}

fn sub_of(mount: &ResolvedMount) -> Option<&str> {
    let sub = mount.sub_path.as_deref()?.trim_start_matches('/');
    (!sub.is_empty()).then_some(sub)
}

/// Whether a pod could have moved what `mount` names since it was looked at.
/// The files the kubelet writes are read-only to every pod, and where any
/// path of the host is permitted a link leads to nothing else.
fn may_have_moved(mount: &ResolvedMount, paths: &Paths) -> bool {
    match &mount.source {
        MountSource::Materialized(_) | MountSource::NamedVolume(_) => false,
        MountSource::UserHostPath(_) if !paths.host.is_unconfined() => true,
        _ => sub_of(mount).is_some(),
    }
}

/// The mounts of `spec`, those a pod could move bound to a place of this
/// node, and those places.
///
/// # Errors
///
/// [`KubeletError::Backend`] when what a mount names is not there, is or lies
/// behind a link by now, or cannot be bound. The container is not started,
/// and the next try looks again.
pub fn pin(spec: &ContainerSpec) -> Result<(Vec<ResolvedMount>, Pinned), KubeletError> {
    #[cfg(target_os = "linux")]
    if rustix::process::geteuid().is_root() {
        return linux::pin(&spec.mounts, &spec.paths);
    }
    let moved = spec
        .mounts
        .iter()
        .find(|mount| may_have_moved(mount, &spec.paths));
    match moved {
        Some(mount) if spec.paths.unheld != UnheldMounts::ByPath => {
            Err(KubeletError::Backend(format!(
                "the mount at {} names a path that a pod may change before it is mounted, and only \
                 an engenho that is root on Linux can hold it; runtime.unheld_mounts: by_path \
                 mounts it as it is",
                mount.mount_path
            )))
        }
        _ => Ok((spec.mounts.clone(), Pinned::default())),
    }
}

/// What the pod of `spec` is told of the mounts a runtime was given by path,
/// though a pod could move them.
#[must_use]
pub fn unheld(spec: &ContainerSpec) -> Vec<String> {
    #[cfg(target_os = "linux")]
    if rustix::process::geteuid().is_root() {
        return Vec::new();
    }
    spec.mounts
        .iter()
        .filter(|mount| may_have_moved(mount, &spec.paths))
        .map(not_held)
        .collect()
}

/// Whether nobody but root can put another thing where `path` leads: every
/// directory above belongs to root, and nobody else may write it. That says
/// nothing of a place some pod mounts, since the root of its container is this
/// root to a file.
fn stands_still(path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let mut parts: Vec<&Path> = path.ancestors().collect();
    parts.reverse();
    let last = parts.len().saturating_sub(1);
    for (n, at) in parts.into_iter().enumerate() {
        let is = match std::fs::symlink_metadata(at) {
            Ok(is) => is,
            // Engenho makes the rest, where nobody else may.
            Err(e) => return e.kind() == std::io::ErrorKind::NotFound,
        };
        let roots = is.is_dir() && is.uid() == 0 && is.mode() & 0o022 == 0;
        if is.is_symlink() || (n < last && !roots) {
            return false;
        }
    }
    true
}

/// The mounts of a container that has none of its own, which a pod could lead
/// elsewhere.
fn led(spec: &ContainerSpec) -> impl Iterator<Item = &ResolvedMount> {
    spec.mounts.iter().filter(|mount| {
        may_have_moved(mount, &spec.paths)
            && !match &mount.source {
                // Below a permitted place, and below the root of a volume, a pod
                // writes what it likes, whoever owns it here.
                MountSource::UserHostPath(path) => {
                    sub_of(mount).is_none()
                        && spec.paths.host.names_no_less(path)
                        && stands_still(path)
                }
                _ => false,
            }
    })
}

/// That a container without mounts of its own may be started with the paths
/// of `spec`.
///
/// # Errors
///
/// [`KubeletError::Backend`] when a pod could lead one of them elsewhere and
/// this node does not take that.
pub fn may_go_by_path(spec: &ContainerSpec) -> Result<(), KubeletError> {
    match led(spec).next() {
        Some(mount) if spec.paths.unheld != UnheldMounts::ByPath => {
            Err(KubeletError::Backend(format!(
                "the mount at {} names a path that a pod may lead elsewhere, and a container \
                 without mounts of its own cannot have it held still; the annotation {}: {} gives \
                 it its own, and runtime.unheld_mounts: by_path uses the path as it is",
                mount.mount_path,
                crate::private_mounts::MOUNTS_ANNOTATION,
                crate::private_mounts::PRIVATE,
            )))
        }
        _ => Ok(()),
    }
}

/// What the pod of `spec` is told of the paths its container uses as they are.
#[must_use]
pub fn by_path(spec: &ContainerSpec) -> Vec<String> {
    led(spec).map(not_held).collect()
}

fn not_held(mount: &ResolvedMount) -> String {
    format!(
        "the mount at {} was not held still: a pod that writes what is above it may lead it \
         elsewhere",
        mount.mount_path
    )
}

#[cfg(target_os = "linux")]
mod linux {
    use std::io::{Error, ErrorKind, Result};
    use std::os::fd::{AsRawFd, OwnedFd};
    use std::path::{Component, Path, PathBuf};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use rustix::fs::{FileType, Mode, OFlags};
    use rustix::mount::{MountFlags, MountPropagationFlags, UnmountFlags};

    use super::{Paths, Pinned, may_have_moved, sub_of};
    use crate::error::KubeletError;
    use crate::pod_volume::{BindSource, MountSource, ResolvedMount};

    const PLACES: &str = "/run/engenho/pins";
    const STILL: OFlags = OFlags::PATH.union(OFlags::NOFOLLOW).union(OFlags::CLOEXEC);

    /// `path` opened from the root of the machine, no part of it a link.
    pub(super) fn held(path: &Path) -> Result<OwnedFd> {
        let mut at = rustix::fs::open("/", STILL | OFlags::DIRECTORY, Mode::empty())?;
        let mut parts = path.components().peekable();
        while let Some(part) = parts.next() {
            let name = match part {
                Component::RootDir => continue,
                Component::Normal(name) => name,
                _ => return Err(Error::new(ErrorKind::InvalidInput, "it climbs")),
            };
            let how = if parts.peek().is_some() {
                STILL | OFlags::DIRECTORY
            } else {
                STILL
            };
            at = rustix::fs::openat(&at, name, how, Mode::empty())?;
        }
        if FileType::from_raw_mode(rustix::fs::fstat(&at)?.st_mode) == FileType::Symlink {
            return Err(Error::new(ErrorKind::InvalidInput, "it is a link"));
        }
        Ok(at)
    }

    fn is_dir(of: &OwnedFd) -> Result<bool> {
        Ok(FileType::from_raw_mode(rustix::fs::fstat(of)?.st_mode) == FileType::Directory)
    }

    /// Take the mounts at `place` out of the group of those they were bound
    /// from. They still hear of what the host lets go; what is let go here is
    /// never let go there.
    fn alone(place: &Path) -> Result<()> {
        let how = MountPropagationFlags::DOWNSTREAM | MountPropagationFlags::REC;
        Ok(rustix::mount::mount_change(place, how)?)
    }

    /// Bind what `handle` holds to a new place, with what is mounted in it.
    fn bind(handle: &OwnedFd, pinned: &mut Pinned) -> Result<PathBuf> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = [
            std::process::id().to_string(),
            NEXT.fetch_add(1, Ordering::Relaxed).to_string(),
        ]
        .join("-");
        let place = Path::new(PLACES).join(name);
        if is_dir(handle)? {
            std::fs::create_dir(&place)?;
        } else {
            std::fs::File::create_new(&place)?;
        }
        pinned.at.push(place.clone());
        let from = format!("/proc/self/fd/{}", handle.as_raw_fd());
        rustix::mount::mount_bind_recursive(from.as_str(), &place)?;
        alone(&place)?;
        Ok(place)
    }

    /// Give a place up. What is mounted there goes first: a place is never
    /// emptied, only let go.
    fn give_up(place: &Path) {
        // Never the other way round: a mount in a group takes the host's own
        // mounts below it along.
        if alone(place).is_ok() {
            let _ = rustix::mount::unmount(place, UnmountFlags::DETACH | UnmountFlags::NOFOLLOW);
        }
        let gone = match std::fs::symlink_metadata(place) {
            Ok(meta) if meta.is_dir() => std::fs::remove_dir(place),
            Ok(_) => std::fs::remove_file(place),
            Err(_) => Ok(()),
        };
        if let Err(error) = gone {
            tracing::warn!(place = %place.display(), %error, "a place held for a mount is still there");
        }
    }

    impl Drop for Pinned {
        fn drop(&mut self) {
            for place in &self.at {
                give_up(place);
            }
        }
    }

    /// Give up what a process that is gone still held.
    fn sweep() {
        for entry in std::fs::read_dir(PLACES).into_iter().flatten().flatten() {
            let name = entry.file_name();
            let of = name
                .to_str()
                .and_then(|n| n.split('-').next())
                .unwrap_or_default();
            if !Path::new("/proc").join(of).exists() || of == std::process::id().to_string() {
                give_up(&entry.path());
            }
        }
    }

    /// The places are a small file system of their own, which a recursive
    /// bind passes over: one of `/` would hold every place, and each of those
    /// every other.
    fn places() -> Result<()> {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt};
        static READY: Mutex<bool> = Mutex::new(false);
        let mut ready = READY
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *ready {
            return Ok(());
        }
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(PLACES)?;
        sweep();
        let on = |path: &Path| std::fs::metadata(path).map(|m| m.dev());
        let above = Path::new(PLACES).parent().unwrap_or(Path::new("/"));
        if on(Path::new(PLACES))? == on(above)? {
            let how = MountFlags::NOSUID | MountFlags::NODEV;
            rustix::mount::mount("tmpfs", PLACES, "tmpfs", how, c"mode=0700")?;
        }
        rustix::mount::mount_change(PLACES, MountPropagationFlags::UNBINDABLE)?;
        *ready = true;
        Ok(())
    }

    fn place_for(mount: &ResolvedMount, paths: &Paths, pinned: &mut Pinned) -> Result<PathBuf> {
        places()?;
        let mut at = match (&mount.source, mount.source.bind_source()) {
            (MountSource::UserHostPath(path), _) if !paths.host.is_unconfined() => {
                paths.host.settled(path)?
            }
            (_, BindSource::Path(root)) => root.canonicalize()?,
            (_, BindSource::Volume(_)) => return Err(Error::other("it is no path")),
        };
        if let Some(sub) = sub_of(mount) {
            at.push(sub);
        }
        bind(&held(&at)?, pinned)
    }

    pub(super) fn pin(
        mounts: &[ResolvedMount],
        paths: &Paths,
    ) -> std::result::Result<(Vec<ResolvedMount>, Pinned), KubeletError> {
        let mut pinned = Pinned::default();
        let mut out = Vec::with_capacity(mounts.len());
        for mount in mounts {
            let held_still = sub_of(mount).is_some() || may_have_moved(mount, paths);
            if !held_still || matches!(mount.source, MountSource::NamedVolume(_)) {
                out.push(mount.clone());
                continue;
            }
            let place = place_for(mount, paths, &mut pinned).map_err(|e| {
                KubeletError::Backend(format!(
                    "the mount at {} is not held still: {e}",
                    mount.mount_path
                ))
            })?;
            out.push(ResolvedMount {
                source: MountSource::EmptyDirHostDir(place),
                sub_path: None,
                ..mount.clone()
            });
        }
        Ok((out, pinned))
    }
}

#[cfg(test)]
mod where_nothing_can_be_held {
    use super::*;

    #[tokio::test]
    async fn a_mount_a_pod_may_move_is_refused_unless_its_path_will_do() {
        if cfg!(target_os = "linux") && rustix::process::geteuid().is_root() {
            return;
        }
        let mount = |source: MountSource, sub: Option<&str>| ResolvedMount {
            source,
            mount_path: "/at".into(),
            read_only: false,
            sub_path: sub.map(str::to_owned),
        };
        let volume = || MountSource::EmptyDirHostDir("/v".into());
        let files = crate::pod_volume::VolumeMaterializer::materialize_files(
            &crate::pod_volume::FakeVolumeMaterializer::new(),
            "ns",
            "p",
            "u",
            "files",
            &std::collections::BTreeMap::new(),
        )
        .await
        .unwrap();
        let host = || MountSource::UserHostPath("/srv/x".into());
        let on = |mount: &ResolvedMount, allowed: &str, unheld| {
            pin(&ContainerSpec {
                mounts: vec![mount.clone()],
                paths: Paths {
                    host: HostPathPolicy::allowing([allowed]),
                    unheld,
                },
                ..ContainerSpec::default()
            })
            .is_ok()
        };
        for (mount, allowed, held) in [
            (mount(volume(), None), "/srv", true),
            (mount(volume(), Some("/")), "/srv", true),
            (mount(volume(), Some("s")), "/srv", false),
            (mount(files, Some("s")), "/srv", true),
            (mount(host(), None), "/srv", false),
            (mount(host(), None), "/", true),
        ] {
            assert_eq!(on(&mount, allowed, UnheldMounts::Refuse), held, "{mount:?}");
            assert_eq!(on(&mount, allowed, UnheldMounts::Auto), held, "{mount:?}");
            let told = unheld(&ContainerSpec {
                mounts: vec![mount.clone()],
                paths: Paths {
                    host: HostPathPolicy::allowing([allowed]),
                    unheld: UnheldMounts::ByPath,
                },
                ..ContainerSpec::default()
            });
            assert_eq!(told.is_empty(), held, "{mount:?}");
            assert!(on(&mount, allowed, UnheldMounts::ByPath), "{mount:?}");
        }
    }
}

#[cfg(test)]
mod still {
    use super::stands_still;
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;

    /// A container of another runtime is root to the files it mounts, so who
    /// owns a directory below such a place says nothing.
    #[test]
    fn below_a_permitted_place_and_in_a_volume_nothing_stands_still() {
        use super::{ContainerSpec, HostPathPolicy, MountSource, Paths, ResolvedMount, led};
        let mount = |source: MountSource, sub: Option<&str>| ResolvedMount {
            source,
            mount_path: "/at".into(),
            read_only: false,
            sub_path: sub.map(str::to_owned),
        };
        let host = |path: &str| MountSource::UserHostPath(path.into());
        // `/usr` is root's on every machine, unless `/` is another's where
        // this is built.
        let roots = stands_still(Path::new("/usr"));
        for (mount, allowed, still) in [
            (mount(host("/usr"), None), vec!["/usr"], roots),
            (mount(host("/usr/bin"), None), vec!["/usr"], false),
            (
                mount(host("/usr/bin"), None),
                vec!["/usr/bin", "/usr"],
                false,
            ),
            (mount(host("/usr"), None), vec!["/"], false),
            (mount(host("/usr"), Some("bin")), vec!["/usr"], false),
            (
                mount(MountSource::EmptyDirHostDir("/usr".into()), Some("bin")),
                vec!["/usr"],
                false,
            ),
        ] {
            let spec = ContainerSpec {
                mounts: vec![mount.clone()],
                paths: Paths {
                    host: HostPathPolicy::allowing(allowed.clone()).never(["/own".into()]),
                    ..Paths::default()
                },
                ..ContainerSpec::default()
            };
            assert_eq!(led(&spec).next().is_none(), still, "{mount:?} {allowed:?}");
        }
    }

    #[test]
    fn a_path_that_cannot_be_looked_at_does_not_stand_still() {
        let long = format!("/{}/x", "a".repeat(300));
        assert!(
            !stands_still(Path::new(&long)),
            "its name is too long to be asked for"
        );
    }

    #[test]
    fn a_path_stands_still_where_only_root_may_change_it() {
        let at = tempfile::tempdir().unwrap();
        let mine = at.path().canonicalize().unwrap();
        // Where this is built `/` may be another's.
        let top = std::fs::metadata("/").unwrap();
        let roots = top.uid() == 0 && top.mode() & 0o022 == 0;
        for (path, still) in [
            (Path::new("/"), true),
            (Path::new("/engenho-not-there/yet"), roots),
            (Path::new("/tmp/anybody"), false),
            (&mine.join("not/yet"), false),
        ] {
            assert_eq!(stands_still(path), still, "{}", path.display());
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use rustix::fs::{CWD, Mode, OFlags, RenameFlags};

    /// A pod that puts a link where its directory is, and back, as fast as it
    /// can. A path that is looked at and then opened is the host's sooner or
    /// later; a handle never is.
    #[test]
    fn a_directory_that_becomes_a_link_is_never_held_as_what_the_link_names() {
        let at = tempfile::tempdir().unwrap();
        let root = at.path().canonicalize().unwrap();
        let (host, sub) = (root.join("host"), root.join("volume/sub"));
        std::fs::create_dir_all(&host).unwrap();
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(host.join("whose"), b"host").unwrap();
        std::fs::write(sub.join("whose"), b"mine").unwrap();
        let link = root.join("volume/link");
        std::os::unix::fs::symlink(&host, &link).unwrap();

        let over = Arc::new(AtomicBool::new(false));
        let pod = std::thread::spawn({
            let (over, sub, link) = (Arc::clone(&over), sub.clone(), link.clone());
            move || {
                while !over.load(Ordering::Relaxed) {
                    rustix::fs::renameat_with(CWD, &sub, CWD, &link, RenameFlags::EXCHANGE)
                        .unwrap();
                }
            }
        });
        let is_a_dir = |path: &Path| std::fs::symlink_metadata(path).is_ok_and(|m| m.is_dir());
        let (mut by_path, mut held, mut refused) = (0, 0, 0);
        let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while std::time::Instant::now() < end && (by_path == 0 || held < 1000 || refused < 1000) {
            if is_a_dir(&sub) && std::fs::read(sub.join("whose")).is_ok_and(|b| b == b"host") {
                by_path += 1;
            }
            match super::linux::held(&sub) {
                Ok(handle) => {
                    let read = OFlags::RDONLY | OFlags::CLOEXEC;
                    let whose = rustix::fs::openat(&handle, "whose", read, Mode::empty()).unwrap();
                    let whose = std::io::read_to_string(std::fs::File::from(whose)).unwrap();
                    assert_eq!(whose, "mine");
                    held += 1;
                }
                Err(_) => refused += 1,
            }
        }
        over.store(true, Ordering::Relaxed);
        pod.join().unwrap();
        assert!(
            by_path > 0,
            "control: a path that was looked at first is the host's at times"
        );
        assert!(
            held > 0 && refused > 0,
            "both sides were met: {held} held, {refused} refused"
        );
    }
}
