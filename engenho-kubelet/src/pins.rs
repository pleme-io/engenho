//! What a `subPath` names, held still while a runtime mounts it.
//!
//! A runtime is told a path and opens it later. Between the two, a pod that
//! writes the volume can put a link where a directory was. So the path is
//! opened here, one name at a time and never through a link, and the open
//! handle is bound to a place only this node writes: the runtime mounts that.
//! A runtime keeps a mount of its own, so the place is given up once the
//! container is started.
//!
//! Only a root engenho on Linux can bind. Any other leaves the path as it is,
//! and reaches with it no more than its own account may.

use crate::error::KubeletError;
use crate::pod_volume::ResolvedMount;

/// The places held for one start. They go with this value.
#[derive(Debug, Default)]
pub struct Pinned {
    #[cfg(target_os = "linux")]
    at: Vec<std::path::PathBuf>,
}

/// `mounts` with every `subPath` bound to a place of this node, and those
/// places.
///
/// # Errors
///
/// [`KubeletError::Backend`] when what a `subPath` names is not there, is or
/// lies behind a link by now, or cannot be bound. The container is not
/// started, and the next try looks again.
pub fn pin(mounts: &[ResolvedMount]) -> Result<(Vec<ResolvedMount>, Pinned), KubeletError> {
    #[cfg(target_os = "linux")]
    if rustix::process::geteuid().is_root() {
        return linux::pin(mounts);
    }
    Ok((mounts.to_vec(), Pinned::default()))
}

#[cfg(target_os = "linux")]
mod linux {
    use std::io::{Error, ErrorKind, Result};
    use std::os::fd::{AsRawFd, OwnedFd};
    use std::path::{Component, Path, PathBuf};
    use std::sync::Once;
    use std::sync::atomic::{AtomicU64, Ordering};

    use rustix::fs::{FileType, Mode, OFlags};
    use rustix::mount::UnmountFlags;

    use super::Pinned;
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

    /// Bind what `handle` holds to a new place.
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
        rustix::mount::mount_bind(from.as_str(), &place)?;
        Ok(place)
    }

    /// Give a place up. What is mounted there goes first: a place is never
    /// emptied, only let go.
    fn give_up(place: &Path) {
        let _ = rustix::mount::unmount(place, UnmountFlags::DETACH | UnmountFlags::NOFOLLOW);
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

    fn places() -> Result<()> {
        use std::os::unix::fs::DirBuilderExt;
        static SWEPT: Once = Once::new();
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(PLACES)?;
        SWEPT.call_once(sweep);
        Ok(())
    }

    pub(super) fn pin(
        mounts: &[ResolvedMount],
    ) -> std::result::Result<(Vec<ResolvedMount>, Pinned), KubeletError> {
        let mut pinned = Pinned::default();
        let mut out = Vec::with_capacity(mounts.len());
        for mount in mounts {
            let sub = mount
                .sub_path
                .as_deref()
                .map(|sub| sub.trim_start_matches('/'))
                .filter(|sub| !sub.is_empty());
            let (Some(sub), BindSource::Path(root)) = (sub, mount.source.bind_source()) else {
                out.push(mount.clone());
                continue;
            };
            let place = places()
                .and_then(|()| root.canonicalize())
                .and_then(|root| held(&root.join(sub)))
                .and_then(|handle| bind(&handle, &mut pinned))
                .map_err(|e| {
                    KubeletError::Backend(format!(
                        "subPath {sub:?} for {} is not held still: {e}",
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
