//! A directory held open, and what is below it reached one name at a time.
//!
//! The names come from objects, so each step is checked, and no step follows
//! a link: neither a name nor a link inside can lead out.

use std::io::{Error, ErrorKind, Result, Write};
use std::os::fd::OwnedFd;
use std::path::{Component, Path};

use engenho_types::inside::{is_one_name, stays_inside};
use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags};

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

/// An open directory.
pub(crate) struct Inside(OwnedFd);

fn refused(what: &str) -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        format!("{what:?} leads out of its directory"),
    )
}

fn one(name: &str) -> Result<&str> {
    is_one_name(name)
        .then_some(name)
        .ok_or_else(|| refused(name))
}

fn made(done: rustix::io::Result<()>) -> Result<bool> {
    match done {
        Ok(()) => Ok(true),
        Err(e) if e == rustix::io::Errno::EXIST => Ok(false),
        Err(e) => Err(e.into()),
    }
}

fn gone(done: rustix::io::Result<()>) -> Result<()> {
    match done {
        Err(e) if e != rustix::io::Errno::NOENT => Err(e.into()),
        _ => Ok(()),
    }
}

impl Inside {
    /// `root` itself is this node's own setting and may be a link.
    pub(crate) fn root(root: &Path) -> Result<Self> {
        let opened = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
        Ok(Self(rustix::fs::open(root, opened, Mode::empty())?))
    }

    /// The directory `name`, which exists.
    pub(crate) fn held(&self, name: &str) -> Result<Self> {
        let name = one(name)?;
        Ok(Self(rustix::fs::openat(
            &self.0,
            name,
            DIRECTORY,
            Mode::empty(),
        )?))
    }

    /// The directory `name`, made when it is missing.
    pub(crate) fn below(&self, name: &str) -> Result<Self> {
        made(rustix::fs::mkdirat(&self.0, one(name)?, Mode::from(0o777)))?;
        self.held(name)
    }

    /// The directory `name`; one that was missing is made with `mode`.
    pub(crate) fn below_with(&self, name: &str, mode: u32) -> Result<Self> {
        let new = made(rustix::fs::mkdirat(&self.0, one(name)?, Mode::from(0o700)))?;
        let below = self.held(name)?;
        if new {
            below.open_to(mode)?;
        }
        Ok(below)
    }

    pub(crate) fn open_to(&self, mode: u32) -> Result<()> {
        #[allow(clippy::cast_possible_truncation, clippy::useless_conversion)]
        let mode = Mode::from_raw_mode((mode & 0o7777) as rustix::fs::RawMode);
        Ok(rustix::fs::fchmod(&self.0, mode)?)
    }

    /// Put `bytes` at `path`. A reader finds the file before or this one.
    pub(crate) fn write(&self, path: &str, bytes: &[u8]) -> Result<()> {
        if !stays_inside(path) {
            return Err(refused(path));
        }
        let mut parts: Vec<&str> = Path::new(path)
            .components()
            .filter_map(|c| match c {
                Component::Normal(part) => part.to_str(),
                _ => None,
            })
            .collect();
        let Some(file) = parts.pop() else {
            return Err(refused(path));
        };
        let mut above: Option<Self> = None;
        for part in parts {
            above = Some(above.as_ref().unwrap_or(self).below(part)?);
        }
        above.as_ref().unwrap_or(self).write_here(file, bytes)
    }

    fn write_here(&self, file: &str, bytes: &[u8]) -> Result<()> {
        let aside = format!(".{}.engenho-new", blake3::hash(file.as_bytes()).to_hex());
        gone(rustix::fs::unlinkat(&self.0, &*aside, AtFlags::empty()))?;
        let new =
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut to: std::fs::File =
            rustix::fs::openat(&self.0, &*aside, new, Mode::from(0o666))?.into();
        to.write_all(bytes)?;
        to.sync_all()?;
        Ok(rustix::fs::renameat(&self.0, &*aside, &self.0, file)?)
    }

    /// Remove `name` and everything below it. A link is removed, never what
    /// it points to; one that is not there is removed already.
    pub(crate) fn remove(&self, name: &str) -> Result<()> {
        let name = one(name)?;
        match rustix::fs::statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW) {
            Err(e) if e == rustix::io::Errno::NOENT => return Ok(()),
            Err(e) => return Err(e.into()),
            Ok(at) if FileType::from_raw_mode(at.st_mode) != FileType::Directory => {
                return gone(rustix::fs::unlinkat(&self.0, name, AtFlags::empty()));
            }
            Ok(_) => {}
        }
        let below = self.held(name)?;
        for entry in Dir::read_from(&below.0)? {
            let entry = entry?;
            let bytes = entry.file_name().to_bytes();
            if bytes == b"." || bytes == b".." {
                continue;
            }
            let Ok(child) = std::str::from_utf8(bytes) else {
                below.remove_unreadable(entry.file_name())?;
                continue;
            };
            below.remove(child)?;
        }
        gone(rustix::fs::unlinkat(&self.0, name, AtFlags::REMOVEDIR))
    }

    /// An entry whose name is not text: a file goes, a directory does not
    /// and is named.
    fn remove_unreadable(&self, name: &std::ffi::CStr) -> Result<()> {
        gone(rustix::fs::unlinkat(&self.0, name, AtFlags::empty()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neither_a_name_nor_a_link_leads_out() {
        let at = tempfile::tempdir().unwrap();
        let (host, root) = (at.path().join("host"), at.path().join("root"));
        std::fs::create_dir(&host).unwrap();
        std::fs::create_dir(&root).unwrap();
        std::fs::write(host.join("keep"), b"mine").unwrap();
        std::os::unix::fs::symlink(&host, root.join("link")).unwrap();
        std::os::unix::fs::symlink(host.join("keep"), root.join("file")).unwrap();
        let inside = Inside::root(&root).unwrap();

        for bad in ["..", "../host", "/etc", "a/b", ""] {
            assert!(inside.below(bad).is_err(), "{bad:?}");
            assert!(inside.remove(bad).is_err(), "{bad:?}");
        }
        for bad in ["../host/x", "/tmp/x", "a/../../host/x", "", "link/x"] {
            assert!(inside.write(bad, b"no").is_err(), "{bad:?}");
        }
        inside.write("a/b/c", b"yes").unwrap();
        assert_eq!(std::fs::read(root.join("a/b/c")).unwrap(), b"yes");
        inside.write("file", b"new").unwrap();
        assert_eq!(std::fs::read(root.join("file")).unwrap(), b"new");
        inside.remove("link").unwrap();
        inside.remove("a").unwrap();
        inside.remove("a").unwrap();
        assert!(!root.join("a").exists());
        assert_eq!(std::fs::read(host.join("keep")).unwrap(), b"mine");
        assert_eq!(std::fs::read_dir(&host).unwrap().count(), 1);
    }
}
