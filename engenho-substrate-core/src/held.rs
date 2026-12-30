//! A directory held open, and what is below it reached one name at a time.
//!
//! engenho runs as root and walks directories that pods write: it gives a
//! volume to an account, copies it, counts it, removes it. A walk by path
//! looks at a name and then opens it, and a pod can put a link there in
//! between. This one opens each directory from the one it is in, never
//! through a link, and does to an entry what it does through that handle.
//! It is the only walk: `no_walk_by_path` fails for another.

use std::ffi::{OsStr, OsString};
use std::io::{Error, ErrorKind, Result, Write};
use std::os::fd::OwnedFd;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Component, Path, PathBuf};

use rustix::fs::{AtFlags, Dir, FileType, Gid, Mode, OFlags, Uid};

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

/// Whether `name` is one name in a directory: no way up, no way down.
#[must_use]
pub fn is_one_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name != "."
        && name != ".."
        && !name.contains(['/', '\0'])
}

/// Whether `path` names something below the directory it is joined to.
#[must_use]
pub fn stays_inside(path: &str) -> bool {
    let mut parts = Path::new(path).components();
    !path.contains('\0')
        && parts
            .clone()
            .all(|c| matches!(c, Component::Normal(_) | Component::CurDir))
        && parts.any(|c| matches!(c, Component::Normal(_)))
}

const NEW: OFlags = OFlags::WRONLY
    .union(OFlags::CREATE)
    .union(OFlags::EXCL)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

/// An open directory.
pub struct Held(OwnedFd);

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

impl Held {
    /// `root` itself is this node's own setting and may be a link.
    pub fn root(root: &Path) -> Result<Self> {
        let opened = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
        Ok(Self(rustix::fs::open(root, opened, Mode::empty())?))
    }

    /// The directory `path`, which is no link itself.
    ///
    /// # Errors
    ///
    /// It is not there, a link, or no directory.
    pub fn directory(path: &Path) -> Result<Self> {
        Ok(Self(rustix::fs::open(path, DIRECTORY, Mode::empty())?))
    }

    /// The directory `name`, which exists.
    pub fn held(&self, name: &str) -> Result<Self> {
        self.child(OsStr::new(one(name)?))
    }

    /// `name` was read from this directory, so it is one name.
    fn child(&self, name: &OsStr) -> Result<Self> {
        let child = rustix::fs::openat(&self.0, name, DIRECTORY, Mode::empty())?;
        Ok(Self(child))
    }

    /// An entry, and the directory it is, held. `None` for one that is gone.
    ///
    /// What was a directory when it was looked at and is a link when it is
    /// opened is looked at again: whoever moves it is not to hold up the walk
    /// of the rest, and one that never keeps still is an error.
    fn look<'a>(&'a self, name: &'a OsStr) -> Result<Option<(Entry<'a>, Option<Self>)>> {
        const OFTEN_ENOUGH: usize = 64;
        let mut last = Error::from(ErrorKind::NotFound);
        for _ in 0..OFTEN_ENOUGH {
            let entry = match Entry::of(self, name) {
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                entry => entry?,
            };
            if !entry.is_dir() {
                return Ok(Some((entry, None)));
            }
            match rustix::fs::openat(&self.0, name, DIRECTORY, Mode::empty()) {
                Ok(below) => return Ok(Some((entry, Some(Self(below))))),
                Err(e) => match e {
                    rustix::io::Errno::LOOP
                    | rustix::io::Errno::NOTDIR
                    | rustix::io::Errno::NOENT => last = e.into(),
                    _ => return Err(e.into()),
                },
            }
        }
        Err(last)
    }

    fn names(&self) -> Result<Vec<OsString>> {
        let mut names = Vec::new();
        for entry in Dir::read_from(&self.0)? {
            let name = entry?.file_name().to_bytes().to_vec();
            if name != b"." && name != b".." {
                names.push(OsString::from_vec(name));
            }
        }
        Ok(names)
    }

    /// Visit every entry below, each directory before what is in it. One that
    /// goes while the walk is under way was not there.
    ///
    /// # Errors
    ///
    /// The first that `visit` gives, or an entry that cannot be read. A
    /// directory that became something else in between is one.
    pub fn walk(&self, visit: &mut dyn FnMut(&Path, &Entry<'_>) -> Result<()>) -> Result<()> {
        self.walk_under(Path::new(""), visit)
    }

    fn walk_under(
        &self,
        under: &Path,
        visit: &mut dyn FnMut(&Path, &Entry<'_>) -> Result<()>,
    ) -> Result<()> {
        for name in self.names()? {
            let Some((entry, below)) = self.look(&name)? else {
                continue;
            };
            let path = under.join(&name);
            visit(&path, &entry)?;
            if let Some(below) = below {
                below.walk_under(&path, visit)?;
            }
        }
        Ok(())
    }

    /// Give this directory and everything below it to `uid` and `gid`. A link
    /// is given itself, never what it names.
    ///
    /// # Errors
    ///
    /// The first entry that could not be given.
    pub fn give(&self, uid: Option<u32>, gid: Option<u32>) -> Result<()> {
        self.give_itself(uid, gid)?;
        self.walk(&mut |_, entry| entry.give(uid, gid))
    }

    /// Give this directory alone to `uid` and `gid`.
    ///
    /// # Errors
    ///
    /// It could not be.
    pub fn give_itself(&self, uid: Option<u32>, gid: Option<u32>) -> Result<()> {
        let (owner, group) = owners(uid, gid);
        Ok(rustix::fs::fchown(&self.0, owner, group)?)
    }

    /// Copy everything below into `to`: a file with its mode, a link as the
    /// link it is, and nothing of any other kind.
    ///
    /// # Errors
    ///
    /// The first entry that is not read or not written.
    pub fn copy_into(&self, to: &Self) -> Result<()> {
        for name in self.names()? {
            let Some((entry, below)) = self.look(&name)? else {
                continue;
            };
            if let Some(below) = below {
                made(rustix::fs::mkdirat(&to.0, &name, Mode::from(0o777)))?;
                below.copy_into(&to.child(&name)?)?;
                continue;
            }
            match entry.kind {
                FileType::Symlink => {
                    let target = rustix::fs::readlinkat(&self.0, &name, Vec::new())?;
                    rustix::fs::symlinkat(target.as_c_str(), &to.0, &name)?;
                }
                FileType::RegularFile => {
                    let mut from = entry.open()?;
                    let mut file: std::fs::File =
                        rustix::fs::openat(&to.0, &name, NEW, Mode::from(0o600))?.into();
                    std::io::copy(&mut from, &mut file)?;
                    file.set_permissions(from.metadata()?.permissions())?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// The bytes of every file below.
    ///
    /// # Errors
    ///
    /// An entry that cannot be read.
    pub fn bytes(&self) -> Result<u64> {
        let mut all = 0_u64;
        self.walk(&mut |_, entry| {
            if !entry.is_dir() {
                all = all.saturating_add(entry.size);
            }
            Ok(())
        })?;
        Ok(all)
    }

    /// The directory `name`, made when it is missing.
    pub fn below(&self, name: &str) -> Result<Self> {
        made(rustix::fs::mkdirat(&self.0, one(name)?, Mode::from(0o777)))?;
        self.held(name)
    }

    /// The directory `name`; one that was missing is made with `mode`.
    pub fn below_with(&self, name: &str, mode: u32) -> Result<Self> {
        let new = made(rustix::fs::mkdirat(&self.0, one(name)?, Mode::from(0o700)))?;
        let below = self.held(name)?;
        if new {
            below.open_to(mode)?;
        }
        Ok(below)
    }

    pub fn open_to(&self, mode: u32) -> Result<()> {
        #[allow(clippy::cast_possible_truncation, clippy::useless_conversion)]
        let mode = Mode::from_raw_mode((mode & 0o7777) as rustix::fs::RawMode);
        Ok(rustix::fs::fchmod(&self.0, mode)?)
    }

    /// Put `bytes` at `path`. A reader finds the file before or this one.
    pub fn write(&self, path: &str, bytes: &[u8]) -> Result<()> {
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
            rustix::fs::openat(&self.0, &*aside, NEW, Mode::from(0o666))?.into();
        to.write_all(bytes)?;
        to.sync_all()?;
        Ok(rustix::fs::renameat(&self.0, &*aside, &self.0, file)?)
    }

    /// Remove `name` and everything below it. A link is removed, never what
    /// it points to; one that is not there is removed already.
    ///
    /// # Errors
    ///
    /// `name` is no name, or an entry that cannot be removed.
    pub fn remove(&self, name: &str) -> Result<()> {
        self.remove_child(OsStr::new(one(name)?))
    }

    fn remove_child(&self, name: &OsStr) -> Result<()> {
        let below = match self.look(name)? {
            None => return Ok(()),
            Some((_, None)) => return gone(rustix::fs::unlinkat(&self.0, name, AtFlags::empty())),
            Some((_, Some(below))) => below,
        };
        for child in below.names()? {
            below.remove_child(&child)?;
        }
        gone(rustix::fs::unlinkat(&self.0, name, AtFlags::REMOVEDIR))
    }
}

/// One entry of a held directory, as it was when it was looked at.
pub struct Entry<'a> {
    of: &'a Held,
    name: &'a OsStr,
    kind: FileType,
    /// The permission bits.
    pub mode: u32,
    /// The bytes of a file.
    pub size: u64,
}

fn owners(uid: Option<u32>, gid: Option<u32>) -> (Option<Uid>, Option<Gid>) {
    (uid.map(Uid::from_raw), gid.map(Gid::from_raw))
}

impl<'a> Entry<'a> {
    fn of(of: &'a Held, name: &'a OsStr) -> Result<Self> {
        let at = rustix::fs::statat(&of.0, name, AtFlags::SYMLINK_NOFOLLOW)?;
        Ok(Self {
            of,
            name,
            kind: FileType::from_raw_mode(at.st_mode),
            mode: u32::from(at.st_mode) & 0o7777,
            size: u64::try_from(at.st_size).unwrap_or_default(),
        })
    }

    /// Whether it is a directory.
    #[must_use]
    pub fn is_dir(&self) -> bool {
        self.kind == FileType::Directory
    }

    /// Whether it is a link.
    #[must_use]
    pub fn is_link(&self) -> bool {
        self.kind == FileType::Symlink
    }

    /// Give the entry itself away.
    ///
    /// # Errors
    ///
    /// It could not be.
    pub fn give(&self, uid: Option<u32>, gid: Option<u32>) -> Result<()> {
        let (owner, group) = owners(uid, gid);
        let itself = AtFlags::SYMLINK_NOFOLLOW;
        gone(rustix::fs::chownat(
            &self.of.0, self.name, owner, group, itself,
        ))
    }

    /// Set the permission bits of a file or a directory. Nothing else has any
    /// that count, and a link in its place is not followed.
    ///
    /// # Errors
    ///
    /// It could not be opened, or changed.
    pub fn open_to(&self, mode: u32) -> Result<()> {
        if !matches!(self.kind, FileType::Directory | FileType::RegularFile) {
            return Ok(());
        }
        let how = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        match rustix::fs::openat(&self.of.0, self.name, how, Mode::empty()) {
            Ok(at) => Held(at).open_to(mode),
            // It is a link by now, which has no mode, or gone.
            Err(rustix::io::Errno::LOOP | rustix::io::Errno::NOENT) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// The file, to read. A pipe or a device in its place is refused.
    ///
    /// # Errors
    ///
    /// It is no file by now, or cannot be opened.
    pub fn open(&self) -> Result<std::fs::File> {
        let how = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let file: std::fs::File =
            rustix::fs::openat(&self.of.0, self.name, how, Mode::empty())?.into();
        if file.metadata()?.is_file() {
            Ok(file)
        } else {
            Err(Error::new(ErrorKind::InvalidInput, "it is no file"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A copy as it was made before: each step by path.
    fn copy_by_path(from: &Path, to: &Path) -> Result<()> {
        std::fs::create_dir_all(to)?;
        for entry in std::fs::read_dir(from)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                copy_by_path(&entry.path(), &to.join(entry.file_name()))?;
            } else if kind.is_file() {
                std::fs::copy(entry.path(), to.join(entry.file_name()))?;
            }
        }
        Ok(())
    }

    /// How many files below `dir` hold what the host's do.
    fn of_the_host(dir: &Path) -> usize {
        let mut found = 0;
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                found += of_the_host(&entry.path());
            } else if kind.is_file() {
                found += usize::from(std::fs::read(entry.path()).unwrap() == b"of the host");
            }
        }
        found
    }

    /// A pod that puts a link where its directory is, and back, as fast as it
    /// can, while root walks its volume. The directory and what the link
    /// names hold files of the same names, so a step by path finds one either
    /// way.
    #[test]
    fn a_walk_meets_nothing_a_link_names_however_fast_it_is_put_there() {
        use rustix::fs::{CWD, RenameFlags};
        use std::sync::atomic::{AtomicBool, Ordering};
        let at = tempfile::tempdir().unwrap();
        let (host, volume) = (at.path().join("host"), at.path().join("volume"));
        let (sub, link) = (volume.join("sub"), volume.join("link"));
        std::fs::create_dir_all(&host).unwrap();
        std::fs::create_dir_all(&sub).unwrap();
        for n in 0..50 {
            std::fs::write(host.join(n.to_string()), b"of the host").unwrap();
            std::fs::write(sub.join(n.to_string()), b"mine").unwrap();
        }
        std::os::unix::fs::symlink(&host, &link).unwrap();
        let over = std::sync::Arc::new(AtomicBool::new(false));
        let pod = std::thread::spawn({
            let over = over.clone();
            move || {
                while !over.load(Ordering::Relaxed) {
                    rustix::fs::renameat_with(CWD, &sub, CWD, &link, RenameFlags::EXCHANGE)
                        .unwrap();
                }
            }
        });

        let held = Held::root(&volume).unwrap();
        let end = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let (mut leaked, mut copied, mut walked, mut rounds) = (0, 0, 0, 0_u32);
        while std::time::Instant::now() < end && (leaked == 0 || rounds < 300) {
            rounds += 1;
            let (by_path, ours) = (at.path().join("by-path"), at.path().join("ours"));
            let _ = copy_by_path(&volume, &by_path);
            leaked += of_the_host(&by_path);
            std::fs::create_dir(&ours).unwrap();
            // A file that is a link by the time it is opened ends a copy; a
            // directory that is one is looked at again.
            let _ = held.copy_into(&Held::root(&ours).unwrap());
            assert_eq!(of_the_host(&ours), 0);
            copied += u32::from(ours.join("sub/7").is_file() || ours.join("link/7").is_file());
            held.walk(&mut |path, entry| {
                assert!(
                    entry.is_dir() || entry.is_link() || entry.size == 4,
                    "{}",
                    path.display()
                );
                walked += u32::from(entry.size == 4);
                Ok(())
            })
            .expect("a pod that moves its directory does not hold up the walk");
            let _ = std::fs::remove_dir_all(&by_path);
            Held::root(at.path()).unwrap().remove("ours").unwrap();
        }
        over.store(true, Ordering::Relaxed);
        pod.join().unwrap();
        assert!(
            leaked > 0,
            "control: a copy by path took nothing of the host in {rounds} rounds"
        );
        assert!(
            walked > 0 && copied > 0,
            "the volume itself was met: {walked}, {copied}"
        );
    }

    #[test]
    fn a_tree_is_given_opened_counted_and_copied_as_it_is() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let at = tempfile::tempdir().unwrap();
        let (from, to) = (at.path().join("from"), at.path().join("to"));
        std::fs::create_dir_all(from.join("a/b")).unwrap();
        std::fs::create_dir(&to).unwrap();
        std::fs::write(from.join("a/b/run"), b"12345").unwrap();
        let mode = |path: &Path| std::fs::metadata(path).unwrap().mode() & 0o7777;
        std::fs::set_permissions(from.join("a/b/run"), std::fs::Permissions::from_mode(0o750))
            .unwrap();
        std::os::unix::fs::symlink("/nowhere", from.join("link")).unwrap();
        let held = Held::root(&from).unwrap();
        assert_eq!(held.bytes().unwrap(), 5 + "/nowhere".len() as u64);
        let me = std::fs::metadata(&from).unwrap();
        held.give(Some(me.uid()), Some(me.gid())).unwrap();
        held.copy_into(&Held::root(&to).unwrap()).unwrap();
        assert_eq!(std::fs::read(to.join("a/b/run")).unwrap(), b"12345");
        assert_eq!(mode(&to.join("a/b/run")), 0o750);
        assert_eq!(
            std::fs::read_link(to.join("link")).unwrap(),
            Path::new("/nowhere")
        );
        held.walk(&mut |_, entry| entry.open_to(entry.mode | 0o040))
            .unwrap();
        assert_eq!(mode(&from.join("a/b/run")), 0o750);
        assert_eq!(mode(&from.join("a")) & 0o040, 0o040);
    }

    #[test]
    fn neither_a_name_nor_a_link_leads_out() {
        let at = tempfile::tempdir().unwrap();
        let (host, root) = (at.path().join("host"), at.path().join("root"));
        std::fs::create_dir(&host).unwrap();
        std::fs::create_dir(&root).unwrap();
        std::fs::write(host.join("keep"), b"mine").unwrap();
        std::os::unix::fs::symlink(&host, root.join("link")).unwrap();
        std::os::unix::fs::symlink(host.join("keep"), root.join("file")).unwrap();
        let inside = Held::root(&root).unwrap();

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
