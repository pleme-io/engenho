//! A directory held open, and what is below it reached one name at a time.
//!
//! engenho runs as root and walks directories that pods write: it gives a
//! volume to an account, copies it, counts it, removes it. A walk by path
//! looks at a name and then opens it, and a pod can put a link there in
//! between. This one opens each directory from the one it is in, never
//! through a link, and does to an entry what it does through that handle.
//! It is the only walk: `no_walk_by_path` fails for another.
//!
//! A pod also chooses how deep and how large its tree is. The walk keeps its
//! own stack and holds one directory at a time, so no tree costs it the
//! thread's stack or the process's descriptors; it goes back up by `..` and
//! makes sure that it is where it came from. Of what is in a directory it
//! keeps the names of directories alone. How far it goes is declared in
//! [`Limits`]. A removal has no end but time: whatever a pod made can be
//! taken away, over several tries if it must.

use std::ffi::{OsStr, OsString};
use std::io::{Error, ErrorKind, Read as _, Result, Write};
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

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

/// How far a walk goes. What is beyond is refused, with the reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Directories in each other. A path longer than the kernel takes names
    /// nothing, so 2048 is every directory a program can name.
    pub depth: usize,
    /// Entries in all.
    pub entries: u64,
    /// When it has to be over.
    pub until: Option<Instant>,
}

impl Limits {
    /// What a volume may hold for root to walk it all.
    pub const DEFAULT: Self = Self {
        depth: 2048,
        entries: 10_000_000,
        until: None,
    };

    /// No end but this long from now.
    #[must_use]
    pub fn only_time(for_long: Duration) -> Self {
        Self {
            depth: usize::MAX,
            entries: u64::MAX,
            until: Instant::now().checked_add(for_long),
        }
    }

    /// The same, over in this long from now.
    #[must_use]
    pub fn within(self, for_long: Duration) -> Self {
        Self {
            until: Instant::now().checked_add(for_long),
            ..self
        }
    }
}

/// The limit a tree goes beyond, which is no error that trying again mends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Beyond {
    /// More directories in each other than this.
    Depth(usize),
    /// More entries than this.
    Entries(u64),
    /// More directory names, side by side, than this many bytes hold.
    Names(usize),
}

/// What every walk under way may hold of names together, beside the little
/// that each has for itself. One that finds no room is tried again.
static ROOM: AtomicUsize = AtomicUsize::new(256 * 1024 * 1024);

/// The names one walk holds, by what they cost and not by what they say.
#[derive(Debug, Default)]
struct Names {
    bytes: usize,
    /// Of [`ROOM`].
    taken: usize,
}

impl Names {
    /// A name costs its place in a list and its place in memory, however
    /// short it is.
    const EACH: usize = 64;
    /// What a walk may hold.
    const MOST: usize = 64 * 1024 * 1024;
    /// What it holds without asking for room: no walk is kept waiting by
    /// another for a volume like most.
    const ITS_OWN: usize = 1024 * 1024;

    fn cost(name: &OsStr) -> usize {
        name.len() + Self::EACH
    }

    fn hold(&mut self, name: &OsStr) -> Result<()> {
        self.bytes += Self::cost(name);
        if self.bytes > Self::MOST {
            return Err(Error::other(Beyond::Names(Self::MOST)));
        }
        let more = self.bytes.saturating_sub(Self::ITS_OWN + self.taken);
        if more > 0 {
            // By the megabyte, so that not each name asks.
            let more = more.max(Self::ITS_OWN);
            let room = ROOM.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |room| {
                room.checked_sub(more)
            });
            if room.is_err() {
                return Err(Error::new(
                    ErrorKind::WouldBlock,
                    "other volumes have too many directories side by side at the moment",
                ));
            }
            self.taken += more;
        }
        Ok(())
    }

    fn let_go(&mut self, cost: usize) {
        self.bytes = self.bytes.saturating_sub(cost);
    }
}

impl Drop for Names {
    fn drop(&mut self) {
        ROOM.fetch_add(self.taken, Ordering::Relaxed);
    }
}

impl std::fmt::Display for Beyond {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Depth(most) => write!(f, "it is deeper than {most} directories"),
            Self::Entries(most) => write!(f, "it holds more than {most} entries"),
            Self::Names(most) => write!(
                f,
                "it has more directories side by side than {most} bytes hold the names of"
            ),
        }
    }
}

impl std::error::Error for Beyond {}

impl Beyond {
    /// The limit that `error` tells of.
    #[must_use]
    pub fn of(error: &Error) -> Option<Self> {
        error.get_ref()?.downcast_ref().copied()
    }
}

/// What of a volume root walks, and for how long.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VolumeLimits {
    /// The size of the tree.
    pub tree: Limits,
    /// The time for it.
    pub time: Duration,
}

impl Default for VolumeLimits {
    fn default() -> Self {
        Self {
            tree: Limits::DEFAULT,
            time: Duration::from_secs(1800),
        }
    }
}

impl VolumeLimits {
    /// These, from now on.
    #[must_use]
    pub fn from_now(&self) -> Limits {
        self.tree.within(self.time)
    }

    /// Any tree, as long as its time lasts: for what is removed.
    #[must_use]
    pub fn only_time(&self) -> Limits {
        Limits::only_time(self.time)
    }
}

/// What a walk does with what it meets.
trait Visit {
    /// An entry. A directory is entered after it.
    fn entry(&mut self, path: &Path, entry: &Entry<'_>) -> Result<()>;
    /// The directory `name` is entered.
    fn enter(&mut self, _name: &OsStr) -> Result<()> {
        Ok(())
    }
    /// The directory `name` of `of` is done.
    fn leave(&mut self, _of: &Held, _name: &OsStr) -> Result<()> {
        Ok(())
    }
    /// Something is mounted there. It is not entered.
    fn mounted(&mut self, path: &Path) -> Result<()>;
    /// A directory of another device, though nothing is mounted there: a part
    /// of its own of the filesystem. Whether it is entered.
    fn elsewhere(&mut self, _path: &Path) -> bool {
        true
    }
    /// Whether a directory is read again until nothing is in it.
    const EMPTIES: bool = false;
}

/// How often a name that does not keep still is looked at. A program that puts
/// one thing in the place of another does it once; whoever never stops is
/// refused.
const OFTEN_ENOUGH: usize = 16;

/// What a name was looked at as, it is no more.
const ANOTHER: rustix::io::Errno = rustix::io::Errno::STALE;

fn is_another(error: &Error) -> bool {
    rustix::io::Errno::from_io_error(error) == Some(ANOTHER)
}

/// `done` to a name that was looked at, where each of `by_now` says that it is
/// something else by now, or gone.
fn still<T>(done: rustix::io::Result<T>, by_now: &[rustix::io::Errno]) -> Result<T> {
    done.map_err(|e| if by_now.contains(&e) { ANOTHER } else { e }.into())
}

/// Which directory it is, however it was reached.
type Which = (u64, u64);

struct Level {
    /// Its name in the one above; empty for where the walk began.
    name: OsString,
    which: Which,
    /// The directories in it that are still to be entered.
    below: std::vec::IntoIter<OsString>,
    /// What their names cost, until the last of them is done.
    cost: usize,
    /// It is to be read again.
    again: bool,
}

/// A walk under way.
struct Walk<'a, V> {
    limits: &'a Limits,
    visitor: &'a mut V,
    device: u64,
    entries: u64,
    names: Names,
    path: PathBuf,
}

/// The directories read of one, what their names cost, and whether it is to be
/// read again.
type Read = (std::vec::IntoIter<OsString>, usize, bool);

impl<V: Visit> Walk<'_, V> {
    /// Directories read at a time by a walk that has no end but time.
    const AT_A_TIME: usize = 1000;

    fn in_time(&self) -> Result<()> {
        match self.limits.until {
            Some(until) if Instant::now() >= until => {
                Err(Error::new(ErrorKind::TimedOut, "its time is over"))
            }
            _ => Ok(()),
        }
    }

    /// Visit what is in `dir` and is no directory, and read which are.
    fn read(&mut self, dir: &Held) -> Result<Read> {
        let mut below = Vec::new();
        let mut any = false;
        let mut cost = 0;
        for entry in Dir::read_from(&dir.0)? {
            let entry = entry?;
            let name = OsStr::from_bytes(entry.file_name().to_bytes());
            if name == "." || name == ".." {
                continue;
            }
            self.in_time()?;
            any = true;
            self.entries = self
                .entries
                .checked_sub(1)
                .ok_or_else(|| Error::other(Beyond::Entries(self.limits.entries)))?;
            if entry.file_type() != FileType::Directory {
                self.path.push(name);
                let is_one = self.meet(dir, name)?.is_some();
                self.path.pop();
                if !is_one {
                    continue;
                }
            }
            self.names.hold(name)?;
            cost += Names::cost(name);
            below.push(name.to_owned());
            if V::EMPTIES && below.len() >= Self::AT_A_TIME {
                break;
            }
        }
        Ok((below.into_iter(), cost, V::EMPTIES && any))
    }

    fn never_still(&self) -> Error {
        Error::other(format!(
            "{} became something else each of the {OFTEN_ENOUGH} times it was looked at",
            self.path.display()
        ))
    }

    /// Visit `name` of `dir`, unless it is a directory: that is given back,
    /// held. One that became something else while it was visited is looked at
    /// again.
    fn meet<'a>(&mut self, dir: &'a Held, name: &'a OsStr) -> Result<Option<(Entry<'a>, Held)>> {
        let mut tries = 0;
        loop {
            let entry = match dir.look(name) {
                Err(e) if is_another(&e) => return Err(self.never_still()),
                looked => match looked? {
                    None => return Ok(None),
                    Some((entry, Some(below))) => return Ok(Some((entry, below))),
                    Some((entry, None)) => entry,
                },
            };
            let met = if entry.which.0 == self.device {
                self.visitor.entry(&self.path, &entry)
            } else {
                self.visitor.mounted(&self.path)
            };
            tries += 1;
            match met {
                Err(e) if is_another(&e) => {
                    if tries == OFTEN_ENOUGH {
                        return Err(self.never_still());
                    }
                }
                met => return met.map(|()| None),
            }
        }
    }

    /// Whether the directory `below` is to be entered.
    fn enters(&mut self, below: &Held, which: Which) -> Result<bool> {
        let elsewhere = which.0 != self.device;
        if below.is_mounted().unwrap_or(elsewhere) {
            self.visitor.mounted(&self.path)?;
            return Ok(false);
        }
        Ok(!elsewhere || self.visitor.elsewhere(&self.path))
    }
}

/// What of a tree was left with its owner.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Left {
    /// How many entries.
    pub entries: u64,
    /// The first of them.
    pub first: Option<PathBuf>,
}

impl Left {
    fn one(&mut self, path: &Path) {
        self.entries += 1;
        self.first.get_or_insert_with(|| path.to_owned());
    }
}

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
                    | rustix::io::Errno::NOENT => {}
                    _ => return Err(e.into()),
                },
            }
        }
        Err(ANOTHER.into())
    }

    fn which(&self) -> Result<Which> {
        let at = rustix::fs::fstat(&self.0)?;
        Ok(which(&at))
    }

    /// Whether something is mounted here, when the kernel says so. A
    /// directory of this very device may be.
    #[cfg(target_os = "linux")]
    fn is_mounted(&self) -> Option<bool> {
        use rustix::fs::{StatxAttributes, StatxFlags};
        let at = rustix::fs::statx(&self.0, "", AtFlags::EMPTY_PATH, StatxFlags::TYPE).ok()?;
        let said = at.stx_attributes_mask.contains(StatxAttributes::MOUNT_ROOT);
        said.then(|| at.stx_attributes.contains(StatxAttributes::MOUNT_ROOT))
    }

    #[cfg(not(target_os = "linux"))]
    #[allow(clippy::unused_self)]
    const fn is_mounted(&self) -> Option<bool> {
        None
    }

    /// The one walk. It holds this directory and the one it is in.
    fn visit<V: Visit>(&self, limits: &Limits, visitor: &mut V) -> Result<()> {
        /// As deep as a walk goes that has no end but time.
        const SHALLOW: usize = 64;
        let begun = self.which()?;
        let mut walk = Walk {
            limits,
            visitor,
            device: begun.0,
            entries: limits.entries,
            names: Names::default(),
            path: PathBuf::new(),
        };
        let (below, cost, again) = walk.read(self)?;
        let mut levels = vec![Level {
            name: OsString::new(),
            which: begun,
            below,
            cost,
            again,
        }];
        let mut here: Option<Self> = None;
        let mut brought_up = 0_u64;
        while let Some(level) = levels.last_mut() {
            walk.in_time()?;
            let dir = here.as_ref().unwrap_or(self);
            let Some(name) = level.below.next() else {
                walk.names.let_go(std::mem::take(&mut level.cost));
                if level.again {
                    (level.below, level.cost, level.again) = walk.read(dir)?;
                    continue;
                }
                let done = levels.pop().map(|level| level.name).unwrap_or_default();
                let Some(above) = levels.last() else {
                    break;
                };
                // Where it came from, and nowhere else: a directory that a
                // pod moved meanwhile has another above it.
                let up = Self(rustix::fs::openat(&dir.0, "..", DIRECTORY, Mode::empty())?);
                if up.which()? != above.which {
                    return Err(Error::other("a directory was moved while it was walked"));
                }
                walk.path.pop();
                walk.visitor.leave(&up, &done)?;
                here = (levels.len() > 1).then_some(up);
                continue;
            };
            walk.path.push(&name);
            let mut tries = 0;
            let entered = loop {
                let Some((entry, below)) = walk.meet(dir, &name)? else {
                    break None;
                };
                let which = below.which()?;
                if !walk.enters(&below, which)? {
                    break None;
                }
                if V::EMPTIES && levels.len() >= SHALLOW {
                    // Moved up, so that what a try took away stays away: one
                    // that had to come to the bottom first might never have
                    // the time.
                    self.bring_up(dir, &name, &mut brought_up)?;
                    levels[0].again = true;
                    break None;
                }
                tries += 1;
                match walk.visitor.entry(&walk.path, &entry) {
                    Err(e) if is_another(&e) => {
                        if tries == OFTEN_ENOUGH {
                            return Err(walk.never_still());
                        }
                    }
                    met => {
                        met?;
                        break Some((which, below));
                    }
                }
            };
            let Some((which, below)) = entered else {
                walk.path.pop();
                continue;
            };
            if levels.len() >= limits.depth {
                return Err(Error::other(Beyond::Depth(limits.depth)));
            }
            walk.visitor.enter(&name)?;
            let (dirs, cost, again) = walk.read(&below)?;
            levels.push(Level {
                name,
                which,
                below: dirs,
                cost,
                again,
            });
            here = Some(below);
        }
        Ok(())
    }

    /// Move the directory `name` of `from` into this one, under a name that is
    /// free.
    fn bring_up(&self, from: &Self, name: &OsStr, next: &mut u64) -> Result<()> {
        loop {
            let free = format!(".engenho-goes-{next}");
            *next += 1;
            match rustix::fs::statat(&self.0, &*free, AtFlags::SYMLINK_NOFOLLOW) {
                Err(rustix::io::Errno::NOENT) => {
                    return Ok(rustix::fs::renameat(&from.0, name, &self.0, &*free)?);
                }
                Err(e) => return Err(e.into()),
                Ok(_) => {}
            }
        }
    }

    /// Visit every entry below, each directory before what is in it. One that
    /// goes while the walk is under way was not there, and what is mounted
    /// below is not entered.
    ///
    /// # Errors
    ///
    /// The first that `visit` gives, an entry that cannot be read, or a tree
    /// beyond `limits`.
    pub fn walk(
        &self,
        limits: &Limits,
        visit: &mut dyn FnMut(&Path, &Entry<'_>) -> Result<()>,
    ) -> Result<()> {
        struct Each<'a>(&'a mut dyn FnMut(&Path, &Entry<'_>) -> Result<()>);
        impl Visit for Each<'_> {
            fn entry(&mut self, path: &Path, entry: &Entry<'_>) -> Result<()> {
                (self.0)(path, entry)
            }
            fn mounted(&mut self, _: &Path) -> Result<()> {
                Ok(())
            }
        }
        self.visit(limits, &mut Each(visit))
    }

    /// Give this directory and everything below it to `uid` and `gid`, with
    /// the permission bits `mode` says for an entry's own. A link is given
    /// itself, never what it names.
    ///
    /// A file of several names keeps its owner: one of them may be outside,
    /// and then it is not this volume's to give. So does what is mounted
    /// below.
    ///
    /// # Errors
    ///
    /// The first entry that could not be given, or a tree beyond `limits`.
    pub fn give(
        &self,
        uid: Option<u32>,
        gid: Option<u32>,
        limits: &Limits,
        mode: &dyn Fn(&Entry<'_>) -> Option<u32>,
    ) -> Result<Left> {
        struct Gives<'a> {
            to: (Option<u32>, Option<u32>),
            mode: &'a dyn Fn(&Entry<'_>) -> Option<u32>,
            left: Left,
        }
        impl Visit for Gives<'_> {
            fn entry(&mut self, path: &Path, entry: &Entry<'_>) -> Result<()> {
                if !entry.give(self.to.0, self.to.1, (self.mode)(entry))? {
                    self.left.one(path);
                }
                Ok(())
            }
            fn mounted(&mut self, path: &Path) -> Result<()> {
                self.left.one(path);
                Ok(())
            }
            fn elsewhere(&mut self, path: &Path) -> bool {
                self.left.one(path);
                false
            }
        }
        self.give_itself(uid, gid)?;
        let mut gives = Gives {
            to: (uid, gid),
            mode,
            left: Left::default(),
        };
        self.visit(limits, &mut gives)?;
        Ok(gives.left)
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

    /// Copy everything below into `to`: a file or a directory with its owner
    /// and its mode, a link as the link it is, and nothing of any other kind.
    /// The bytes of the files.
    ///
    /// An engenho that may not give a file away keeps it, and then without the
    /// bits that let whoever runs it be its owner.
    ///
    /// # Errors
    ///
    /// The first entry that is not read or not written, something mounted
    /// below, or a tree beyond `limits`.
    pub fn copy_into(&self, to: &Self, limits: &Limits) -> Result<u64> {
        struct Copies<'a> {
            to: &'a Held,
            until: Option<Instant>,
            /// Where it writes, and which directories lie above that.
            here: Option<Held>,
            above: Vec<Which>,
            /// Whose the directories were that are being copied, and their
            /// modes, set once each is written.
            were: Vec<(Uid, Gid, u32)>,
            bytes: u64,
        }
        impl Visit for Copies<'_> {
            fn entry(&mut self, _: &Path, entry: &Entry<'_>) -> Result<()> {
                let to = self.here.as_ref().unwrap_or(self.to);
                match entry.kind {
                    FileType::Directory => {
                        made(rustix::fs::mkdirat(&to.0, entry.name, Mode::from(0o700)))?;
                        self.were.push((entry.owner.0, entry.owner.1, entry.mode));
                    }
                    FileType::Symlink => {
                        let of = &entry.of.0;
                        let target = still(
                            rustix::fs::readlinkat(of, entry.name, Vec::new()),
                            &[rustix::io::Errno::INVAL, rustix::io::Errno::NOENT],
                        )?;
                        rustix::fs::symlinkat(target.as_c_str(), &to.0, entry.name)?;
                        let (uid, gid) = entry.owner;
                        let itself = AtFlags::SYMLINK_NOFOLLOW;
                        may(rustix::fs::chownat(
                            &to.0,
                            entry.name,
                            Some(uid),
                            Some(gid),
                            itself,
                        ))?;
                    }
                    FileType::RegularFile => {
                        let from = entry.open()?;
                        let file = rustix::fs::openat(&to.0, entry.name, NEW, Mode::from(0o600))?;
                        let file = std::fs::File::from(file);
                        self.bytes += copy_file(&from, &file, self.until)?;
                        let was = rustix::fs::fstat(&from)?;
                        let (uid, gid) = (Uid::from_raw(was.st_uid), Gid::from_raw(was.st_gid));
                        become_as(&Held(file.into()), uid, gid, u32::from(was.st_mode))?;
                    }
                    _ => {}
                }
                Ok(())
            }
            fn enter(&mut self, name: &OsStr) -> Result<()> {
                let to = self.here.as_ref().unwrap_or(self.to);
                self.above.push(to.which()?);
                self.here = Some(to.child(name)?);
                Ok(())
            }
            fn leave(&mut self, _: &Held, _: &OsStr) -> Result<()> {
                let above = self.above.pop();
                let Some(here) = self.here.take() else {
                    return Ok(());
                };
                if !self.above.is_empty() {
                    let up = rustix::fs::openat(&here.0, "..", DIRECTORY, Mode::empty())?;
                    let up = Held(up);
                    if Some(up.which()?) != above {
                        return Err(Error::other("the copy was moved while it was made"));
                    }
                    self.here = Some(up);
                }
                match self.were.pop() {
                    Some((uid, gid, mode)) => become_as(&here, uid, gid, mode),
                    None => Ok(()),
                }
            }
            fn mounted(&mut self, path: &Path) -> Result<()> {
                Err(Error::other(format!(
                    "something is mounted at {}",
                    path.display()
                )))
            }
        }
        let mut copies = Copies {
            to,
            until: limits.until,
            here: None,
            above: Vec::new(),
            were: Vec::new(),
            bytes: 0,
        };
        self.visit(limits, &mut copies)?;
        Ok(copies.bytes)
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
    pub fn remove(&self, name: &str, limits: &Limits) -> Result<()> {
        struct Removes;
        impl Visit for Removes {
            const EMPTIES: bool = true;
            fn entry(&mut self, _: &Path, entry: &Entry<'_>) -> Result<()> {
                if entry.is_dir() {
                    return Ok(());
                }
                let removed = rustix::fs::unlinkat(&entry.of.0, entry.name, AtFlags::empty());
                gone(match removed {
                    Err(rustix::io::Errno::ISDIR) => Err(ANOTHER),
                    removed => removed,
                })
            }
            fn leave(&mut self, of: &Held, name: &OsStr) -> Result<()> {
                gone(rustix::fs::unlinkat(&of.0, name, AtFlags::REMOVEDIR))
            }
            fn mounted(&mut self, path: &Path) -> Result<()> {
                Err(Error::new(
                    ErrorKind::ResourceBusy,
                    format!("something is mounted at {}", path.display()),
                ))
            }
        }
        let name = OsStr::new(one(name)?);
        match self.look(name)? {
            None => Ok(()),
            Some((_, None)) => gone(rustix::fs::unlinkat(&self.0, name, AtFlags::empty())),
            Some((_, Some(below))) => {
                below.visit(limits, &mut Removes)?;
                gone(rustix::fs::unlinkat(&self.0, name, AtFlags::REMOVEDIR))
            }
        }
    }
}

/// Remove the directory `path` and everything below it, whatever its depth.
///
/// # Errors
///
/// It has no name, or an entry cannot be removed in time.
pub fn remove_tree(path: &Path, limits: &Limits) -> Result<()> {
    let (Some(above), Some(name)) = (path.parent(), path.file_name().and_then(OsStr::to_str))
    else {
        return Err(refused(&path.to_string_lossy()));
    };
    match Held::root(above) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        above => above?.remove(name, limits),
    }
}

/// Whether it was done, by one who may.
fn may(done: rustix::io::Result<()>) -> Result<bool> {
    match done {
        Ok(()) => Ok(true),
        Err(rustix::io::Errno::PERM) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Give the copy the owner of what it is a copy of, and only then its mode: a
/// file that is run as its owner is never root's, not for a moment.
fn become_as(copy: &Held, uid: Uid, gid: Gid, mode: u32) -> Result<()> {
    /// Run as the owner, and as the group.
    const AS_ANOTHER: u32 = 0o6000;
    let given = may(rustix::fs::fchown(&copy.0, Some(uid), Some(gid)))?;
    copy.open_to(if given { mode } else { mode & !AS_ANOTHER })
}

/// Copy what is written of `from`: a hole stays one, since a file of a few
/// bytes may be said to be larger than any disk. How large it is.
fn copy_file(from: &std::fs::File, to: &std::fs::File, until: Option<Instant>) -> Result<u64> {
    use rustix::fs::SeekFrom;
    /// Copied between two looks at the time.
    const AT_ONCE: u64 = 64 * 1024 * 1024;
    let size = from.metadata()?.len();
    let mut at = 0;
    while at < size {
        let start = match rustix::fs::seek(from, SeekFrom::Data(at)) {
            Ok(start) => start,
            Err(rustix::io::Errno::NXIO) => break,
            Err(rustix::io::Errno::INVAL | rustix::io::Errno::NOTSUP) => at,
            Err(e) => return Err(e.into()),
        };
        let end = rustix::fs::seek(from, SeekFrom::Hole(start)).unwrap_or(size);
        rustix::fs::seek(from, SeekFrom::Start(start))?;
        rustix::fs::seek(to, SeekFrom::Start(start))?;
        at = start;
        while at < end {
            if until.is_some_and(|t| Instant::now() >= t) {
                return Err(Error::new(ErrorKind::TimedOut, "its time is over"));
            }
            let mut from = from;
            let mut to = to;
            let part = std::io::copy(&mut (&mut from).take((end - at).min(AT_ONCE)), &mut to)?;
            if part == 0 {
                // It was cut short meanwhile.
                to.set_len(at)?;
                return Ok(at);
            }
            at += part;
        }
    }
    to.set_len(size)?;
    Ok(size)
}

fn which(at: &rustix::fs::Stat) -> Which {
    #[allow(clippy::cast_sign_loss, clippy::unnecessary_cast)]
    (at.st_dev as u64, at.st_ino)
}

fn has_other_names(at: &rustix::fs::Stat) -> bool {
    FileType::from_raw_mode(at.st_mode) != FileType::Directory && at.st_nlink > 1
}

/// One entry of a held directory, as it was when it was looked at.
pub struct Entry<'a> {
    of: &'a Held,
    name: &'a OsStr,
    kind: FileType,
    which: Which,
    owner: (Uid, Gid),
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
            which: which(&at),
            owner: (Uid::from_raw(at.st_uid), Gid::from_raw(at.st_gid)),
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

    /// Give the entry itself away, with the permission bits `mode`. Whether
    /// it was: what has other names is not, since one may be outside.
    ///
    /// It is given through a handle, so what was looked at is what is given.
    ///
    /// # Errors
    ///
    /// It could not be.
    pub fn give(&self, uid: Option<u32>, gid: Option<u32>, mode: Option<u32>) -> Result<bool> {
        let gone_by_now = |e: rustix::io::Errno| match e {
            // `mode` was made from what was looked at: another is looked at
            // for itself.
            rustix::io::Errno::NOENT => Ok(true),
            e => Err(e.into()),
        };
        let (owner, group) = owners(uid, gid);
        #[cfg(target_os = "linux")]
        let given = {
            let how = OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            let itself = match rustix::fs::openat(&self.of.0, self.name, how, Mode::empty()) {
                Ok(itself) => itself,
                Err(e) => return gone_by_now(e),
            };
            let at = rustix::fs::fstat(&itself)?;
            if which(&at) != self.which {
                return Err(ANOTHER.into());
            }
            if has_other_names(&at) {
                return Ok(false);
            }
            rustix::fs::chownat(&itself, "", owner, group, AtFlags::EMPTY_PATH)?;
            at
        };
        #[cfg(not(target_os = "linux"))]
        let given = {
            let itself = AtFlags::SYMLINK_NOFOLLOW;
            let at = match rustix::fs::statat(&self.of.0, self.name, itself) {
                Ok(at) => at,
                Err(e) => return gone_by_now(e),
            };
            if which(&at) != self.which {
                return Err(ANOTHER.into());
            }
            if has_other_names(&at) {
                return Ok(false);
            }
            if let Err(e) = rustix::fs::chownat(&self.of.0, self.name, owner, group, itself) {
                return gone_by_now(e);
            }
            at
        };
        if let Some(mode) = mode {
            self.open_to(mode, which(&given))?;
        }
        Ok(true)
    }

    /// Set the permission bits of the file or directory that is `given`.
    /// Nothing else has any that count.
    fn open_to(&self, mode: u32, given: Which) -> Result<()> {
        if !matches!(self.kind, FileType::Directory | FileType::RegularFile) {
            return Ok(());
        }
        let how = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        match rustix::fs::openat(&self.of.0, self.name, how, Mode::empty()) {
            Ok(at) if which(&rustix::fs::fstat(&at)?) == given => Held(at).open_to(mode),
            Err(rustix::io::Errno::NOENT) => Ok(()),
            Ok(_) | Err(rustix::io::Errno::LOOP) => Err(ANOTHER.into()),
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
        let by_now = [
            rustix::io::Errno::LOOP,
            rustix::io::Errno::NOENT,
            rustix::io::Errno::NXIO,
        ];
        let opened = rustix::fs::openat(&self.of.0, self.name, how, Mode::empty());
        let file: std::fs::File = still(opened, &by_now)?.into();
        if file.metadata()?.is_file() {
            Ok(file)
        } else {
            Err(ANOTHER.into())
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
        let end = Instant::now() + Duration::from_secs(60);
        let (mut leaked, mut copied, mut walked, mut rounds) = (0, 0, 0, 0_u32);
        while Instant::now() < end && (leaked == 0 || rounds < 300) {
            rounds += 1;
            let (by_path, ours) = (at.path().join("by-path"), at.path().join("ours"));
            let _ = copy_by_path(&volume, &by_path);
            leaked += of_the_host(&by_path);
            std::fs::create_dir(&ours).unwrap();
            // It is copied, or refused by its name.
            if let Err(why) = held.copy_into(&Held::root(&ours).unwrap(), &Limits::DEFAULT) {
                let why = why.to_string();
                assert!(why.contains("something else each"), "{why}");
            }
            assert_eq!(of_the_host(&ours), 0);
            copied += u32::from(ours.join("sub/7").is_file() || ours.join("link/7").is_file());
            let walk = held.walk(&Limits::DEFAULT, &mut |path, entry| {
                assert!(
                    entry.is_dir() || entry.is_link() || entry.size == 4,
                    "{}",
                    path.display()
                );
                walked += u32::from(entry.size == 4);
                Ok(())
            });
            if let Err(why) = walk {
                assert!(why.to_string().contains("something else each"), "{why}");
            }
            let _ = std::fs::remove_dir_all(&by_path);
            Held::root(at.path())
                .unwrap()
                .remove("ours", &Limits::DEFAULT)
                .unwrap();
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
        let me = std::fs::metadata(&from).unwrap();
        let opened = |entry: &Entry<'_>| Some(entry.mode | 0o040);
        let all = Limits::DEFAULT;
        let copied = held.copy_into(&Held::root(&to).unwrap(), &all).unwrap();
        assert_eq!(copied, 5);
        assert_eq!(std::fs::read(to.join("a/b/run")).unwrap(), b"12345");
        assert_eq!(mode(&to.join("a/b/run")), 0o750);
        assert_eq!(
            std::fs::read_link(to.join("link")).unwrap(),
            Path::new("/nowhere")
        );
        let left = held
            .give(Some(me.uid()), Some(me.gid()), &all, &opened)
            .unwrap();
        assert_eq!(left, Left::default());
        assert_eq!(mode(&from.join("a")) & 0o040, 0o040);

        // A hole is no reason to write one.
        let holed = std::fs::File::create(from.join("holed")).unwrap();
        holed.set_len(1 << 40).unwrap();
        (&holed).write_all(b"start").unwrap();
        let again = at.path().join("again");
        std::fs::create_dir(&again).unwrap();
        let copied = held.copy_into(&Held::root(&again).unwrap(), &all).unwrap();
        assert_eq!(copied, (1 << 40) + 5);
        let made = std::fs::metadata(again.join("holed")).unwrap();
        assert_eq!(made.len(), 1 << 40);
        assert!(made.blocks() * 512 < 1 << 30, "{}", made.blocks());
        assert!(std::fs::read(again.join("a/b/run")).unwrap() == b"12345");
        std::fs::remove_file(from.join("holed")).unwrap();

        // One name of it may be anywhere.
        let other = at.path().join("other-name");
        std::fs::hard_link(from.join("a/b/run"), &other).unwrap();
        std::fs::set_permissions(&other, std::fs::Permissions::from_mode(0o700)).unwrap();
        let left = held
            .give(Some(me.uid()), Some(me.gid()), &all, &opened)
            .unwrap();
        assert_eq!((left.entries, left.first), (1, Some("a/b/run".into())));
        assert_eq!(mode(&other), 0o700, "it is as it was");
    }

    /// Nobody but root can give a file away, so what is run as its owner is
    /// carried by root alone. Any engenho gives the copy the owner's id when
    /// it is its own.
    #[test]
    fn a_copy_is_its_owners_and_run_as_another_only_when_it_is() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let at = tempfile::tempdir().unwrap();
        let (from, to) = (at.path().join("from"), at.path().join("to"));
        std::fs::create_dir_all(from.join("dir")).unwrap();
        std::fs::create_dir(&to).unwrap();
        std::fs::write(from.join("dir/run"), b"x").unwrap();
        std::os::unix::fs::symlink("run", from.join("dir/link")).unwrap();
        // Where this is built such a mode may be forbidden to everybody.
        let set = |path: &Path, mode| {
            let to = |mode| std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode));
            to(mode).or_else(|_| to(mode & 0o777)).unwrap();
        };
        let me = Uid::from_raw(std::fs::metadata(at.path()).unwrap().uid());
        // Root gives what it copies away; another may give to a group it is in.
        let owner = if me.is_root() { 1000 } else { me.as_raw() };
        for path in ["dir/run", "dir/link", "dir"] {
            if me.is_root() {
                std::os::unix::fs::lchown(from.join(path), Some(owner), Some(owner)).unwrap();
            }
        }
        set(&from.join("dir/run"), 0o6755);
        set(&from.join("dir"), 0o2750);
        Held::root(&from)
            .unwrap()
            .copy_into(&Held::root(&to).unwrap(), &Limits::DEFAULT)
            .unwrap();
        for path in ["dir/run", "dir/link", "dir"] {
            let was = std::fs::symlink_metadata(from.join(path)).unwrap();
            let is = std::fs::symlink_metadata(to.join(path)).unwrap();
            assert_eq!(is.uid(), was.uid(), "{path}");
            assert_eq!(is.gid(), was.gid(), "{path}");
            if path != "dir/link" {
                assert_eq!(is.mode(), was.mode(), "{path}");
            }
        }
        // A copy that stays with who made it is never run as him.
        let kept = std::fs::File::create(at.path().join("kept")).unwrap();
        let kept = Held(kept.into());
        if !me.is_root() {
            let done = become_as(&kept, Uid::ROOT, Gid::ROOT, 0o6755);
            let mode = std::fs::metadata(at.path().join("kept")).unwrap().mode();
            assert_eq!(mode & 0o6000, 0);
            // In a namespace of accounts that has no root it is an error.
            if !done.is_err_and(|e| e.kind() == ErrorKind::InvalidInput) {
                assert_eq!(mode & 0o7777, 0o755);
            }
        }
    }

    #[test]
    fn what_is_put_in_the_place_of_another_does_not_get_its_mode() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let at = tempfile::tempdir().unwrap();
        let (a, b) = (at.path().join("a"), at.path().join("b"));
        let put = |path: &Path, mode| {
            std::fs::write(path, b"").unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        put(&a, 0o777);
        put(&b, 0o600);
        let held = Held::root(at.path()).unwrap();
        let entry = Entry::of(&held, OsStr::new("a")).unwrap();
        assert!(entry.give(None, None, Some(0o770)).unwrap());
        std::fs::rename(&b, &a).unwrap();
        let another = entry.give(None, None, Some(entry.mode | 0o060));
        assert!(is_another(&another.unwrap_err()));
        assert_eq!(std::fs::metadata(&a).unwrap().mode() & 0o7777, 0o600);
        let given = entry.open_to(0o777, entry.which);
        assert!(is_another(&given.unwrap_err()));
        assert_eq!(std::fs::metadata(&a).unwrap().mode() & 0o7777, 0o600);
    }

    #[test]
    fn names_are_held_by_what_they_cost_and_all_walks_share_the_room() {
        let mut names = Names::default();
        let mut held = 0;
        while names.hold(OsStr::new("a")).is_ok() {
            held += 1;
        }
        assert_eq!(held, Names::MOST / 65, "a short name costs its place too");
        drop(names);
        let whole = ROOM.load(Ordering::Relaxed);
        let long = OsString::from("a".repeat(255));
        let mut walks: Vec<Names> = Vec::new();
        let full = loop {
            let mut names = Names::default();
            let why = loop {
                if names.bytes > Names::MOST - 1024 {
                    break None;
                }
                if let Err(why) = names.hold(&long) {
                    break Some(why);
                }
            };
            walks.push(names);
            if let Some(why) = why {
                break why;
            }
            assert!(walks.len() < 100, "the room has an end");
        };
        assert_eq!(full.kind(), ErrorKind::WouldBlock, "it is tried again");
        assert_eq!(Beyond::of(&full), None);
        let mut small = Names::default();
        for _ in 0..3000 {
            small.hold(&long).expect("a volume like most has its own");
        }
        drop(walks);
        assert_eq!(
            ROOM.load(Ordering::Relaxed),
            whole,
            "all of it is given back"
        );
    }

    #[test]
    fn a_name_that_becomes_something_else_is_looked_at_again_but_not_for_ever() {
        let at = tempfile::tempdir().unwrap();
        let below = at.path().join("a");
        std::fs::create_dir(&below).unwrap();
        std::fs::write(below.join("x"), b"1").unwrap();
        let held = Held::root(at.path()).unwrap();
        let looks = |changes: usize| {
            let mut looks = 0;
            let done = held.walk(&Limits::DEFAULT, &mut |_, entry| {
                looks += usize::from(!entry.is_dir());
                let another = !entry.is_dir() && looks <= changes;
                if another { Err(ANOTHER.into()) } else { Ok(()) }
            });
            (looks, done.map_err(|e| e.to_string()))
        };
        assert_eq!(looks(3), (4, Ok(())), "it stops, and all is well");
        let (times, refused) = looks(usize::MAX);
        assert_eq!(times, OFTEN_ENOUGH);
        assert!(refused.unwrap_err().starts_with("a/x "), "it is named");
    }

    /// The way up from a directory is wherever it is by now.
    #[test]
    fn a_directory_that_is_moved_out_does_not_take_the_walk_with_it() {
        let at = tempfile::tempdir().unwrap();
        let (volume, out) = (at.path().join("volume"), at.path().join("out"));
        std::fs::create_dir_all(volume.join("a/b")).unwrap();
        std::fs::create_dir(&out).unwrap();
        std::fs::write(volume.join("a/b/x"), b"1").unwrap();
        let held = Held::root(&volume).unwrap();
        let mut met = Vec::new();
        let walk = held.walk(&Limits::DEFAULT, &mut |path, _| {
            met.push(path.to_owned());
            if path.ends_with("x") {
                std::fs::rename(volume.join("a/b"), out.join("b")).unwrap();
            }
            Ok(())
        });
        assert!(walk.unwrap_err().to_string().contains("was moved"));
        assert_eq!(met, ["a", "a/b", "a/b/x"].map(PathBuf::from));
    }

    /// Deeper than a path, than the stack of a thread and than the open files
    /// of a process.
    fn deep(at: &Path, levels: usize) {
        std::fs::create_dir(at).unwrap();
        let mut here = Held::root(at).unwrap();
        for _ in 0..levels {
            here = here.below("d").unwrap();
        }
        here.write("last", b"x").unwrap();
    }

    #[test]
    fn a_tree_of_any_depth_is_refused_or_removed_and_ends_nothing() {
        let at = tempfile::tempdir().unwrap();
        let (tree, to) = (at.path().join("tree"), at.path().join("to"));
        // Beyond the stack below and the open files of a process. The time for
        // each directory grows with its depth, on a Mac the most; a hundred
        // thousand are made in `a-tree-of-any-depth-ends-no-engenho`.
        let levels = if cfg!(target_os = "linux") {
            10_000
        } else {
            2_500
        };
        deep(&tree, levels);
        std::fs::create_dir(&to).unwrap();
        // The stack of a thread the runtime works with is no larger.
        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let held = Held::root(&tree).unwrap();
                let above = Held::root(tree.parent().unwrap()).unwrap();
                let refused = [
                    held.copy_into(&Held::root(&to).unwrap(), &Limits::DEFAULT)
                        .unwrap_err(),
                    held.give(None, None, &Limits::DEFAULT, &|_| None)
                        .unwrap_err(),
                ];
                for why in refused {
                    assert_eq!(Beyond::of(&why), Some(Beyond::Depth(2048)), "{why}");
                }
                let mut met = 0;
                held.walk(&Limits::only_time(Duration::MAX), &mut |_, _| {
                    met += 1;
                    Ok(())
                })
                .unwrap();
                assert_eq!(met, levels + 1, "without a limit it comes to the end");
                let short = || Limits::only_time(Duration::from_millis(100));
                let late = above.remove("tree", &short()).unwrap_err();
                assert_eq!(late.kind(), ErrorKind::TimedOut);
                let mut tries = 1;
                while let Err(why) = above.remove("tree", &short()) {
                    assert_eq!(why.kind(), ErrorKind::TimedOut, "{why}");
                    tries += 1;
                    assert!(tries < 10_000, "each try takes some of it away");
                }
                assert!(!tree.exists());
                above
                    .remove("to", &Limits::only_time(Duration::MAX))
                    .unwrap();
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn a_tree_of_too_many_entries_is_refused_and_still_removed() {
        let at = tempfile::tempdir().unwrap();
        let tree = at.path().join("tree");
        std::fs::create_dir(&tree).unwrap();
        for n in 0..30 {
            std::fs::write(tree.join(n.to_string()), b"x").unwrap();
        }
        let few = Limits {
            entries: 20,
            ..Limits::DEFAULT
        };
        let held = Held::root(&tree).unwrap();
        let why = held.walk(&few, &mut |_, _| Ok(())).unwrap_err();
        assert_eq!(Beyond::of(&why), Some(Beyond::Entries(20)));
        remove_tree(&tree, &Limits::only_time(Duration::MAX)).unwrap();
        assert!(!tree.exists());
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
            assert!(inside.remove(bad, &Limits::DEFAULT).is_err(), "{bad:?}");
        }
        for bad in ["../host/x", "/tmp/x", "a/../../host/x", "", "link/x"] {
            assert!(inside.write(bad, b"no").is_err(), "{bad:?}");
        }
        inside.write("a/b/c", b"yes").unwrap();
        assert_eq!(std::fs::read(root.join("a/b/c")).unwrap(), b"yes");
        inside.write("file", b"new").unwrap();
        assert_eq!(std::fs::read(root.join("file")).unwrap(), b"new");
        inside.remove("link", &Limits::DEFAULT).unwrap();
        inside.remove("a", &Limits::DEFAULT).unwrap();
        inside.remove("a", &Limits::DEFAULT).unwrap();
        assert!(!root.join("a").exists());
        assert_eq!(std::fs::read(host.join("keep")).unwrap(), b"mine");
        assert_eq!(std::fs::read_dir(&host).unwrap().count(), 1);
    }
}
