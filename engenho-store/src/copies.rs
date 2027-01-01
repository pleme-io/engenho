//! Copies of the store, kept outside the system.
//!
//! A copy is what one member held at one revision. It is read from a view of
//! the disk that writes do not touch, piece by piece, so nobody waits for it.
//! The file that names the pieces is written last: without it there is no
//! copy. A sealed value stays sealed, so a copy opens only with the key.

use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::at_rest::SecretSealer;
use crate::fjall_store::FjallStore;
use crate::mesh::StoreError;
use crate::records::StoreOptions;
use crate::revision::Revision;
use crate::state::{ResourceCatalog, RestRecord};
use crate::type_config::RaftNodeId;

const WHOLE: &str = "whole.json";
const NEWEST: u32 = 1;
/// How far a store that came back jumps ahead, so it gives no number the
/// system gave after the copy was taken.
const LEAP: u64 = 1 << 32;
/// Where a store says that it came back, beside the copies.
const CAME_BACK: &str = "came-back";

/// Where copies are kept. A name is a path of at most two parts.
#[async_trait]
pub trait Place: Send + Sync {
    /// Keep `bytes` under `name`: all of them, or nothing.
    async fn put(&self, name: &str, bytes: Vec<u8>) -> io::Result<()>;
    /// What is kept under `name`.
    async fn get(&self, name: &str) -> io::Result<Vec<u8>>;
    /// Every name there is.
    async fn names(&self) -> io::Result<Vec<String>>;
    /// Let `name` go. One that is not there is no error.
    async fn remove(&self, name: &str) -> io::Result<()>;
}

/// A directory: another disk, or one that is mounted from elsewhere. One that
/// is not there is an error: a disk that is not mounted looks the same as a
/// place with no copy.
#[derive(Clone, Debug)]
pub struct Directory(pub PathBuf);

impl Directory {
    async fn on_disk<T: Send + 'static>(
        &self,
        name: &str,
        work: impl FnOnce(PathBuf) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let (root, path) = (self.0.clone(), self.0.join(name));
        let there = move || {
            if root.is_dir() {
                return work(path);
            }
            let why = [&root.display().to_string(), " is not there"].concat();
            Err(io::Error::new(io::ErrorKind::NotFound, why))
        };
        tokio::task::spawn_blocking(there)
            .await
            .map_err(io::Error::other)?
    }
}

fn private_dir(path: &Path) -> io::Result<()> {
    std::fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[async_trait]
impl Place for Directory {
    async fn put(&self, name: &str, bytes: Vec<u8>) -> io::Result<()> {
        self.on_disk(name, move |path| {
            if let Some(parent) = path.parent() {
                private_dir(parent)?;
            }
            engenho_substrate::write_atomic_mode(&path, &bytes, 0o600).map_err(io::Error::other)
        })
        .await
    }

    async fn get(&self, name: &str) -> io::Result<Vec<u8>> {
        self.on_disk(name, std::fs::read).await
    }

    async fn names(&self) -> io::Result<Vec<String>> {
        self.on_disk("", |root| {
            let mut names = Vec::new();
            for copy in std::fs::read_dir(&root)? {
                let copy = copy?;
                if !copy.file_type()?.is_dir() {
                    continue;
                }
                for piece in std::fs::read_dir(copy.path())? {
                    let (copy, piece) = (copy.file_name(), piece?.file_name());
                    if let (Some(copy), Some(piece)) = (copy.to_str(), piece.to_str()) {
                        names.push([copy, "/", piece].concat());
                    }
                }
            }
            Ok(names)
        })
        .await
    }

    async fn remove(&self, name: &str) -> io::Result<()> {
        self.on_disk(name, |path| {
            match std::fs::remove_file(&path) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
            if let Some(parent) = path.parent() {
                let _ = std::fs::remove_dir(parent);
            }
            Ok(())
        })
        .await
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Piece {
    name: String,
    objects: usize,
    blake3: String,
}

/// What a copy holds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Copied {
    /// The form of the copy.
    copy: u32,
    /// The engenho that took it.
    by: String,
    /// When, in milliseconds since 1970.
    pub at_ms: u64,
    term: u64,
    index: u64,
    /// The newest revision in it.
    pub revision: Revision,
    /// How many objects.
    pub objects: usize,
    /// The key its Secrets are sealed under.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    secrets_key: Option<String>,
    pieces: Vec<Piece>,
}

/// A copy in its place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreCopy {
    /// What it is called there.
    pub name: String,
    /// What it holds.
    pub holds: Copied,
}

#[derive(Debug, thiserror::Error)]
#[allow(missing_docs)]
pub enum CopyFailed {
    #[error("the place of the copies: {0}")]
    Place(#[from] io::Error),
    #[error("the store: {0}")]
    Store(#[from] StoreError),
    #[error("the copy {copy} is not whole: {why}")]
    NotWhole { copy: String, why: String },
}

/// The store as it was at one moment.
pub(crate) struct View {
    pub(crate) term: u64,
    pub(crate) index: u64,
    pub(crate) revision: Revision,
    pub(crate) secrets_key: Option<String>,
    pub(crate) records: Records,
}

pub(crate) enum Records {
    OnDisk(fjall::Snapshot),
    Image(Vec<u8>),
}

fn unread(e: impl std::fmt::Display) -> StoreError {
    StoreError::Fatal(format!("read the store to copy it: {e}"))
}

impl Records {
    /// Hand each record on, until `to` wants no more.
    fn each(self, mut to: impl FnMut(&[u8]) -> bool) -> Result<(), StoreError> {
        #[derive(Deserialize)]
        struct Image {
            resources: Vec<RestRecord>,
        }
        match self {
            Self::OnDisk(records) => {
                for record in records.values() {
                    if !to(&record.map_err(unread)?) {
                        break;
                    }
                }
            }
            Self::Image(bytes) => {
                let image: Image = serde_json::from_slice(&bytes).map_err(unread)?;
                for record in image.resources {
                    if !to(&serde_json::to_vec(&record).map_err(unread)?) {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct Filled {
    bytes: Vec<u8>,
    objects: usize,
}

fn fill(records: Records, piece_bytes: usize, to: &mpsc::Sender<Result<Filled, StoreError>>) {
    let mut now = Filled::default();
    let read = records.each(|record| {
        now.bytes.extend_from_slice(record);
        now.bytes.push(b'\n');
        now.objects += 1;
        now.bytes.len() < piece_bytes || to.blocking_send(Ok(std::mem::take(&mut now))).is_ok()
    });
    let last = match read {
        Err(e) => Err(e),
        Ok(()) if now.objects > 0 => Ok(now),
        Ok(()) => return,
    };
    let _ = to.blocking_send(last);
}

impl FjallStore {
    /// Take a copy of what this member holds now. Writes go on beside it.
    ///
    /// # Errors
    ///
    /// The store cannot be read, or the place does not take it. What was
    /// written so far is no copy, and [`thin`] lets it go.
    pub async fn copy_to(
        &self,
        place: &dyn Place,
        at_ms: u64,
        piece_bytes: usize,
    ) -> Result<StoreCopy, CopyFailed> {
        let View {
            term,
            index,
            revision,
            secrets_key,
            records,
        } = self.view().await?;
        let name = format!("{at_ms:013}-{revision}");
        let (to, mut filled) = mpsc::channel(1);
        let reading = tokio::task::spawn_blocking(move || fill(records, piece_bytes, &to));
        let mut pieces = Vec::new();
        while let Some(piece) = filled.recv().await {
            let Filled { bytes, objects } = piece?;
            let piece = Piece {
                name: format!("{:06}", pieces.len()),
                objects,
                blake3: blake3::hash(&bytes).to_string(),
            };
            place.put(&within(&name, &piece.name), bytes).await?;
            pieces.push(piece);
        }
        reading.await.map_err(io::Error::other)?;
        let holds = Copied {
            copy: NEWEST,
            by: env!("CARGO_PKG_VERSION").into(),
            at_ms,
            term,
            index,
            revision,
            objects: pieces.iter().map(|piece| piece.objects).sum(),
            secrets_key,
            pieces,
        };
        let whole = serde_json::to_vec(&holds).map_err(io::Error::other)?;
        place.put(&within(&name, WHOLE), whole).await?;
        Ok(StoreCopy { name, holds })
    }
}

fn within(copy: &str, piece: &str) -> String {
    [copy, "/", piece].concat()
}

/// The whole copies in a place, oldest first.
///
/// # Errors
///
/// The place cannot be read, or a newer engenho took one of them.
pub async fn copies(place: &dyn Place) -> Result<Vec<StoreCopy>, CopyFailed> {
    #[derive(Deserialize)]
    struct Said {
        copy: u32,
        by: String,
    }
    let mut kept = Vec::new();
    for name in place.names().await? {
        let Some((copy, WHOLE)) = name.split_once('/') else {
            continue;
        };
        let bytes = place.get(&name).await?;
        let not_whole = |e: serde_json::Error| CopyFailed::NotWhole {
            copy: copy.into(),
            why: e.to_string(),
        };
        let said: Said = serde_json::from_slice(&bytes).map_err(not_whole)?;
        if said.copy > NEWEST {
            return Err(CopyFailed::Store(StoreError::Newer {
                by: ["engenho ", &said.by].concat(),
                holds: format!("copies of form {}", said.copy),
            }));
        }
        kept.push(StoreCopy {
            name: copy.into(),
            holds: serde_json::from_slice(&bytes).map_err(not_whole)?,
        });
    }
    kept.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(kept)
}

/// Keep the newest `keep` copies, and nothing of one that never became whole
/// and is older than the newest that did.
///
/// # Errors
///
/// As [`copies`].
pub async fn thin(place: &dyn Place, keep: usize) -> Result<usize, CopyFailed> {
    let whole = copies(place).await?;
    let Some(newest) = whole.last().map(|copy| copy.name.clone()) else {
        return Ok(0);
    };
    let stay: BTreeSet<&str> = whole
        .iter()
        .rev()
        .take(keep.max(1))
        .map(|copy| copy.name.as_str())
        .collect();
    let mut names = place.names().await?;
    names.sort_by_key(|name| !name.ends_with(WHOLE));
    let mut gone = BTreeSet::new();
    for name in &names {
        let Some((copy, _)) = name.split_once('/') else {
            continue;
        };
        if copy < newest.as_str() && !stay.contains(copy) {
            place.remove(name).await?;
            gone.insert(copy);
        }
    }
    Ok(gone.len())
}

async fn read(place: &dyn Place, copy: &StoreCopy) -> Result<Vec<RestRecord>, CopyFailed> {
    let mut records = Vec::with_capacity(copy.holds.objects);
    for piece in &copy.holds.pieces {
        let not_whole = |why: String| CopyFailed::NotWhole {
            copy: copy.name.clone(),
            why: [&piece.name, ": ", &why].concat(),
        };
        let bytes = place
            .get(&within(&copy.name, &piece.name))
            .await
            .map_err(|e| not_whole(e.to_string()))?;
        if blake3::hash(&bytes).to_string() != piece.blake3 {
            return Err(not_whole("it holds other bytes than were written".into()));
        }
        for line in bytes.split(|byte| *byte == b'\n').filter(|l| !l.is_empty()) {
            records.push(serde_json::from_slice(line).map_err(|e| not_whole(e.to_string()))?);
        }
    }
    Ok(records)
}

fn mark_of(store: &Path) -> PathBuf {
    let mut mark = store.as_os_str().to_owned();
    mark.push(".coming-back");
    mark.into()
}

/// Whether the store at `path` holds nothing yet: there is none, or an earlier
/// try to bring one back did not end.
#[must_use]
pub fn holds_nothing(path: &Path) -> bool {
    !path.exists() || mark_of(path).exists()
}

/// Where a store began that came back.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Began {
    revision: Revision,
    term: u64,
}

/// Begin above every number any store of this place may have given, and say so
/// there before one is given. Two stores made from one copy never share a
/// number, and a uid is made of its number.
async fn begin_above(place: &dyn Place, copy: &StoreCopy) -> Result<Began, CopyFailed> {
    let mut given = vec![Began {
        revision: copy.holds.revision,
        term: copy.holds.term,
    }];
    given.extend(copies(place).await?.iter().map(|copy| Began {
        revision: copy.holds.revision,
        term: copy.holds.term,
    }));
    for name in place.names().await? {
        if name.split_once('/').is_some_and(|(at, _)| at == CAME_BACK) {
            let said = place.get(&name).await?;
            given.push(
                serde_json::from_slice(&said).map_err(|e| CopyFailed::NotWhole {
                    copy: name,
                    why: e.to_string(),
                })?,
            );
        }
    }
    let highest = |number: fn(&Began) -> u64| given.iter().map(number).max().unwrap_or(0);
    let began = Began {
        revision: Revision(highest(|began| began.revision.get()).saturating_add(LEAP)),
        term: highest(|began| began.term).saturating_add(crate::alone::LEAP),
    };
    let said = serde_json::to_vec(&began).map_err(io::Error::other)?;
    let name = format!("{:020}", began.revision.get());
    place.put(&within(CAME_BACK, &name), said).await?;
    Ok(began)
}

/// Make the store at `path` from a copy, as a system whose only member is
/// `me`. The numbers go on far above the copy's, and above those of every
/// store that came back from this place before. Nothing may be there but what
/// an earlier try left.
///
/// # Errors
///
/// The copy is not whole, this machine lacks the key its Secrets are sealed
/// under, a store is there already, or the place takes no word of it.
pub async fn come_back(
    path: &Path,
    options: impl Into<StoreOptions>,
    place: &dyn Place,
    copy: &StoreCopy,
    me: (RaftNodeId, String),
) -> Result<Revision, CopyFailed> {
    if !holds_nothing(path) {
        return Err(CopyFailed::Store(StoreError::Fatal(format!(
            "{} holds a store already",
            path.display()
        ))));
    }
    let options = options.into();
    if let Some(key) = &copy.holds.secrets_key {
        SecretSealer::holds(path, key).map_err(|fault| StoreError::SecretUnreadable {
            subject: ["the copy ", &copy.name].concat(),
            fault,
        })?;
    }
    let records = read(place, copy).await?;
    let Began { revision, term } = begin_above(place, copy).await?;
    let mark = mark_of(path);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::File::create(&mark)?.sync_all()?;
    if path.exists() {
        std::fs::remove_dir_all(path)?;
    }
    let index = copy.holds.index + 1;
    let catalog = ResourceCatalog::at_rest(records, term, index, revision, None);
    let store = FjallStore::open_with(path, options)?;
    store.begin_as(catalog, me).await?;
    drop(store);
    std::fs::remove_file(&mark)?;
    Ok(revision)
}
