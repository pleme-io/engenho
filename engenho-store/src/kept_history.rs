//! What changed lately, on the disk beside the records.
//!
//! One row for each kept revision, written with the records it made, and one
//! that says which revisions the rows are whole for. When that one is missing,
//! or ends elsewhere than the records do, the rows are nothing. A light write
//! has no row.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};

use crate::at_rest::{SecretSealer, is_envelope, is_sealed_kind};
use crate::resource::{ResourceKey, ResourceValue};
use crate::revision::{Change, Revision};
use crate::state::{ResourceCatalog, RestImageError, render_at_rest};

const PARTITION: &str = "history";
const WHOLE: &[u8] = b"whole";

/// Every kept change after `from`, up to `upto`, has its row.
#[derive(Debug, Serialize, Deserialize)]
struct Whole {
    from: Revision,
    upto: Revision,
    /// From where on no light write came between. `None`: one may have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    all_from: Option<Revision>,
}

/// What the disk still tells of the time before.
pub(crate) struct Recalled {
    pub(crate) from: Revision,
    pub(crate) all_from: Option<Revision>,
    pub(crate) changes: Vec<Arc<Change>>,
}

#[derive(Serialize)]
struct Written<'a> {
    at_ms: u64,
    changes: &'a [Cow<'a, Change>],
}

#[derive(Deserialize)]
struct Row {
    at_ms: u64,
    changes: Vec<Change>,
}

#[derive(Default)]
struct Held {
    from: Revision,
    rows: VecDeque<(Revision, u64)>,
}

pub(crate) struct KeptHistory {
    rows: fjall::PartitionHandle,
    keep: Duration,
    held: Mutex<Held>,
}

type Unusable = Box<dyn std::error::Error + Send + Sync>;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, millis)
}

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

fn sealed<'a>(
    sealer: &SecretSealer,
    change: &'a Change,
) -> Result<Cow<'a, Change>, RestImageError> {
    if !(sealer.seals() && is_sealed_kind(&change.key)) {
        return Ok(Cow::Borrowed(change));
    }
    let seal =
        |value: &ResourceValue| render_at_rest(sealer, &change.key, value).map(Cow::into_owned);
    Ok(Cow::Owned(Change {
        value: seal(&change.value)?,
        prior: change.prior.as_ref().map(seal).transpose()?,
        ..change.clone()
    }))
}

fn open(
    sealer: &SecretSealer,
    key: &ResourceKey,
    value: &mut ResourceValue,
) -> Result<(), Unusable> {
    if is_envelope(value) {
        *value = sealer.open_value(key, value.as_str().unwrap_or_default())?;
    }
    Ok(())
}

impl KeptHistory {
    pub(crate) fn open(keyspace: &fjall::Keyspace, keep: Duration) -> Result<Self, fjall::Error> {
        Ok(Self {
            rows: keyspace.open_partition(PARTITION, fjall::PartitionCreateOptions::default())?,
            keep,
            held: Mutex::default(),
        })
    }

    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What the disk holds of what led to `head`. `None`, and no row left, when
    /// it cannot be used: whoever watches lists again.
    pub(crate) fn recall(
        &self,
        keyspace: &fjall::Keyspace,
        head: Revision,
        sealer: &SecretSealer,
    ) -> Result<Option<Recalled>, fjall::Error> {
        if !self.keep.is_zero() {
            match self.read(head, sealer) {
                Ok(Some(recalled)) => return Ok(Some(recalled)),
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(%error, "the history on the disk cannot be used; watchers list again");
                }
            }
        }
        let mut batch = keyspace.batch();
        for key in self.rows.keys() {
            batch.remove(&self.rows, key?);
        }
        batch.commit()?;
        *self.held() = Held {
            from: head,
            rows: VecDeque::new(),
        };
        Ok(None)
    }

    fn read(&self, head: Revision, sealer: &SecretSealer) -> Result<Option<Recalled>, Unusable> {
        let Some(whole) = self.rows.get(WHOLE)? else {
            return Ok(None);
        };
        let Whole {
            from,
            upto,
            all_from,
        } = serde_json::from_slice(&whole)?;
        if upto != head {
            return Ok(None);
        }
        let mut all = Vec::new();
        let mut rows = VecDeque::new();
        for row in self.rows.iter() {
            let (key, bytes) = row?;
            if key.as_ref() == WHOLE {
                continue;
            }
            let revision = Revision(u64::from_be_bytes(key.as_ref().try_into()?));
            let Row { at_ms, changes } = serde_json::from_slice(&bytes)?;
            for mut change in changes {
                open(sealer, &change.key, &mut change.value)?;
                if let Some(prior) = &mut change.prior {
                    open(sealer, &change.key, prior)?;
                }
                all.push(Arc::new(change));
            }
            rows.push_back((revision, at_ms));
        }
        *self.held() = Held { from, rows };
        Ok(Some(Recalled {
            from,
            all_from,
            changes: all,
        }))
    }

    fn say(
        &self,
        batch: &mut fjall::Batch,
        from: Revision,
        catalog: &ResourceCatalog,
    ) -> Result<(), serde_json::Error> {
        let whole = Whole {
            from,
            upto: catalog.revision(),
            all_from: (catalog.room() == 0).then(|| catalog.light_floor()),
        };
        batch.insert(&self.rows, WHOLE, serde_json::to_vec(&whole)?);
        Ok(())
    }

    /// Put `changes`, in the order of their revisions, into `batch`, and let go
    /// of what is too old or is no longer in memory either.
    pub(crate) fn add(
        &self,
        batch: &mut fjall::Batch,
        changes: &[Arc<Change>],
        catalog: &ResourceCatalog,
        sealer: &SecretSealer,
    ) -> Result<(), RestImageError> {
        if self.keep.is_zero() {
            return Ok(());
        }
        let now = now_ms();
        let floor = catalog.compacted_revision();
        let mut held = self.held();
        let new = held.rows.len();
        for of_one in changes.chunk_by(|a, b| a.revision == b.revision) {
            held.rows.push_back((of_one[0].revision, now));
        }
        let oldest = now.saturating_sub(millis(self.keep));
        let gone = held
            .rows
            .iter()
            .take_while(|(revision, at)| *revision <= floor || *at < oldest)
            .count();
        for (n, (revision, _)) in held
            .rows
            .drain(..gone)
            .collect::<Vec<_>>()
            .iter()
            .enumerate()
        {
            if n < new {
                batch.remove(&self.rows, &revision.get().to_be_bytes()[..]);
            }
            held.from = *revision;
        }
        for of_one in changes.chunk_by(|a, b| a.revision == b.revision) {
            let revision = of_one[0].revision;
            if revision <= held.from {
                continue;
            }
            let changes: Vec<_> = of_one
                .iter()
                .map(|change| sealed(sealer, change))
                .collect::<Result<_, _>>()?;
            let row = serde_json::to_vec(&Written {
                at_ms: now,
                changes: &changes,
            })?;
            batch.insert(&self.rows, &revision.get().to_be_bytes()[..], row);
        }
        self.say(batch, held.from, catalog)?;
        Ok(())
    }

    /// The records are made anew: what led to them is not known.
    pub(crate) fn begin_again(
        &self,
        batch: &mut fjall::Batch,
        catalog: &ResourceCatalog,
    ) -> Result<(), Unusable> {
        for key in self.rows.keys() {
            let key = key?;
            if key.as_ref() != WHOLE {
                batch.remove(&self.rows, key);
            }
        }
        if self.keep.is_zero() {
            return Ok(());
        }
        let head = catalog.revision();
        self.say(batch, head, catalog)?;
        *self.held() = Held {
            from: head,
            rows: VecDeque::new(),
        };
        Ok(())
    }
}
