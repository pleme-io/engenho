//! Copies of the store, taken now and then to a place outside the system, and
//! the way back from the newest of them.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use engenho_controllers::{
    Controller, ControllerError, DeclaresReads, Reads, ReconcileOutcome, ReconcileReport,
    ReconcileResult,
};
use engenho_store::copies::{CopyFailed, Directory, come_back, copies, holds_nothing, thin};
use engenho_store::{RaftNodeId, StoreError, StoreMesh};

use crate::boot_config::BootConfig;
use crate::runtime::{STORE_DIR, store_options};
use crate::sealed_keys::{self, Holders};

/// Where copies of the store go, and how many.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Copies {
    pub(crate) to: PathBuf,
    pub(crate) every: Duration,
    pub(crate) keep: usize,
    pub(crate) piece_bytes: usize,
    /// Whether a machine that would begin a new system goes on from the newest.
    pub(crate) comes_back: bool,
    /// Who may open this machine's keys, which are kept beside the copies.
    /// Nobody: they are not.
    pub(crate) keys_sealed_to: Holders,
    /// The file with the key that opens them, on a machine that comes back.
    pub(crate) keys_opened_with: Option<PathBuf>,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

pub(crate) struct Copying {
    store: Arc<StoreMesh>,
    copies: Option<Copies>,
    data_dir: PathBuf,
    /// When the newest copy was taken. Zero: not known yet.
    last_ms: AtomicU64,
}

impl Copying {
    pub(crate) fn new(store: Arc<StoreMesh>, copies: Option<Copies>, data_dir: PathBuf) -> Self {
        if copies
            .as_ref()
            .is_some_and(|copies| copies.keys_sealed_to.is_empty())
        {
            tracing::warn!(
                "the store is copied and the keys of this machine are not: a copy's Secrets open here alone (runtime.store_keys_sealed_to)"
            );
        }
        Self {
            store,
            copies,
            data_dir,
            last_ms: AtomicU64::new(0),
        }
    }

    fn is_due(&self, every: Duration, now: u64) -> bool {
        let every = u64::try_from(every.as_millis()).unwrap_or(u64::MAX);
        now.saturating_sub(self.last_ms.load(Ordering::Relaxed)) >= every
    }

    async fn copy(&self) -> Result<(), CopyFailed> {
        let Some(to) = &self.copies else {
            return Ok(());
        };
        let now = now_ms();
        if !self.is_due(to.every, now) {
            return Ok(());
        }
        let place = Directory(to.to.clone());
        if let Some(newest) = copies(&place).await?.last() {
            self.last_ms.store(newest.holds.at_ms, Ordering::Relaxed);
            if !self.is_due(to.every, now) {
                return Ok(());
            }
        }
        // First, so no copy lies there without the keys it needs.
        let keys = self.keep_keys(to, &place, now).await;
        let taken = self.store.copy_to(&place, now, to.piece_bytes).await?;
        self.last_ms.store(now, Ordering::Relaxed);
        let gone = thin(&place, to.keep).await?;
        tracing::info!(copy = %taken.name, objects = taken.holds.objects, gone, "copied the store");
        Ok(keys?)
    }

    async fn keep_keys(&self, to: &Copies, place: &Directory, now: u64) -> std::io::Result<()> {
        let holders = &to.keys_sealed_to;
        if !holders.is_empty() && sealed_keys::keep(place, &self.data_dir, holders, now).await? {
            let who: Vec<&str> = holders.values().map(String::as_str).collect();
            tracing::info!(who = %who.join(", "), "the keys of this machine lie beside the copies, sealed to these");
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Controller for Copying {
    fn name(&self) -> &'static str {
        "store-copy"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        self.copy()
            .await
            .map_err(|e| ControllerError::Internal(e.to_string()))?;
        Ok(ReconcileOutcome::new(
            ReconcileReport::default(),
            ReconcileResult::Done,
        ))
    }
}

impl DeclaresReads for Copying {
    fn reads(&self) -> Reads {
        Reads::nothing()
    }
}

/// Before a machine begins a new system: when it holds no store and there is a
/// copy of one, it goes on from the newest.
pub(crate) async fn go_on_from_a_copy(
    boot: &BootConfig,
    me: RaftNodeId,
    at: &str,
) -> Result<(), CopyFailed> {
    let store = boot.data_dir.join(STORE_DIR);
    if !holds_nothing(&store) {
        return Ok(());
    }
    let newest = match boot.copies.as_ref().filter(|copies| copies.comes_back) {
        Some(from) => {
            let place = Directory(from.to.clone());
            let copy = copies(&place).await?.pop();
            if let (Some(_), Some(with)) = (&copy, &from.keys_opened_with) {
                let lacked = sealed_keys::take_back(&place, &boot.data_dir, with).await?;
                if lacked > 0 {
                    tracing::warn!(
                        lacked,
                        "this machine took back the keys that lay beside the copies"
                    );
                }
            }
            copy.map(|copy| (place, copy))
        }
        None => None,
    };
    let Some((place, copy)) = newest else {
        return if store.exists() {
            Err(half_made(&store))
        } else {
            Ok(())
        };
    };
    let me = (me, at.to_owned());
    let from = come_back(&store, store_options(boot), &place, &copy, me).await?;
    tracing::warn!(copy = %copy.name, taken_at_ms = copy.holds.at_ms, objects = copy.holds.objects,
        goes_on_at = %from, "this machine held no store; it goes on from a copy, and what came after the copy is lost");
    Ok(())
}

fn half_made(store: &Path) -> CopyFailed {
    CopyFailed::Store(StoreError::Fatal(format!(
        "{} was being made from a copy and that did not end; give the place of the copies back",
        store.display()
    )))
}
