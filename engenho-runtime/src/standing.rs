//! Whether this machine is still a member. One that was let go is told nothing
//! more, so it asks; then it stops every pod it has, writes that down beside
//! its key, and ends. That key joins nothing again.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::{
    Controller, ControllerError, DeclaresReads, Reads, ReconcileOutcome, ReconcileReport,
    ReconcileResult,
};
use engenho_store::StoreMesh;
use tokio::sync::watch;

use crate::boot_config::BootConfig;

const ASK_EVERY: Duration = Duration::from_secs(5);
const EMPTY_AGAIN_AFTER: Duration = Duration::from_secs(1);
const MARK: &str = "let-go";

/// Where it is written that the machine with this key was let go.
pub(crate) fn mark_beside(identity_key: &Path) -> PathBuf {
    identity_key.with_file_name(MARK)
}

pub(crate) struct Standing {
    store: Arc<StoreMesh>,
    kubelet: crate::runtime::KubeletSlot,
    mark: Option<PathBuf>,
    ended: Arc<watch::Sender<bool>>,
}

impl Standing {
    pub(crate) fn new(
        boot: &BootConfig,
        store: Arc<StoreMesh>,
        kubelet: crate::runtime::KubeletSlot,
        ended: Arc<watch::Sender<bool>>,
    ) -> Self {
        Self {
            store,
            kubelet,
            mark: boot
                .membership
                .shared()
                .map(|shared| mark_beside(&shared.identity_key)),
            ended,
        }
    }

    async fn look(&self, mark: &Path) -> ReconcileResult {
        if *self.ended.borrow() {
            return ReconcileResult::Done;
        }
        if !self.store.was_let_go().await {
            return ReconcileResult::Requeue(ASK_EVERY);
        }
        if !self.kubelet.load_full().empty_out().await {
            tracing::warn!("this machine was let go, and some of its pods still run");
            return ReconcileResult::Requeue(EMPTY_AGAIN_AFTER);
        }
        let member = self.store.node_id().to_string();
        if let Err(why) = crate::runtime::write_at_mode(mark, &member, 0o600) {
            tracing::warn!(mark = %mark.display(), error = %why, "that this machine left was not written down");
            return ReconcileResult::Requeue(EMPTY_AGAIN_AFTER);
        }
        tracing::warn!("this machine was let go; it runs nothing any more and ends");
        self.ended.send_replace(true);
        ReconcileResult::Done
    }
}

impl DeclaresReads for Standing {
    fn reads(&self) -> Reads {
        Reads::nothing()
    }
}

#[async_trait::async_trait]
impl Controller for Standing {
    fn name(&self) -> &'static str {
        "standing"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let next = match &self.mark {
            Some(mark) => self.look(mark).await,
            None => ReconcileResult::Done,
        };
        Ok(ReconcileOutcome::new(ReconcileReport::default(), next))
    }
}
