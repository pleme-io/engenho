use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use engenho_types::written::LightClass;
use openraft::Raft;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::command::{LoggedCommand, ResourceCommand};
use crate::format::{Format, Readers};
use crate::lease::Lease;
use crate::mesh::{Registration, StoreBackend};
use crate::network::{ForwardRefused, Forwarded, TellFailed};
use crate::state::{Heard, News, Road};
use crate::type_config::{ApplyResult, RaftNodeId, TypeConfig};

const TELLER_TICK: Duration = Duration::from_secs(1);
const TELL_WITHIN: Duration = Duration::from_secs(5);
const NOT_YET_PAUSE: Duration = Duration::from_millis(20);
const LIVE_FOR: Duration = Duration::from_secs(2);
const WAIT_FOR_NEWS: Duration = Duration::from_millis(50);
const RAISES: usize = 8;

#[derive(Debug)]
pub(crate) struct NewsGate {
    through: watch::Sender<u64>,
    last: std::sync::Mutex<Option<Instant>>,
}

impl Default for NewsGate {
    fn default() -> Self {
        Self {
            through: watch::channel(0).0,
            last: std::sync::Mutex::new(None),
        }
    }
}

impl NewsGate {
    fn last(&self) -> std::sync::MutexGuard<'_, Option<Instant>> {
        self.last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn heard(&self, through: u64) {
        *self.last() = Some(Instant::now());
        self.through.send_modify(|at| *at = (*at).max(through));
    }

    fn deaf(&self) {
        *self.last() = None;
    }

    pub(crate) async fn before(&self, index: u64) {
        if self.last().is_none_or(|at| at.elapsed() > LIVE_FOR) {
            return;
        }
        let mut through = self.through.subscribe();
        let heard = tokio::time::timeout(WAIT_FOR_NEWS, through.wait_for(|at| *at >= index)).await;
        if heard.is_err() {
            self.deaf();
        }
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.through.subscribe()
    }
}

#[derive(Debug)]
pub(crate) struct LightRoad {
    lease: Arc<Lease>,
    readers: Arc<Readers>,
    room: AtomicU64,
    always_kept: std::sync::OnceLock<BTreeSet<LightClass>>,
    raising: tokio::sync::Mutex<()>,
    /// Every write goes in under this. The lead is handed over with none on its
    /// way: what the heir does not have yet would keep it from being chosen.
    open: tokio::sync::RwLock<()>,
    told: watch::Sender<u64>,
}

impl LightRoad {
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn bend_clock(&self, ahead: Duration, percent: u32) {
        self.lease.bend_clock(ahead, percent);
    }

    pub(crate) fn under(lease: Arc<Lease>, readers: Arc<Readers>) -> Self {
        Self {
            lease,
            readers,
            room: AtomicU64::new(0),
            always_kept: std::sync::OnceLock::new(),
            raising: tokio::sync::Mutex::new(()),
            open: tokio::sync::RwLock::new(()),
            told: watch::Sender::default(),
        }
    }

    /// Wait until writes are taken, and keep them so.
    pub(crate) async fn open(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.open.read().await
    }

    /// Wait until every write on its way has ended, and take no more.
    pub(crate) async fn closed(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> {
        self.open.write().await
    }

    pub(crate) fn set_room(&self, room: u64) {
        self.room.store(room, Ordering::Relaxed);
    }

    pub(crate) fn keep_always(&self, classes: BTreeSet<LightClass>) {
        let set = self.always_kept.set(classes);
        debug_assert!(set.is_ok(), "said once, before the first write");
    }

    fn room(&self) -> u64 {
        self.room.load(Ordering::Relaxed)
    }

    pub(crate) async fn take(
        &self,
        raft: &Raft<TypeConfig>,
        store: &StoreBackend,
        me: RaftNodeId,
        mut command: LoggedCommand,
    ) -> Result<LoggedCommand, Forwarded> {
        if !command.command().may_be_told() {
            return Ok(command);
        }
        if self.room() == 0 || self.readers.all_read(raft, store).await < Format::LIGHT {
            if store.read(crate::state::ResourceCatalog::room).await > 0 {
                self.settle(raft, store, me).await.map_err(Err)?;
            }
            return Ok(command);
        }
        for _ in 0..RAISES {
            let term = self.settle(raft, store, me).await.map_err(Err)?;
            let leads_alone = || self.lease.held_by(me, &raft.metrics().borrow());
            let every_class = BTreeSet::from(LightClass::ALL);
            let always_kept = if leads_alone() {
                self.always_kept.get_or_init(BTreeSet::new)
            } else {
                &every_class
            };
            match store.choose_road(command, term, always_kept).await {
                Road::Kept(command) => return Ok(command),
                Road::Light(result) => {
                    self.told.send_modify(|n| *n += 1);
                    return Err(if leads_alone() {
                        Ok(result)
                    } else {
                        Err(ForwardRefused::Failed(
                            "no quorum answers this leader any more".into(),
                        ))
                    });
                }
                Road::NoNumber(back) => command = back,
            }
            self.raise(raft, store, me, term).await.map_err(Err)?;
        }
        Err(Err(ForwardRefused::Failed(
            "every number under the ceiling was given before this write had one".into(),
        )))
    }

    async fn settle(
        &self,
        raft: &Raft<TypeConfig>,
        store: &StoreBackend,
        me: RaftNodeId,
    ) -> Result<u64, ForwardRefused> {
        let term = led_term(raft, me)?;
        let room = self.room();
        if store.read(|c| c.numbered_in(term, room)).await {
            return Ok(term);
        }
        let _one = self.raising.lock().await;
        if !store.read(|c| c.numbered_in(term, room)).await {
            raise_to(raft, me, room).await?;
        }
        Ok(term)
    }

    async fn raise(
        &self,
        raft: &Raft<TypeConfig>,
        store: &StoreBackend,
        me: RaftNodeId,
        term: u64,
    ) -> Result<(), ForwardRefused> {
        let _one = self.raising.lock().await;
        if store.read(|c| c.has_light_number(term)).await {
            return Ok(());
        }
        raise_to(raft, me, self.room()).await
    }
}

fn led_term(raft: &Raft<TypeConfig>, me: RaftNodeId) -> Result<u64, ForwardRefused> {
    let metrics = raft.metrics();
    let metrics = metrics.borrow();
    if metrics.current_leader == Some(me) {
        Ok(metrics.current_term)
    } else {
        Err(ForwardRefused::NotLeader {
            at: me,
            leader: metrics.current_leader,
        })
    }
}

async fn raise_to(
    raft: &Raft<TypeConfig>,
    me: RaftNodeId,
    room: u64,
) -> Result<(), ForwardRefused> {
    // Whoever reads light entries reads this one, whatever newer rules it knows.
    let ceiling = LoggedCommand::proposed(ResourceCommand::Ceiling { room })
        .no_newer_than(Format::LIGHT.rules());
    raft.client_write(ceiling)
        .await
        .map(|_| ())
        .map_err(|e| match e.forward_to_leader() {
            Some(forward) => ForwardRefused::NotLeader {
                at: me,
                leader: forward.leader_id,
            },
            None => ForwardRefused::Failed(e.to_string()),
        })
}

pub(crate) async fn tell_the_rest(
    raft: Raft<TypeConfig>,
    store: StoreBackend,
    router: Arc<dyn Registration>,
    light: Arc<LightRoad>,
    me: RaftNodeId,
) {
    let mut telling: BTreeMap<RaftNodeId, (String, tokio::task::AbortHandle)> = BTreeMap::new();
    let mut tasks = JoinSet::new();
    let mut term_told = None;
    let mut metrics = raft.metrics();
    loop {
        metrics.borrow_and_update();
        while tasks.try_join_next().is_some() {}
        if led_term(&raft, me).is_ok()
            && light.readers.all_read(&raft, &store).await < Format::LIGHT
        {
            tokio::time::sleep(TELLER_TICK).await;
            continue;
        }
        let settled = match led_term(&raft, me) {
            Ok(_) => light.settle(&raft, &store, me).await.ok(),
            Err(_) => None,
        };
        if settled != term_told {
            tasks.abort_all();
            telling.clear();
            term_told = settled;
        }
        if settled.is_none() && led_term(&raft, me).is_ok() {
            tokio::time::sleep(NOT_YET_PAUSE).await;
            continue;
        }
        if let Some(term) = settled {
            store.news_gate().deaf();
            let members = members_but(&raft, me);
            telling.retain(|node, (addr, task)| {
                let stays = members.get(node) == Some(addr);
                if !stays {
                    task.abort();
                }
                stays
            });
            for (node, addr) in members {
                telling.entry(node).or_insert_with(|| {
                    let task = tasks.spawn(tell_one(
                        raft.clone(),
                        store.clone(),
                        Arc::clone(&router),
                        light.told.subscribe(),
                        term,
                        (node, addr.clone()),
                    ));
                    (addr, task)
                });
            }
        }
        tokio::select! {
            changed = metrics.wait_for(|m| {
                (m.current_leader == Some(me)).then_some(m.current_term) != term_told
            }) => if changed.is_err() { return },
            () = tokio::time::sleep(TELLER_TICK) => {}
        }
    }
}

pub(crate) fn members_but(raft: &Raft<TypeConfig>, me: RaftNodeId) -> BTreeMap<RaftNodeId, String> {
    raft.metrics()
        .borrow()
        .membership_config
        .membership()
        .nodes()
        .filter(|(id, _)| **id != me)
        .map(|(id, node)| (*id, node.addr.clone()))
        .collect()
}

async fn tell_one(
    raft: Raft<TypeConfig>,
    store: StoreBackend,
    router: Arc<dyn Registration>,
    mut told: watch::Receiver<u64>,
    term: u64,
    (peer, addr): (RaftNodeId, String),
) {
    let mut cursor = None;
    let mut patience = NOT_YET_PAUSE;
    let mut metrics = raft.metrics();
    loop {
        told.borrow_and_update();
        let applied = metrics.borrow_and_update().last_applied;
        let Some(news) = store.read(|c| c.news(cursor, term)).await else {
            return;
        };
        let upto = news.upto;
        let answer = tokio::time::timeout(TELL_WITHIN, router.tell(peer, addr.clone(), news)).await;
        if matches!(answer, Ok(Ok(_))) {
            patience = NOT_YET_PAUSE;
        }
        let pause = match answer {
            Ok(Ok(Heard::Taken)) => {
                cursor = Some(upto);
                None
            }
            Ok(Ok(Heard::TellAll)) => {
                cursor = None;
                Some(Duration::ZERO)
            }
            Ok(Ok(Heard::NotYet)) => Some(NOT_YET_PAUSE),
            Ok(Ok(Heard::Superseded)) => return,
            Ok(Err(TellFailed(reason))) => {
                tracing::debug!(peer, reason, "light news was not told");
                let pause = patience;
                patience = (patience * 2).min(TELLER_TICK);
                Some(pause)
            }
            Err(_) => Some(TELLER_TICK),
        };
        if let Some(pause) = pause {
            tokio::time::sleep(pause).await;
            continue;
        }
        tokio::select! {
            changed = told.changed() => if changed.is_err() { return },
            changed = metrics.wait_for(|m| m.last_applied != applied) => {
                if changed.is_err() { return }
            }
            () = tokio::time::sleep(TELLER_TICK) => {}
        }
    }
}

pub(crate) async fn listen(store: &StoreBackend, news: News) -> Heard {
    let through = news.through;
    let answer = store.hear(news).await;
    if answer == Heard::Taken {
        store.news_gate().heard(through);
    }
    answer
}

pub(crate) fn result_of(
    catalog: &crate::state::ResourceCatalog,
    term: u64,
    outcome: &crate::state::ApplyOutcome,
) -> ApplyResult {
    ApplyResult {
        applied_index: catalog.last_applied_index,
        applied_term: term,
        op: outcome.op,
        revision: catalog.revision().get(),
        patch_error: outcome.patch_error.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_member_that_waited_in_vain_waits_no_more_until_it_hears() {
        let gate = NewsGate::default();
        gate.heard(1);
        gate.before(1).await;
        assert!(gate.last().is_some(), "it heard what it waited for");
        gate.before(2).await;
        assert!(gate.last().is_none(), "every next entry would wait as long");
        gate.heard(2);
        assert!(gate.last().is_some());
    }
}
