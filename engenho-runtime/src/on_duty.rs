//! A duty that one member has at a time, whichever that is.
//!
//! Any member takes a duty that nobody has, and keeps it until it leaves or the
//! leader has not heard it for a while. What it writes carries the number it
//! was given with ([`engenho_store::hold`]), so one that was replaced and does
//! not know it yet changes nothing.

use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::{
    Controller, ControllerError, ControllerType, DeclaresReads, Reads, ReconcileOutcome,
    ReconcileReport, ReconcileResult,
};
use engenho_store::hold::{Duty, Under, under};
use engenho_store::{Format, StoreMesh};

use crate::leader_only::STANDBY_POLL;

/// How duties are given in a system of several machines.
#[derive(Clone, Debug)]
pub(crate) struct Duties {
    /// What this machine is called.
    pub(crate) here: String,
    /// How long a member is silent before the leader takes its duties. Zero:
    /// the leader has them all.
    pub(crate) quiet: Duration,
}

pub(crate) struct OnDuty<C> {
    controller: C,
    store: Arc<StoreMesh>,
    duty: &'static str,
    duties: Duties,
}

enum Turn {
    Mine(Under),
    Stand(&'static str),
}

impl<C> OnDuty<C> {
    pub(crate) fn new(
        controller: C,
        store: Arc<StoreMesh>,
        duty: &'static str,
        duties: Duties,
    ) -> Self {
        Self {
            controller,
            store,
            duty,
            duties,
        }
    }

    async fn turn(&self) -> Result<Turn, ControllerError> {
        let Some(duty) = self.store.duty(self.duty).await else {
            return self.first().await;
        };
        let me = self.store.node_id();
        let leads = self.store.leads_in().is_some();
        let may = if self.duties.quiet.is_zero() {
            leads
        } else {
            crate::leaving::who_stays(&self.store).await.contains(&me)
        };
        if duty.holder == Some(me) {
            if may {
                return Ok(self.mine(duty.number));
            }
            self.store.give_duty(self.duty, Some(duty), None).await?;
            return Ok(Turn::Stand("this member gave the duty back"));
        }
        if may && self.is_free(&duty, leads).await {
            return self.take(Some(duty)).await;
        }
        Ok(Turn::Stand("another member has the duty"))
    }

    /// Nobody was ever given it. Until every member reads what a hold is, the
    /// leader has it, by its place alone.
    async fn first(&self) -> Result<Turn, ControllerError> {
        let Some(term) = self.store.leads_in() else {
            return Ok(Turn::Stand("the leader gives the duty first"));
        };
        let order = Under::Order(term);
        if self.store.all_read().await < Format::HOLDS {
            return Ok(Turn::Mine(order));
        }
        under(order, self.take(None)).await
    }

    async fn is_free(&self, duty: &Duty, leads: bool) -> bool {
        let Some(holder) = duty.holder else {
            return true;
        };
        let member = self.store.members().await;
        if !member.iter().any(|(id, ..)| *id == holder) {
            return true;
        }
        let silent = self.store.silent_for(holder);
        leads && (self.duties.quiet.is_zero() || silent.is_some_and(|s| s >= self.duties.quiet))
    }

    async fn take(&self, was: Option<Duty>) -> Result<Turn, ControllerError> {
        let here = Some(self.duties.here.as_str());
        if !self.store.give_duty(self.duty, was, here).await? {
            return Ok(Turn::Stand("another member was quicker"));
        }
        let number = was.map_or(0, |was| was.number) + 1;
        tracing::info!(duty = self.duty, number, "took a duty");
        Ok(self.mine(number))
    }

    fn mine(&self, number: u64) -> Turn {
        Turn::Mine(Under::Duty {
            duty: self.duty.into(),
            number,
        })
    }
}

#[async_trait::async_trait]
impl<C: Controller> Controller for OnDuty<C> {
    fn name(&self) -> &'static str {
        self.controller.name()
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        match self.turn().await? {
            Turn::Mine(hold) => under(hold, self.controller.tick()).await,
            Turn::Stand(why) => Ok(standing_by(why)),
        }
    }

    fn controller_type(&self) -> ControllerType {
        self.controller.controller_type()
    }
}

impl<C: DeclaresReads> DeclaresReads for OnDuty<C> {
    fn reads(&self) -> Reads {
        self.controller.reads()
    }
}

pub(crate) fn standing_by(why: &str) -> ReconcileOutcome {
    ReconcileOutcome::new(
        ReconcileReport {
            note: Some(["standing by: ", why].concat()),
            ..ReconcileReport::default()
        },
        ReconcileResult::Requeue(STANDBY_POLL),
    )
}

#[cfg(test)]
mod tests {
    use engenho_store::{Reason, ResourceCommand, ResourceKey, StoreError};
    use serde_json::json;

    use super::*;
    use crate::leader_only::tests::{BOUND, Counting, leader, three};

    const DUTY: &str = "counts";

    fn on(node: &Arc<StoreMesh>, quiet: Duration) -> (OnDuty<Counting>, Counting) {
        let counting = Counting::default();
        let duties = Duties {
            here: format!("m-{}", node.node_id()),
            quiet,
        };
        let duty = OnDuty::new(counting.clone(), node.clone(), DUTY, duties);
        (duty, counting)
    }

    async fn write(node: &StoreMesh, name: &str) -> Result<(), StoreError> {
        let key = ResourceKey::namespaced("", "v1", "ConfigMap", "default", name);
        let map = json!({"apiVersion": "v1", "kind": "ConfigMap"});
        let command = ResourceCommand::put(key, map, Reason::Controller);
        node.propose(command).await.map(drop)
    }

    #[tokio::test]
    async fn one_member_has_a_duty_and_another_takes_it_when_that_one_is_not_heard() {
        let mut nodes = three().await;
        let leads = leader(&nodes).await;
        let follows = nodes.iter().find(|n| n.node_id() != leads.node_id());
        let follows = follows.expect("three nodes").clone();
        let quiet = Duration::from_millis(1500);
        let (first, counted_first) = on(&leads, quiet);
        let (other, counted_other) = on(&follows, quiet);

        other.tick().await.unwrap();
        assert_eq!(counted_other.count(), 0, "the leader gives it first");
        first.tick().await.unwrap();
        assert_eq!(counted_first.count(), 1);
        other.tick().await.unwrap();
        assert_eq!(counted_other.count(), 0);

        let had = leads.duty(DUTY).await.unwrap();
        assert!(leads.give_duty(DUTY, Some(had), None).await.unwrap());
        follows
            .wait_for_revision(leads.current_revision().await, BOUND)
            .await;
        other.tick().await.unwrap();
        assert_eq!(counted_other.count(), 1, "anybody takes what is free");
        let has = follows.duty(DUTY).await.unwrap();
        assert_eq!((has.holder, has.number), (Some(follows.node_id()), 3));
        first.tick().await.unwrap();
        assert_eq!(counted_first.count(), 1, "it is heard");

        let old = Under::Duty {
            duty: DUTY.into(),
            number: has.number,
        };
        under(old.clone(), write(&follows, "while-it-has-it"))
            .await
            .unwrap();
        drop(other);
        nodes.retain(|node| node.node_id() != follows.node_id());
        let follows = Arc::try_unwrap(follows).ok().expect("nobody else has it");
        follows.terminate().await.unwrap();
        let deadline = tokio::time::Instant::now() + BOUND;
        while counted_first.count() == 1 {
            assert!(tokio::time::Instant::now() < deadline, "nobody took it");
            first.tick().await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let refused = under(old, write(&leads, "after")).await.unwrap_err();
        assert!(matches!(refused, StoreError::Unheld(_)), "{refused}");
    }

    #[tokio::test]
    async fn with_no_quiet_time_the_leader_has_every_duty() {
        let nodes = three().await;
        let leads = leader(&nodes).await;
        let follows = nodes.iter().find(|n| n.node_id() != leads.node_id());
        let follows = follows.expect("three nodes").clone();
        let (first, _) = on(&leads, Duration::ZERO);
        first.tick().await.unwrap();
        let had = leads.duty(DUTY).await;
        assert!(
            follows
                .wait_for_revision(leads.current_revision().await, BOUND)
                .await
        );
        assert!(follows.give_duty(DUTY, had, Some("m")).await.unwrap());
        let (other, counted) = on(&follows, Duration::ZERO);
        other.tick().await.unwrap();
        assert_eq!(counted.count(), 0, "it gives it back");
        assert_eq!(follows.duty(DUTY).await.unwrap().holder, None);
        first.tick().await.unwrap();
        assert_eq!(
            leads.duty(DUTY).await.unwrap().holder,
            Some(leads.node_id())
        );
    }

    #[tokio::test]
    async fn a_leader_writes_nothing_under_an_older_term() {
        let nodes = three().await;
        let leads = leader(&nodes).await;
        let term = leads.leads_in().unwrap();
        under(Under::Order(term), write(&leads, "now"))
            .await
            .unwrap();
        for stale in [term - 1, term + 1] {
            let refused = under(Under::Order(stale), write(&leads, "then")).await;
            assert!(matches!(refused, Err(StoreError::Unheld(_))), "{refused:?}");
        }
    }
}
