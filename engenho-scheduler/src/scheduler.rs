//! The reconcile loop.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use engenho_controllers::condition::{ConditionStatus, DesiredCondition, upsert_condition};
use engenho_controllers::error::ErrorScope;
use engenho_controllers::event_recorder::{
    EventSink, NullEventSink, Reason as Told, record_pod_event,
};
use engenho_controllers::node_lease::{heard_lease, too_soon_to_tell};
use engenho_controllers::status::{StatusEdit, edit_status_cas};
use engenho_controllers::{
    BindOutcome, Binding, Controller, ControllerError, DEFAULT_SCHEDULER, PodSchedulingState,
    ReconcileOutcome, ReconcileReport, StatusEditOutcome, StoreCasEnv, bind_cas, mark_gated_cas,
    mark_unschedulable_cas,
};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{StoreMesh, resource::ResourceKey};
use serde_json::Value;
use tracing::{debug, info, warn};

use crate::affinity::Around;
use crate::error::SchedulerError;
use crate::filter::{Filtered, admit, filter};
use crate::fit::pod_requests;
use crate::ledger::{NodeLedger, holds_capacity, node_name_of};
use crate::observed::ObservedNode;
use crate::preemption::{self, PreemptionPlan};
use crate::scope::NamespaceScope;
use crate::strategy::SchedulingStrategy;

/// The scheduler.
pub struct Scheduler {
    store: Arc<StoreMesh>,
    strategy: Box<dyn SchedulingStrategy>,
    /// Which pods this scheduler places.
    scope: NamespaceScope,
    silence: std::time::Duration,
    preemption: engenho_config::Preemption,
    events: Arc<dyn EventSink>,
}

impl Scheduler {
    /// A scheduler over `store` placing pods from `namespace`, where `None`
    /// and `Some("")` both mean every namespace.
    ///
    /// Operator config goes through [`Scheduler::from_config`] instead, which
    /// reads every field of `SchedulerConfig`.
    #[must_use]
    pub fn new<S: SchedulingStrategy + 'static>(
        store: Arc<StoreMesh>,
        strategy: S,
        namespace: Option<String>,
    ) -> Self {
        Self::assemble(store, Box::new(strategy), NamespaceScope::from(namespace))
    }

    /// The one place a `Scheduler` is put together.
    pub(crate) fn assemble(
        store: Arc<StoreMesh>,
        strategy: Box<dyn SchedulingStrategy>,
        scope: NamespaceScope,
    ) -> Self {
        Self {
            store,
            strategy,
            scope,
            silence: engenho_controllers::node_lease::GRACE_PERIOD,
            preemption: engenho_config::Preemption::default(),
            events: Arc::new(NullEventSink),
        }
    }

    /// How long this member must have listened to one leader before a node
    /// with no fresh heartbeat stops taking pods.
    #[must_use]
    pub fn with_silence(mut self, silence: std::time::Duration) -> Self {
        self.silence = silence;
        self
    }

    /// What a pod that finds no room does to pods that matter less.
    #[must_use]
    pub fn with_preemption(mut self, preemption: engenho_config::Preemption) -> Self {
        self.preemption = preemption;
        self
    }

    /// Say on each pod where it went, or why nowhere.
    #[must_use]
    pub fn with_event_sink(mut self, events: Arc<dyn EventSink>) -> Self {
        self.events = events;
        self
    }

    async fn tell(&self, key: &ResourceKey, pod: &Value, reason: Told, says: String) {
        record_pod_event(
            self.events.as_ref(),
            key.namespace.as_deref().unwrap_or("default"),
            &key.name,
            pod.pointer("/metadata/uid").and_then(Value::as_str),
            reason,
            says,
            DEFAULT_SCHEDULER,
            &engenho_types::time::now_rfc3339_utc(),
        )
        .await;
    }

    /// End as few pods that matter less as make room for `pod`, on the node
    /// where that costs least. The node it is to have; nothing when there is
    /// none, or when somebody already goes there for it.
    async fn make_room(
        &self,
        pod: (&ResourceKey, &Value),
        nodes: &[ObservedNode],
        all: &[(ResourceKey, Value)],
        around: &Around<'_>,
    ) -> Result<Option<String>, SchedulerError> {
        let (key, pod) = pod;
        if self.preemption == engenho_config::Preemption::Never || !preemption::may_preempt(pod) {
            return Ok(None);
        }
        let mine = preemption::priority_of(pod);
        let on = |node: &str| {
            let holds = |held: &&(ResourceKey, Value)| {
                held.1.pointer("/spec/nodeName").and_then(Value::as_str) == Some(node)
                    && holds_capacity(&held.1).holds()
            };
            all.iter().filter(holds).map(|(_, held)| held).collect()
        };
        let given = pod
            .pointer("/status/nominatedNodeName")
            .and_then(Value::as_str);
        if let Some(given) = given {
            let there: Vec<&Value> = on(given);
            let goes = |held: &&Value| {
                preemption::is_preemption_exempt(held) && preemption::priority_of(held) < mine
            };
            if there.iter().any(goes) {
                return Ok(Some(given.to_owned()));
            }
        }
        let request = pod_requests(pod);
        let rules = around.rules(pod);
        let mut best: Option<(i64, usize, &str, Vec<&Value>)> = None;
        for node in nodes {
            let Some(name) = node.name() else { continue };
            let there: Vec<&Value> = on(name);
            let fits = |staying: &[&Value]| {
                let ledger = NodeLedger::seed([node.value()], staying.iter().copied());
                admit(pod, &request, node, &ledger, &rules).is_ok()
            };
            let PreemptionPlan::Evict(gone) = preemption::plan(pod, &there, fits) else {
                continue;
            };
            let highest = gone.iter().map(|p| preemption::priority_of(p)).max();
            let cost = (highest.unwrap_or(i64::MIN), gone.len());
            if best.as_ref().is_none_or(|(p, n, ..)| cost < (*p, *n)) {
                best = Some((cost.0, cost.1, name, gone));
            }
        }
        let Some((.., node, gone)) = best else {
            return Ok(None);
        };
        for victim in gone {
            let named = |(_, held): &&(ResourceKey, Value)| std::ptr::eq(held, victim);
            let Some((victim, _)) = all.iter().find(named) else {
                continue;
            };
            info!(pod = %key.label(), victim = %victim.label(), node, "making room");
            let ended = of_one_pod(victim, self.end(victim).await)?;
            if ended.is_none() {
                return Ok(None);
            }
        }
        Ok(Some(node.to_owned()))
    }

    /// Say of a pod why it goes, and delete it with the time it asks for.
    async fn end(&self, victim: &ResourceKey) -> Result<(), ControllerError> {
        let env = StoreCasEnv::new(&self.store, Reason::Scheduler);
        let now = engenho_types::time::now_rfc3339_utc();
        let says = DesiredCondition {
            condition_type: "DisruptionTarget",
            status: ConditionStatus::True,
            reason: "PreemptionByScheduler",
            message: format!(
                "{DEFAULT_SCHEDULER}: preempting to accommodate a higher priority pod"
            ),
        };
        edit_status_cas(&env, victim, |live| {
            let fields = upsert_condition(live, &says, &now)?.into_status_fields();
            Ok(fields.map_or(StatusEdit::Current, StatusEdit::Write))
        })
        .await?;
        let delete = ResourceCommand::delete(victim.clone(), Reason::Scheduler);
        self.store.propose(delete).await?;
        Ok(())
    }

    /// The store this scheduler reads and writes.
    pub(crate) fn store(&self) -> &Arc<StoreMesh> {
        &self.store
    }

    /// Which pods this scheduler places.
    #[must_use]
    pub fn scope(&self) -> &NamespaceScope {
        &self.scope
    }

    /// One reconcile tick.
    ///
    /// 1. List all Pods (matching namespace filter) + all Nodes, and
    ///    derive each Node's `Ready` from its Lease ([`Self::observe`]).
    /// 2. Open a [`NodeLedger`]: each Node's allocatable minus the
    ///    effective requests of every pod bound there that still holds
    ///    capacity.
    /// 3. For each pending Pod (empty/missing `spec.nodeName`), run the
    ///    Filter stage ([`filter`]): every [`crate::FilterPlugin`] against
    ///    every observed node. Then, by its outcome:
    ///    - **Feasible**: the strategy picks one node from the non-empty
    ///      feasible set; patch `spec.nodeName` and debit the ledger, so a
    ///      later Pod in the SAME tick cannot overcommit that node.
    ///    - **Infeasible**: leave the Pod unbound and give it a
    ///      `PodScheduled=False / reason=Unschedulable` condition whose
    ///      message says how many nodes each plugin excluded. Written only
    ///      when the Pod does not already carry that exact condition.
    ///    - **No nodes observed**: write nothing. There is no reason to
    ///      report, only an absence of nodes.
    ///
    /// The Filter stage runs in FRONT of the strategy — upstream
    /// kube-scheduler's `Filter → Score` split. The strategy is never handed a
    /// node a plugin rejected, nor an empty set.
    ///
    /// # Errors
    ///
    /// Returns [`SchedulerError::Store`] if the store list/patch fails.
    pub async fn tick(&self) -> Result<TickReport, SchedulerError> {
        let pods = self
            .store
            .list("", "v1", "Pod", self.scope.list_filter())
            .await;
        let nodes = self.store.list("", "v1", "Node", None).await;

        let mut report = TickReport::default();
        report.pods_examined = pods.len();
        report.nodes_available = nodes.len();

        let node_values: Vec<Value> = nodes.into_iter().map(|(_, v)| v).collect();

        // Open the books over EVERY pod (cluster-wide, not just the
        // namespace-scoped pending set): a pod bound in another namespace
        // still occupies its node.
        let all_pods = self.store.list("", "v1", "Pod", None).await;
        let mut ledger = NodeLedger::seed(&node_values, all_pods.iter().map(|(_, v)| v));

        let observed = self.observe(node_values).await;

        let namespaces = self.store.list("", "v1", "Namespace", None).await;
        let mut around = Around::of(
            observed.iter().map(ObservedNode::value),
            all_pods.iter().map(|(_, pod)| pod),
            namespaces.iter().map(|(_, namespace)| namespace),
        );
        let env = StoreCasEnv::new(&self.store, Reason::Scheduler);
        let now = engenho_types::time::now_rfc3339_utc();

        // Who matters most is placed first, and of those who was here first.
        let mut pods = pods;
        pods.sort_by_key(|(key, pod)| {
            let since = pod.pointer("/metadata/creationTimestamp");
            let since = since.and_then(Value::as_str).unwrap_or_default().to_owned();
            let priority = std::cmp::Reverse(preemption::priority_of(pod));
            (priority, since, key.name.clone())
        });
        for (pod_key, pod_value) in &pods {
            let pod = match PodSchedulingState::of(pod_key, pod_value, DEFAULT_SCHEDULER) {
                PodSchedulingState::Schedulable(pod) => pod,
                PodSchedulingState::Gated => {
                    report.pending_pods += 1;
                    report.unschedulable += 1;
                    let marked = mark_gated_cas(&env, pod_key, DEFAULT_SCHEDULER, &now).await;
                    let marked =
                        of_one_pod(pod_key, marked)?.is_some_and(StatusEditOutcome::changed);
                    report.unschedulable_written += usize::from(marked);
                    continue;
                }
                PodSchedulingState::NoRevision => {
                    report.pending_pods += 1;
                    report.moved += 1;
                    continue;
                }
                PodSchedulingState::Bound
                | PodSchedulingState::Terminating
                | PodSchedulingState::OtherScheduler => continue,
            };
            report.pending_pods += 1;

            let req = pod_requests(pod_value);
            let node_name = match filter(pod_value, &req, &observed, &ledger, &around) {
                Filtered::Feasible(feasible) => self.strategy.pick(pod_value, &feasible).await,
                Filtered::Infeasible(diagnosis) => {
                    report.unschedulable += 1;
                    let why = diagnosis.to_string();
                    let marked =
                        mark_unschedulable_cas(&env, &pod, DEFAULT_SCHEDULER, why, &now).await;
                    let room = self.make_room((pod_key, pod_value), &observed, &all_pods, &around);
                    if let Some(node) = room.await? {
                        // Its room is its own: nobody who matters less gets it.
                        ledger.place(&node, pod_value);
                        around.place(pod_value, &node);
                        let told = edit_status_cas(&env, pod_key, |live| {
                            Ok(match live.pointer("/status/nominatedNodeName") {
                                Some(held) if held == node.as_str() => StatusEdit::Current,
                                _ => StatusEdit::Write(serde_json::Map::from_iter([(
                                    "nominatedNodeName".to_owned(),
                                    Value::from(node.clone()),
                                )])),
                            })
                        });
                        of_one_pod(pod_key, told.await)?;
                    }
                    if of_one_pod(pod_key, marked)?.is_some_and(StatusEditOutcome::changed) {
                        report.unschedulable_written += 1;
                        let why = diagnosis.to_string();
                        self.tell(pod_key, pod_value, Told::FailedScheduling, why)
                            .await;
                        warn!(
                            pod = %pod_key.label(),
                            %diagnosis,
                            "no node passes every filter; staying Pending"
                        );
                    }
                    continue;
                }
                Filtered::NoNodesObserved => {
                    report.no_nodes_observed += 1;
                    debug!(
                        pod = %pod_key.label(),
                        "no Node observed; pod stays Pending, nothing written"
                    );
                    continue;
                }
            };
            debug!(
                pod = %pod_key.label(),
                node = %node_name,
                strategy = self.strategy.name(),
                "binding pod"
            );
            let bound = bind_cas(&env, pod, node_name).await;
            match of_one_pod(pod_key, bound)? {
                Some(BindOutcome::Bound(binding)) => {
                    // A later pod in this same tick finds what this one took.
                    ledger.place(binding.node_name(), pod_value);
                    let says = format!(
                        "Successfully assigned {}/{} to {}",
                        pod_key.namespace.as_deref().unwrap_or("default"),
                        pod_key.name,
                        binding.node_name()
                    );
                    self.tell(pod_key, pod_value, Told::Scheduled, says).await;
                    around.place(pod_value, binding.node_name());
                    report.bound.push(binding);
                }
                other => {
                    report.moved += 1;
                    debug!(pod = %pod_key.label(), ?other, "not bound; the pod moved since it was read");
                }
            }
        }
        if !report.bound.is_empty() || report.pending_pods > 0 {
            info!(
                bound = report.bound.len(),
                pending = report.pending_pods,
                unschedulable = report.unschedulable,
                no_nodes_observed = report.no_nodes_observed,
                "scheduler tick done"
            );
        }
        Ok(report)
    }

    /// Derive each Node's `Ready` condition from its Lease.
    ///
    /// This is the apiserver's Node read path, run by the scheduler: the
    /// Lease is read by [`heard_lease`] straight from the store and handed to
    /// the one projection
    /// ([`engenho_controllers::node_lease::project_ready_condition`], through
    /// [`ObservedNode::project`]). The scheduler therefore places pods by the
    /// same `Ready` that `kubectl get node` shows, never by the condition
    /// storage happens to hold.
    ///
    /// One `now` for the whole tick, so every node is judged at one instant.
    /// A node with no name has no Lease to look up and reads `Unknown`.
    async fn observe(&self, nodes: Vec<Value>) -> Vec<ObservedNode> {
        let now = engenho_types::time::now_rfc3339_utc();
        let mut observed = Vec::with_capacity(nodes.len());
        for node in nodes {
            let lease = match node_name_of(&node) {
                Some(name) => heard_lease(&self.store, name).await,
                None => None,
            };
            let listened = self.store.listened_for();
            observed.push(
                if too_soon_to_tell(&node, lease.as_ref(), listened, self.silence) {
                    ObservedNode::as_stored(node)
                } else {
                    ObservedNode::project(node, lease.as_ref(), &now)
                },
            );
        }
        observed
    }

    /// Strategy in use (for telemetry / introspection).
    #[must_use]
    pub fn strategy_name(&self) -> &'static str {
        self.strategy.name()
    }
}

/// What was done to one pod, `None` when that failed for a reason of its own:
/// the others are still placed.
fn of_one_pod<T>(
    pod: &ResourceKey,
    done: Result<T, ControllerError>,
) -> Result<Option<T>, SchedulerError> {
    match done {
        Ok(done) => Ok(Some(done)),
        Err(e) if e.scope() == ErrorScope::Item => {
            warn!(pod = %pod.label(), error = %e, "the pod could not be written; it waits");
            Ok(None)
        }
        Err(ControllerError::Store(e)) => Err(SchedulerError::Store(e)),
        Err(e) => Err(SchedulerError::Internal(e.to_string())),
    }
}

/// Third-site extraction: Scheduler is the FIRST `Controller`
/// site (R8); ReplicaSet/Deployment/Endpoints/GC are sites 2-5
/// in engenho-controllers (R9 onward). This impl unifies them
/// under one trait so a [`engenho_controllers::ControllerRuntime`]
/// or [`engenho_controllers::WatchDriver`] can host the Scheduler
/// alongside the other controllers — same trait, same runtime,
/// same event-driven wake.
#[async_trait]
impl Controller for Scheduler {
    fn name(&self) -> &'static str {
        "scheduler"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let report = Scheduler::tick(self).await.map_err(|e| match e {
            SchedulerError::Store(s) => ControllerError::Store(s),
            SchedulerError::NoSchedulableNodes => {
                ControllerError::Internal("no schedulable nodes".into())
            }
            SchedulerError::InvalidPodMetadata => {
                ControllerError::InvalidResource("invalid pod metadata".into())
            }
            SchedulerError::UnsupportedStrategy { requested } => {
                ControllerError::Internal(format!("unsupported scheduling strategy: {requested:?}"))
            }
            e @ SchedulerError::ZeroTickInterval => ControllerError::Internal(e.to_string()),
            SchedulerError::Internal(s) => ControllerError::Internal(s),
        })?;
        Ok(report.controller_report().into())
    }
}

/// Result of one [`Scheduler::tick`].
#[derive(Default, Debug)]
pub struct TickReport {
    pub pods_examined: usize,
    pub nodes_available: usize,
    pub pending_pods: usize,
    /// Pending pods no observed node admitted: every node was rejected by
    /// some [`crate::FilterPlugin`]. Each carries a `PodScheduled=False /
    /// reason=Unschedulable` condition naming the rejections.
    pub unschedulable: usize,
    /// Of [`Self::unschedulable`], the pods whose condition was written this
    /// tick. The rest already carried the identical condition.
    pub unschedulable_written: usize,
    /// Pending pods left untouched because the scheduler observed no Node
    /// at all. Nothing is written for them.
    pub no_nodes_observed: usize,
    /// Pending pods that moved between being read and being written.
    pub moved: usize,
    pub bound: Vec<Binding>,
}

impl TickReport {
    /// Pending pods this tick neither bound nor wrote a condition for.
    #[must_use]
    pub fn left_untouched(&self) -> usize {
        self.unschedulable
            .saturating_sub(self.unschedulable_written)
            .saturating_add(self.no_nodes_observed)
            .saturating_add(self.moved)
    }

    /// This tick as the controller runtime counts it.
    ///
    /// Binds and Unschedulable-condition writes both mutate a Pod, so both
    /// are changes. A pending pod the tick neither bound nor wrote for is a
    /// skip. The note is carried only when something was pending.
    ///
    /// ★ Only the counts the scheduler keeps are named. Every other field
    /// of [`ReconcileReport`] comes from its `Default`, so a field the
    /// controllers crate adds lands here at its default instead of breaking
    /// this crate's build, and the scheduler never reports a count it does
    /// not keep. Tier-honest: `..Default::default()` makes a new field
    /// COMPILE; that it stays at its default here is a test
    /// (`controller_report_names_only_the_counts_the_scheduler_keeps`), not
    /// a type.
    #[must_use]
    #[allow(
        clippy::needless_update,
        reason = "every field is named today; the update is what lets engenho-controllers add one without editing this crate"
    )]
    pub fn controller_report(&self) -> ReconcileReport {
        ReconcileReport {
            objects_examined: self.pods_examined,
            objects_changed: self.bound.len() + self.unschedulable_written,
            objects_skipped: self.left_untouched(),
            note: (self.pending_pods > 0).then(|| self.to_string()),
            ..Default::default()
        }
    }
}

impl fmt::Display for TickReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} pending → {} bound, {} unschedulable ({} written), {} with no node observed, {} moved",
            self.pending_pods,
            self.bound.len(),
            self.unschedulable,
            self.unschedulable_written,
            self.no_nodes_observed,
            self.moved
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engenho_store::command::ResourceOp;
    use serde_json::json;

    // ── I31: the controller report names only the counts the scheduler keeps ──

    fn binding(i: usize) -> Binding {
        let key = ResourceKey::namespaced("", "v1", "Pod", "default", i.to_string());
        let read = json!({ "metadata": { "resourceVersion": "1" } });
        let PodSchedulingState::Schedulable(pod) =
            PodSchedulingState::of(&key, &read, DEFAULT_SCHEDULER)
        else {
            panic!("an unbound pod of ours");
        };
        match BindOutcome::of(ResourceOp::Patched, pod, "node-1".into()) {
            BindOutcome::Bound(binding) => binding,
            other => panic!("{other:?}"),
        }
    }

    /// A tick with `pending` pending pods: `bound` bound, `unschedulable`
    /// admitted by no node (of which `written` got a fresh condition), and
    /// `no_nodes` left because no Node was observed at all.
    fn tick_of(
        pending: usize,
        bound: usize,
        unschedulable: usize,
        written: usize,
        no_nodes: usize,
    ) -> TickReport {
        TickReport {
            pods_examined: pending + 2,
            nodes_available: 3,
            pending_pods: pending,
            unschedulable,
            unschedulable_written: written,
            no_nodes_observed: no_nodes,
            moved: 0,
            bound: (0..bound).map(binding).collect(),
        }
    }

    #[test]
    fn controller_report_counts_binds_and_condition_writes_as_changes() {
        // 6 pending: 2 bound, 3 unschedulable (1 written, 2 already
        // carrying it), 1 with no node observed.
        let report = tick_of(6, 2, 3, 1, 1).controller_report();
        assert_eq!(report.objects_examined, 8);
        assert_eq!(report.objects_changed, 3, "2 binds + 1 condition write");
        assert_eq!(
            report.objects_skipped, 3,
            "2 unschedulable already marked + 1 with no node observed"
        );
    }

    #[test]
    fn controller_report_carries_a_note_only_when_something_was_pending() {
        let busy = tick_of(1, 1, 0, 0, 0);
        assert_eq!(
            busy.controller_report().note.as_deref(),
            Some(busy.to_string().as_str())
        );
        assert_eq!(tick_of(0, 0, 0, 0, 0).controller_report().note, None);
    }

    /// Every field of the runtime's report other than the four the
    /// scheduler counts is at `ReconcileReport::default()`. When
    /// engenho-controllers adds a field, this crate still builds (the
    /// `..Default::default()` in `controller_report`) and this test is
    /// what says the scheduler did not invent a value for it. The whole
    /// value is compared through `Debug` because `ReconcileReport` has no
    /// `PartialEq`.
    #[test]
    #[allow(
        clippy::field_reassign_with_default,
        reason = "the point is which fields move off Default; naming them one by one says so"
    )]
    fn controller_report_names_only_the_counts_the_scheduler_keeps() {
        let tick = tick_of(4, 1, 2, 2, 1);
        let mut expected = ReconcileReport::default();
        expected.objects_examined = 6;
        // Counted the way every count is (T1.8): three landed writes.
        for _ in 0..3 {
            expected.record(engenho_controllers::Effect::answered(true));
        }
        expected.objects_skipped = 1;
        expected.note = Some(tick.to_string());
        assert_eq!(
            format!("{:?}", tick.controller_report()),
            format!("{expected:?}")
        );
    }
}
