//! The reconcile loop.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use engenho_controllers::{
    BindOutcome, Binding, Controller, ControllerError, DEFAULT_SCHEDULER, DeclaresReads,
    PodSchedulingState, Reads, ReconcileOutcome, ReconcileReport, Refusal, Schedulable,
    StoreCasEnv, bind_cas,
    event_recorder::{EventSink, NullEventSink, Reason as EventReason, record_pod_event},
    gvk, mark_unschedulable_cas,
};
use engenho_store::{StoreMesh, command::Reason, resource::ResourceKey};
use engenho_substrate::rollout::{WouldReject, WouldRejectLedger};
use serde_json::Value;
use tracing::{debug, info, warn};

use crate::error::SchedulerError;
use crate::filter::{Filtered, filter};
use crate::fit::pod_requests;
use crate::ledger::NodeLedger;
use crate::observed::ObservedNode;
use crate::scope::NamespaceScope;
use crate::strategy::SchedulingStrategy;

/// The fallback hook for a scheduler's private would-reject ledger.
///
/// The daemon's ledger carries the apiserver's hook, which is also what
/// `/metrics` renders from; a scheduler hosted on its own has neither, so a
/// shadowed filter still says out loud what it let through rather than
/// counting into a ledger nobody reads.
fn warn_would_reject(event: &WouldReject<'_>) {
    warn!(
        gate = event.gate,
        reason = event.reason,
        subject = %event.subject,
        "a filter gate in shadow admitted a node it would have rejected"
    );
}

/// The scheduler.
pub struct Scheduler {
    store: Arc<StoreMesh>,
    strategy: Box<dyn SchedulingStrategy>,
    /// Which pods this scheduler places.
    scope: NamespaceScope,
    /// Where a shadowed [`crate::FilterPlugin`] gate records the node it
    /// admitted. One per process, so one `/metrics` scrape shows every
    /// gate: [`Scheduler::with_would_reject_ledger`] hands over the
    /// daemon's. Until it is handed over this is the scheduler's own, which
    /// counts and warns but is rendered by nothing.
    would_reject: Arc<WouldRejectLedger>,
    /// Where scheduling events go, so `kubectl describe pod` says why a
    /// pod is where it is — or why it is nowhere. Defaults to the null
    /// sink: a scheduler built without one records nothing rather than
    /// making every emit site check an `Option`.
    events: Arc<dyn EventSink>,
}

/// The `source.component` every event this scheduler records carries, and
/// the `spec.schedulerName` it answers to. One constant, so the name a pod
/// names and the name an event is attributed to cannot drift apart.
const COMPONENT: &str = DEFAULT_SCHEDULER;

impl Scheduler {
    /// A scheduler over `store` placing the pods `scope` names.
    ///
    /// `scope` is a [`NamespaceScope`], not an `Option<String>`: the caller
    /// resolves what an empty name means ONCE, at
    /// [`NamespaceScope::from_name`], where it reads as every namespace.
    /// The old spelling took the option and resolved it here, which left
    /// `Some(String::new())` writable at every call site — a scheduler
    /// filtered to the namespace named "", holding no pod, reporting a
    /// successful tick for placing nothing. There is no longer a way to
    /// spell it: `NamespaceScope::Only` can only hold a [`ScopedNamespace`],
    /// which is never empty.
    ///
    /// Operator config goes through [`Scheduler::from_config`] instead, which
    /// reads every field of `SchedulerConfig`.
    ///
    /// [`ScopedNamespace`]: crate::ScopedNamespace
    #[must_use]
    pub fn new<S: SchedulingStrategy + 'static>(
        store: Arc<StoreMesh>,
        strategy: S,
        scope: NamespaceScope,
    ) -> Self {
        Self::assemble(store, Box::new(strategy), scope)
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
            would_reject: Arc::new(WouldRejectLedger::new(warn_would_reject)),
            events: Arc::new(NullEventSink),
        }
    }

    /// Record scheduling events into `events` instead of dropping them.
    ///
    /// The runtime hands over the sink that writes into the store; a
    /// scheduler hosted on its own keeps the null sink.
    #[must_use]
    pub fn with_event_sink(mut self, events: Arc<dyn EventSink>) -> Self {
        self.events = events;
        self
    }

    /// Record shadowed filter refusals into `ledger` instead of this
    /// scheduler's private one.
    ///
    /// The daemon builds ONE [`WouldRejectLedger`] and gives it to every
    /// gate it hosts, because `engenho_would_reject_total{gate,reason}` is
    /// rendered from exactly one ledger: a gate counting anywhere else is a
    /// gate no scrape shows.
    #[must_use]
    pub fn with_would_reject_ledger(mut self, ledger: Arc<WouldRejectLedger>) -> Self {
        self.would_reject = ledger;
        self
    }

    /// The ledger this scheduler's filter gates record into.
    ///
    /// Public so a caller that handed one over can check it is the one in
    /// use (`Arc::ptr_eq`), rather than assume the builder call was made.
    #[must_use]
    pub fn would_reject(&self) -> &Arc<WouldRejectLedger> {
        &self.would_reject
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
    /// 3. Classify each Pod with [`PodSchedulingState::of`] — NOT by
    ///    `spec.nodeName` alone. `Bound` is nothing to do; `Terminating`,
    ///    `OtherScheduler` and `NoRevision` are pending pods this scheduler
    ///    does not place ([`TickReport::not_ours`]). Only a `Schedulable`
    ///    carries the token a bind needs, and it carries the revision the
    ///    pod was read at.
    /// 4. For each schedulable Pod, run the Filter stage ([`filter`]):
    ///    every [`crate::FilterPlugin`] against every observed node. Then,
    ///    by its outcome:
    ///    - **Feasible**: the strategy picks one node from the non-empty
    ///      feasible set, and [`bind_cas`] writes `spec.nodeName`
    ///      CONDITIONED on the revision the pod was classified at. The
    ///      ledger is debited, a `Scheduled` Event recorded and the
    ///      [`Binding`] reported only for a bind the store CONFIRMED — a
    ///      pod that moved between the list and the bind is refused, and a
    ///      refused bind spends no capacity.
    ///    - **Infeasible**: leave the Pod unbound and give it a
    ///      `PodScheduled=False / reason=Unschedulable` condition through
    ///      [`mark_unschedulable_cas`], which re-reads, sets the condition
    ///      BY TYPE (leaving every other condition in place) and writes at
    ///      the revision read. A pod already carrying the same reason is
    ///      left alone, so the scheduler does not wake itself on its own
    ///      write; the `FailedScheduling` Event is recorded only when the
    ///      condition actually changed.
    ///    - **No nodes observed**: write nothing. There is no reason to
    ///      report, only an absence of nodes.
    ///
    /// The Filter stage runs in FRONT of the strategy — upstream
    /// kube-scheduler's `Filter → Score` split. The strategy is never handed a
    /// node a plugin rejected, nor an empty set.
    ///
    /// # Errors
    ///
    /// [`SchedulerError::Store`] if the store list fails, and
    /// [`SchedulerError::Controller`] if a bind or a condition edit could
    /// not reach the store. A write the store REFUSED is not an error: it
    /// is an outcome this tick reads, counts and leaves for the next wake.
    pub async fn tick(&self) -> Result<TickReport, SchedulerError> {
        let pods = self
            .store
            .list("", "v1", "Pod", self.scope.list_filter())
            .await;
        let nodes = self.store.list("", "v1", "Node", None).await;

        let mut report = TickReport {
            pods_examined: pods.len(),
            nodes_available: nodes.len(),
            ..Default::default()
        };

        let node_values: Vec<Value> = nodes.into_iter().map(|(_, v)| v).collect();

        // Open the books over EVERY pod (cluster-wide, not just the
        // namespace-scoped pending set): a pod bound in another namespace
        // still occupies its node.
        let all_pods = self.store.list("", "v1", "Pod", None).await;
        let mut ledger = NodeLedger::seed(&node_values, all_pods.iter().map(|(_, v)| v));

        let observed = self.observe(node_values).await;

        // ONE write environment and ONE instant for the whole tick: every
        // write is made as the scheduler, and every condition this tick
        // stamps is stamped at one time rather than at the moment the loop
        // reached it — which is what lets a re-derived condition compare
        // equal to the one already stored instead of differing only in its
        // timestamp.
        let env = StoreCasEnv::new(&self.store, Reason::Scheduler);
        let now = engenho_types::time::now_micro_time_utc();

        for (pod_key, pod_value) in &pods {
            // Exhaustive with no wildcard: a new PodSchedulingState arm
            // does not compile until this loop says what it means here.
            let schedulable = match PodSchedulingState::of(pod_key, pod_value, COMPONENT) {
                PodSchedulingState::Bound => continue,
                state @ (PodSchedulingState::Terminating
                | PodSchedulingState::OtherScheduler
                | PodSchedulingState::NoRevision) => {
                    report.pending_pods += 1;
                    report.not_ours += 1;
                    debug!(
                        pod = %pod_key.label(),
                        ?state,
                        "pending, and not this scheduler's to place"
                    );
                    continue;
                }
                PodSchedulingState::Schedulable(schedulable) => schedulable,
            };
            report.pending_pods += 1;

            let req = pod_requests(pod_value);
            let node_name = match filter(pod_value, &req, &observed, &ledger, &self.would_reject) {
                Filtered::Feasible(feasible) => self.strategy.pick(pod_value, &feasible).await,
                Filtered::Infeasible(diagnosis) => {
                    report.unschedulable += 1;
                    warn!(
                        pod = %pod_key.label(),
                        %diagnosis,
                        "no node passes every filter; staying Pending"
                    );
                    if self
                        .refuse(&env, &schedulable, pod_key, diagnosis.to_string(), &now)
                        .await?
                    {
                        report.unschedulable_written += 1;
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

            match self.place(&env, schedulable, pod_key, node_name).await? {
                Some(binding) => {
                    // Charge the chosen node so a later pending pod in THIS
                    // SAME tick can't also "fit" capacity that is now spoken
                    // for (within-tick overcommit defense). Debited HERE,
                    // from a [`Binding`] the store confirmed: a bind that
                    // did not land placed nothing, so it spends nothing.
                    ledger.debit(binding.node_name(), &req);
                    report.bound.push(binding);
                }
                None => report.bind_refused += 1,
            }
        }
        if !report.bound.is_empty() || report.pending_pods > 0 {
            info!(
                bound = report.bound.len(),
                pending = report.pending_pods,
                unschedulable = report.unschedulable,
                not_ours = report.not_ours,
                bind_refused = report.bind_refused,
                no_nodes_observed = report.no_nodes_observed,
                "scheduler tick done"
            );
        }
        Ok(report)
    }

    /// Derive each Node's `Ready` condition from its Lease.
    ///
    /// This is the apiserver's Node read path, run by the scheduler: reading
    /// the Lease and projecting from it is one step, [`ObservedNode::observe`],
    /// which keys the Lease by the node's own name and hands it to the one
    /// projection ([`engenho_controllers::node_lease::project_ready_condition`]).
    /// The scheduler therefore places pods by the same `Ready` that
    /// `kubectl get node` shows, never by the condition storage happens to
    /// hold — and it cannot judge a node against a heartbeat that is not its
    /// own, because it no longer names the key.
    ///
    /// One `now` for the whole tick, so every node is judged at one instant
    /// rather than each at the moment the loop reached it.
    async fn observe(&self, nodes: Vec<Value>) -> Vec<ObservedNode> {
        let now = engenho_types::time::now_rfc3339_utc();
        let mut observed = Vec::with_capacity(nodes.len());
        for node in nodes {
            observed.push(ObservedNode::observe(&self.store, node, &now).await);
        }
        observed
    }

    /// Give a pod no node admits its `PodScheduled=False /
    /// reason=Unschedulable` condition, and say whether it CHANGED.
    ///
    /// Through [`mark_unschedulable_cas`]: the pod is re-read, the
    /// condition set by type (every other condition left alone) and written
    /// at the revision read. A pod already carrying this reason is left
    /// untouched — the scheduler watches Pods, so rewriting an unchanged
    /// condition every tick is the scheduler waking itself.
    ///
    /// The Event follows the WRITE, never the decision. A scheduler that
    /// re-derives the same reason every tick would otherwise record one
    /// copy per tick of a fact that has not changed.
    ///
    /// # Errors
    ///
    /// [`SchedulerError::Controller`] if the edit could not reach the
    /// store. A refused write is not an error.
    async fn refuse(
        &self,
        env: &StoreCasEnv<'_>,
        pod: &Schedulable,
        pod_key: &ResourceKey,
        message: String,
        now: &str,
    ) -> Result<bool, SchedulerError> {
        let outcome = mark_unschedulable_cas(env, pod, COMPONENT, message.clone(), now).await?;
        if !outcome.changed() {
            return Ok(false);
        }
        self.emit(pod_key, EventReason::FailedScheduling, message)
            .await;
        Ok(true)
    }

    /// Bind `pod` to `node_name`, returning the [`Binding`] IF the store
    /// made it.
    ///
    /// `None` is a bind that did not land: the pod moved since it was
    /// classified (the write that moved it fires a watch event, which
    /// re-ticks us), or the store refused the patch. Nothing was placed,
    /// so the caller spends no capacity for it.
    ///
    /// # Errors
    ///
    /// [`SchedulerError::Controller`] if the bind could not reach the
    /// store.
    async fn place(
        &self,
        env: &StoreCasEnv<'_>,
        pod: Schedulable,
        pod_key: &ResourceKey,
        node_name: String,
    ) -> Result<Option<Binding>, SchedulerError> {
        match bind_cas(env, pod, node_name).await? {
            BindOutcome::Bound(binding) => {
                let message = ScheduledEvent {
                    namespace: pod_key.namespace.as_deref().unwrap_or("default"),
                    pod: &pod_key.name,
                    node: binding.node_name(),
                }
                .to_string();
                self.emit(pod_key, EventReason::Scheduled, message).await;
                Ok(Some(binding))
            }
            BindOutcome::Refused(Refusal::Conflict) => {
                debug!(
                    pod = %pod_key.label(),
                    "the pod moved since it was read; the write that moved it re-ticks us"
                );
                Ok(None)
            }
            outcome => {
                warn!(
                    pod = %pod_key.label(),
                    ?outcome,
                    "the store did not bind the pod"
                );
                Ok(None)
            }
        }
    }

    /// Record one scheduling event about the pod at `key`.
    ///
    /// The timestamp is wall-clock: an event a human reads needs a time
    /// they can compare against their own logs.
    async fn emit(&self, key: &ResourceKey, reason: EventReason, message: String) {
        record_pod_event(
            self.events.as_ref(),
            key.namespace.as_deref().unwrap_or("default"),
            &key.name,
            None,
            reason,
            message,
            COMPONENT,
            &engenho_types::time::now_rfc3339_utc(),
        )
        .await;
    }

    /// Strategy in use (for telemetry / introspection).
    #[must_use]
    pub fn strategy_name(&self) -> &'static str {
        self.strategy.name()
    }
}

/// The message of the `Scheduled` Event: upstream kube-scheduler's exact
/// wording, so `kubectl describe pod` reads the same as it does anywhere
/// else.
///
/// A typed value with one [`fmt::Display`] rather than a `format!()` at the
/// call site: the wording is stated once, and the pieces that go into it
/// cannot be swapped around silently.
struct ScheduledEvent<'a> {
    namespace: &'a str,
    pod: &'a str,
    node: &'a str,
}

impl fmt::Display for ScheduledEvent<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Successfully assigned {}/{} to {}",
            self.namespace, self.pod, self.node
        )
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
            // A T2.5 primitive's error is already a ControllerError: it is
            // passed through, not re-described.
            SchedulerError::Controller(e) => e,
            SchedulerError::Internal(s) => ControllerError::Internal(s),
        })?;
        Ok(report.controller_report().into())
    }
}

/// What the scheduler's tick reads: the Pods it binds, the Nodes it binds
/// them to, and each candidate Node's **Lease**.
///
/// The Lease is the one a reader would not guess, and it is the one that
/// matters most: a Node's `Ready` is derived from its own heartbeat
/// (`ObservedNode::observe`) and never from the condition storage happens to
/// hold, so a Lease is an input to every placement decision this tick makes.
/// That read is made one call away, in `observed.rs`, through
/// `engenho_controllers::node_lease::lease_key` — the runtime's read census
/// scans this file for store reads by literal kind and so cannot see it. The
/// declaration is the only place it can be said.
///
/// Left out, the wake filter derived from this declaration drops every Lease
/// event: a node that has just begun heartbeating wakes nothing, and the
/// pending pods it could take wait for the fallback tick instead.
impl DeclaresReads for Scheduler {
    fn reads(&self) -> Reads {
        Reads::of(&[
            gvk("", "v1", "Pod"),
            gvk("", "v1", "Node"),
            gvk("coordination.k8s.io", "v1", "Lease"),
        ])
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
    /// tick — the store said so ([`engenho_controllers::StatusEditOutcome::changed`]).
    /// The rest already carried the identical condition, or had stopped
    /// being this scheduler's to mark by the time it was re-read.
    pub unschedulable_written: usize,
    /// Pending pods left untouched because the scheduler observed no Node
    /// at all. Nothing is written for them.
    pub no_nodes_observed: usize,
    /// Pending pods this scheduler does not place: Terminating, naming
    /// another scheduler, or carrying no revision to condition a bind on
    /// ([`PodSchedulingState`]). Counted apart from
    /// [`Self::no_nodes_observed`] because the reason is the POD, not an
    /// absence of nodes — "pending" was one bit before T2.5, and a
    /// Terminating pod was placed like any other.
    pub not_ours: usize,
    /// Pods the filter admitted and a node was picked for, whose bind the
    /// store did not land: the pod moved between the list and the bind, or
    /// the patch was refused. Nothing was placed, so nothing was debited.
    pub bind_refused: usize,
    /// Binds the store CONFIRMED. A [`Binding`] has no public constructor
    /// and is built only from a `Patched` answer, so a report cannot list a
    /// bind that did not land.
    pub bound: Vec<Binding>,
}

impl TickReport {
    /// Pending pods this tick neither bound nor wrote a condition for: no
    /// node was observed at all, the condition was already current, the pod
    /// was not this scheduler's to place, or the bind was refused.
    #[must_use]
    pub fn left_untouched(&self) -> usize {
        self.no_nodes_observed
            .saturating_add(
                self.unschedulable
                    .saturating_sub(self.unschedulable_written),
            )
            .saturating_add(self.not_ours)
            .saturating_add(self.bind_refused)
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
            "{} pending → {} bound, {} unschedulable ({} written), \
             {} with no node observed, {} not ours, {} bind refused",
            self.pending_pods,
            self.bound.len(),
            self.unschedulable,
            self.unschedulable_written,
            self.no_nodes_observed,
            self.not_ours,
            self.bind_refused
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Upstream kube-scheduler's exact `Scheduled` wording. kubectl
    /// describe, runbooks and log scrapers all read this line; a near-miss
    /// looks right and matches nothing.
    #[test]
    fn the_scheduled_event_reads_as_upstreams_does() {
        assert_eq!(
            ScheduledEvent {
                namespace: "default",
                pod: "nginx",
                node: "node-1",
            }
            .to_string(),
            "Successfully assigned default/nginx to node-1"
        );
    }

    // ── I31: the controller report names only the counts the scheduler keeps ──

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
            not_ours: 0,
            bind_refused: 0,
            bound: (0..bound).map(landed_bind).collect(),
        }
    }

    /// A [`Binding`] the way the tick gets one: off a `Patched` answer to a
    /// bind of a pod classified [`PodSchedulingState::Schedulable`]. There
    /// is no other way — the struct has no public constructor, which is
    /// what keeps a report from listing a bind the store never made.
    fn landed_bind(i: usize) -> Binding {
        let key = ResourceKey::namespaced("", "v1", "Pod", "default", i.to_string());
        let read = serde_json::json!({"metadata": {"resourceVersion": "7"}});
        let PodSchedulingState::Schedulable(pod) =
            PodSchedulingState::of(&key, &read, DEFAULT_SCHEDULER)
        else {
            panic!("an unbound pod of ours with a revision is Schedulable");
        };
        let BindOutcome::Bound(binding) = BindOutcome::of(
            engenho_store::command::ResourceOp::Patched,
            pod,
            "node-1".to_owned(),
        ) else {
            panic!("Patched is a bind");
        };
        binding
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
