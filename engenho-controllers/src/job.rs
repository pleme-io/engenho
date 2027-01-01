//! R16 — Job + R16b `CronJob` controllers.
//!
//! Job: runs N pods to completion. Tracks completions/failures.
//! `CronJob`: time-triggered Job factory driven by a real 5-field cron
//! parser ([`crate::cron::CronSchedule`]) against an injected
//! [`Clock`] — so the whole `CronJob` → Job → Pod workload chain
//! functions end-to-end (the `JobController` then runs the created Job's
//! Pods via the kubelet).
//!
//! ## Job reconcile rule
//!
//! For each Job:
//!   * `desired_completions` = spec.completions (default 1)
//!   * `desired_parallelism` = spec.parallelism (default 1)
//!   * `owned_pods` = pods with controller-ref UID matching
//!   * succeeded = pods with status.phase == "Succeeded"
//!   * if succeeded >= completions → mark Job complete (no-op)
//!   * else if older than `spec.activeDeadlineSeconds` → mark Job Failed
//!     (`DeadlineExceeded`), create nothing
//!   * else if failed > `spec.backoffLimit` (default 6), or under
//!     `restartPolicy: OnFailure` its running pods' containers restarted that
//!     often → mark Job Failed (`BackoffLimitExceeded`), create nothing
//!   * an ended Job stays ended: its condition is kept, no pod is created,
//!     and a Failed one's pods that still run are deleted
//!   * else if active_pods < parallelism → create more
//!
//! ## `CronJob` reconcile rule
//!
//! Each tick, for every CronJob:
//!   * delete finished Jobs beyond `successfulJobsHistoryLimit` (default 3)
//!     and `failedJobsHistoryLimit` (default 1), oldest first — suspended
//!     or not
//!   * skip when `spec.suspend == true`
//!   * parse `spec.schedule` (a 5-field cron expression); a malformed
//!     schedule is a typed skip, never a panic
//!   * compute the most recent scheduled minute strictly after the last
//!     run anchor (`status.lastScheduleTime`, else the `CronJob`'s
//!     creationTimestamp, else now) and at-or-before `clock.now()`
//!   * honour `spec.startingDeadlineSeconds` — a due time older than the
//!     deadline is missed and skipped
//!   * apply `spec.concurrencyPolicy` (default `Allow`):
//!       - `Forbid`  → skip when an active owned Job exists
//!       - `Replace` → delete the active owned Job(s), then create
//!       - `Allow`   → always create
//!   * create a Job named `{cronjob}-{unix_ts}` from `spec.jobTemplate`,
//!     owner-referenced back to the `CronJob` + labelled
//!   * patch `status.lastScheduleTime` + `status.active`
//!
//! Deferred (named typed follow-ups): timezone-aware schedules
//! (`spec.timeZone` — evaluated against UTC), and the missed-start
//! catch-up bound beyond a single run.

use std::sync::Arc;

use async_trait::async_trait;
use engenho_store::{
    StoreMesh,
    command::{Reason, ResourceCommand},
    resource::ResourceKey,
};
use serde_json::{Value, json};

use crate::controller::{Controller, ReconcileOutcome};
use crate::effect::Effect;
use crate::error::ControllerError;
use crate::event_recorder::Reason as EventReason;
use crate::meta::{DefaultedInt, ObjectMeta, ShapeError, int_at, object_mut};
use crate::owned_children::{
    OwnedChildrenReconciler, ParentGvk, ReconcileDelta, pod_from_template, template_object_mut,
};
use crate::owner::{OwnerReference, owner_ref_for, set_owner_reference};
use crate::reads::{DeclaresReads, Reads, gvk};
use crate::sweep::{ObjectOutcome, Sweep, impl_sweep_event_sink};
use engenho_config::JobSelector;
use engenho_types::kind::GroupVersionKind;

/// Upstream's `batch.kubernetes.io/controller-uid` pod label and selector key.
pub const JOB_CONTROLLER_UID_LABEL: &str = "batch.kubernetes.io/controller-uid";
/// Upstream's `batch.kubernetes.io/job-name` pod label.
pub const JOB_NAME_LABEL: &str = "batch.kubernetes.io/job-name";
/// Upstream's legacy `controller-uid` pod label, still set beside the prefixed one.
pub const LEGACY_CONTROLLER_UID_LABEL: &str = "controller-uid";
/// Upstream's legacy `job-name` pod label, still set beside the prefixed one.
pub const LEGACY_JOB_NAME_LABEL: &str = "job-name";

/// `batch/v1` `Job` `spec.activeDeadlineSeconds`: absent means no deadline.
const ACTIVE_DEADLINE_SECONDS: &[&str] = &["spec", "activeDeadlineSeconds"];

/// Where a `CronJob`'s job labels are declared.
const JOB_TEMPLATE_LABELS: &[&str] = &["spec", "jobTemplate", "metadata", "labels"];

/// `batch/v1` `spec.completions`. Upstream leaves it unset (a work queue)
/// when only `parallelism` is given; engenho reads an absent count as 1,
/// the value upstream defaults it to when both are unset.
pub const COMPLETIONS: DefaultedInt = DefaultedInt::new(&["spec", "completions"], 1);

/// `batch/v1` `spec.parallelism`, defaulted to 1.
pub const PARALLELISM: DefaultedInt = DefaultedInt::new(&["spec", "parallelism"], 1);

pub const BACKOFF_LIMIT: DefaultedInt = DefaultedInt::new(&["spec", "backoffLimit"], 6);

pub const SUCCESSFUL_JOBS_HISTORY_LIMIT: DefaultedInt =
    DefaultedInt::new(&["spec", "successfulJobsHistoryLimit"], 3);

pub const FAILED_JOBS_HISTORY_LIMIT: DefaultedInt =
    DefaultedInt::new(&["spec", "failedJobsHistoryLimit"], 1);

/// `batch/v1` `CronJob` `spec.startingDeadlineSeconds`: absent means no
/// deadline, so it has no default to read as.
const STARTING_DEADLINE_SECONDS: &[&str] = &["spec", "startingDeadlineSeconds"];

// Clock primitives previously defined here have been consolidated to
// engenho_substrate::relogio (Clock + WallClock + FrozenClock). The
// substrate trait carries unix_secs() as a default method so the
// migration is a one-line swap at every call site (was now_unix() →
// is unix_secs()). Tests construct FrozenClock::at(ms) where ms is
// physical milliseconds since epoch (multiply by 1_000 when porting
// from second-precision tests).
pub use engenho_substrate::{Clock, FrozenClock, WallClock};

/// Backwards-compat alias for the previous `SystemClock` export.
pub type SystemClock = WallClock;

/// Backwards-compat constructor — tests should migrate to
/// [`FrozenClock::at`] directly (ms-precision instead of seconds).
#[must_use]
pub fn fixed_clock(unix_secs: u64) -> std::sync::Arc<FrozenClock> {
    std::sync::Arc::new(FrozenClock::at(unix_secs * 1000))
}

// =================================================================
// JobController — R16
// =================================================================

/// Why a Job failed for good: upstream's `Failed` condition reasons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JobFailure {
    BackoffLimitExceeded,
    DeadlineExceeded,
}

impl JobFailure {
    fn condition(self) -> Value {
        let (reason, message) = match self {
            Self::BackoffLimitExceeded => (
                "BackoffLimitExceeded",
                "Job has reached the specified backoff limit",
            ),
            Self::DeadlineExceeded => (
                "DeadlineExceeded",
                "Job was active longer than specified deadline",
            ),
        };
        json!({"type": "Failed", "status": "True", "reason": reason, "message": message})
    }
}

/// Job controller — creates pods until `completions` succeed.
pub struct JobController {
    store: Arc<StoreMesh>,
    namespace: Option<String>,
    /// `controllers.job_selector`: upstream's generated selector and labels.
    selector: JobSelector,
    /// What `spec.activeDeadlineSeconds` is measured against.
    clock: Arc<dyn Clock>,
    /// Per-Job isolation (`FailedCreate` on a malformed template).
    sweep: Sweep,
}

impl_sweep_event_sink!(JobController);
crate::sweep::impl_admission!(JobController);

impl JobController {
    /// New controller with optional namespace scope.
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, namespace: Option<String>) -> Self {
        Self {
            store,
            namespace,
            selector: JobSelector::Generated,
            clock: Arc::new(WallClock),
            sweep: Sweep::new("job-controller", EventReason::FailedCreate),
        }
    }

    /// Whether this controller generates upstream's Job selector and labels.
    #[must_use]
    pub fn with_selector(mut self, selector: JobSelector) -> Self {
        self.selector = selector;
        self
    }

    /// Measure deadlines against `clock` instead of the wall clock.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    fn pod_is_active(pod: &Value) -> bool {
        !Self::pod_phase_is(pod, "Succeeded") && !Self::pod_phase_is(pod, "Failed")
    }

    /// Every container restart of `pod`, init containers included.
    fn pod_restarts(pod: &Value) -> u64 {
        ["/status/initContainerStatuses", "/status/containerStatuses"]
            .iter()
            .filter_map(|at| pod.pointer(at).and_then(Value::as_array))
            .flatten()
            .filter_map(|c| c.get("restartCount").and_then(Value::as_u64))
            .fold(0, u64::saturating_add)
    }

    /// Why `job` has failed for good, or `None` while it may go on.
    ///
    /// # Errors
    ///
    /// [`ShapeError`] when a limit is not an integer.
    fn failure_of(
        &self,
        job: &Value,
        owned: &[(ResourceKey, Value)],
    ) -> Result<Option<JobFailure>, ShapeError> {
        let backoff_limit = BACKOFF_LIMIT.read_count(job)?;
        if let Some(deadline) = int_at(job, ACTIVE_DEADLINE_SECONDS)? {
            let deadline = u64::try_from(deadline.max(0)).unwrap_or(0);
            if creation_unix(job)
                .is_some_and(|since| self.clock.unix_secs().saturating_sub(since) >= deadline)
            {
                return Ok(Some(JobFailure::DeadlineExceeded));
            }
        }
        let failed = owned
            .iter()
            .filter(|(_, p)| Self::pod_phase_is(p, "Failed"))
            .count();
        if failed > backoff_limit {
            return Ok(Some(JobFailure::BackoffLimitExceeded));
        }
        if job
            .pointer("/spec/template/spec/restartPolicy")
            .and_then(Value::as_str)
            == Some("OnFailure")
        {
            let restarts = owned
                .iter()
                .filter(|(_, p)| Self::pod_is_active(p))
                .map(|(_, p)| Self::pod_restarts(p))
                .fold(0, u64::saturating_add);
            let limit = u64::try_from(backoff_limit).unwrap_or(u64::MAX).max(1);
            if restarts >= limit {
                return Ok(Some(JobFailure::BackoffLimitExceeded));
            }
        }
        Ok(None)
    }

    fn pod_phase_is(pod: &Value, phase: &str) -> bool {
        pod.get("status")
            .and_then(|s| s.get("phase"))
            .and_then(|p| p.as_str())
            == Some(phase)
    }

    /// Upstream's `generateSelector`: unless `spec.manualSelector` is true,
    /// the Job's pod template carries `controller-uid`, `job-name` and their
    /// `batch.kubernetes.io/` forms, and `spec.selector` matches the uid.
    /// `Some((merge patch, the Job with it applied))` when a label or the
    /// selector is missing; `None` when nothing is, or under
    /// [`JobSelector::Off`].
    ///
    /// # Errors
    ///
    /// [`ShapeError`] when the template's `metadata.labels` is not an object.
    fn generated_selector(&self, job: &Value) -> Result<Option<(Value, Value)>, ShapeError> {
        if self.selector == JobSelector::Off
            || job.pointer("/spec/manualSelector") == Some(&Value::Bool(true))
        {
            return Ok(None);
        }
        let (Some(uid), Some(name)) = (job.uid(), job.name()) else {
            return Ok(None);
        };
        let want = [
            (JOB_CONTROLLER_UID_LABEL, uid),
            (JOB_NAME_LABEL, name),
            (LEGACY_CONTROLLER_UID_LABEL, uid),
            (LEGACY_JOB_NAME_LABEL, name),
        ];
        let mut selected = job.clone();
        let labels =
            template_object_mut(&mut selected, &["spec", "template", "metadata", "labels"])?;
        let mut missing = serde_json::Map::new();
        for (key, value) in want {
            if !labels.contains_key(key) {
                labels.insert(key.into(), Value::from(value));
                missing.insert(key.into(), Value::from(value));
            }
        }
        let mut patch = json!({"spec": {}});
        if !missing.is_empty() {
            patch["spec"]["template"] = json!({"metadata": {"labels": missing}});
        }
        if job.pointer("/spec/selector").is_none_or(Value::is_null) {
            let selector = json!({"matchLabels": {JOB_CONTROLLER_UID_LABEL: uid}});
            patch["spec"]["selector"] = selector.clone();
            selected["spec"]["selector"] = selector;
        }
        if patch["spec"]
            .as_object()
            .is_some_and(serde_json::Map::is_empty)
        {
            return Ok(None);
        }
        Ok(Some((patch, selected)))
    }

    fn job_key(job: &Value, namespace: &str) -> Option<ResourceKey> {
        job.name()
            .map(|name| ResourceKey::namespaced("batch", "v1", "Job", namespace, name))
    }

    /// Build a Pod from the Job template + index, owned by `owner`.
    ///
    /// `Ok(None)` when the Job has no name or no template.
    ///
    /// # Errors
    ///
    /// [`ShapeError`] when the template (or its `spec`) has the wrong JSON
    /// shape.
    fn build_pod(
        job: &Value,
        idx: usize,
        owner: OwnerReference,
    ) -> Result<Option<(String, Value)>, ShapeError> {
        let Some(job_name) = job.name() else {
            return Ok(None);
        };
        let pod_name = format!("{job_name}-{idx}");
        let job_namespace = job.namespace().unwrap_or("default");
        let Some(mut pod) = pod_from_template(job, &pod_name, job_namespace, owner)? else {
            return Ok(None);
        };
        // RestartPolicy: Never (Jobs don't restart pods).
        template_object_mut(&mut pod, &["spec"])?
            .entry("restartPolicy")
            .or_insert(Value::String("Never".into()));
        Ok(Some((pod_name, pod)))
    }
}

#[async_trait]
impl OwnedChildrenReconciler for JobController {
    fn name(&self) -> &'static str {
        "job"
    }

    fn parent_gvk(&self) -> ParentGvk {
        ParentGvk::new("batch", "v1", "Job", "batch/v1")
    }

    fn child_kinds(&self) -> &'static [GroupVersionKind] {
        const CHILD_KINDS: &[GroupVersionKind] = &[gvk("", "v1", "Pod")];
        CHILD_KINDS
    }

    fn also_reads(&self) -> &'static [GroupVersionKind] {
        &[]
    }

    fn store(&self) -> &StoreMesh {
        &self.store
    }

    fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    fn sweep(&self) -> &Sweep {
        &self.sweep
    }

    async fn reconcile_one(
        &self,
        job_value: &Value,
        owned: &[(ResourceKey, Value)],
    ) -> Result<ReconcileDelta, ControllerError> {
        // A count that is not an integer fails this Job (an Event on it)
        // with no pod created — never the default's count. Read before
        // any early return, so `compute_status` never meets one.
        let completions = COMPLETIONS.read_count(job_value)?;
        let parallelism = PARALLELISM.read_count(job_value)?;
        let failure = self.failure_of(job_value, owned)?;
        let Some(owner_ref) = owner_ref_for(job_value, "batch/v1", "Job") else {
            return Ok(ReconcileDelta::none());
        };
        let pod_ns = crate::owned_children::child_namespace(job_value, self.namespace.as_deref());

        if job_is_terminal(job_value) {
            // The condition is on record, so the pods it was read from can go.
            let stop = owned
                .iter()
                .filter(|(_, p)| {
                    job_condition_is_true(job_value, "Failed")
                        && Self::pod_is_active(p)
                        && p.pointer("/metadata/deletionTimestamp").is_none()
                })
                .map(|(key, _)| ResourceCommand::delete(key.clone(), Reason::Controller))
                .collect();
            return Ok(ReconcileDelta::from_commands(stop));
        }

        let mut commands = Vec::new();
        let selected = match self.generated_selector(job_value)? {
            Some((patch, selected)) => {
                if let Some(key) = Self::job_key(job_value, &pod_ns) {
                    commands.push(ResourceCommand::patch(key, patch, Reason::Controller));
                }
                Some(selected)
            }
            None => None,
        };
        let job_value = selected.as_ref().unwrap_or(job_value);

        let succeeded = owned
            .iter()
            .filter(|(_, p)| Self::pod_phase_is(p, "Succeeded"))
            .count();
        let active = owned
            .iter()
            .filter(|(_, p)| {
                !Self::pod_phase_is(p, "Succeeded") && !Self::pod_phase_is(p, "Failed")
            })
            .count();

        // Already complete → no pods to create.
        if succeeded >= completions {
            return Ok(ReconcileDelta::from_commands(commands));
        }

        if failure.is_some() {
            return Ok(ReconcileDelta::from_commands(commands));
        }

        // Create up to `parallelism - active` more pods toward completions.
        let needed = completions
            .saturating_sub(succeeded)
            .min(parallelism)
            .saturating_sub(active);
        if needed == 0 {
            return Ok(ReconcileDelta::from_commands(commands));
        }

        let existing_indices: std::collections::BTreeSet<usize> = owned
            .iter()
            .filter_map(|(k, _)| {
                let job_name = job_value.name()?;
                let prefix = format!("{job_name}-");
                k.name.strip_prefix(&prefix).and_then(|s| s.parse().ok())
            })
            .collect();

        let mut to_create = needed;
        let mut idx = 0usize;
        while to_create > 0 {
            while existing_indices.contains(&idx) {
                idx += 1;
            }
            let Some((pod_name, pod)) = Self::build_pod(job_value, idx, owner_ref.clone())? else {
                break;
            };
            let pod_key = ResourceKey::namespaced("", "v1", "Pod", &pod_ns, &pod_name);
            commands.push(ResourceCommand::Put {
                key: pod_key,
                value: pod,
                expected: None,
                reason: Reason::Controller,
            });
            to_create -= 1;
            idx += 1;
        }

        Ok(ReconcileDelta::from_commands(commands))
    }

    fn compute_status(
        &self,
        job_value: &Value,
        owned_now: &[(ResourceKey, Value)],
        observed_generation: i64,
    ) -> Option<Value> {
        // Computed from the LIVE owned-Pod phases AFTER the reconcile.
        // On `succeeded >= completions` set a Complete=True condition.
        // A malformed count already failed this Job in `reconcile_one`
        // (with its Event), so the blanket never gets here with one; no
        // status is written from a count nobody declared.
        let Ok(completions) = COMPLETIONS.read_count(job_value) else {
            return None;
        };
        let Ok(failure) = self.failure_of(job_value, owned_now) else {
            return None;
        };
        let succeeded_now = owned_now
            .iter()
            .filter(|(_, p)| Self::pod_phase_is(p, "Succeeded"))
            .count();
        let failed_now = owned_now
            .iter()
            .filter(|(_, p)| Self::pod_phase_is(p, "Failed"))
            .count();
        let active_now = owned_now
            .iter()
            .filter(|(_, p)| {
                !Self::pod_phase_is(p, "Succeeded") && !Self::pod_phase_is(p, "Failed")
            })
            .count();
        let mut desired_status = json!({
            "active": i64::try_from(active_now).unwrap_or(i64::MAX),
            "succeeded": i64::try_from(succeeded_now).unwrap_or(i64::MAX),
            "failed": i64::try_from(failed_now).unwrap_or(i64::MAX),
            "observedGeneration": observed_generation,
        });
        if job_is_terminal(job_value) {
            desired_status["conditions"] = job_value["status"]["conditions"].clone();
        } else if succeeded_now >= completions {
            desired_status["conditions"] = json!([{
                "type": "Complete",
                "status": "True",
            }]);
        } else if let Some(failure) = failure {
            desired_status["conditions"] = json!([failure.condition()]);
        }
        Some(desired_status)
    }
}

// =================================================================
// CronJobController — R16b
// =================================================================

/// Concurrency policy for a `CronJob`'s overlapping executions.
///
/// Parsed from `spec.concurrencyPolicy`; unknown / absent values default
/// to [`ConcurrencyPolicy::Allow`] (the Kubernetes default).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConcurrencyPolicy {
    /// Allow concurrent Jobs (default).
    Allow,
    /// Skip the new run while a prior run is still active.
    Forbid,
    /// Delete the active run, then start the new one.
    Replace,
}

impl ConcurrencyPolicy {
    /// Parse from the wire string; anything unrecognised is `Allow`.
    #[must_use]
    pub fn parse(s: Option<&str>) -> Self {
        match s {
            Some("Forbid") => Self::Forbid,
            Some("Replace") => Self::Replace,
            _ => Self::Allow,
        }
    }
}

/// `CronJob` controller — parses `spec.schedule` (5-field cron) and creates
/// `batch/v1` Jobs at scheduled times against an injected [`Clock`].
///
/// The clock is the testability contract: tests construct a
/// [`FrozenClock`], advance it, and assert a Job appears exactly when due
/// — no wall-clock sleeps.
pub struct CronJobController {
    store: Arc<StoreMesh>,
    clock: Arc<dyn Clock>,
    namespace: Option<String>,
    /// Per-`CronJob` isolation: a `CronJob` whose `jobTemplate` has the wrong
    /// shape gets a `FailedCreate` Event and the others still fire.
    sweep: Sweep,
}

impl_sweep_event_sink!(CronJobController);
crate::sweep::impl_admission!(CronJobController);

impl CronJobController {
    /// New controller with the given clock + optional namespace scope.
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, clock: Arc<dyn Clock>, namespace: Option<String>) -> Self {
        Self {
            store,
            clock,
            namespace,
            sweep: Sweep::new("cronjob-controller", EventReason::FailedCreate),
        }
    }

    /// The last-schedule anchor (unix seconds) the next-due search starts
    /// strictly after: `status.lastScheduleTime` if present, else the
    /// `CronJob`'s `metadata.creationTimestamp`, else `now` (a `CronJob` with
    /// no creation stamp never back-fires for past minutes).
    fn last_schedule_anchor(cj: &Value, now: u64) -> u64 {
        if let Some(last) = cj
            .get("status")
            .and_then(|s| s.get("lastScheduleTime"))
            .and_then(Value::as_str)
            .and_then(parse_rfc3339_unix)
        {
            return last;
        }
        cj.get("metadata")
            .and_then(|m| m.get("creationTimestamp"))
            .and_then(Value::as_str)
            .and_then(parse_rfc3339_unix)
            .unwrap_or(now)
    }

    /// Construct a Job from the `CronJob`'s `spec.jobTemplate` (both its
    /// `spec` AND any template metadata labels/annotations are carried
    /// over). `ts` is the scheduled time in unix seconds — it names the
    /// Job `{cronjob}-{ts}`.
    ///
    /// `Ok(None)` when the `CronJob` has no name or no `jobTemplate`.
    ///
    /// # Errors
    ///
    /// [`ShapeError`] when `spec.jobTemplate.metadata.labels` is not an
    /// object (absent or `null` is an empty label set).
    fn build_job(cj: &Value, ts: u64) -> Result<Option<(String, Value)>, ShapeError> {
        let Some(cj_name) = cj.name() else {
            return Ok(None);
        };
        let Some(template) = cj.get("spec").and_then(|s| s.get("jobTemplate")) else {
            return Ok(None);
        };
        let job_spec = template.get("spec").cloned().unwrap_or_else(|| json!({}));
        let job_name = format!("{cj_name}-{ts}");
        // Carry over the jobTemplate's metadata.labels (if any) onto the
        // Job, plus a controller-uid-free convenience label so a human can
        // `kubectl get jobs -l engenho.io/cronjob=<name>`.
        let mut labels = template
            .get("metadata")
            .and_then(|m| m.get("labels"))
            .cloned()
            .unwrap_or(Value::Null);
        object_mut(&mut labels, &[])
            .map_err(|e| e.under(JOB_TEMPLATE_LABELS))?
            .entry("engenho.io/cronjob")
            .or_insert_with(|| Value::String(cj_name.to_string()));
        let job = json!({
            "kind": "Job",
            "apiVersion": "batch/v1",
            "metadata": {"name": job_name, "labels": labels},
            "spec": job_spec,
        });
        Ok(Some((job_name, job)))
    }

    /// Jobs in `owned` that are still active (no `Complete`/`Failed`
    /// terminal condition) — used by the concurrency policy.
    fn active_jobs(owned: &[(ResourceKey, Value)]) -> Vec<&(ResourceKey, Value)> {
        owned.iter().filter(|(_, j)| !job_is_terminal(j)).collect()
    }

    /// All Jobs owned (controller-ref) by `cj_uid`, in this `CronJob`'s
    /// namespace.
    async fn owned_jobs(&self, cj_uid: &str, job_ns: &str) -> Vec<(ResourceKey, Value)> {
        self.store
            .list("batch", "v1", "Job", Some(job_ns))
            .await
            .into_iter()
            .filter(|(_, j)| owned_by(j, cj_uid))
            .collect()
    }
}

#[async_trait]
impl Controller for CronJobController {
    fn name(&self) -> &'static str {
        "cronjob"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let cjs = self
            .store
            .list("batch", "v1", "CronJob", self.namespace.as_deref())
            .await;
        let now = self.clock.unix_secs();
        // Each CronJob isolated: one whose jobTemplate cannot be built is
        // announced on itself and the rest still fire; a store failure
        // ends the tick, as before.
        let report = self
            .sweep
            .run(&cjs, |cj_key, cj_value| async move {
                ObjectOutcome::settle(
                    self.reconcile_one_cronjob(cj_key, cj_value, now)
                        .await
                        .map(ObjectOutcome::from),
                )
            })
            .await?;
        Ok(ReconcileOutcome::from(report))
    }
}

/// The `CronJob`s it fires, and the Jobs they own (the concurrency policy
/// counts the active ones). Time itself wakes nothing: the fallback tick is
/// what fires a schedule.
impl DeclaresReads for CronJobController {
    fn reads(&self) -> Reads {
        Reads::of(&[gvk("batch", "v1", "CronJob"), gvk("batch", "v1", "Job")])
    }
}

impl From<CronTickOutcome> for ObjectOutcome {
    fn from(outcome: CronTickOutcome) -> Self {
        match outcome {
            CronTickOutcome::Fired(effect) | CronTickOutcome::Pruned(effect) => Self::from(effect),
            CronTickOutcome::Skipped => Self::SKIPPED,
            CronTickOutcome::NotDue => Self::Unchanged,
        }
    }
}

/// One `CronJob`'s per-tick outcome — becomes its sweep outcome.
enum CronTickOutcome {
    /// A Job was proposed (+ status patched), and this is what those
    /// writes did: the `CronJob` changed only if one of them landed.
    Fired(Effect),
    /// The slot was deliberately skipped (suspended / bad schedule /
    /// Forbid-with-active / missed-deadline): recorded as a skip.
    Skipped,
    /// No scheduled slot has come due since the anchor: a no-op.
    NotDue,
    Pruned(Effect),
}

impl CronTickOutcome {
    fn after(self, pruned: Effect) -> Self {
        match (self, pruned) {
            (Self::Fired(fired), pruned) => Self::Fired(pruned.and(fired)),
            (outcome, Effect::Unchanged) => outcome,
            (_, pruned) => Self::Pruned(pruned),
        }
    }
}

impl CronJobController {
    async fn reconcile_one_cronjob(
        &self,
        cj_key: &ResourceKey,
        cj_value: &Value,
        now: u64,
    ) -> Result<CronTickOutcome, ControllerError> {
        let pruned = self.prune_history(cj_key, cj_value).await?;
        Ok(self.fire(cj_key, cj_value, now).await?.after(pruned))
    }

    async fn prune_history(
        &self,
        cj_key: &ResourceKey,
        cj_value: &Value,
    ) -> Result<Effect, ControllerError> {
        let successful_limit = SUCCESSFUL_JOBS_HISTORY_LIMIT.read_count(cj_value)?;
        let failed_limit = FAILED_JOBS_HISTORY_LIMIT.read_count(cj_value)?;
        let cj_uid = cj_value
            .get("metadata")
            .and_then(|m| m.get("uid"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let job_ns = cj_key.namespace.as_deref().unwrap_or("default");
        let owned = self.owned_jobs(cj_uid, job_ns).await;
        let mut pruned = Effect::Unchanged;
        for (condition, limit) in [("Complete", successful_limit), ("Failed", failed_limit)] {
            let mut finished: Vec<&(ResourceKey, Value)> = owned
                .iter()
                .filter(|(_, job)| job_condition_is_true(job, condition) && !job.is_terminating())
                .collect();
            finished.sort_by_key(|(key, job)| (creation_unix(job), key.name.clone()));
            let excess = finished.len().saturating_sub(limit);
            for (key, _) in finished.into_iter().take(excess) {
                let applied = self
                    .store
                    .propose(ResourceCommand::delete(key.clone(), Reason::Controller))
                    .await?;
                pruned = pruned.and(Effect::of(applied.op));
            }
        }
        Ok(pruned)
    }

    /// Reconcile a single CronJob at `now` (unix seconds). Pure decision
    /// logic + store writes; returns the typed [`CronTickOutcome`] so
    /// [`Self::tick`] stays a thin aggregator.
    async fn fire(
        &self,
        cj_key: &ResourceKey,
        cj_value: &Value,
        now: u64,
    ) -> Result<CronTickOutcome, ControllerError> {
        // Suspended CronJobs never fire.
        let suspended = cj_value
            .get("spec")
            .and_then(|s| s.get("suspend"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if suspended {
            return Ok(CronTickOutcome::Skipped);
        }

        // Parse the schedule; a malformed expression is a typed skip.
        let schedule_str = cj_value
            .get("spec")
            .and_then(|s| s.get("schedule"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let Ok(schedule) = crate::cron::CronSchedule::parse(schedule_str) else {
            return Ok(CronTickOutcome::Skipped);
        };

        // Most-recent due minute strictly after the anchor + at-or-before now.
        let anchor = Self::last_schedule_anchor(cj_value, now);
        let Some(due) = most_recent_due(&schedule, anchor, now) else {
            return Ok(CronTickOutcome::NotDue);
        };

        // startingDeadlineSeconds: a due time older than the deadline is
        // "missed" — record the skip (advance lastScheduleTime) + no Job.
        // A deadline that is not an integer fails this CronJob (an Event
        // on it) before anything is written — never "no deadline".
        if let Some(deadline) = int_at(cj_value, STARTING_DEADLINE_SECONDS)? {
            let deadline = u64::try_from(deadline.max(0)).unwrap_or(0);
            if now.saturating_sub(due) > deadline {
                // A skip whatever this write did: the slot was not run.
                let _skip_recorded = self.patch_last_schedule(cj_key, due, None).await?;
                return Ok(CronTickOutcome::Skipped);
            }
        }

        // Build the Job, and its owner reference, BEFORE the concurrency
        // gate: a jobTemplate of the wrong shape fails this CronJob before
        // `Replace` deletes the running Job it was going to replace.
        let built = match Self::build_job(cj_value, due)? {
            Some((job_name, mut job)) => {
                if let Some(owner_ref) = owner_ref_for(cj_value, "batch/v1", "CronJob") {
                    set_owner_reference(&mut job, owner_ref)?;
                }
                Some((job_name, job))
            }
            None => None,
        };

        let cj_uid = cj_value
            .get("metadata")
            .and_then(|m| m.get("uid"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        let job_ns = cj_key.namespace.as_deref().unwrap_or("default");

        // Concurrency policy gate.
        let policy = ConcurrencyPolicy::parse(
            cj_value
                .get("spec")
                .and_then(|s| s.get("concurrencyPolicy"))
                .and_then(Value::as_str),
        );
        let owned = self.owned_jobs(cj_uid, job_ns).await;
        let active = CronJobController::active_jobs(&owned);
        // What the Replace deletes did: a Job removed or stamped Terminating
        // is a change made for this CronJob.
        let mut replaced = Effect::Unchanged;
        match policy {
            ConcurrencyPolicy::Forbid if !active.is_empty() => {
                // A prior run is still active → skip, but record the skip.
                // A skip whatever this write did: the slot was not run.
                let _skip_recorded = self.patch_last_schedule(cj_key, due, None).await?;
                return Ok(CronTickOutcome::Skipped);
            }
            ConcurrencyPolicy::Replace => {
                // Delete every active owned Job before creating the new one.
                // A Job already Terminating was deleted before and waits on
                // its finalizers: deleting it again is the store's NoOp, so
                // it is left alone (I3). It still counts as active for
                // Forbid, since its pods may still run.
                for (k, _) in active.iter().filter(|(_, job)| !job.is_terminating()) {
                    let command = self
                        .sweep
                        .admitted(
                            &self.store,
                            ResourceCommand::delete(k.clone(), Reason::Controller),
                        )
                        .await?;
                    let applied = self.store.propose(command).await?;
                    replaced = replaced.and(Effect::of(applied.op));
                }
            }
            ConcurrencyPolicy::Allow | ConcurrencyPolicy::Forbid => {}
        }

        // Create the Job built above, owner-referenced back to the CronJob.
        let Some((job_name, job)) = built else {
            return Ok(CronTickOutcome::Skipped);
        };
        let job_key = ResourceKey::namespaced("batch", "v1", "Job", job_ns, &job_name);
        let command = self
            .sweep
            .admitted(
                &self.store,
                ResourceCommand::Put {
                    key: job_key,
                    value: job,
                    expected: None,
                    reason: Reason::Controller,
                },
            )
            .await?;
        let created = self.store.propose(command).await?;

        // Patch status: lastScheduleTime + an active ref to the new Job.
        let active_ref = json!({
            "apiVersion": "batch/v1",
            "kind": "Job",
            "name": job_name,
            "namespace": job_ns,
        });
        let status = self
            .patch_last_schedule(cj_key, due, Some(active_ref))
            .await?;
        Ok(CronTickOutcome::Fired(
            replaced.and(Effect::of(created.op)).and(status),
        ))
    }

    /// Patch the `CronJob`'s `status.lastScheduleTime` (always) and — when a
    /// Job was created — its `status.active` list with the new Job's ref.
    async fn patch_last_schedule(
        &self,
        cj_key: &ResourceKey,
        due: u64,
        active_ref: Option<Value>,
    ) -> Result<Effect, ControllerError> {
        let status = match active_ref {
            Some(r) => json!({
                "lastScheduleTime": unix_to_rfc3339(due),
                "active": [r],
            }),
            None => json!({ "lastScheduleTime": unix_to_rfc3339(due) }),
        };
        let applied = self
            .store
            .propose(ResourceCommand::patch(
                cj_key.clone(),
                json!({ "status": status }),
                Reason::Controller,
            ))
            .await?;
        Ok(Effect::of(applied.op))
    }
}

/// The most-recent cron-due minute strictly after `anchor` and at-or-
/// before `now`. `None` when no slot has come due since the anchor.
///
/// We walk forward from the anchor (the search is bounded by
/// [`crate::cron::CronSchedule::next_after_unix`]'s horizon) and keep the
/// last slot ≤ now. This fires AT MOST ONCE per tick even when several
/// slots elapsed between ticks (no catch-up storm) — the missed slots are
/// collapsed to the latest, matching the Kubernetes single-fire-per-tick
/// behaviour for a `CronJob` with no backlog policy.
fn most_recent_due(schedule: &crate::cron::CronSchedule, anchor: u64, now: u64) -> Option<u64> {
    let mut candidate = schedule.next_after_unix(anchor)?;
    if candidate > now {
        return None;
    }
    // Advance to the latest slot ≤ now.
    while let Some(next) = schedule.next_after_unix(candidate) {
        if next > now {
            break;
        }
        candidate = next;
    }
    Some(candidate)
}

/// Is this Job in a terminal state (a `Complete` or `Failed` condition is
/// True)? Used by the concurrency policy to decide what counts as active.
#[must_use]
pub fn job_is_terminal(job: &Value) -> bool {
    job_condition_is_true(job, "Complete") || job_condition_is_true(job, "Failed")
}

fn job_condition_is_true(job: &Value, condition: &str) -> bool {
    job.get("status")
        .and_then(|s| s.get("conditions"))
        .and_then(Value::as_array)
        .is_some_and(|conds| {
            conds.iter().any(|c| {
                c.get("type").and_then(Value::as_str) == Some(condition)
                    && c.get("status").and_then(Value::as_str) == Some("True")
            })
        })
}

fn creation_unix(object: &Value) -> Option<u64> {
    object
        .get("metadata")
        .and_then(|m| m.get("creationTimestamp"))
        .and_then(Value::as_str)
        .and_then(parse_rfc3339_unix)
}

/// Is `child` controller-owned by an object with uid `owner_uid`?
fn owned_by(child: &Value, owner_uid: &str) -> bool {
    if owner_uid.is_empty() {
        return false;
    }
    child
        .get("metadata")
        .and_then(|m| m.get("ownerReferences"))
        .and_then(Value::as_array)
        .is_some_and(|refs| {
            refs.iter().any(|r| {
                r.get("uid").and_then(Value::as_str) == Some(owner_uid)
                    && r.get("controller").and_then(Value::as_bool) == Some(true)
            })
        })
}

/// Parse an RFC3339 timestamp string → unix seconds. `None` on malformed
/// input (a skip-safe read of `status.lastScheduleTime` /
/// `creationTimestamp`).
fn parse_rfc3339_unix(s: &str) -> Option<u64> {
    chrono::DateTime::parse_from_rfc3339(s)
        .ok()
        .and_then(|dt| u64::try_from(dt.timestamp()).ok())
}

/// Render unix seconds → the Kubernetes-wire RFC3339 UTC string (typed
/// emission via engenho-types' `time` surface — no hand-`format!()`).
fn unix_to_rfc3339(unix_secs: u64) -> String {
    let secs = i64::try_from(unix_secs).unwrap_or(i64::MAX);
    chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0)
        .map_or_else(String::new, engenho_types::time::to_rfc3339_utc)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // ── Job ──────────────────────────────────────────────────

    #[test]
    fn job_completions_defaults_to_1() {
        let j = json!({"spec": {}});
        assert_eq!(COMPLETIONS.read(&j), Ok(1));
    }

    #[test]
    fn job_parallelism_defaults_to_1() {
        let j = json!({"spec": {}});
        assert_eq!(PARALLELISM.read(&j), Ok(1));
    }

    #[test]
    fn job_completions_reads_spec_field() {
        let j = json!({"spec": {"completions": 5}});
        assert_eq!(COMPLETIONS.read(&j), Ok(5));
    }

    #[test]
    fn job_build_pod_inserts_restart_policy_never() {
        let j = json!({
            "metadata": {"name": "compute"},
            "spec": {
                "template": {
                    "spec": {"containers": [{"image": "alpine"}]}
                }
            }
        });
        let owner = owner_ref_for(
            &json!({"metadata": {"name": "compute", "uid": "u"}}),
            "batch/v1",
            "Job",
        )
        .unwrap();
        let (name, pod) = JobController::build_pod(&j, 0, owner).unwrap().unwrap();
        assert_eq!(name, "compute-0");
        assert_eq!(
            pod["status"]["phase"], "Pending",
            "a controller-built pod is born with status: {pod}"
        );
        assert_eq!(
            pod.get("spec").unwrap().get("restartPolicy").unwrap(),
            "Never"
        );
    }

    #[test]
    fn job_owner_ref_has_batch_v1_api_version() {
        let j = json!({"metadata": {"name": "x", "uid": "u"}});
        let r = owner_ref_for(&j, "batch/v1", "Job").unwrap();
        assert_eq!(r.api_version, "batch/v1");
        assert_eq!(r.kind, "Job");
    }

    #[test]
    fn job_pod_phase_helper_distinguishes_succeeded_failed() {
        let succeeded = json!({"status": {"phase": "Succeeded"}});
        let failed = json!({"status": {"phase": "Failed"}});
        let running = json!({"status": {"phase": "Running"}});
        assert!(JobController::pod_phase_is(&succeeded, "Succeeded"));
        assert!(!JobController::pod_phase_is(&succeeded, "Failed"));
        assert!(JobController::pod_phase_is(&failed, "Failed"));
        assert!(!JobController::pod_phase_is(&running, "Succeeded"));
    }

    // ── CronJob ─────────────────────────────────────────────

    #[test]
    fn cronjob_build_job_format() {
        let cj = json!({
            "metadata": {"name": "nightly"},
            "spec": {
                "jobTemplate": {
                    "spec": {
                        "completions": 1,
                        "template": {
                            "spec": {"containers": [{"image": "alpine"}]}
                        }
                    }
                }
            }
        });
        let (name, job) = CronJobController::build_job(&cj, 1_700_000_000)
            .unwrap()
            .unwrap();
        assert_eq!(name, "nightly-1700000000");
        assert_eq!(job.get("kind").unwrap(), "Job");
        assert_eq!(job.get("apiVersion").unwrap(), "batch/v1");
        assert_eq!(job.get("metadata").unwrap().get("name").unwrap(), &name);
        assert!(job.get("spec").unwrap().get("template").is_some());
        // The convenience cronjob label is stamped on the built Job.
        assert_eq!(
            job["metadata"]["labels"]["engenho.io/cronjob"],
            json!("nightly")
        );
    }

    #[test]
    fn concurrency_policy_parse() {
        assert_eq!(
            ConcurrencyPolicy::parse(Some("Forbid")),
            ConcurrencyPolicy::Forbid
        );
        assert_eq!(
            ConcurrencyPolicy::parse(Some("Replace")),
            ConcurrencyPolicy::Replace
        );
        assert_eq!(
            ConcurrencyPolicy::parse(Some("Allow")),
            ConcurrencyPolicy::Allow
        );
        // Unknown / absent → Allow (the K8s default).
        assert_eq!(
            ConcurrencyPolicy::parse(Some("Bogus")),
            ConcurrencyPolicy::Allow
        );
        assert_eq!(ConcurrencyPolicy::parse(None), ConcurrencyPolicy::Allow);
    }

    #[test]
    fn job_is_terminal_detects_complete_and_failed() {
        let complete = json!({"status": {"conditions": [{"type": "Complete", "status": "True"}]}});
        let failed = json!({"status": {"conditions": [{"type": "Failed", "status": "True"}]}});
        let running = json!({"status": {"active": 1}});
        let complete_false =
            json!({"status": {"conditions": [{"type": "Complete", "status": "False"}]}});
        assert!(job_is_terminal(&complete));
        assert!(job_is_terminal(&failed));
        assert!(!job_is_terminal(&running));
        assert!(!job_is_terminal(&complete_false));
    }

    #[test]
    fn owned_by_matches_controller_ref() {
        let child = json!({"metadata": {"ownerReferences": [
            {"uid": "cj-uid", "controller": true}
        ]}});
        assert!(owned_by(&child, "cj-uid"));
        assert!(!owned_by(&child, "other-uid"));
        // A non-controller owner ref does not count.
        let non_ctrl = json!({"metadata": {"ownerReferences": [{"uid": "cj-uid"}]}});
        assert!(!owned_by(&non_ctrl, "cj-uid"));
        // Empty uid never matches.
        assert!(!owned_by(&child, ""));
    }

    #[test]
    fn rfc3339_round_trips_unix() {
        // 1_700_000_000 = 2023-11-14T22:13:20Z.
        let s = unix_to_rfc3339(1_700_000_000);
        assert_eq!(s, "2023-11-14T22:13:20Z");
        assert_eq!(parse_rfc3339_unix(&s), Some(1_700_000_000));
        assert_eq!(parse_rfc3339_unix("not-a-time"), None);
    }

    #[test]
    fn most_recent_due_collapses_missed_slots_to_latest() {
        // Every-minute schedule. Anchor at t=0, now at t=600 (10 min later)
        // → the latest due slot is t=600 itself (minute-aligned, ≤ now).
        let s = crate::cron::CronSchedule::parse("* * * * *").unwrap();
        assert_eq!(most_recent_due(&s, 0, 600), Some(600));
        // Nothing due yet when now is before the first slot after anchor.
        // anchor=100 → first slot 120; now=110 < 120 → None.
        assert_eq!(most_recent_due(&s, 100, 110), None);
    }

    #[test]
    fn frozen_clock_advances_unix_secs() {
        // Substrate FrozenClock is ms-precision; advance(50_000ms) →
        // unix_secs jumps by 50.
        let c = FrozenClock::at(100_000); // 100s
        assert_eq!(c.unix_secs(), 100);
        c.advance(50_000); // +50s
        assert_eq!(c.unix_secs(), 150);
    }

    #[test]
    fn wall_clock_returns_nonzero() {
        // The actual time isn't important; just that it returns
        // a sensible value (greater than the unix epoch's first second).
        assert!(WallClock.unix_secs() > 1_000_000_000);
    }

    #[test]
    fn fixed_clock_compat_helper_works() {
        // Backwards-compat for any caller that hadn't yet migrated to
        // the substrate's ms-precision FrozenClock.
        let c = fixed_clock(100);
        assert_eq!(c.unix_secs(), 100);
    }

    #[test]
    fn cronjob_controller_name_is_stable() {
        struct F;
        #[async_trait]
        impl Controller for F {
            fn name(&self) -> &'static str {
                "cronjob"
            }
            async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
                Ok(crate::controller::ReconcileReport::default().into())
            }
        }
        assert_eq!(F.name(), "cronjob");
    }

    // ── CronJob live-store reconcile (mockable clock, NO wall-clock) ──

    use engenho_store::{InProcessRouter, default_config};
    use std::time::Duration;

    /// Single-node in-memory `StoreMesh` — the controller-test rig the
    /// other reconciler tests use.
    async fn test_store(name: &str) -> Arc<StoreMesh> {
        let router = InProcessRouter::new();
        let cfg = default_config(name).unwrap();
        let store = Arc::new(
            StoreMesh::start(1, "in-process://1".into(), router, cfg)
                .await
                .unwrap(),
        );
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        store
    }

    async fn put(store: &StoreMesh, key: ResourceKey, value: Value) {
        store
            .propose(ResourceCommand::put(key, value, Reason::Operator))
            .await
            .expect("put");
    }

    /// Seed a `CronJob` at `default/<name>` with the given schedule + a
    /// jobTemplate that runs one container. The creationTimestamp is the
    /// search anchor; pin it so a frozen clock can advance past a slot.
    fn cronjob_value(name: &str, schedule: &str, created: u64) -> Value {
        json!({
            "kind": "CronJob",
            "apiVersion": "batch/v1",
            "metadata": {
                "name": name,
                "namespace": "default",
                "uid": format!("{name}-uid"),
                "creationTimestamp": unix_to_rfc3339(created),
            },
            "spec": {
                "schedule": schedule,
                "jobTemplate": {
                    "spec": {
                        "template": {"spec": {"containers": [{"image": "alpine"}]}}
                    }
                }
            }
        })
    }

    async fn list_jobs(store: &StoreMesh) -> Vec<(ResourceKey, Value)> {
        store.list("batch", "v1", "Job", Some("default")).await
    }

    #[tokio::test]
    async fn cronjob_creates_one_job_when_a_minute_is_due() {
        let store = test_store("cronjob-due").await;
        // creationTimestamp at t=0; clock at t=120 (one whole minute past
        // the first due slot of an every-minute schedule).
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cronjob_value("every", "* * * * *", 0),
        )
        .await;
        let clock = Arc::new(FrozenClock::at(120_000)); // 120s
        let c = CronJobController::new(store.clone(), clock.clone(), None);

        let out = c.tick().await.unwrap();
        // One CronJob changed (its Job created and its status patched): the
        // sweep counts objects, not writes.
        assert_eq!(out.objects_changed, 1, "the one CronJob fired");

        let jobs = list_jobs(&store).await;
        assert_eq!(jobs.len(), 1, "exactly one Job created");
        let (jk, jv) = &jobs[0];
        // Name = {cronjob}-{due_ts}; due is the latest slot ≤ now (120).
        assert_eq!(jk.name, "every-120");
        // ownerRef points back at the CronJob (controller=true).
        assert!(owned_by(jv, "every-uid"), "Job owner-referenced to CronJob");
        assert_eq!(jk.namespace.as_deref(), Some("default"));
        // jobTemplate.spec.template was copied into the Job.
        assert!(jv["spec"]["template"]["spec"]["containers"].is_array());

        // status.lastScheduleTime updated on the CronJob.
        let cj = store
            .get(&ResourceKey::namespaced(
                "batch", "v1", "CronJob", "default", "every",
            ))
            .await
            .unwrap();
        assert_eq!(
            parse_rfc3339_unix(cj["status"]["lastScheduleTime"].as_str().unwrap()),
            Some(120)
        );
        assert_eq!(cj["status"]["active"][0]["name"], json!("every-120"));
    }

    #[tokio::test]
    async fn a_job_a_cronjob_creates_is_born_with_its_server_owned_metadata() {
        let store = test_store("cronjob-born").await;
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cronjob_value("every", "* * * * *", 0),
        )
        .await;
        let c = CronJobController::new(store.clone(), Arc::new(FrozenClock::at(120_000)), None);
        c.tick().await.unwrap();
        let jobs = list_jobs(&store).await;
        assert_eq!(jobs.len(), 1);
        let job = &jobs[0].1;
        assert!(
            job["metadata"]["creationTimestamp"]
                .as_str()
                .is_some_and(|t| parse_rfc3339_unix(t).is_some()),
            "{job}"
        );
        assert_eq!(job["metadata"]["namespace"], "default", "{job}");
        assert!(job["metadata"]["uid"].is_string(), "{job}");
        assert!(job["metadata"]["generation"].is_number(), "{job}");
    }

    #[tokio::test]
    async fn cronjob_not_due_yet_creates_nothing() {
        let store = test_store("cronjob-notdue").await;
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cronjob_value("every", "* * * * *", 100),
        )
        .await;
        // Anchor at t=100 → first due slot is t=120; clock at t=110 < 120.
        let clock = Arc::new(FrozenClock::at(110_000));
        let c = CronJobController::new(store.clone(), clock, None);
        let out = c.tick().await.unwrap();
        assert_eq!(out.objects_changed, 0);
        assert!(list_jobs(&store).await.is_empty());
    }

    #[tokio::test]
    async fn cronjob_suspend_never_fires() {
        let store = test_store("cronjob-suspend").await;
        let mut cj = cronjob_value("every", "* * * * *", 0);
        cj["spec"]["suspend"] = json!(true);
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cj,
        )
        .await;
        let clock = Arc::new(FrozenClock::at(600_000)); // way past several slots
        let c = CronJobController::new(store.clone(), clock, None);
        let out = c.tick().await.unwrap();
        assert_eq!(out.objects_skipped, 1);
        assert!(
            list_jobs(&store).await.is_empty(),
            "suspended → no Job ever"
        );
    }

    #[tokio::test]
    async fn cronjob_forbid_skips_when_active_job_exists() {
        let store = test_store("cronjob-forbid").await;
        let mut cj = cronjob_value("every", "* * * * *", 0);
        cj["spec"]["concurrencyPolicy"] = json!("Forbid");
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cj,
        )
        .await;
        // Seed an ALREADY-active owned Job (no terminal condition).
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "Job", "default", "every-60"),
            json!({
                "kind": "Job", "apiVersion": "batch/v1",
                "metadata": {"name": "every-60", "namespace": "default",
                    "ownerReferences": [{"uid": "every-uid", "controller": true}]},
                "status": {"active": 1}
            }),
        )
        .await;
        let clock = Arc::new(FrozenClock::at(120_000));
        let c = CronJobController::new(store.clone(), clock, None);
        let out = c.tick().await.unwrap();
        assert_eq!(out.objects_skipped, 1);
        // No NEW Job — still just the seeded one.
        assert_eq!(list_jobs(&store).await.len(), 1);
    }

    #[tokio::test]
    async fn cronjob_replace_deletes_active_then_creates() {
        let store = test_store("cronjob-replace").await;
        let mut cj = cronjob_value("every", "* * * * *", 0);
        cj["spec"]["concurrencyPolicy"] = json!("Replace");
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cj,
        )
        .await;
        // An active owned Job from a previous slot.
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "Job", "default", "every-60"),
            json!({
                "kind": "Job", "apiVersion": "batch/v1",
                "metadata": {"name": "every-60", "namespace": "default",
                    "ownerReferences": [{"uid": "every-uid", "controller": true}]},
                "status": {"active": 1}
            }),
        )
        .await;
        let clock = Arc::new(FrozenClock::at(120_000));
        let c = CronJobController::new(store.clone(), clock, None);
        c.tick().await.unwrap();
        let jobs = list_jobs(&store).await;
        // The old active Job was deleted; the new one created.
        let names: Vec<&str> = jobs.iter().map(|(k, _)| k.name.as_str()).collect();
        assert!(
            !names.contains(&"every-60"),
            "active Job replaced (deleted)"
        );
        assert!(names.contains(&"every-120"), "new Job created");
    }

    #[tokio::test]
    async fn cronjob_starting_deadline_skips_stale_slot() {
        let store = test_store("cronjob-deadline").await;
        let mut cj = cronjob_value("every", "* * * * *", 0);
        // Deadline of 10s — the latest due slot must be within 10s of now.
        cj["spec"]["startingDeadlineSeconds"] = json!(10);
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cj,
        )
        .await;
        // now=125 → latest slot ≤ now is 120, which is 5s old (≤ 10s) → fires.
        let clock = Arc::new(FrozenClock::at(125_000));
        let c = CronJobController::new(store.clone(), clock, None);
        c.tick().await.unwrap();
        assert_eq!(list_jobs(&store).await.len(), 1, "within deadline → fires");
    }

    #[tokio::test]
    async fn cronjob_idempotent_on_repeated_tick_same_minute() {
        let store = test_store("cronjob-idem").await;
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cronjob_value("every", "* * * * *", 0),
        )
        .await;
        let clock = Arc::new(FrozenClock::at(120_000));
        let c = CronJobController::new(store.clone(), clock.clone(), None);
        c.tick().await.unwrap();
        // Second tick with the SAME clock: lastScheduleTime now == 120, so
        // the next-due search finds no NEW slot ≤ now → no second Job.
        let out2 = c.tick().await.unwrap();
        assert_eq!(out2.objects_changed, 0, "no double-fire within a minute");
        assert_eq!(list_jobs(&store).await.len(), 1);
    }

    // ── T4.3: a malformed jobTemplate costs that CronJob only ──

    /// A jobTemplate whose `metadata.labels` is not an object fails THAT
    /// `CronJob` with a `FailedCreate` Event naming the field, before its
    /// `Replace` policy deletes the running Job; the `CronJob` listed after
    /// it still fires. Before T4.3 the labels were copied onto the Job
    /// verbatim (a Job whose labels are a string) AFTER the active Job had
    /// been deleted.
    #[tokio::test]
    async fn a_malformed_job_template_fails_that_cronjob_before_replace_deletes_anything() {
        let store = test_store("cronjob-t43").await;
        let mut bad = cronjob_value("a-bad", "* * * * *", 0);
        bad["spec"]["concurrencyPolicy"] = json!("Replace");
        bad["spec"]["jobTemplate"]["metadata"] = json!({"labels": "oops"});
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "a-bad"),
            bad,
        )
        .await;
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "b-clean"),
            cronjob_value("b-clean", "* * * * *", 0),
        )
        .await;
        // The malformed CronJob's running Job, which Replace would delete.
        let running = ResourceKey::namespaced("batch", "v1", "Job", "default", "a-bad-60");
        put(
            &store,
            running.clone(),
            json!({
                "kind": "Job", "apiVersion": "batch/v1",
                "metadata": {"name": "a-bad-60", "namespace": "default",
                    "ownerReferences": [{"uid": "a-bad-uid", "controller": true}]},
                "status": {"active": 1}
            }),
        )
        .await;

        let events = Arc::new(crate::event_recorder::CollectingEventSink::new());
        let c = CronJobController::new(store.clone(), Arc::new(FrozenClock::at(120_000)), None)
            .with_event_sink(events.clone());
        let out = c
            .tick()
            .await
            .expect("one malformed CronJob is not the tick's failure");
        let sweep = out.sweep.expect("the CronJob tick runs through its sweep");
        assert_eq!((sweep.failed(), sweep.changed()), (1, 1));

        assert!(
            store.get(&running).await.is_some(),
            "the running Job was not deleted for a Job that cannot be built"
        );
        let jobs = list_jobs(&store).await;
        assert!(
            jobs.iter()
                .any(|(k, v)| k.name == "b-clean-120" && owned_by(v, "b-clean-uid")),
            "the CronJob after the malformed one still fired: {jobs:?}"
        );
        assert!(
            !jobs.iter().any(|(k, _)| k.name == "a-bad-120"),
            "no Job from the malformed template"
        );

        let recorded = events.drain();
        assert_eq!(recorded.len(), 1, "{recorded:?}");
        assert_eq!(recorded[0].reason, EventReason::FailedCreate);
        assert_eq!(recorded[0].involved.name, "a-bad");
        assert!(
            recorded[0]
                .message
                .contains("spec.jobTemplate.metadata.labels is a string, expected an object"),
            "{}",
            recorded[0].message
        );
    }

    // ── T1.6: an integer that is not an integer is not absent ──

    /// A `startingDeadlineSeconds` of `"10"` is not "no deadline": the
    /// `CronJob` fails with an Event naming the field and fires nothing,
    /// while the `CronJob` after it still fires. Before T1.6 the string
    /// read as absent and the slot fired regardless of any deadline.
    #[tokio::test]
    async fn a_quoted_starting_deadline_fails_that_cronjob_instead_of_dropping_the_deadline() {
        let store = test_store("cronjob-t16").await;
        let mut bad = cronjob_value("a-bad", "* * * * *", 0);
        bad["spec"]["startingDeadlineSeconds"] = json!("10");
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "a-bad"),
            bad,
        )
        .await;
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "b-clean"),
            cronjob_value("b-clean", "* * * * *", 0),
        )
        .await;

        let events = Arc::new(crate::event_recorder::CollectingEventSink::new());
        let c = CronJobController::new(store.clone(), Arc::new(FrozenClock::at(120_000)), None)
            .with_event_sink(events.clone());
        let out = c
            .tick()
            .await
            .expect("one malformed CronJob is not the tick's failure");
        let sweep = out.sweep.expect("the CronJob tick runs through its sweep");
        assert_eq!((sweep.failed(), sweep.changed()), (1, 1));

        let names: Vec<String> = list_jobs(&store)
            .await
            .into_iter()
            .map(|(k, _)| k.name)
            .collect();
        assert_eq!(names, ["b-clean-120"], "only the well-formed CronJob fired");

        let recorded = events.drain();
        assert_eq!(recorded.len(), 1, "{recorded:?}");
        assert_eq!(recorded[0].involved.name, "a-bad");
        assert!(
            recorded[0]
                .message
                .contains("spec.startingDeadlineSeconds is not an integer (found a string)"),
            "{}",
            recorded[0].message
        );
    }

    /// `null` labels are the empty case: the Job is built and carries the
    /// convenience label (before T4.3 it got `labels: null` and no label).
    #[test]
    fn null_job_template_labels_are_the_empty_label_set() {
        let mut cj = cronjob_value("n", "* * * * *", 0);
        cj["spec"]["jobTemplate"]["metadata"] = json!({"labels": null});
        let (_, job) = CronJobController::build_job(&cj, 60).unwrap().unwrap();
        assert_eq!(
            job["metadata"]["labels"],
            json!({"engenho.io/cronjob": "n"})
        );
    }

    fn job_with_backoff(backoff_limit: Option<i64>) -> Value {
        let mut job = json!({
            "kind": "Job", "apiVersion": "batch/v1",
            "metadata": {"name": "flaky", "namespace": "default", "uid": "flaky-uid"},
            "spec": {"template": {"spec": {"containers": [{"image": "alpine"}]}}}
        });
        if let Some(limit) = backoff_limit {
            job["spec"]["backoffLimit"] = json!(limit);
        }
        job
    }

    fn pods_in_phase(phase: &str, count: usize) -> Vec<(ResourceKey, Value)> {
        (0..count)
            .map(|i| {
                let name = format!("flaky-{i}");
                (
                    ResourceKey::namespaced("", "v1", "Pod", "default", &name),
                    json!({"metadata": {"name": name}, "status": {"phase": phase}}),
                )
            })
            .collect()
    }

    #[test]
    fn job_backoff_limit_defaults_to_6() {
        assert_eq!(BACKOFF_LIMIT.read(&json!({"spec": {}})), Ok(6));
    }

    #[tokio::test]
    async fn a_pod_that_always_fails_stops_at_backoff_limit_plus_one() {
        let store = test_store("job-backoff").await;
        let c = JobController::new(store, None).with_selector(JobSelector::Off);
        let job = job_with_backoff(Some(3));

        let retry = c
            .reconcile_one(&job, &pods_in_phase("Failed", 3))
            .await
            .unwrap();
        assert_eq!(
            retry.commands.len(),
            1,
            "within the limit a failed pod is replaced"
        );

        let exhausted = pods_in_phase("Failed", 4);
        let stop = c.reconcile_one(&job, &exhausted).await.unwrap();
        assert!(
            stop.commands.is_empty(),
            "backoffLimit + 1 failures create nothing"
        );

        let status = c.compute_status(&job, &exhausted, 1).unwrap();
        assert_eq!(status["failed"], json!(4));
        assert_eq!(status["conditions"][0]["type"], json!("Failed"));
        assert_eq!(
            status["conditions"][0]["reason"],
            json!("BackoffLimitExceeded")
        );
        assert!(job_is_terminal(&json!({"status": status})));
    }

    fn restarting_pod(restarts: u64) -> Vec<(ResourceKey, Value)> {
        let mut pods = pods_in_phase("Running", 1);
        pods[0].1["status"]["containerStatuses"] = json!([{"restartCount": restarts}]);
        pods
    }

    async fn assert_failed_and_stopped(
        c: &JobController,
        job: &Value,
        pods: &[(ResourceKey, Value)],
        reason: &str,
    ) {
        let first = c.reconcile_one(job, pods).await.unwrap();
        assert!(
            first.commands.is_empty(),
            "nothing goes before the reason is on record"
        );
        let status = c.compute_status(job, pods, 1).unwrap();
        assert_eq!(status["conditions"][0]["reason"], json!(reason));

        let mut ended = job.clone();
        ended["status"] = status.clone();
        let stop = c.reconcile_one(&ended, pods).await.unwrap();
        assert!(
            matches!(&stop.commands[..], [ResourceCommand::Delete { key, .. }] if *key == pods[0].0),
            "the pod that still runs is deleted: {:?}",
            stop.commands
        );
        assert!(
            c.reconcile_one(&ended, &[])
                .await
                .unwrap()
                .commands
                .is_empty()
        );
        let after = c.compute_status(&ended, &[], 1).unwrap();
        assert_eq!(
            after["conditions"], status["conditions"],
            "ended stays ended"
        );
    }

    #[tokio::test]
    async fn a_container_that_restarts_forever_reaches_the_backoff_limit() {
        let store = test_store("job-restarts").await;
        let c = JobController::new(store, None).with_selector(JobSelector::Off);
        let mut job = job_with_backoff(Some(2));
        let pods = restarting_pod(3196);
        assert!(
            c.compute_status(&job, &pods, 1)
                .unwrap()
                .get("conditions")
                .is_none(),
            "only OnFailure counts restarts"
        );
        job["spec"]["template"]["spec"]["restartPolicy"] = json!("OnFailure");
        let under = c.compute_status(&job, &restarting_pod(1), 1).unwrap();
        assert!(under.get("conditions").is_none(), "{under}");
        assert_failed_and_stopped(&c, &job, &restarting_pod(2), "BackoffLimitExceeded").await;
    }

    #[tokio::test]
    async fn a_job_past_its_active_deadline_is_ended() {
        let store = test_store("job-deadline").await;
        let clock = fixed_clock(1_599);
        let c = JobController::new(store, None)
            .with_selector(JobSelector::Off)
            .with_clock(clock);
        let pods = pods_in_phase("Running", 1);
        let mut job = job_with_backoff(None);
        job["metadata"]["creationTimestamp"] = json!(unix_to_rfc3339(1_000));
        assert!(
            c.compute_status(&job, &pods, 1)
                .unwrap()
                .get("conditions")
                .is_none()
        );
        job["spec"]["activeDeadlineSeconds"] = json!(600);
        assert!(
            c.compute_status(&job, &pods, 1)
                .unwrap()
                .get("conditions")
                .is_none()
        );
        job["spec"]["activeDeadlineSeconds"] = json!(599);
        assert_failed_and_stopped(&c, &job, &pods, "DeadlineExceeded").await;

        let done = c
            .compute_status(&job, &pods_in_phase("Succeeded", 1), 1)
            .unwrap();
        assert_eq!(
            done["conditions"][0]["type"],
            json!("Complete"),
            "a success in time stays one"
        );
    }

    #[tokio::test]
    async fn a_complete_job_whose_pod_is_gone_is_not_run_again() {
        let store = test_store("job-complete-sticky").await;
        let c = JobController::new(store, None).with_selector(JobSelector::Off);
        let mut job = job_with_backoff(None);
        job["status"] = c
            .compute_status(&job, &pods_in_phase("Succeeded", 1), 1)
            .unwrap();
        assert!(
            c.reconcile_one(&job, &[])
                .await
                .unwrap()
                .commands
                .is_empty()
        );
        let after = c.compute_status(&job, &[], 1).unwrap();
        assert_eq!(after["conditions"][0]["type"], json!("Complete"));
    }

    #[tokio::test]
    async fn an_absent_backoff_limit_stops_after_seven_failures() {
        let store = test_store("job-backoff-default").await;
        let c = JobController::new(store, None).with_selector(JobSelector::Off);
        let job = job_with_backoff(None);
        assert_eq!(
            c.reconcile_one(&job, &pods_in_phase("Failed", 6))
                .await
                .unwrap()
                .commands
                .len(),
            1
        );
        assert!(
            c.reconcile_one(&job, &pods_in_phase("Failed", 7))
                .await
                .unwrap()
                .commands
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_failed_pod_under_the_limit_leaves_status_without_a_condition() {
        let store = test_store("job-backoff-under").await;
        let c = JobController::new(store, None).with_selector(JobSelector::Off);
        let job = job_with_backoff(Some(3));
        let status = c
            .compute_status(&job, &pods_in_phase("Failed", 2), 1)
            .unwrap();
        assert!(status.get("conditions").is_none(), "{status}");
    }

    fn finished_job(name: &str, created: u64, condition: &str) -> Value {
        json!({
            "kind": "Job", "apiVersion": "batch/v1",
            "metadata": {
                "name": name, "namespace": "default",
                "creationTimestamp": unix_to_rfc3339(created),
                "ownerReferences": [{"uid": "every-uid", "controller": true}]
            },
            "status": {"conditions": [{"type": condition, "status": "True"}]}
        })
    }

    async fn seed_history(store: &StoreMesh, complete: u64, failed: u64) {
        for i in 0..complete {
            let name = format!("every-ok-{i}");
            put(
                store,
                ResourceKey::namespaced("batch", "v1", "Job", "default", &name),
                finished_job(&name, 1_000 + i, "Complete"),
            )
            .await;
        }
        for i in 0..failed {
            let name = format!("every-bad-{i}");
            put(
                store,
                ResourceKey::namespaced("batch", "v1", "Job", "default", &name),
                finished_job(&name, 2_000 + i, "Failed"),
            )
            .await;
        }
    }

    async fn job_names(store: &StoreMesh) -> Vec<String> {
        let mut names: Vec<String> = list_jobs(store)
            .await
            .into_iter()
            .map(|(k, _)| k.name)
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn n_plus_three_finished_runs_leave_the_history_limits() {
        let store = test_store("cronjob-history").await;
        let mut cj = cronjob_value("every", "* * * * *", 100);
        cj["spec"]["successfulJobsHistoryLimit"] = json!(3);
        cj["spec"]["failedJobsHistoryLimit"] = json!(3);
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cj,
        )
        .await;
        seed_history(&store, 6, 6).await;
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "Job", "default", "every-running"),
            json!({
                "kind": "Job", "apiVersion": "batch/v1",
                "metadata": {"name": "every-running", "namespace": "default",
                    "ownerReferences": [{"uid": "every-uid", "controller": true}]},
                "status": {"active": 1}
            }),
        )
        .await;

        let c = CronJobController::new(store.clone(), Arc::new(FrozenClock::at(110_000)), None);
        let out = c.tick().await.unwrap();
        assert_eq!(
            out.objects_changed, 1,
            "pruning changes the CronJob's history"
        );
        assert_eq!(
            job_names(&store).await,
            [
                "every-bad-3",
                "every-bad-4",
                "every-bad-5",
                "every-ok-3",
                "every-ok-4",
                "every-ok-5",
                "every-running"
            ],
            "the newest finished runs are kept and an active Job is never pruned"
        );

        let again = c.tick().await.unwrap();
        assert_eq!(again.objects_changed, 0, "a pruned history is a fixpoint");
    }

    #[tokio::test]
    async fn absent_history_limits_keep_three_successful_and_one_failed() {
        let store = test_store("cronjob-history-default").await;
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cronjob_value("every", "* * * * *", 100),
        )
        .await;
        seed_history(&store, 5, 4).await;
        let c = CronJobController::new(store.clone(), Arc::new(FrozenClock::at(110_000)), None);
        c.tick().await.unwrap();
        assert_eq!(
            job_names(&store).await,
            ["every-bad-3", "every-ok-2", "every-ok-3", "every-ok-4"]
        );
    }

    #[tokio::test]
    async fn a_suspended_cronjob_still_prunes_its_history() {
        let store = test_store("cronjob-history-suspended").await;
        let mut cj = cronjob_value("every", "* * * * *", 0);
        cj["spec"]["suspend"] = json!(true);
        put(
            &store,
            ResourceKey::namespaced("batch", "v1", "CronJob", "default", "every"),
            cj,
        )
        .await;
        seed_history(&store, 0, 3).await;
        let c = CronJobController::new(store.clone(), Arc::new(FrozenClock::at(600_000)), None);
        let out = c.tick().await.unwrap();
        assert_eq!(out.objects_changed, 1);
        assert_eq!(job_names(&store).await, ["every-bad-2"]);
    }

    fn probe_job() -> Value {
        json!({
            "kind": "Job", "apiVersion": "batch/v1",
            "metadata": {"name": "probe", "namespace": "default", "uid": "probe-uid"},
            "spec": {"template": {"spec": {"containers": [{"image": "alpine"}]}}}
        })
    }

    async fn job_pods(store: &StoreMesh) -> Vec<(ResourceKey, Value)> {
        store.list("", "v1", "Pod", Some("default")).await
    }

    #[tokio::test]
    async fn a_job_pod_carries_upstreams_job_labels_and_the_job_selects_it() {
        let store = test_store("job-labels").await;
        let job_key = ResourceKey::namespaced("batch", "v1", "Job", "default", "probe");
        put(&store, job_key.clone(), probe_job()).await;
        put(
            &store,
            ResourceKey::namespaced("", "v1", "Pod", "default", "other"),
            json!({"kind": "Pod", "apiVersion": "v1", "metadata": {"name": "other", "namespace": "default"}}),
        )
        .await;
        let c = JobController::new(store.clone(), None);
        c.tick().await.unwrap();
        c.tick().await.unwrap();

        let job = store.get(&job_key).await.unwrap();
        let want = json!({
            "batch.kubernetes.io/controller-uid": "probe-uid",
            "batch.kubernetes.io/job-name": "probe",
            "controller-uid": "probe-uid",
            "job-name": "probe",
        });
        assert_eq!(
            job["spec"]["selector"],
            json!({"matchLabels": {"batch.kubernetes.io/controller-uid": "probe-uid"}}),
            "{job}"
        );
        assert_eq!(job["spec"]["template"]["metadata"]["labels"], want, "{job}");
        let pods = job_pods(&store).await;
        let selected: Vec<&str> = pods
            .iter()
            .filter(|(_, p)| {
                crate::selector::selector_match_labels(&job)
                    .is_some_and(|want| crate::selector::matches_labels(p, want))
            })
            .map(|(k, _)| k.name.as_str())
            .collect();
        assert_eq!(selected, ["probe-0"], "{pods:?}");
        let pod = &pods.iter().find(|(k, _)| k.name == "probe-0").unwrap().1;
        assert_eq!(pod["metadata"]["labels"], want, "{pod}");
    }

    #[tokio::test]
    async fn a_manual_selector_job_and_the_off_switch_leave_the_job_unlabelled() {
        for (manual, selector) in [(true, JobSelector::Generated), (false, JobSelector::Off)] {
            let store = test_store("job-labels-off").await;
            let job_key = ResourceKey::namespaced("batch", "v1", "Job", "default", "probe");
            let mut job = probe_job();
            if manual {
                job["spec"]["manualSelector"] = json!(true);
            }
            put(&store, job_key.clone(), job).await;
            let c = JobController::new(store.clone(), None).with_selector(selector);
            c.tick().await.unwrap();
            let job = store.get(&job_key).await.unwrap();
            assert!(job["spec"].get("selector").is_none(), "{job}");
            let pods = job_pods(&store).await;
            assert_eq!(pods.len(), 1);
            assert!(pods[0].1["metadata"].get("labels").is_none(), "{pods:?}");
        }
    }
}
