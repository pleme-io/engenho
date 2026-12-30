//! `DeploymentController` — reconciles Deployments into
//! `ReplicaSets`.
//!
//! K8s rule:
//!   * each Deployment owns 1..N `ReplicaSets` via ownerReferences
//!   * the CURRENT `ReplicaSet` is the one whose `spec.template` EQUALS the
//!     Deployment's, ignoring the `pod-template-hash` label (upstream's
//!     `EqualIgnoreHash`, see [`crate::pod_template`]) — the hash only
//!     names a new one
//!   * older `ReplicaSets` are kept around at `replicas=0` so
//!     `kubectl rollout undo` still works (revision history)
//!
//! R9.5 implementation (this file):
//!   1. For each Deployment, normalize its template.
//!   2. Find owned `ReplicaSets` (via uid).
//!   3. Pick the current one: an owned RS running an equal template
//!      ([`current_replicaset`]). If there is none, create one, named by the
//!      template's hash.
//!   4. Move the current RS towards `Deployment.spec.replicas` and every
//!      other owned RS towards 0 (revision history retained): within the
//!      Deployment's own strategy ([`rollout`]), or all at once
//!      ([`Rollouts`]).
//!
//! Skips: paused rollouts.

use std::sync::Arc;

use async_trait::async_trait;
use engenho_store::{
    StoreMesh,
    command::{Reason, ResourceCommand},
    resource::ResourceKey,
};
use serde_json::{Value, json};

use crate::error::ControllerError;
use crate::event_recorder::Reason as EventReason;
use crate::label_selector::LabelSelector;
use crate::meta::{DefaultedInt, ObjectMeta, REPLICAS, ShapeError, warn_unreadable};
use crate::owned_children::{OwnedChildrenReconciler, ParentGvk, ReconcileDelta};
use crate::owner::{owner_ref_for, set_owner_reference};
use crate::pod_template::{NormalizedTemplate, POD_TEMPLATE_HASH_LABEL, TemplateHash};
use crate::reads::gvk;
use crate::sweep::{Sweep, impl_sweep_event_sink};
use engenho_types::kind::GroupVersionKind;

/// The counts a `ReplicaSet`'s controller writes into its status, which a
/// Deployment's status sums. Absent is 0: a `ReplicaSet` the controller
/// has not reported on yet has observed no replicas.
const RS_STATUS_REPLICAS: DefaultedInt = DefaultedInt::new(&["status", "replicas"], 0);
const RS_STATUS_READY: DefaultedInt = DefaultedInt::new(&["status", "readyReplicas"], 0);
const RS_STATUS_AVAILABLE: DefaultedInt = DefaultedInt::new(&["status", "availableReplicas"], 0);

/// How a changed template replaces the pods of the one before.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rollouts {
    /// As the Deployment's strategy says: new pods within `maxSurge`, old ones
    /// taken away only while `maxUnavailable` leaves enough of them.
    Budget,
    /// The new count is asked for and every old one is scaled to 0 in one
    /// step. For pods that share one machine's ports: a new one cannot be
    /// ready while the old one holds the port.
    AtOnce,
}

/// One `ReplicaSet` of a rollout: the count it is asked for, and how many of
/// its pods are there and available.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Part {
    asked: i64,
    there: i64,
    available: i64,
}

impl Part {
    fn of(rs: &Value) -> Result<Self, ShapeError> {
        let asked = REPLICAS.read(rs)?;
        Ok(Self {
            asked,
            there: RS_STATUS_REPLICAS.read(rs)?,
            // The status is written after the count: pods that are to go are
            // not counted on.
            available: RS_STATUS_AVAILABLE.read(rs)?.clamp(0, asked.max(0)),
        })
    }
}

/// The counts to ask for next: of the new `ReplicaSet`, `None` while it must
/// not be made yet, and of each old one. Upstream's `rolloutRolling` and
/// `rolloutRecreate`: at most `maxSurge` pods more than desired, never fewer
/// available than `maxUnavailable` leaves, and an old pod that serves nobody
/// goes before one that does.
fn rollout(d: &Value, desired: i64, new: Option<Part>, old: &[Part]) -> (Option<i64>, Vec<i64>) {
    let strategy = d.pointer("/spec/strategy");
    if strategy.and_then(|s| s.get("type")) == Some(&json!("Recreate")) {
        let gone = old.iter().all(|part| part.asked == 0 && part.there == 0);
        let next = if gone {
            Some(desired)
        } else {
            new.map(|part| part.asked)
        };
        return (next, vec![0; old.len()]);
    }
    let surge = strategy.and_then(|s| s.pointer("/rollingUpdate/maxSurge"));
    let most = desired.saturating_add(scaled(surge, desired, true, 25));
    let new = new.unwrap_or_default();
    let of_old: i64 = old.iter().map(|part| part.asked).sum();
    let room = (most - new.asked - of_old).max(0);
    let next = if new.asked >= desired {
        desired
    } else {
        desired.min(new.asked.saturating_add(room))
    };

    let least = desired - max_unavailable(d, desired);
    let new_available = new.available.min(next);
    let mut may_go = (of_old + new_available - least).max(0);
    let mut counts: Vec<i64> = old.iter().map(|part| part.asked).collect();
    for (count, part) in counts.iter_mut().zip(old) {
        let idle = (part.asked - part.available).min(may_go);
        *count -= idle;
        may_go -= idle;
    }
    let available: i64 = old.iter().map(|part| part.available).sum();
    let mut spare = (available + new_available - least).clamp(0, may_go);
    for (count, part) in counts.iter_mut().zip(old) {
        let gone = part.available.min(*count).min(spare);
        *count -= gone;
        spare -= gone;
    }
    (Some(next), counts)
}

pub struct DeploymentController {
    store: Arc<StoreMesh>,
    namespace: Option<String>,
    rollouts: Rollouts,
    /// Per-Deployment isolation (`ReplicaSetCreateError` on an Item
    /// failure). The `ReplicaSet` body is built fresh, so the owner-reference
    /// write cannot meet a wrong shape today; the failure path is the
    /// family's, shared through the blanket.
    sweep: Sweep,
}

impl_sweep_event_sink!(DeploymentController);
crate::sweep::impl_admission!(DeploymentController);

impl DeploymentController {
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, namespace: Option<String>) -> Self {
        Self {
            store,
            namespace,
            rollouts: Rollouts::AtOnce,
            sweep: Sweep::new("deployment-controller", EventReason::ReplicaSetCreateError),
        }
    }

    /// Choose how a changed template replaces the pods of the one before.
    #[must_use]
    pub const fn with_rollouts(mut self, rollouts: Rollouts) -> Self {
        self.rollouts = rollouts;
        self
    }

    /// Build a `ReplicaSet` object from a Deployment + chosen
    /// template hash. The RS's `spec.template` is the
    /// Deployment's, and its `spec.replicas` is `replicas` — the
    /// Deployment's count, already read (a malformed one never gets
    /// here); the RS gets the deployment's labels +
    /// a `pod-template-hash` label for kubectl-rollout-friendly
    /// debugging.
    fn build_replicaset_from(
        d: &Value,
        hash: TemplateHash,
        replicas: i64,
    ) -> Option<(String, Value)> {
        let d_name = d.name()?;
        // The child ReplicaSet lives in the SAME namespace as its parent
        // Deployment — never the controller's scope namespace (an
        // all-namespace controller has none). A namespaced Deployment with
        // no metadata.namespace is impossible past admission, but default
        // defensively so the key + the object can never disagree.
        let d_namespace = d
            .namespace()
            .map_or_else(|| "default".to_string(), std::borrow::ToOwned::to_owned);
        let mut template = d.get("spec").and_then(|s| s.get("template"))?.clone();
        let hash = hash.to_string();
        template["metadata"]["labels"][POD_TEMPLATE_HASH_LABEL] = json!(hash);
        let labels = template["metadata"]["labels"].clone();
        let mut selector = d.pointer("/spec/selector").cloned().unwrap_or_default();
        selector["matchLabels"][POD_TEMPLATE_HASH_LABEL] = json!(hash);
        let rs_name = format!("{d_name}-{hash}");
        let value = json!({
            "kind": "ReplicaSet",
            "apiVersion": "apps/v1",
            "metadata": {
                "name": rs_name,
                "namespace": d_namespace,
                "labels": labels
            },
            "spec": {
                "replicas": replicas,
                "selector": selector,
                "template": template
            }
        });
        Some((rs_name, value))
    }

    /// The `(replicas, ready, available)` a `ReplicaSet`'s status reports
    /// — Deployment status sums these across its current-template RS(es).
    ///
    /// # Errors
    ///
    /// [`ShapeError::NotAnInteger`] when one of them is not an integer.
    fn rs_status_counts(rs: &Value) -> Result<(i64, i64, i64), ShapeError> {
        Ok((
            RS_STATUS_REPLICAS.read(rs)?,
            RS_STATUS_READY.read(rs)?,
            RS_STATUS_AVAILABLE.read(rs)?,
        ))
    }
}

#[async_trait]
impl OwnedChildrenReconciler for DeploymentController {
    fn name(&self) -> &'static str {
        "deployment"
    }

    fn parent_gvk(&self) -> ParentGvk {
        ParentGvk::new("apps", "v1", "Deployment", "apps/v1")
    }

    fn claims(&self, d: &Value) -> Option<LabelSelector> {
        let read = LabelSelector::read(d.pointer("/spec/selector")?);
        (read != LabelSelector::default()).then_some(read)
    }

    fn child_kinds(&self) -> &'static [GroupVersionKind] {
        const CHILD_KINDS: &[GroupVersionKind] = &[gvk("apps", "v1", "ReplicaSet")];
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
        d_value: &Value,
        owned_rs: &[(ResourceKey, Value)],
    ) -> Result<ReconcileDelta, ControllerError> {
        // A `spec.replicas` that is not an integer fails this Deployment
        // (an Event on it) with nothing created or scaled — never scaled
        // to the default's 1.
        let desired_replicas = REPLICAS.read(d_value)?;
        // No template / owner-ref → nothing to do this tick (the parent
        // is freshly minted; the blanket already skipped no-uid parents).
        let Some(template) = NormalizedTemplate::of_spec_template(d_value) else {
            return Ok(ReconcileDelta::none());
        };
        let Some(owner_ref) = owner_ref_for(d_value, "apps/v1", "Deployment") else {
            return Ok(ReconcileDelta::none());
        };

        let ns = self.namespace.as_deref();
        let mut commands = Vec::new();
        let current = current_replicaset(&template, owned_rs);
        let current_key = current.map(|(k, _)| k);

        if d_value.pointer("/spec/paused") == Some(&Value::Bool(true)) {
            // A paused one keeps its count, and its template waits.
            if let Some((rs_key, rs)) = current.or_else(|| only_running(owned_rs))
                && REPLICAS.read(rs)? != desired_replicas
            {
                commands.push(ResourceCommand::patch(
                    rs_key.clone(),
                    json!({"spec": {"replicas": desired_replicas}}),
                    Reason::Controller,
                ));
            }
            return Ok(ReconcileDelta::from_commands(commands));
        }

        // A new count in the middle of a rollout is shared out first; the
        // rollout goes on from there.
        if let Some(shared) = shared_out(d_value, current, owned_rs, desired_replicas) {
            return Ok(ReconcileDelta::from_commands(shared));
        }

        let mut old = Vec::new();
        // Every owned RS but the current one is on its way to 0 (revision
        // history retained at replicas=0) — including a second RS running an equal
        // template, whose pods would otherwise run on top of the current
        // one's. An RS's absent count is the API's 1 — the count its own
        // controller runs — so an absent one is still scaled down. An RS
        // whose count is malformed is left alone: its controller does
        // nothing with it either, and says so on it.
        for (rs_key, rs_value) in owned_rs {
            if current_key == Some(rs_key) {
                continue;
            }
            match Part::of(rs_value) {
                Ok(part) => old.push((rs_key, part)),
                Err(e) => warn_unreadable("deployment", &rs_key.label(), &e),
            }
        }
        let new = current.map(|(rs_key, rs)| (rs_key, Part::of(rs)));
        let parts: Vec<Part> = old.iter().map(|(_, part)| *part).collect();
        let (next, counts) = match (self.rollouts, &new) {
            (Rollouts::AtOnce, _) => (Some(desired_replicas), vec![0; old.len()]),
            // How many new pods there are is unknown, so none of the old may go.
            (Rollouts::Budget, Some((_, Err(_)))) => {
                (None, parts.iter().map(|part| part.asked).collect())
            }
            (Rollouts::Budget, _) => {
                let new = new
                    .as_ref()
                    .and_then(|(_, part)| part.as_ref().ok().copied());
                rollout(d_value, desired_replicas, new, &parts)
            }
        };
        for ((rs_key, part), count) in old.iter().zip(counts) {
            if part.asked != count {
                commands.push(ResourceCommand::patch(
                    (*rs_key).clone(),
                    json!({"spec": {"replicas": count}}),
                    Reason::Controller,
                ));
            }
        }

        // Ensure the current-template RS exists + has the right replica
        // count.
        match new {
            Some((rs_key, part)) => match part {
                Ok(part) => {
                    let next = next.unwrap_or(part.asked);
                    if part.asked != next {
                        commands.push(ResourceCommand::patch(
                            rs_key.clone(),
                            json!({"spec": {"replicas": next}}),
                            Reason::Controller,
                        ));
                    }
                }
                Err(e) => warn_unreadable("deployment", &rs_key.label(), &e),
            },
            None => {
                // The hash only NAMES the new RS. `None` is a template that
                // cannot be serialized, which a `Value` never is.
                if let Some(next) = next
                    && let Some((rs_name, mut rs_value)) = template
                        .naming_hash()
                        .and_then(|hash| Self::build_replicaset_from(d_value, hash, next))
                {
                    let revision = next_revision(owned_rs);
                    rs_value["metadata"]["annotations"] =
                        annotations_for(d_value, revision, desired_replicas);
                    commands.extend(say_revision(d_value, revision));
                    set_owner_reference(&mut rs_value, owner_ref.clone())?;
                    // Key the RS under the PARENT Deployment's namespace —
                    // the same namespace the blanket gathers `owned_rs` from
                    // (by owner-ref).
                    let rs_ns = crate::owned_children::child_namespace(d_value, ns);
                    let rs_key =
                        ResourceKey::namespaced("apps", "v1", "ReplicaSet", &rs_ns, &rs_name);
                    commands.push(ResourceCommand::Put {
                        key: rs_key,
                        value: rs_value,
                        expected: None,
                        reason: Reason::Controller,
                    });
                }
            }
        }

        if let Some((rs_key, rs)) = current {
            commands.extend(tell_revision(
                d_value,
                rs_key,
                rs,
                owned_rs,
                desired_replicas,
            ));
        }
        commands.extend(past_the_limit(d_value, current_key, owned_rs));
        Ok(ReconcileDelta::from_commands(commands))
    }

    fn compute_status(
        &self,
        d_value: &Value,
        owned_rs_after: &[(ResourceKey, Value)],
        observed_generation: i64,
    ) -> Option<Value> {
        // Read the status the RS controller wrote. `replicas`, `ready` and
        // `available` sum across every owned RS, so a client that waits for a
        // rollout sees the old pods still there; `updatedReplicas` counts
        // those of the current template. A count of the current one that
        // cannot be read writes no status this pass: a sum with a guessed
        // term would be reported as observed.
        let template = NormalizedTemplate::of_spec_template(d_value)?;
        let (mut replicas, mut ready, mut available, mut updated) = (0_i64, 0_i64, 0_i64, 0_i64);
        for (rs_key, rs) in owned_rs_after {
            let is_current = runs_template(rs, &template);
            match Self::rs_status_counts(rs) {
                Ok((r, rd, av)) => {
                    replicas = replicas.saturating_add(r);
                    ready = ready.saturating_add(rd);
                    available = available.saturating_add(av);
                    if is_current {
                        updated = updated.saturating_add(r);
                    }
                }
                Err(e) => {
                    warn_unreadable("deployment", &rs_key.label(), &e);
                    if is_current {
                        return None;
                    }
                }
            }
        }
        let desired = REPLICAS.read(d_value).ok()?;
        let current_rs =
            current_replicaset(&template, owned_rs_after).and_then(|(_, rs)| rs.name());
        let conditions = conditions(
            d_value,
            Counts {
                desired,
                replicas,
                updated,
                available,
            },
            current_rs,
            &engenho_types::time::now_rfc3339_utc(),
        );
        Some(crate::status::omit_zeros(
            json!({
                "replicas": replicas,
                "readyReplicas": ready,
                "availableReplicas": available,
                "updatedReplicas": updated,
                "observedGeneration": observed_generation,
                "conditions": conditions,
            }),
            &[
                "replicas",
                "readyReplicas",
                "availableReplicas",
                "updatedReplicas",
            ],
        ))
    }
}

/// How a `Deployment` and its `ReplicaSet`s name a revision of its template.
const REVISION: &str = "deployment.kubernetes.io/revision";
const DESIRED: &str = "deployment.kubernetes.io/desired-replicas";
const MOST: &str = "deployment.kubernetes.io/max-replicas";
/// The annotations of a `Deployment` its `ReplicaSet`s do not repeat.
const NOT_REPEATED: [&str; 5] = [
    "kubectl.kubernetes.io/last-applied-configuration",
    REVISION,
    "deployment.kubernetes.io/revision-history",
    DESIRED,
    MOST,
];

fn revision_of(object: &Value) -> u64 {
    object["metadata"]["annotations"][REVISION]
        .as_str()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

fn next_revision(owned: &[(ResourceKey, Value)]) -> u64 {
    owned
        .iter()
        .map(|(_, rs)| revision_of(rs))
        .max()
        .unwrap_or(0)
        + 1
}

fn annotations_for(d: &Value, revision: u64, desired: i64) -> Value {
    let mut said = d["metadata"]["annotations"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    said.retain(|name, _| !NOT_REPEATED.contains(&name.as_str()));
    let surge = d.pointer("/spec/strategy/rollingUpdate/maxSurge");
    let most = if d.pointer("/spec/strategy/type") == Some(&json!("Recreate")) {
        desired
    } else {
        desired + scaled(surge, desired, true, 25)
    };
    said.insert(REVISION.into(), json!(revision.to_string()));
    said.insert(DESIRED.into(), json!(desired.to_string()));
    said.insert(MOST.into(), json!(most.to_string()));
    Value::Object(said)
}

/// Say on the current `ReplicaSet`, and on the `Deployment`, which revision
/// this is. One that is gone back to becomes the newest again.
fn tell_revision(
    d: &Value,
    rs_key: &ResourceKey,
    rs: &Value,
    owned: &[(ResourceKey, Value)],
    desired: i64,
) -> Vec<ResourceCommand> {
    let newest_other = owned
        .iter()
        .filter(|(key, _)| key != rs_key)
        .map(|(_, other)| revision_of(other))
        .max()
        .unwrap_or(0);
    let mine = revision_of(rs);
    let revision = if mine > newest_other {
        mine
    } else {
        newest_other + 1
    };
    let mut out = Vec::new();
    let wanted = annotations_for(d, revision, desired);
    let missing = wanted.as_object().is_some_and(|wanted| {
        wanted
            .iter()
            .any(|(name, said)| rs["metadata"]["annotations"][name] != *said)
    });
    if missing {
        out.push(ResourceCommand::patch(
            rs_key.clone(),
            json!({ "metadata": { "annotations": wanted } }),
            Reason::Controller,
        ));
    }
    out.extend(say_revision(d, revision));
    out
}

/// Say on `d` itself which revision it is at, unless it says so.
fn say_revision(d: &Value, revision: u64) -> Option<ResourceCommand> {
    let (Some(name), Some(namespace)) = (d.name(), d.namespace()) else {
        return None;
    };
    (revision_of(d) != revision).then(|| {
        ResourceCommand::patch(
            ResourceKey::namespaced("apps", "v1", "Deployment", namespace, name),
            json!({ "metadata": { "annotations": { REVISION: revision.to_string() } } }),
            Reason::Controller,
        )
    })
}

/// What a `ReplicaSet` is given of a count that changed while several of them
/// have pods: in proportion to its size, the rounding's remainder to the
/// largest, as upstream's `scale` does. `None` when the count did not change,
/// or one `ReplicaSet` alone is to have it.
fn shared_out(
    d: &Value,
    current: Option<&(ResourceKey, Value)>,
    owned: &[(ResourceKey, Value)],
    desired: i64,
) -> Option<Vec<ResourceCommand>> {
    let told = |rs: &Value, name: &str| {
        rs["metadata"]["annotations"][name]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
    };
    let count = |rs: &Value| REPLICAS.read(rs).unwrap_or(0);
    let mut sets: Vec<&(ResourceKey, Value)> =
        owned.iter().filter(|(_, rs)| count(rs) > 0).collect();
    let changed = sets
        .iter()
        .any(|(_, rs)| told(rs, DESIRED).is_some_and(|was| was != desired));
    let is_done = current.is_some_and(|(_, rs)| {
        count(rs) == desired && told(rs, DESIRED) == Some(desired) && {
            let available = rs["status"]["availableReplicas"].as_i64().unwrap_or(0);
            available == desired
        }
    });
    let recreates = d.pointer("/spec/strategy/type") == Some(&json!("Recreate"));
    if !changed || is_done || recreates || sets.len() < 2 {
        return None;
    }
    let surge = d.pointer("/spec/strategy/rollingUpdate/maxSurge");
    let most = if desired > 0 {
        desired + scaled(surge, desired, true, 25)
    } else {
        0
    };
    let to_add = most - sets.iter().map(|(_, rs)| count(rs)).sum::<i64>();
    sets.sort_by_key(|(key, rs)| {
        let newest_first = if to_add > 0 { -1 } else { 1 };
        let revision = i64::try_from(revision_of(rs)).unwrap_or(i64::MAX);
        (-count(rs), newest_first * revision, key.name.clone())
    });
    let part = |rs: &Value| {
        let has = count(rs);
        if desired == 0 {
            return -has;
        }
        let before = told(rs, MOST)
            .filter(|n| *n > 0)
            .or_else(|| d["status"]["replicas"].as_i64().filter(|n| *n > 0));
        // Halves away from zero, as Go's `math.Round`.
        before.map_or(0, |before| (2 * has * most + before) / (2 * before) - has)
    };
    let mut added = 0;
    let mut sizes: Vec<i64> = Vec::new();
    for (_, rs) in &sets {
        let left = to_add - added;
        let gets = match to_add.signum() {
            1 => part(rs).min(left),
            -1 => part(rs).max(left),
            _ => 0,
        };
        added += gets;
        sizes.push(count(rs) + gets);
    }
    if let Some(largest) = sizes.first_mut() {
        *largest = (*largest + to_add - added).max(0);
    }
    Some(
        sets.into_iter()
            .zip(sizes)
            .map(|((key, _), size)| {
                ResourceCommand::patch(
                    key.clone(),
                    json!({
                        "metadata": { "annotations": {
                            DESIRED: desired.to_string(), MOST: most.to_string() } },
                        "spec": { "replicas": size },
                    }),
                    Reason::Controller,
                )
            })
            .collect(),
    )
}

/// The old `ReplicaSet`s, all their pods gone, that `revisionHistoryLimit`
/// does not keep: the oldest go first.
fn past_the_limit(
    d: &Value,
    current: Option<&ResourceKey>,
    owned: &[(ResourceKey, Value)],
) -> Vec<ResourceCommand> {
    let limit = d
        .pointer("/spec/revisionHistoryLimit")
        .and_then(Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(10);
    let empty = |rs: &Value| {
        rs["spec"]["replicas"] == 0 && RS_STATUS_REPLICAS.read(rs).is_ok_and(|there| there == 0)
    };
    let mut old: Vec<_> = owned
        .iter()
        .filter(|(key, rs)| current.is_some() && current != Some(key) && !rs.is_terminating())
        .collect();
    let over = old.len().saturating_sub(limit);
    old.sort_by_key(|(key, rs)| (revision_of(rs), key.name.clone()));
    old.into_iter()
        .take(over)
        .filter(|(_, rs)| empty(rs))
        .map(|(key, _)| ResourceCommand::delete(key.clone(), Reason::Controller))
        .collect()
}

/// The one `ReplicaSet` that has pods, when there is one and no more.
fn only_running(owned: &[(ResourceKey, Value)]) -> Option<&(ResourceKey, Value)> {
    let mut running = owned
        .iter()
        .filter(|(_, rs)| REPLICAS.read(rs).is_ok_and(|n| n > 0));
    running.next().filter(|_| running.next().is_none())
}

#[derive(Clone, Copy)]
struct Counts {
    desired: i64,
    replicas: i64,
    updated: i64,
    available: i64,
}

fn scaled(value: Option<&Value>, total: i64, round_up: bool, default_percent: i64) -> i64 {
    let percent = match value {
        Some(Value::Number(n)) => return n.as_i64().unwrap_or(0).max(0),
        Some(Value::String(s)) => s
            .strip_suffix('%')
            .and_then(|p| p.parse::<i64>().ok())
            .unwrap_or(default_percent),
        _ => default_percent,
    };
    let numer = percent.saturating_mul(total);
    if round_up {
        numer.div_euclid(100) + i64::from(numer.rem_euclid(100) != 0)
    } else {
        numer.div_euclid(100)
    }
}

fn max_unavailable(d: &Value, desired: i64) -> i64 {
    let strategy = d.pointer("/spec/strategy");
    let recreate = strategy
        .and_then(|s| s.get("type"))
        .and_then(Value::as_str)
        .is_some_and(|t| t == "Recreate");
    if recreate || desired == 0 {
        return 0;
    }
    let rolling = strategy.and_then(|s| s.get("rollingUpdate"));
    let surge = scaled(rolling.and_then(|r| r.get("maxSurge")), desired, true, 25);
    let mut unavailable = scaled(
        rolling.and_then(|r| r.get("maxUnavailable")),
        desired,
        false,
        25,
    );
    if surge == 0 && unavailable == 0 {
        unavailable = 1;
    }
    unavailable.min(desired)
}

fn conditions(d: &Value, counts: Counts, current_rs: Option<&str>, now: &str) -> Vec<Value> {
    let prior = d
        .pointer("/status/conditions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let carried = |kind: &str, status: &str, reason: &str, message: String| {
        let old = prior.iter().find(|c| c["type"] == kind);
        if let Some(old) = old
            && old["status"] == status
            && old["reason"] == reason
        {
            return old.clone();
        }
        let since = old
            .filter(|o| o["status"] == status)
            .and_then(|o| o.get("lastTransitionTime"))
            .cloned()
            .unwrap_or_else(|| Value::String(now.to_string()));
        json!({
            "type": kind,
            "status": status,
            "lastUpdateTime": now,
            "lastTransitionTime": since,
            "reason": reason,
            "message": message,
        })
    };
    let mut out = Vec::new();
    if counts.available >= counts.desired - max_unavailable(d, counts.desired) {
        out.push(carried(
            "Available",
            "True",
            "MinimumReplicasAvailable",
            "Deployment has minimum availability.".to_string(),
        ));
    } else {
        out.push(carried(
            "Available",
            "False",
            "MinimumReplicasUnavailable",
            "Deployment does not have minimum availability.".to_string(),
        ));
    }
    if let Some(rs) = current_rs {
        let complete = counts.updated == counts.desired
            && counts.replicas == counts.desired
            && counts.available == counts.desired;
        out.push(if complete {
            carried(
                "Progressing",
                "True",
                "NewReplicaSetAvailable",
                format!("ReplicaSet {rs:?} has successfully progressed."),
            )
        } else {
            carried(
                "Progressing",
                "True",
                "ReplicaSetUpdated",
                format!("ReplicaSet {rs:?} is progressing."),
            )
        });
    }
    out
}

/// Whether `rs` runs `template`: its own `spec.template`, normalized,
/// equals it. The `pod-template-hash` label on either side is ignored, so
/// this holds whatever hash the RS was named by.
fn runs_template(rs: &Value, template: &NormalizedTemplate) -> bool {
    NormalizedTemplate::of_spec_template(rs).as_ref() == Some(template)
}

/// The owned `ReplicaSet` that is a Deployment's current one — upstream's
/// `FindNewReplicaSet`: an RS whose `spec.template` equals `template`,
/// ignoring the `pod-template-hash` label. `None` when no owned RS runs it,
/// the one case in which a new RS is created.
///
/// When more than one runs it (two RSes whose templates differed only in
/// bytes, both created under the old hash matcher), the one holding the
/// most replicas is current, and on a tie the one whose name sorts first.
/// Upstream picks the OLDEST instead; engenho has no gradual rollout, so
/// moving the pods from one RS to another running the same template would
/// be pure churn, and the RS already holding them is the one to keep. A
/// count that cannot be read ranks below every readable one.
#[must_use]
pub fn current_replicaset<'a>(
    template: &NormalizedTemplate,
    owned_rs: &'a [(ResourceKey, Value)],
) -> Option<&'a (ResourceKey, Value)> {
    owned_rs
        .iter()
        .filter(|(_, rs)| runs_template(rs, template))
        .max_by(|(key_a, a), (key_b, b)| {
            REPLICAS
                .read(a)
                .ok()
                .cmp(&REPLICAS.read(b).ok())
                .then_with(|| key_b.name.cmp(&key_a.name))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash_of(d: &Value) -> TemplateHash {
        NormalizedTemplate::of_spec_template(d)
            .and_then(|t| t.naming_hash())
            .expect("a Deployment with a template has a naming hash")
    }

    fn rs(
        name: &str,
        replicas: Option<i64>,
        hash_label: &str,
        template: &Value,
    ) -> (ResourceKey, Value) {
        let mut v = json!({
            "metadata": {"name": name, "labels": {"pod-template-hash": hash_label}},
            "spec": {"template": template}
        });
        if let Some(n) = replicas {
            v["spec"]["replicas"] = json!(n);
        }
        (
            ResourceKey::namespaced("apps", "v1", "ReplicaSet", "default", name),
            v,
        )
    }

    fn web(image: &str) -> Value {
        json!({
            "metadata": {"labels": {"app": "web"}},
            "spec": {"containers": [{"name": "c", "image": image}]}
        })
    }

    fn name_of(found: Option<&(ResourceKey, Value)>) -> Option<&str> {
        found.map(|(k, _)| k.name.as_str())
    }

    #[test]
    fn the_current_replicaset_is_found_by_template_whatever_its_hash_label() {
        let owned = vec![
            rs("web-old", Some(0), "aaaaaaaaaa", &web("web:1")),
            rs(
                "web-cur",
                Some(3),
                "not-a-hash-this-code-made",
                &web("web:2"),
            ),
        ];
        let t = NormalizedTemplate::of(&web("web:2"));
        assert_eq!(name_of(current_replicaset(&t, &owned)), Some("web-cur"));
    }

    #[test]
    fn a_template_no_owned_replicaset_runs_has_no_current_replicaset() {
        let owned = vec![rs("web-old", Some(3), "aaaaaaaaaa", &web("web:1"))];
        let t = NormalizedTemplate::of(&web("web:2"));
        assert!(current_replicaset(&t, &owned).is_none());
    }

    #[test]
    fn a_replicaset_with_no_template_runs_no_template() {
        let (key, mut v) = rs("web-bare", Some(3), "x", &web("web:1"));
        v["spec"]["template"] = Value::Null;
        let t = NormalizedTemplate::of(&Value::Null);
        assert!(current_replicaset(&t, &[(key, v)]).is_none());
    }

    #[test]
    fn of_two_replicasets_running_the_template_the_one_holding_the_pods_is_current() {
        // Two RSes whose templates differ only in bytes — what the hash
        // matcher left behind. The one running the pods stays current, so
        // switching matchers moves no pod.
        let mut byte_different = web("web:1");
        byte_different["spec"]["volumes"] = json!([]);
        let owned = vec![
            rs("web-aaaa", Some(0), "aaaa", &web("web:1")),
            rs("web-bbbb", Some(3), "bbbb", &byte_different),
        ];
        let t = NormalizedTemplate::of(&web("web:1"));
        assert_eq!(name_of(current_replicaset(&t, &owned)), Some("web-bbbb"));
    }

    #[test]
    fn a_tie_goes_to_the_name_that_sorts_first_in_any_order() {
        let a = rs("web-aaaa", Some(2), "aaaa", &web("web:1"));
        let b = rs("web-bbbb", Some(2), "bbbb", &web("web:1"));
        let t = NormalizedTemplate::of(&web("web:1"));
        let forward = vec![a.clone(), b.clone()];
        let backward = vec![b, a];
        assert_eq!(name_of(current_replicaset(&t, &forward)), Some("web-aaaa"));
        assert_eq!(name_of(current_replicaset(&t, &backward)), Some("web-aaaa"));
    }

    #[test]
    fn an_absent_count_is_the_api_one_and_outranks_zero() {
        let owned = vec![
            rs("web-aaaa", Some(0), "aaaa", &web("web:1")),
            rs("web-bbbb", None, "bbbb", &web("web:1")),
        ];
        let t = NormalizedTemplate::of(&web("web:1"));
        assert_eq!(name_of(current_replicaset(&t, &owned)), Some("web-bbbb"));
    }

    /// Plays a rollout to its end: whatever was asked for is there on the next
    /// step, and `ready` of the new pods at most are ever available.
    fn plays(d: &Value, desired: i64, ready: i64) -> (Vec<(i64, i64)>, i64) {
        let mut new: Option<Part> = None;
        let mut old = Part {
            asked: desired,
            there: desired,
            available: desired,
        };
        let mut seen = Vec::new();
        for _ in 0..50 {
            let (next, counts) = rollout(d, desired, new, &[old]);
            let before = (new, old);
            old = Part {
                asked: counts[0],
                there: counts[0],
                available: counts[0],
            };
            if let Some(next) = next {
                new = Some(Part {
                    asked: next,
                    there: next,
                    available: new.map_or(0, |part| part.asked).min(next).min(ready),
                });
            }
            let new = new.unwrap_or_default();
            seen.push((new.asked + old.asked, new.available + old.available));
            if before == (Some(new), old) {
                break;
            }
        }
        (seen, new.unwrap_or_default().available)
    }

    #[test]
    fn a_rollout_never_leaves_fewer_or_makes_more_than_its_strategy_says() {
        for desired in 0..12_i64 {
            for surge in 0..4_i64 {
                for unavailable in 0..4_i64 {
                    let d = json!({"spec": {"strategy": {"rollingUpdate":
                        {"maxSurge": surge, "maxUnavailable": unavailable}}}});
                    let least = desired - max_unavailable(&d, desired);
                    let (seen, end) = plays(&d, desired, i64::MAX);
                    for (there, available) in &seen {
                        assert!(*there <= desired + surge, "{d} {desired}: {seen:?}");
                        assert!(*available >= least, "{d} {desired}: {seen:?}");
                    }
                    assert_eq!(seen.last(), Some(&(desired, desired)), "{d}: {seen:?}");
                    assert_eq!(end, desired, "{d}: {seen:?}");
                    let (stuck, _) = plays(&d, desired, 0);
                    for (_, available) in &stuck {
                        assert!(*available >= least, "none is ready: {d}: {stuck:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn old_pods_that_serve_nobody_go_first_and_recreate_waits_for_all_to_go() {
        let part = |asked, available| Part {
            asked,
            there: asked,
            available,
        };
        let d = json!({"spec": {}});
        let (_, counts) = rollout(&d, 4, Some(part(1, 0)), &[part(2, 2), part(2, 0)]);
        assert_eq!(counts, [2, 1], "one may go, and it is one that is idle");
        let d = json!({"spec": {"strategy": {"type": "Recreate"}}});
        assert_eq!(rollout(&d, 3, None, &[part(3, 3)]), (None, vec![0]));
        let going = Part {
            asked: 0,
            there: 1,
            available: 0,
        };
        assert_eq!(rollout(&d, 3, None, &[going]), (None, vec![0]));
        assert_eq!(rollout(&d, 3, None, &[part(0, 0)]), (Some(3), vec![0]));
    }

    #[test]
    fn max_unavailable_resolves_as_upstreams_fenceposts() {
        let rolling = |ru: Value| json!({"spec": {"strategy": {"type": "RollingUpdate", "rollingUpdate": ru}}});
        assert_eq!(max_unavailable(&json!({"spec": {}}), 2), 0);
        assert_eq!(max_unavailable(&json!({"spec": {}}), 4), 1);
        assert_eq!(max_unavailable(&json!({"spec": {}}), 10), 2);
        assert_eq!(
            max_unavailable(&rolling(json!({"maxSurge": 0, "maxUnavailable": 0})), 3),
            1
        );
        assert_eq!(
            max_unavailable(&rolling(json!({"maxUnavailable": 9})), 3),
            3
        );
        assert_eq!(
            max_unavailable(&rolling(json!({"maxUnavailable": "50%"})), 3),
            1
        );
        assert_eq!(
            max_unavailable(&json!({"spec": {"strategy": {"type": "Recreate"}}}), 3),
            0
        );
        assert_eq!(max_unavailable(&json!({"spec": {}}), 0), 0);
    }

    #[test]
    fn build_replicaset_carries_replicas_and_selector() {
        let d = json!({
            "metadata": {"name": "podinfo"},
            "spec": {
                "replicas": 5,
                "selector": {"matchLabels": {"app": "podinfo"}},
                "template": {"metadata": {"labels": {"app": "podinfo"}}, "spec": {}}
            }
        });
        let hash = hash_of(&d);
        let (name, rs) =
            DeploymentController::build_replicaset_from(&d, hash, REPLICAS.read(&d).unwrap())
                .unwrap();
        assert_eq!(name, format!("podinfo-{hash}"));
        assert_eq!(rs.get("spec").unwrap().get("replicas").unwrap(), 5);
        let selector = rs.get("spec").unwrap().get("selector").unwrap();
        assert_eq!(
            selector.get("matchLabels").unwrap().get("app").unwrap(),
            "podinfo"
        );
        let labels = rs.get("metadata").unwrap().get("labels").unwrap();
        assert_eq!(
            labels.get("pod-template-hash").unwrap(),
            &json!(hash.to_string())
        );
    }

    #[test]
    fn build_replicaset_from_inherits_the_deployments_namespace() {
        // The child ReplicaSet MUST land in the parent Deployment's
        // namespace — not "default". Regression test for the bug where a
        // Deployment in ns `team-a` produced an RS in `default`, which the
        // owned-RS query (in `team-a`) never saw → recreate-every-tick loop.
        let d = json!({
            "kind": "Deployment", "apiVersion": "apps/v1",
            "metadata": {"name": "web", "namespace": "team-a", "uid": "u1"},
            "spec": {
                "replicas": 3,
                "selector": {"matchLabels": {"app": "web"}},
                "template": {
                    "metadata": {"labels": {"app": "web"}},
                    "spec": {"containers": [{"name": "c", "image": "img"}]}
                }
            }
        });
        let hash = hash_of(&d);
        let (rs_name, rs) =
            DeploymentController::build_replicaset_from(&d, hash, REPLICAS.read(&d).unwrap())
                .unwrap();
        assert_eq!(rs_name, format!("web-{hash}"));
        assert_eq!(
            rs.get("metadata").unwrap().get("namespace").unwrap(),
            "team-a"
        );
        assert_eq!(rs.get("spec").unwrap().get("replicas").unwrap(), 3);
    }

    #[test]
    fn build_replicaset_from_defaults_namespace_when_parent_has_none() {
        let d = json!({
            "metadata": {"name": "web"},
            "spec": {"replicas": 1, "selector": {}, "template": {"spec": {"containers": []}}}
        });
        let (_, rs) = DeploymentController::build_replicaset_from(&d, hash_of(&d), 1).unwrap();
        assert_eq!(
            rs.get("metadata").unwrap().get("namespace").unwrap(),
            "default"
        );
    }

    /// Upstream's own example: 10 of 13 pods, and then 30 are wanted.
    #[test]
    fn a_new_count_in_a_rollout_is_shared_out_by_size() {
        let set = |name: &str, replicas: i64, revision: &str| {
            (
                ResourceKey::namespaced("apps", "v1", "ReplicaSet", "n", name),
                json!({ "metadata": { "name": name, "annotations": {
                        REVISION: revision, DESIRED: "10", MOST: "13" } },
                    "spec": { "replicas": replicas } }),
            )
        };
        let d = json!({ "spec": { "replicas": 30, "strategy": { "type": "RollingUpdate",
            "rollingUpdate": { "maxSurge": 3, "maxUnavailable": 2 } } } });
        let owned = [set("old", 8, "1"), set("new", 5, "2")];
        let sizes: Vec<Value> = shared_out(&d, Some(&owned[1]), &owned, 30)
            .unwrap()
            .iter()
            .map(|command| match command {
                ResourceCommand::Patch { patch, .. } => patch["spec"]["replicas"].clone(),
                other => panic!("not a patch: {other:?}"),
            })
            .collect();
        assert_eq!(sizes, [20, 13]);
        assert!(shared_out(&d, Some(&owned[1]), &owned, 10).is_none());
    }
}
