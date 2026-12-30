//! R15 — `StatefulSet` controller.
//!
//! Like `ReplicaSetController` but with **ordered, persistent
//! identity**: pods get names `{sts}-0`, `{sts}-1`, ...
//! Replacement keeps the same name + PVC mapping.
//!
//! ## Reconcile rule
//!
//! For each `StatefulSet`:
//!   1. `desired_replicas` = spec.replicas (default 1)
//!   2. owned pods = pods with controller-ref UID matching
//!   3. for i in `0..desired_replicas`:
//!         `expected_name` = "{sts}-{i}"
//!         if no pod with that name exists → create from template
//!   4. for each owned pod with ordinal >= `desired_replicas`:
//!         delete (scale-down evicts highest-ordinal first)
//!
//! Identity is preserved across restart: pod `web-2` always has
//! the same volume claims + (with R13 wiring) the same persistent
//! volume.
//!
//! ## Order and updates
//!
//!   5. unless `podManagementPolicy` is `Parallel`, one pod is made at a time,
//!      once every one below it is ready, and one goes at a time, the highest;
//!   6. every pod says which revision of the template it is from
//!      ([`crate::revisions`]); under `RollingUpdate` the highest out-of-date
//!      pod at or above `partition` is replaced, the next one once it is ready;
//!      a pod below the partition is made from the revision before.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use engenho_store::{
    StoreMesh,
    command::{Reason, ResourceCommand},
    resource::ResourceKey,
};
use serde_json::{Value, json};
use tracing::{debug, info};

use crate::error::ControllerError;
use crate::event_recorder::Reason as EventReason;
use crate::label_selector::LabelSelector;
use crate::meta::ObjectMeta;
use crate::meta::{REPLICAS, ShapeError, array_mut};
use crate::owned_children::{OwnedChildrenReconciler, ParentGvk, ReconcileDelta};
use crate::owned_children::{TEMPLATE, pod_from_template};
use crate::owner::{OwnerReference, owner_ref_for};
use crate::reads::gvk;
use crate::rollout::{
    CONTROLLER_REVISION_HASH_LABEL, TemplateRevision, UpdateStrategy, pod_is_failed,
};
use crate::status::pod_is_ready;
use crate::sweep::{Sweep, impl_sweep_event_sink};
use engenho_types::kind::GroupVersionKind;

/// Where a pod's volumes live.
const POD_VOLUMES: &[&str] = &["spec", "volumes"];

/// `StatefulSet` controller — peer to `ReplicaSetController` with
/// ordered identity semantics.
pub struct StatefulSetController {
    store: Arc<StoreMesh>,
    namespace: Option<String>,
    /// Per-StatefulSet isolation (`FailedCreate` on a malformed template).
    sweep: Sweep,
}

impl_sweep_event_sink!(StatefulSetController);
crate::sweep::impl_admission!(StatefulSetController);

impl StatefulSetController {
    /// Construct with optional namespace scope.
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, namespace: Option<String>) -> Self {
        Self {
            store,
            namespace,
            sweep: Sweep::new("statefulset-controller", EventReason::FailedCreate),
        }
    }

    /// Build a Pod from the `StatefulSet` template at ordinal `i`.
    /// The name is `{sts_name}-{i}` — ordered + persistent.
    ///
    /// The Pod inherits the parent `StatefulSet`'s namespace — the
    /// namespace the blanket gathers owned pods from. Never the
    /// controller's scope namespace (an all-namespace controller has
    /// none). Mirrors `ReplicaSetController::build_pod_from_template`;
    /// keying a pod under the controller scope ns instead of the
    /// parent's broke owned-pod gathering for namespaced parents (the
    /// same just-fixed bug as deployment→RS and replicaset→pod).
    ///
    /// `volumeClaimTemplates` (PVC provisioning) is scoped OUT at M0 —
    /// the PVC/storage subsystem is a separate engenho gap. BUT when the
    /// `StatefulSet` declares `spec.volumeClaimTemplates`, the pod's
    /// matching `spec.volumes[].persistentVolumeClaim.claimName` is set
    /// to the deterministic per-pod PVC name `{template}-{sts}-{ordinal}`
    /// (the K8s naming contract) so the wiring is CORRECT the moment PVCs
    /// land — no rename needed.
    ///
    /// `Ok(None)` when the `StatefulSet` has no name or no template.
    ///
    /// # Errors
    ///
    /// [`ShapeError`] when the template, its `spec`, or its `spec.volumes`
    /// has the wrong JSON shape.
    fn build_pod(
        sts: &Value,
        ordinal: usize,
        owner: OwnerReference,
    ) -> Result<Option<(String, Value)>, ShapeError> {
        let Some(sts_name) = sts.name() else {
            return Ok(None);
        };
        let sts_namespace = sts.namespace().unwrap_or("default");
        let pod_name = format!("{sts_name}-{ordinal}");
        let Some(mut pod) = pod_from_template(sts, &pod_name, sts_namespace, owner)? else {
            return Ok(None);
        };

        // What makes `<pod>.<serviceName>` a name; the template cannot say it.
        pod["spec"]["hostname"] = json!(pod_name);
        if let Some(service) = sts.pointer("/spec/serviceName").and_then(Value::as_str) {
            pod["spec"]["subdomain"] = json!(service);
        }

        // Per-pod PVC volume wiring from volumeClaimTemplates (deterministic
        // name; provisioning itself is a separate gap — see doc above).
        Self::wire_pvc_volumes(sts, &mut pod, sts_name, ordinal).map_err(|e| e.under(TEMPLATE))?;

        Ok(Some((pod_name, pod)))
    }

    /// Materialize `spec.volumeClaimTemplates` into real per-pod PVCs.
    ///
    /// ── ★ WHY THIS EXISTS ──────────────────────────────────────────────
    /// The naming contract and the pod-side wiring shipped at M0; only the
    /// CLAIM was missing, so a `StatefulSet` with storage produced a pod
    /// referencing `{template}-{sts}-{ordinal}` that nothing ever created.
    /// The pod then waits on a volume forever, which presents as a slow
    /// scheduler rather than as a missing subsystem.
    ///
    /// Measured 2026-09-14 on ryn: a MySQL `StatefulSet` reached `mysql-0`
    /// with `persistentVolumeClaim.claimName: data-mysql-0` and
    /// `kubectl get pvc` returned nothing at all.
    ///
    /// Each claim is the template's own `spec` verbatim — accessModes,
    /// resources, storageClassName, and `dataSource` — so a claim whose
    /// template names a `VolumeSnapshot` restores from it through the same
    /// binder path an explicit PVC uses. That is what lets a restore vector
    /// be expressed as `VolumeSnapshot -> StatefulSet` with no hand-written
    /// PVC in between.
    ///
    /// Returns `(name, object)` pairs; empty when the set declares no
    /// templates, so a storage-less `StatefulSet` is untouched.
    fn build_pvcs(
        sts: &Value,
        sts_name: &str,
        ordinal: usize,
        namespace: &str,
    ) -> Vec<(String, Value)> {
        let Some(vcts) = sts
            .get("spec")
            .and_then(|s| s.get("volumeClaimTemplates"))
            .and_then(|v| v.as_array())
        else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for vct in vcts {
            let Some(tpl_name) = vct
                .get("metadata")
                .and_then(|m| m.get("name"))
                .and_then(Value::as_str)
            else {
                // A template with no name has no derivable claim name. Skip
                // it rather than invent one: a guessed name would not match
                // what `wire_pvc_volumes` put on the pod.
                continue;
            };
            let claim_name = format!("{tpl_name}-{sts_name}-{ordinal}");
            // The template's spec verbatim — including dataSource, which is
            // the restore-from-snapshot path.
            let spec = vct.get("spec").cloned().unwrap_or_else(|| json!({}));
            out.push((
                claim_name.clone(),
                json!({
                    "apiVersion": "v1",
                    "kind": "PersistentVolumeClaim",
                    "metadata": {
                        "name": claim_name,
                        "namespace": namespace,
                        // The upstream label, so a claim is traceable to its
                        // set without an ownerReference (see the retention
                        // note at the call site).
                        "labels": { "app.kubernetes.io/managed-by": "engenho-statefulset" },
                    },
                    "spec": spec,
                }),
            ));
        }
        out
    }

    /// For each `spec.volumeClaimTemplates[i].metadata.name`, append a
    /// `spec.volumes` entry on the pod referencing the deterministic
    /// per-pod claim `{template}-{sts}-{ordinal}` (the K8s naming
    /// contract). PVC objects themselves are NOT created here (storage is
    /// a separate engenho gap) — only the pod-side reference, so the pod
    /// is correct once PVCs land. Idempotent: skips a volume name already
    /// present on the pod template.
    fn wire_pvc_volumes(
        sts: &Value,
        pod: &mut Value,
        sts_name: &str,
        ordinal: usize,
    ) -> Result<(), ShapeError> {
        let Some(vcts) = sts
            .get("spec")
            .and_then(|s| s.get("volumeClaimTemplates"))
            .and_then(|v| v.as_array())
        else {
            return Ok(());
        };
        if vcts.is_empty() {
            return Ok(());
        }
        let arr = array_mut(pod, POD_VOLUMES)?;
        for vct in vcts {
            let Some(tmpl_name) = vct
                .get("metadata")
                .and_then(|m| m.get("name"))
                .and_then(|n| n.as_str())
            else {
                continue;
            };
            // Idempotence: a template that already declares this volume name
            // (operator pre-wired it) is left untouched.
            let already = arr
                .iter()
                .any(|v| v.get("name").and_then(|n| n.as_str()) == Some(tmpl_name));
            if already {
                continue;
            }
            let claim_name = Self::pvc_claim_name(tmpl_name, sts_name, ordinal);
            arr.push(json!({
                "name": tmpl_name,
                "persistentVolumeClaim": { "claimName": claim_name }
            }));
        }
        Ok(())
    }

    /// The deterministic per-pod PVC name for a volumeClaimTemplate:
    /// `{template}-{sts}-{ordinal}` (the K8s `StatefulSet` PVC naming
    /// contract). Pure + total — the name is correct the moment PVC
    /// provisioning lands.
    #[must_use]
    fn pvc_claim_name(template_name: &str, sts_name: &str, ordinal: usize) -> String {
        format!("{template_name}-{sts_name}-{ordinal}")
    }

    /// What to do with the pods this pass, as upstream's `updateStatefulSet`
    /// decides it. Each ordinal is made only when every one below it is ready,
    /// and goes only when it is the highest and nothing below it is broken,
    /// unless the set asks for `Parallel`; an update takes the highest pod that
    /// is out of date and waits for its replacement.
    fn step(sts: &Value, desired: usize, owned: &[(ResourceKey, Value)]) -> Vec<Step> {
        let name = sts.name().unwrap_or_default();
        let in_order = sts["spec"]["podManagementPolicy"] != "Parallel";
        let by_ordinal: BTreeMap<usize, &(ResourceKey, Value)> = owned
            .iter()
            .filter_map(|kv| Self::ordinal_of(&kv.0.name, name).map(|o| (o, kv)))
            .collect();
        let healthy = |pod: &Value| pod_is_ready(pod) && !pod.is_terminating();
        let first_broken = by_ordinal
            .iter()
            .find(|(_, (_, pod))| !healthy(pod))
            .map(|(at, _)| *at);
        let mut steps = Vec::new();
        for ordinal in 0..desired {
            match by_ordinal.get(&ordinal) {
                None => {
                    steps.push(Step::Make(ordinal));
                    if in_order {
                        return steps;
                    }
                }
                Some((key, pod)) => {
                    if pod_is_over(pod) && !pod.is_terminating() {
                        steps.push(Step::End(key.clone()));
                        if in_order {
                            return steps;
                        }
                    } else if in_order && !healthy(pod) {
                        // An update may still take a pod that can never start.
                        steps.extend(Self::update(sts, desired, &by_ordinal, true));
                        return steps;
                    }
                }
            }
        }
        for (ordinal, (key, pod)) in by_ordinal.iter().rev() {
            if *ordinal < desired {
                break;
            }
            if in_order {
                let broken_below = first_broken.is_some_and(|at| at != *ordinal);
                if !pod.is_terminating() && (healthy(pod) || !broken_below) {
                    steps.push(Step::End(key.clone()));
                }
                return steps;
            }
            steps.push(Step::End(key.clone()));
        }
        if steps.is_empty() {
            steps.extend(Self::update(sts, desired, &by_ordinal, false));
        }
        steps
    }

    /// The pod an update replaces now: the highest one at or above the
    /// partition that is out of date, once every one above it is ready. With
    /// `broken_alone`, only one that is not ready itself.
    fn update(
        sts: &Value,
        desired: usize,
        by_ordinal: &BTreeMap<usize, &(ResourceKey, Value)>,
        broken_alone: bool,
    ) -> Option<Step> {
        let revision = TemplateRevision::of(sts)?;
        let Ok(UpdateStrategy::RollingUpdate { partition, .. }) = UpdateStrategy::of(sts) else {
            return None;
        };
        let floor = (partition as usize).min(desired);
        for ordinal in (floor..desired).rev() {
            let (key, pod) = by_ordinal.get(&ordinal)?;
            if pod.is_terminating() {
                return None;
            }
            if !revision.is_current(pod) {
                if broken_alone && pod_is_ready(pod) {
                    return None;
                }
                info!(
                    pod = %key.label(),
                    from = TemplateRevision::of_pod(pod).unwrap_or("<none>"),
                    to = revision.as_str(),
                    "rolling update: replacing out-of-date pod"
                );
                return Some(Step::End(key.clone()));
            }
            if !pod_is_ready(pod) {
                return None;
            }
        }
        None
    }

    /// `sts` as it was at the revision its pods are still on, for an ordinal
    /// the partition keeps there; `None` where the pod is made from the
    /// template of now.
    fn as_it_was(
        sts: &Value,
        ordinal: usize,
        kept: &[(ResourceKey, Value)],
    ) -> Option<(String, Value)> {
        let partition = sts
            .pointer("/spec/updateStrategy/rollingUpdate/partition")
            .and_then(Value::as_u64)
            .and_then(|n| usize::try_from(n).ok())?;
        if ordinal >= partition || sts["spec"]["updateStrategy"]["type"] == "OnDelete" {
            return None;
        }
        let current = sts["status"]["currentRevision"].as_str()?;
        let (_, revision) = kept.iter().find(|(key, _)| key.name == current)?;
        let mut before = sts.clone();
        before["spec"]["template"] = crate::revisions::template_in(revision)?;
        Some((current.to_string(), before))
    }

    /// Extract the ordinal from "{sts}-{n}". Returns None for
    /// names that don't match.
    fn ordinal_of(pod_name: &str, sts_name: &str) -> Option<usize> {
        let prefix = format!("{sts_name}-");
        pod_name
            .strip_prefix(&prefix)
            .and_then(|s| s.parse::<usize>().ok())
    }
}

#[async_trait]
impl OwnedChildrenReconciler for StatefulSetController {
    fn name(&self) -> &'static str {
        "statefulset"
    }

    fn parent_gvk(&self) -> ParentGvk {
        ParentGvk::new("apps", "v1", "StatefulSet", "apps/v1")
    }

    fn claims(&self, sts: &Value) -> Option<LabelSelector> {
        let read = LabelSelector::read(sts.pointer("/spec/selector")?);
        (read != LabelSelector::default()).then_some(read)
    }

    fn child_kinds(&self) -> &'static [GroupVersionKind] {
        const CHILD_KINDS: &[GroupVersionKind] = &[gvk("", "v1", "Pod")];
        CHILD_KINDS
    }

    /// The claims it creates from `volumeClaimTemplates` when absent: a
    /// claim deleted out from under a replica is recreated on the event,
    /// not a fallback interval later.
    fn also_reads(&self) -> &'static [GroupVersionKind] {
        const ALSO: &[GroupVersionKind] = &[
            gvk("", "v1", "PersistentVolumeClaim"),
            gvk("apps", "v1", "ControllerRevision"),
        ];
        ALSO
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
        sts_value: &Value,
        owned: &[(ResourceKey, Value)],
    ) -> Result<ReconcileDelta, ControllerError> {
        // Malformed `spec.replicas` → this StatefulSet fails (an Event on
        // it) with no pod created or removed.
        let desired = REPLICAS.read(sts_value)?.max(0) as usize;
        // No name / owner-ref → no-op (parent freshly minted; blanket
        // already skipped no-uid parents).
        let Some(sts_name) = sts_value.name() else {
            return Ok(ReconcileDelta::none());
        };
        let Some(owner_ref) = owner_ref_for(sts_value, "apps/v1", "StatefulSet") else {
            return Ok(ReconcileDelta::none());
        };
        // A strategy engenho cannot read refuses THIS StatefulSet (an Event
        // on it), before anything is created or deleted for it.
        UpdateStrategy::of(sts_value)?;
        let revision = TemplateRevision::of(sts_value);
        let pod_ns = crate::owned_children::child_namespace(sts_value, self.namespace.as_deref());

        let mut commands = Vec::new();

        // ── PVCs: CREATE-IF-ABSENT, before any pod ───────────────────────
        // Ordering is load-bearing in both directions.
        //
        // Before the pod, because the pod's volumes already name
        // `{template}-{sts}-{ordinal}` — a pod created ahead of its claim sits
        // in ContainerCreating until a later tick.
        //
        // And create-IF-ABSENT rather than Put, because an unconditional Put
        // is a WRITE FIGHT with the binder: the binder stamps
        // `status.phase: Bound` + `spec.volumeName`, this controller rewrites
        // the claim from the template, and the pair loop forever. Measured
        // 2026-09-14 on ryn — `pv-binder examined=2 changed=1` every tick with
        // the phase flapping Bound/unset between reads. Kubernetes never
        // rewrites an existing claim from its template either; the template is
        // a creation-time shape, not a desired state.
        let existing_pvcs: std::collections::BTreeSet<String> = self
            .store
            .list("", "v1", "PersistentVolumeClaim", Some(&pod_ns))
            .await
            .into_iter()
            .map(|(k, _)| k.name)
            .collect();
        for ordinal in 0..desired {
            for (pvc_name, pvc) in Self::build_pvcs(sts_value, sts_name, ordinal, &pod_ns) {
                if existing_pvcs.contains(&pvc_name) {
                    continue;
                }
                debug!(sts = sts_name, pvc = %pvc_name, "creating claim from volumeClaimTemplate");
                commands.push(ResourceCommand::Put {
                    key: ResourceKey::namespaced(
                        "",
                        "v1",
                        "PersistentVolumeClaim",
                        &pod_ns,
                        &pvc_name,
                    ),
                    value: pvc,
                    expected: None,
                    reason: Reason::Controller,
                });
            }
        }

        let kept = match sts_value.uid() {
            Some(uid) => crate::revisions::of(&self.store, &pod_ns, uid).await,
            None => Vec::new(),
        };
        if let Some(rev) = &revision {
            let used = owned
                .iter()
                .filter_map(|(_, pod)| TemplateRevision::of_pod(pod))
                .chain(sts_value["status"]["currentRevision"].as_str())
                .map(String::from)
                .collect();
            commands.extend(crate::revisions::settle(
                sts_value, &owner_ref, rev, &kept, &used,
            ));
        }

        for step in Self::step(sts_value, desired, owned) {
            let ordinal = match step {
                Step::Make(ordinal) => ordinal,
                Step::End(key) => {
                    debug!(sts = sts_name, pod = %key.label(), "ending ordered pod");
                    commands.push(ResourceCommand::delete(key, Reason::Controller));
                    continue;
                }
            };
            let before = Self::as_it_was(sts_value, ordinal, &kept);
            let from = before.as_ref().map_or(sts_value, |(_, sts)| sts);
            let Some((pod_name, mut pod)) = Self::build_pod(from, ordinal, owner_ref.clone())?
            else {
                continue;
            };
            let label = before.as_ref().map(|(name, _)| name.clone()).or_else(|| {
                revision
                    .as_ref()
                    .map(|rev| crate::revisions::name_of(sts_name, rev))
            });
            let labels = crate::owned_children::template_object_mut(&mut pod, POD_LABELS)?;
            if let Some(label) = label {
                labels.insert(CONTROLLER_REVISION_HASH_LABEL.into(), json!(label));
            }
            labels.insert("statefulset.kubernetes.io/pod-name".into(), json!(pod_name));
            labels.insert(
                "apps.kubernetes.io/pod-index".into(),
                json!(ordinal.to_string()),
            );
            let pod_key = ResourceKey::namespaced("", "v1", "Pod", &pod_ns, &pod_name);
            debug!(sts = sts_name, ordinal, "creating ordered pod");
            commands.push(ResourceCommand::Put {
                key: pod_key,
                value: pod,
                expected: None,
                reason: Reason::Controller,
            });
        }

        Ok(ReconcileDelta::from_commands(commands))
    }

    fn compute_status(
        &self,
        sts_value: &Value,
        owned_now: &[(ResourceKey, Value)],
        observed_generation: i64,
    ) -> Option<Value> {
        let count = |of: &dyn Fn(&Value) -> bool| {
            i64::try_from(owned_now.iter().filter(|(_, p)| of(p)).count()).unwrap_or(i64::MAX)
        };
        let replicas = count(&|p| !pod_is_over(p));
        let ready = count(&|p| pod_is_ready(p) && !p.is_terminating());
        let wait = sts_value["spec"]["minReadySeconds"].as_u64().unwrap_or(0);
        let available = count(&|p| {
            pod_is_ready(p) && !p.is_terminating() && (wait == 0 || ready_for(p) >= Some(wait))
        });
        let mut status = json!({
            "replicas": replicas,
            "readyReplicas": ready,
            "availableReplicas": available,
            "observedGeneration": observed_generation,
            "collisionCount": 0,
        });
        if let (Some(rev), Some(name)) = (TemplateRevision::of(sts_value), sts_value.name()) {
            let update = crate::revisions::name_of(name, &rev);
            let updated = count(&|p| rev.is_current(p) && !p.is_terminating());
            let rolls = !matches!(UpdateStrategy::of(sts_value), Ok(UpdateStrategy::OnDelete));
            let all_there = REPLICAS.read(sts_value).is_ok_and(|n| n == replicas)
                && updated == replicas
                && ready == replicas;
            let was = sts_value["status"]["currentRevision"]
                .as_str()
                .filter(|was| !was.is_empty());
            let current = match was {
                Some(was) if !(rolls && all_there) => was.to_string(),
                _ => update.clone(),
            };
            let on_current = if current == update {
                updated
            } else {
                count(&|p| {
                    TemplateRevision::of_pod(p) == Some(current.as_str()) && !p.is_terminating()
                })
            };
            status["currentReplicas"] = json!(on_current);
            status["updatedReplicas"] = json!(updated);
            status["currentRevision"] = json!(current);
            status["updateRevision"] = json!(update);
        }
        Some(crate::status::omit_zeros(
            status,
            &["readyReplicas", "updatedReplicas", "currentReplicas"],
        ))
    }
}

/// One change to the pods of a set.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Step {
    Make(usize),
    End(ResourceKey),
}

const POD_LABELS: &[&str] = &["metadata", "labels"];

fn pod_is_over(pod: &Value) -> bool {
    pod_is_failed(pod) || pod.pointer("/status/phase").and_then(Value::as_str) == Some("Succeeded")
}

/// For how many seconds a pod has been ready.
fn ready_for(pod: &Value) -> Option<u64> {
    let since = pod
        .pointer("/status/conditions")?
        .as_array()?
        .iter()
        .find(|c| c["type"] == "Ready" && c["status"] == "True")?["lastTransitionTime"]
        .as_str()?;
    engenho_types::time::age_since_rfc3339(since).map(|age| age.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controller::Controller; // brings `.tick()` (blanket via OwnedChildrenReconciler) into scope
    use serde_json::json;

    fn sts_owner() -> OwnerReference {
        OwnerReference {
            api_version: "apps/v1".into(),
            kind: "StatefulSet".into(),
            name: "web".into(),
            uid: "uid-sts".into(),
            controller: true,
            block_owner_deletion: true,
        }
    }

    #[test]
    fn ordinal_of_parses_correct_format() {
        assert_eq!(StatefulSetController::ordinal_of("web-0", "web"), Some(0));
        assert_eq!(StatefulSetController::ordinal_of("web-12", "web"), Some(12));
        assert_eq!(StatefulSetController::ordinal_of("web", "web"), None);
        assert_eq!(StatefulSetController::ordinal_of("other-1", "web"), None);
        assert_eq!(StatefulSetController::ordinal_of("web-abc", "web"), None);
    }

    fn set(policy: &str, image: &str, partition: u64) -> Value {
        json!({ "metadata": { "name": "web", "namespace": "n", "uid": "u" }, "spec": {
            "podManagementPolicy": policy,
            "updateStrategy": { "type": "RollingUpdate", "rollingUpdate": { "partition": partition } },
            "template": { "spec": { "containers": [{ "name": "c", "image": image }] } } } })
    }

    fn member(of: &Value, ordinal: usize, ready: bool) -> (ResourceKey, Value) {
        let name = format!("web-{ordinal}");
        let revision = TemplateRevision::of(of).unwrap();
        let status = if ready { "True" } else { "False" };
        (
            ResourceKey::namespaced("", "v1", "Pod", "n", &name),
            json!({ "metadata": { "name": name, "labels": {
                    CONTROLLER_REVISION_HASH_LABEL: crate::revisions::name_of("web", &revision) } },
                "status": { "phase": "Running",
                    "conditions": [{ "type": "Ready", "status": status }] } }),
        )
    }

    fn told(steps: &[Step]) -> Vec<String> {
        steps
            .iter()
            .map(|step| match step {
                Step::Make(ordinal) => format!("+{ordinal}"),
                Step::End(key) => format!("-{}", key.name),
            })
            .collect()
    }

    #[test]
    fn pods_come_in_order_and_go_in_order_and_wait_for_one_that_is_broken() {
        let sts = set("OrderedReady", "a:1", 0);
        let step = |desired, owned: &[_]| told(&StatefulSetController::step(&sts, desired, owned));
        assert_eq!(step(3, &[]), ["+0"]);
        assert!(step(3, &[member(&sts, 0, false)]).is_empty());
        assert_eq!(step(3, &[member(&sts, 0, true)]), ["+1"]);
        let three = |ready: [bool; 3]| [0, 1, 2].map(|at| member(&sts, at, ready[at]));
        assert_eq!(step(0, &three([true; 3])), ["-web-2"]);
        assert!(step(0, &three([false, true, false])).is_empty());
        assert_eq!(step(0, &three([true, true, false])), ["-web-2"]);
        let parallel = set("Parallel", "a:1", 0);
        assert_eq!(
            told(&StatefulSetController::step(&parallel, 2, &[])),
            ["+0", "+1"]
        );
    }

    #[test]
    fn an_update_goes_from_the_highest_down_to_the_partition() {
        let (before, after) = (set("OrderedReady", "a:1", 1), set("OrderedReady", "a:2", 1));
        let step = |owned: &[_]| told(&StatefulSetController::step(&after, 3, owned));
        let old = |at| member(&before, at, true);
        assert_eq!(step(&[old(0), old(1), old(2)]), ["-web-2"]);
        assert!(step(&[old(0), old(1), member(&after, 2, false)]).is_empty());
        assert_eq!(step(&[old(0), old(1), member(&after, 2, true)]), ["-web-1"]);
        assert!(step(&[old(0), member(&after, 1, true), member(&after, 2, true)]).is_empty());
    }

    #[test]
    fn replicas_defaults_to_1() {
        let sts = json!({"metadata": {"name": "x"}, "spec": {}});
        assert_eq!(REPLICAS.read(&sts), Ok(1));
    }

    #[test]
    fn replicas_reads_spec_field() {
        let sts = json!({"spec": {"replicas": 3}});
        assert_eq!(REPLICAS.read(&sts), Ok(3));
    }

    #[test]
    fn build_pod_names_with_ordinal() {
        let sts = json!({
            "metadata": {"name": "web"},
            "spec": {
                "template": {
                    "metadata": {"labels": {"app": "web"}},
                    "spec": {"containers": [{"image": "nginx"}]}
                }
            }
        });
        for ord in [0usize, 1, 7] {
            let (name, pod) = StatefulSetController::build_pod(&sts, ord, sts_owner())
                .unwrap()
                .unwrap();
            assert_eq!(name, format!("web-{ord}"));
            assert_eq!(
                pod["status"]["phase"], "Pending",
                "a controller-built pod is born with status: {pod}"
            );
            assert_eq!(pod.get("kind").unwrap(), "Pod");
            assert_eq!(pod.get("metadata").unwrap().get("name").unwrap(), &name);
        }
    }

    #[test]
    fn owner_ref_for_constructs_typed_ref() {
        let sts = json!({"metadata": {"name": "web", "uid": "u-1"}});
        let r = owner_ref_for(&sts, "apps/v1", "StatefulSet").unwrap();
        assert_eq!(r.kind, "StatefulSet");
        assert_eq!(r.api_version, "apps/v1");
        assert_eq!(r.uid, "u-1");
        assert!(r.controller);
    }

    #[test]
    fn owner_ref_none_without_uid() {
        let sts = json!({"metadata": {"name": "web"}});
        assert!(owner_ref_for(&sts, "apps/v1", "StatefulSet").is_none());
    }

    #[test]
    fn build_pod_inherits_the_statefulsets_namespace() {
        // The Pod MUST land in the parent STS's namespace — not the
        // controller scope ns. Regression test for the bug where a STS in
        // ns `db` produced pods in `default`, breaking owned-pod gathering.
        let sts = json!({
            "metadata": {"name": "vm", "namespace": "monitoring"},
            "spec": {"template": {
                "metadata": {"labels": {"app": "vm"}},
                "spec": {"containers": [{"name": "c", "image": "img"}]}
            }}
        });
        let (name, pod) = StatefulSetController::build_pod(&sts, 0, sts_owner())
            .unwrap()
            .unwrap();
        assert_eq!(name, "vm-0");
        assert_eq!(
            pod.get("metadata").unwrap().get("namespace").unwrap(),
            "monitoring"
        );
    }

    #[test]
    fn build_pod_defaults_namespace_when_parent_has_none() {
        let sts = json!({
            "metadata": {"name": "web"},
            "spec": {"template": {"spec": {"containers": []}}}
        });
        let (_, pod) = StatefulSetController::build_pod(&sts, 0, sts_owner())
            .unwrap()
            .unwrap();
        assert_eq!(
            pod.get("metadata").unwrap().get("namespace").unwrap(),
            "default"
        );
    }

    // ── volumeClaimTemplates → deterministic per-pod PVC volume name ───

    #[test]
    fn pvc_claim_name_follows_k8s_contract() {
        assert_eq!(
            StatefulSetController::pvc_claim_name("data", "vm", 2),
            "data-vm-2"
        );
    }

    #[test]
    fn build_pod_wires_pvc_volume_from_volume_claim_template() {
        // A STS with a volumeClaimTemplate gets a pod-side volume reference
        // to the deterministic per-pod PVC name `{template}-{sts}-{ordinal}`.
        // PVC provisioning itself is OUT of scope, but the reference is
        // correct the moment PVCs land.
        let sts = json!({
            "metadata": {"name": "vm", "namespace": "monitoring"},
            "spec": {
                "volumeClaimTemplates": [
                    {"metadata": {"name": "data"}, "spec": {"resources": {}}}
                ],
                "template": {
                    "metadata": {"labels": {"app": "vm"}},
                    "spec": {"containers": [{"name": "c", "image": "img"}]}
                }
            }
        });
        let (_, pod) = StatefulSetController::build_pod(&sts, 1, sts_owner())
            .unwrap()
            .unwrap();
        let volumes = pod
            .get("spec")
            .and_then(|s| s.get("volumes"))
            .and_then(|v| v.as_array())
            .expect("pod has volumes wired from the template");
        assert_eq!(volumes.len(), 1);
        assert_eq!(volumes[0].get("name").unwrap(), "data");
        assert_eq!(
            volumes[0]
                .get("persistentVolumeClaim")
                .unwrap()
                .get("claimName")
                .unwrap(),
            "data-vm-1"
        );
    }

    #[test]
    fn build_pod_pvc_wiring_is_idempotent_with_pre_declared_volume() {
        // If the operator pre-declared the volume on the pod template, the
        // controller leaves it untouched (no duplicate).
        let sts = json!({
            "metadata": {"name": "vm"},
            "spec": {
                "volumeClaimTemplates": [{"metadata": {"name": "data"}}],
                "template": {"spec": {
                    "containers": [],
                    "volumes": [{"name": "data", "emptyDir": {}}]
                }}
            }
        });
        let (_, pod) = StatefulSetController::build_pod(&sts, 0, sts_owner())
            .unwrap()
            .unwrap();
        let volumes = pod
            .get("spec")
            .and_then(|s| s.get("volumes"))
            .and_then(|v| v.as_array())
            .unwrap();
        assert_eq!(volumes.len(), 1, "pre-declared volume not duplicated");
        // The pre-declared emptyDir wins (operator override).
        assert!(volumes[0].get("emptyDir").is_some());
    }

    #[test]
    fn build_pod_no_volumes_without_volume_claim_templates() {
        let sts = json!({
            "metadata": {"name": "vm"},
            "spec": {"template": {"spec": {"containers": []}}}
        });
        let (_, pod) = StatefulSetController::build_pod(&sts, 0, sts_owner())
            .unwrap()
            .unwrap();
        // No volumeClaimTemplates → no volumes injected.
        assert!(pod.get("spec").and_then(|s| s.get("volumes")).is_none());
    }

    // ── integration over the store: ordinal scale-up / scale-down ──────

    use engenho_store::command::Reason;
    use engenho_store::{InProcessRouter, default_config};
    use std::sync::Arc;
    use std::time::Duration;

    async fn test_store() -> Arc<StoreMesh> {
        let router = InProcessRouter::new();
        let cfg = default_config("controllers-statefulset").unwrap();
        let store = Arc::new(
            StoreMesh::start(1, "in-process://1".into(), router, cfg)
                .await
                .unwrap(),
        );
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        store
    }

    async fn seed_sts(store: &StoreMesh, ns: &str, name: &str, replicas: i64) -> String {
        let key = ResourceKey::namespaced("apps", "v1", "StatefulSet", ns, name);
        store
            .propose(ResourceCommand::put(
                key.clone(),
                json!({
                    "kind": "StatefulSet", "apiVersion": "apps/v1",
                    "metadata": {"name": name, "namespace": ns},
                    "spec": {
                        "replicas": replicas,
                        "podManagementPolicy": "Parallel",
                        "template": {
                            "metadata": {"labels": {"app": name}},
                            "spec": {"containers": [{"name": "c", "image": "img"}]}
                        }
                    }
                }),
                Reason::Operator,
            ))
            .await
            .unwrap();
        store.get(&key).await.unwrap().uid().unwrap().to_string()
    }

    async fn owned_pod_names(store: &StoreMesh, ns: &str, uid: &str) -> Vec<String> {
        let pods = store.list("", "v1", "Pod", Some(ns)).await;
        let mut names: Vec<String> = pods
            .iter()
            .filter(|(_, p)| crate::owner::is_owned_by(p, uid))
            .map(|(k, _)| k.name.clone())
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn ordinal_naming_and_namespace_inherited() {
        let store = test_store().await;
        let uid = seed_sts(&store, "monitoring", "vm", 3).await;
        let c = StatefulSetController::new(store.clone(), None);
        c.tick().await.unwrap();

        let names = owned_pod_names(&store, "monitoring", &uid).await;
        assert_eq!(names, vec!["vm-0", "vm-1", "vm-2"], "ordinal pod names");

        // All pods land in the STS namespace, not "default".
        let in_default = store.list("", "v1", "Pod", Some("default")).await;
        assert!(in_default.is_empty(), "no STS pods in default namespace");
    }

    #[tokio::test]
    async fn scale_up_adds_the_next_highest_ordinal() {
        let store = test_store().await;
        let uid = seed_sts(&store, "default", "vm", 1).await;
        let c = StatefulSetController::new(store.clone(), None);
        c.tick().await.unwrap();
        assert_eq!(owned_pod_names(&store, "default", &uid).await, vec!["vm-0"]);

        // Scale to 3 → adds vm-1, vm-2 (vm-0 untouched).
        store
            .propose(ResourceCommand::patch(
                ResourceKey::namespaced("apps", "v1", "StatefulSet", "default", "vm"),
                json!({"spec": {"replicas": 3}}),
                Reason::Operator,
            ))
            .await
            .unwrap();
        c.tick().await.unwrap();
        assert_eq!(
            owned_pod_names(&store, "default", &uid).await,
            vec!["vm-0", "vm-1", "vm-2"]
        );
    }

    #[tokio::test]
    async fn scale_down_removes_the_highest_ordinals() {
        let store = test_store().await;
        let uid = seed_sts(&store, "default", "vm", 3).await;
        let c = StatefulSetController::new(store.clone(), None);
        c.tick().await.unwrap();
        assert_eq!(
            owned_pod_names(&store, "default", &uid).await,
            vec!["vm-0", "vm-1", "vm-2"]
        );

        // Scale to 1 → removes vm-2, vm-1 (highest first), keeps vm-0.
        store
            .propose(ResourceCommand::patch(
                ResourceKey::namespaced("apps", "v1", "StatefulSet", "default", "vm"),
                json!({"spec": {"replicas": 1}}),
                Reason::Operator,
            ))
            .await
            .unwrap();
        c.tick().await.unwrap();
        assert_eq!(owned_pod_names(&store, "default", &uid).await, vec!["vm-0"]);
    }

    #[tokio::test]
    async fn statefulset_no_thrash_stable_across_ticks() {
        let store = test_store().await;
        let _uid = seed_sts(&store, "default", "vm", 2).await;
        let c = StatefulSetController::new(store.clone(), None);
        c.tick().await.unwrap();
        let rev_a = store.current_revision().await;
        for _ in 0..3 {
            c.tick().await.unwrap();
        }
        let rev_b = store.current_revision().await;
        assert_eq!(rev_a, rev_b, "converged StatefulSet must not thrash");
    }
}

#[cfg(test)]
mod volume_claim_templates {
    use super::StatefulSetController;
    use serde_json::json;

    fn sts_with(vcts: serde_json::Value) -> serde_json::Value {
        json!({
            "metadata": {"name": "mysql", "namespace": "pitr"},
            "spec": {"replicas": 1, "volumeClaimTemplates": vcts},
        })
    }

    /// The K8s naming contract. `wire_pvc_volumes` already puts this exact
    /// string on the pod, so a claim named anything else is a volume the pod
    /// can never bind — the pod waits in `ContainerCreating` forever.
    #[test]
    fn claim_name_follows_the_kubernetes_contract() {
        let sts = sts_with(json!([{"metadata": {"name": "data"}, "spec": {}}]));
        let pvcs = StatefulSetController::build_pvcs(&sts, "mysql", 0, "pitr");
        assert_eq!(pvcs.len(), 1);
        assert_eq!(pvcs[0].0, "data-mysql-0");
    }

    #[test]
    fn each_ordinal_gets_its_own_claim() {
        let sts = sts_with(json!([{"metadata": {"name": "data"}, "spec": {}}]));
        let a = StatefulSetController::build_pvcs(&sts, "mysql", 0, "pitr");
        let b = StatefulSetController::build_pvcs(&sts, "mysql", 1, "pitr");
        assert_ne!(a[0].0, b[0].0, "two ordinals sharing a claim is data loss");
    }

    /// ★ THE RESTORE PATH. A volumeClaimTemplate naming a `VolumeSnapshot` is
    /// how `VolumeSnapshot -> StatefulSet` is expressed with no hand-written
    /// PVC in between — which is the shape a PITR restore vector needs. If the
    /// template's spec were rebuilt field-by-field instead of carried
    /// verbatim, dataSource would be silently dropped and the restored set
    /// would come up EMPTY while reporting healthy.
    #[test]
    fn the_templates_spec_is_carried_verbatim_including_datasource() {
        let sts = sts_with(json!([{
            "metadata": {"name": "data"},
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": "engenho-local-path",
                "resources": {"requests": {"storage": "2Gi"}},
                "dataSource": {
                    "apiGroup": "snapshot.storage.k8s.io",
                    "kind": "VolumeSnapshot",
                    "name": "db-snap"
                }
            }
        }]));
        let pvcs = StatefulSetController::build_pvcs(&sts, "mysql", 0, "pitr");
        let spec = &pvcs[0].1["spec"];
        assert_eq!(spec["dataSource"]["name"], "db-snap");
        assert_eq!(spec["dataSource"]["kind"], "VolumeSnapshot");
        assert_eq!(spec["storageClassName"], "engenho-local-path");
        assert_eq!(spec["resources"]["requests"]["storage"], "2Gi");
    }

    /// ★ NEGATIVE CONTROL. Without this, `build_pvcs` could return a claim
    /// unconditionally and every assertion above would still pass while every
    /// storage-less `StatefulSet` acquired a phantom volume.
    #[test]
    fn a_statefulset_without_templates_gets_no_claims() {
        let no_key = json!({"metadata": {"name": "x"}, "spec": {"replicas": 1}});
        assert!(StatefulSetController::build_pvcs(&no_key, "x", 0, "ns").is_empty());
        let empty = sts_with(json!([]));
        assert!(StatefulSetController::build_pvcs(&empty, "mysql", 0, "pitr").is_empty());
    }

    /// A nameless template has no derivable claim name. Skipped rather than
    /// invented: a guessed name would not match what the pod was wired to.
    #[test]
    fn a_nameless_template_is_skipped_not_guessed() {
        let sts = sts_with(json!([{"spec": {}}, {"metadata": {"name": "ok"}, "spec": {}}]));
        let pvcs = StatefulSetController::build_pvcs(&sts, "mysql", 0, "pitr");
        assert_eq!(pvcs.len(), 1);
        assert_eq!(pvcs[0].0, "ok-mysql-0");
    }

    /// ★ RETENTION. Kubernetes keeps a `StatefulSet`'s PVCs when the set is
    /// deleted — the data outlives the workload. An ownerReference would
    /// garbage-collect them, which on a PITR restore target would delete the
    /// very data the drill exists to prove recoverable.
    #[test]
    fn claims_carry_no_owner_reference() {
        let sts = sts_with(json!([{"metadata": {"name": "data"}, "spec": {}}]));
        let pvcs = StatefulSetController::build_pvcs(&sts, "mysql", 0, "pitr");
        assert!(
            pvcs[0].1["metadata"].get("ownerReferences").is_none(),
            "an ownerReference here deletes restored data on teardown"
        );
    }

    #[test]
    fn claims_land_in_the_statefulsets_namespace() {
        let sts = sts_with(json!([{"metadata": {"name": "data"}, "spec": {}}]));
        let pvcs = StatefulSetController::build_pvcs(&sts, "mysql", 0, "pitr");
        assert_eq!(pvcs[0].1["metadata"]["namespace"], "pitr");
    }
}
