//! The `pods/eviction` subresource: policy/v1 `Eviction`.
//!
//! An eviction is a delete a `PodDisruptionBudget` may refuse. Upstream's
//! rules (`pkg/registry/core/pod/storage/eviction.go`, v1.34), which this
//! module states as pure decisions so the handler only reads and writes:
//!
//! * A pod that is Succeeded, Failed, Pending or already being deleted is
//!   deleted with no budget consulted.
//! * No budget selects it: deleted.
//! * More than one: refused (500), as upstream refuses.
//! * One: an unready pod the budget can spare (`unhealthyPodEvictionPolicy`)
//!   is deleted without spending the budget; a budget whose status lags its
//!   generation, or that allows no disruption, refuses with 429
//!   `TooManyRequests` and a `DisruptionBudget` cause; otherwise
//!   `disruptionsAllowed` is decremented, the pod is recorded in
//!   `disruptedPods`, and the pod is deleted.

use engenho_store::command::{Reason, ResourceCommand, ResourceOp};
use engenho_store::{ResourceKey, StoreMesh};
use serde_json::{Value, json};

use crate::error::ApiError;
use crate::params::DryRun;

/// A decoded `Eviction`: the pod it names and the `deleteOptions` it carries.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Eviction {
    /// `deleteOptions.preconditions.uid`.
    pub uid: Option<String>,
    /// `deleteOptions.preconditions.resourceVersion`.
    pub resource_version: Option<String>,
    /// `deleteOptions.dryRun` names `All`.
    pub dry_run: bool,
    /// `deleteOptions.gracePeriodSeconds`.
    pub grace_seconds: Option<u32>,
}

impl Eviction {
    /// Decode the request body for the pod `name` in the path.
    ///
    /// # Errors
    ///
    /// [`ApiError::BadRequest`] for a body that is not a policy `Eviction`,
    /// or whose `metadata.name` names another pod.
    pub fn from_body(body: &Value, name: &str) -> Result<Self, ApiError> {
        let kind = body
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("Eviction");
        let api_version = body
            .get("apiVersion")
            .and_then(Value::as_str)
            .unwrap_or("policy/v1");
        if kind != "Eviction" || !matches!(api_version, "policy/v1" | "policy/v1beta1") {
            return Err(ApiError::BadRequest(format!(
                "expected a policy/v1 Eviction, got {api_version} {kind}"
            )));
        }
        let named = body.pointer("/metadata/name").and_then(Value::as_str);
        if named.is_some_and(|n| n != name) {
            return Err(ApiError::BadRequest(
                "name in URL does not match name in Eviction object".into(),
            ));
        }
        let opts = body.get("deleteOptions");
        let pre = |f: &str| {
            opts.and_then(|o| o.pointer(&["/preconditions/", f].concat()))
                .and_then(Value::as_str)
                .map(str::to_owned)
        };
        let dry_run = opts
            .and_then(|o| o.get("dryRun"))
            .and_then(Value::as_array)
            .is_some_and(|d| d.iter().any(|v| v == "All"));
        Ok(Self {
            uid: pre("uid"),
            resource_version: pre("resourceVersion"),
            dry_run,
            grace_seconds: opts
                .and_then(|o| o.get("gracePeriodSeconds"))
                .and_then(Value::as_u64)
                .and_then(|seconds| u32::try_from(seconds).ok()),
        })
    }
}

/// The 201 body of a granted eviction: `Status{status: Success}`.
#[must_use]
pub fn success_status(name: &str) -> Value {
    json!({
        "kind": "Status",
        "apiVersion": "v1",
        "metadata": {},
        "status": "Success",
        "details": {"name": name, "kind": "pods"},
    })
}

/// Whether the pod is deleted without consulting any budget.
#[must_use]
pub fn ignores_budgets(pod: &Value) -> bool {
    let phase = pod.pointer("/status/phase").and_then(Value::as_str);
    matches!(phase, Some("Succeeded" | "Failed" | "Pending"))
        || pod.pointer("/metadata/deletionTimestamp").is_some()
}

/// What one selecting budget allows.
#[derive(Debug, Clone, PartialEq)]
pub enum Decision {
    /// Delete the pod; the budget is not spent.
    Delete,
    /// Spend one disruption: merge this patch into the budget (with a CAS on
    /// its revision), then delete the pod.
    Spend(Value),
}

/// Judge `pod` against the one budget that selects it, at `now` (an
/// RFC3339 stamp recorded in `disruptedPods`).
///
/// # Errors
///
/// [`ApiError::DisruptionBudget`] (429) when the budget cannot spare the pod
/// now; [`ApiError::Forbidden`] when its `disruptionsAllowed` is negative.
pub fn decide(pod: &Value, pdb: &Value, now: &str) -> Result<Decision, ApiError> {
    let pdb_name = pdb
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let status_int = |f: &str| {
        pdb.pointer(&["/status/", f].concat())
            .and_then(Value::as_i64)
    };
    let current = status_int("currentHealthy").unwrap_or(0);
    let desired = status_int("desiredHealthy").unwrap_or(0);
    if !engenho_controllers::status::pod_is_ready(pod) {
        let policy = pdb
            .pointer("/spec/unhealthyPodEvictionPolicy")
            .and_then(Value::as_str)
            .unwrap_or("IfHealthyBudget");
        if policy == "AlwaysAllow" || (current >= desired && desired > 0) {
            return Ok(Decision::Delete);
        }
    }
    let generation = pdb.pointer("/metadata/generation").and_then(Value::as_i64);
    let observed = status_int("observedGeneration");
    if observed.is_none() || observed < generation {
        return Err(ApiError::DisruptionBudget(format!(
            "The disruption budget {pdb_name} is still being processed by the server."
        )));
    }
    let allowed = status_int("disruptionsAllowed").unwrap_or(0);
    if allowed < 0 {
        return Err(ApiError::Forbidden(
            "pdb disruptions allowed is negative".into(),
        ));
    }
    if allowed == 0 {
        return Err(ApiError::DisruptionBudget(format!(
            "The disruption budget {pdb_name} needs {desired} healthy pods and has {current} currently"
        )));
    }
    let pod_name = pod
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    Ok(Decision::Spend(json!({
        "status": {
            "disruptionsAllowed": allowed - 1,
            "disruptedPods": { pod_name: now },
        }
    })))
}

/// The budget half of an eviction: find the one `PodDisruptionBudget` that
/// selects `pod` and spend a disruption from it, retrying a lost CAS against a
/// fresh read. `Ok` when no budget selects the pod or the one that does lets
/// it go without spending.
///
/// # Errors
///
/// [`ApiError::DisruptionBudget`] when the budget cannot spare the pod now.
pub(crate) async fn spend_budget(
    store: &StoreMesh,
    namespace: Option<&str>,
    pod: &Value,
    dry_run: DryRun,
) -> Result<(), ApiError> {
    const ATTEMPTS: usize = 3;
    for _ in 0..ATTEMPTS {
        let pdbs: Vec<(ResourceKey, Value)> = store
            .list("policy", "v1", "PodDisruptionBudget", namespace)
            .await
            .into_iter()
            .filter(|(_, pdb)| engenho_controllers::pdb_selects(pdb, pod))
            .collect();
        let (pdb_key, pdb) = match pdbs.as_slice() {
            [] => return Ok(()),
            [one] => one.clone(),
            _ => {
                return Err(ApiError::Internal(
                    "This pod has more than one PodDisruptionBudget, which the eviction \
                     subresource does not support."
                        .into(),
                ));
            }
        };
        let patch = match decide(pod, &pdb, &engenho_types::time::now_rfc3339_utc())? {
            Decision::Delete => return Ok(()),
            Decision::Spend(patch) => patch,
        };
        if dry_run.is_dry() {
            return Ok(());
        }
        let Some((_, meta)) = store.get_with_meta(&pdb_key).await else {
            continue;
        };
        let applied = store
            .propose(ResourceCommand::patch_cas(
                pdb_key,
                patch,
                Some(meta.mod_revision),
                Reason::Operator,
            ))
            .await
            .map_err(ApiError::from)?;
        if applied.op != ResourceOp::Conflict {
            return Ok(());
        }
    }
    Err(ApiError::DisruptionBudget(
        "the disruption budget kept changing while this eviction was judged; retry".into(),
    ))
}

/// Say on the pod at `key` that its end is asked for from outside, as
/// upstream's `EvictionByEvictionAPI`. Answers whether it was written.
///
/// # Errors
///
/// [`ApiError::Internal`] when the store did not answer.
pub(crate) async fn tell(store: &StoreMesh, key: &ResourceKey) -> Result<bool, ApiError> {
    use engenho_controllers::condition::{ConditionStatus, DesiredCondition, upsert_condition};
    use engenho_controllers::status::{StatusEdit, StoreCasEnv, edit_status_cas};
    let now = engenho_types::time::now_rfc3339_utc();
    let says = DesiredCondition {
        condition_type: "DisruptionTarget",
        status: ConditionStatus::True,
        reason: "EvictionByEvictionAPI",
        message: "Eviction API: evicting".to_owned(),
    };
    let env = StoreCasEnv::new(store, Reason::Operator);
    let written = edit_status_cas(&env, key, |live| {
        let fields = upsert_condition(live, &says, &now)?.into_status_fields();
        Ok(fields.map_or(StatusEdit::Current, StatusEdit::Write))
    })
    .await
    .map_err(|e| ApiError::Internal(e.to_string()))?;
    Ok(written.changed())
}

/// Evict the pod at `key` for the system itself, under the same budgets a
/// request meets. A pod that is gone or changed since is left for the next
/// look.
///
/// # Errors
///
/// [`ApiError::DisruptionBudget`] when the budget cannot spare it now, and
/// what the store refused.
pub async fn evict(store: &StoreMesh, key: &ResourceKey) -> Result<(), ApiError> {
    let Some((pod, meta)) = store.get_with_meta(key).await else {
        return Ok(());
    };
    if !ignores_budgets(&pod) {
        spend_budget(store, key.namespace.as_deref(), &pod, DryRun::Off).await?;
    }
    store
        .propose(ResourceCommand::delete_at(
            key.clone(),
            Some(meta.mod_revision),
            Reason::Controller,
            Some(engenho_types::time::now_rfc3339_utc()),
        ))
        .await
        .map(|_| ())
        .map_err(ApiError::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pod(ready: bool) -> Value {
        json!({"metadata": {"name": "web-0"}, "status": {"phase": "Running",
            "conditions": [{"type": "Ready", "status": if ready { "True" } else { "False" }}]}})
    }

    fn pdb(allowed: i64, current: i64, desired: i64) -> Value {
        json!({"metadata": {"name": "web", "generation": 2},
            "status": {"observedGeneration": 2, "disruptionsAllowed": allowed,
                "currentHealthy": current, "desiredHealthy": desired}})
    }

    #[test]
    fn a_budget_with_room_is_spent_and_records_the_pod() {
        let d = decide(&pod(true), &pdb(1, 3, 2), "2026-10-13T12:00:00Z").unwrap();
        assert_eq!(
            d,
            Decision::Spend(json!({"status": {"disruptionsAllowed": 0,
                "disruptedPods": {"web-0": "2026-10-13T12:00:00Z"}}}))
        );
    }

    #[test]
    fn a_spent_budget_is_a_429_naming_it() {
        let err = decide(&pod(true), &pdb(0, 2, 2), "t").unwrap_err();
        assert!(
            matches!(&err, ApiError::DisruptionBudget(m) if m.contains("web needs 2 healthy pods and has 2"))
        );
    }

    #[test]
    fn a_lagging_budget_is_a_429() {
        let mut lagging = pdb(5, 3, 1);
        lagging["metadata"]["generation"] = json!(3);
        assert!(matches!(
            decide(&pod(true), &lagging, "t"),
            Err(ApiError::DisruptionBudget(_))
        ));
        let unobserved = json!({"metadata": {"name": "web", "generation": 1}, "status": {}});
        assert!(matches!(
            decide(&pod(true), &unobserved, "t"),
            Err(ApiError::DisruptionBudget(_))
        ));
    }

    #[test]
    fn an_unready_pod_a_healthy_budget_can_spare_does_not_spend_it() {
        assert_eq!(
            decide(&pod(false), &pdb(0, 2, 2), "t").unwrap(),
            Decision::Delete
        );
        let mut always = pdb(0, 0, 2);
        always["spec"] = json!({"unhealthyPodEvictionPolicy": "AlwaysAllow"});
        assert_eq!(decide(&pod(false), &always, "t").unwrap(), Decision::Delete);
        assert!(decide(&pod(false), &pdb(0, 1, 2), "t").is_err());
    }

    #[test]
    fn terminal_pending_and_terminating_pods_skip_budgets() {
        for phase in ["Succeeded", "Failed", "Pending"] {
            assert!(ignores_budgets(&json!({"status": {"phase": phase}})));
        }
        assert!(ignores_budgets(
            &json!({"metadata": {"deletionTimestamp": "x"}, "status": {"phase": "Running"}})
        ));
        assert!(!ignores_budgets(&pod(true)));
    }

    #[test]
    fn the_body_must_name_the_pod_in_the_path() {
        let body = json!({"apiVersion": "policy/v1", "kind": "Eviction",
            "metadata": {"name": "web-0"},
            "deleteOptions": {"preconditions": {"uid": "u1"}, "dryRun": ["All"]}});
        let e = Eviction::from_body(&body, "web-0").unwrap();
        assert_eq!(e.uid.as_deref(), Some("u1"));
        assert!(e.dry_run);
        assert!(Eviction::from_body(&body, "web-1").is_err());
        assert!(Eviction::from_body(&json!({"kind": "Pod", "apiVersion": "v1"}), "web-0").is_err());
    }

    #[tokio::test]
    async fn a_pod_whose_end_is_asked_for_says_so_once() {
        use engenho_store::{InProcessRouter, default_config};
        let config = default_config("evicted").unwrap();
        let store = StoreMesh::start(1, "in-process://1".into(), InProcessRouter::new(), config);
        let store = store.await.unwrap();
        store.initialize_singleton().await.unwrap();
        assert!(
            store
                .wait_for_leadership(std::time::Duration::from_secs(3))
                .await
        );
        let key = ResourceKey::namespaced("", "v1", "Pod", "default", "web-0");
        let put = ResourceCommand::put(key.clone(), pod(true), Reason::Operator);
        store.propose(put).await.unwrap();
        assert!(tell(&store, &key).await.unwrap());
        assert!(!tell(&store, &key).await.unwrap());
        let held = store.get(&key).await.unwrap();
        let conditions = held["status"]["conditions"].as_array().unwrap();
        assert_eq!(conditions.len(), 2, "{held}");
        assert_eq!(conditions[1]["reason"], "EvictionByEvictionAPI");
    }
}
