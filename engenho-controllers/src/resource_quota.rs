//! `ResourceQuota`: what a namespace may hold.
//!
//! A write that would take a namespace past its share is refused before it is
//! made. The hook that decides it writes what the object takes into
//! `status.used` first, at the revision it read, so of two writers who both
//! see room for one, one finds the quota moved and looks again. That holds
//! whichever member they asked.
//!
//! The controller counts what is there and corrects `status.used`. A higher
//! count is written at once. A lower one waits until nobody has written the
//! quota for [`SETTLED`]: what was just set aside may not be stored yet.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use engenho_store::StoreMesh;
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::resource::ResourceKey;
use engenho_store::revision::Revision;
use engenho_types::generated_v1_34::RESOURCE_CATALOG;
use engenho_types::pod_resources::{Amounts, Side, add, effective, milli, of_container};
use engenho_types::primitives::{Quantity, Suffix};
use serde_json::{Map, Value};

use crate::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Half,
    Refusal,
};
use crate::admission_webhook::{Asks, first};
use crate::controller::{Controller, ReconcileOutcome, ReconcileReport, ReconcileResult};
use crate::crd_conversion::{CustomKind, KindVersions};
use crate::effect::{Effect, Refusal as Rejected};
use crate::error::ControllerError;
use crate::limit_range;
use crate::reads::{DeclaresReads, Reads};

/// How long a quota is left alone before its count is lowered.
pub const SETTLED: Duration = Duration::from_secs(1);

/// How often a writer looks again when others keep moving the quota.
const ATTEMPTS: usize = 64;

const ONE: i128 = 1000;

/// The amounts of a `ResourceList`; what cannot be read is left out.
pub(crate) fn amounts(list: Option<&Value>) -> Amounts {
    list.and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(name, value)| Some((name.clone(), milli(value)?)))
        .collect()
}

/// `amount` as somebody would write it, in the family `like` is written in.
fn written(amount: i128, like: Option<&Value>) -> String {
    let binary = like
        .and_then(Value::as_str)
        .is_some_and(|like| like.ends_with('i'));
    if binary && amount > 0 {
        for power in (1..=6u8).rev() {
            let unit = (1i128 << (u32::from(power) * 10)) * ONE;
            if amount % unit == 0 {
                return Quantity::Parsed {
                    milli: amount,
                    suffix: Suffix::BinarySi(power),
                }
                .to_string();
            }
        }
    }
    Quantity::from_millis(amount).to_string()
}

fn listed(of: &Amounts, only: &BTreeSet<String>, like: &Value) -> String {
    of.iter()
        .filter(|(name, _)| only.contains(*name))
        .map(|(name, amount)| [name, "=", &written(*amount, like.get(name))].concat())
        .collect::<Vec<_>>()
        .join(",")
}

/// `pods "web" is forbidden: …`, as upstream words a refusal.
pub(crate) fn forbidden(key: &ResourceKey, why: &str) -> String {
    let plural = plural_of(&key.group, &key.kind).map_or_else(|| key.kind.clone(), str::to_string);
    [&plural, " \"", &key.name, "\" is forbidden: ", why].concat()
}

fn plural_of(group: &str, kind: &str) -> Option<&'static str> {
    RESOURCE_CATALOG
        .iter()
        .find(|d| d.group == group && d.kind == kind)
        .map(|d| d.plural)
}

fn string<'a>(of: &'a Value, at: &str) -> Option<&'a str> {
    of.pointer(at).and_then(Value::as_str)
}

/// The resources of a pod counted under their own name as well.
const PLAIN: [&str; 3] = ["cpu", "memory", "ephemeral-storage"];

fn of_a_pod(pod: &Value) -> Amounts {
    let mut takes = Amounts::new();
    if matches!(string(pod, "/status/phase"), Some("Succeeded" | "Failed")) {
        return takes;
    }
    takes.insert("pods".into(), ONE);
    for (name, amount) in effective(pod, Side::Requests, None).amounts {
        takes.insert(["requests.", &name].concat(), amount);
        if PLAIN.contains(&name.as_str()) || name.starts_with("hugepages-") {
            takes.insert(name, amount);
        }
    }
    for (name, amount) in effective(pod, Side::Limits, None).amounts {
        if PLAIN.contains(&name.as_str()) {
            takes.insert(["limits.", &name].concat(), amount);
        }
    }
    takes
}

fn of_a_claim(claim: &Value) -> Amounts {
    let mut takes = Amounts::from([("persistentvolumeclaims".into(), ONE)]);
    let size = claim
        .pointer("/spec/resources/requests/storage")
        .and_then(milli);
    let class = string(claim, "/spec/storageClassName").filter(|class| !class.is_empty());
    let within =
        |what: &str| class.map(|class| [class, ".storageclass.storage.k8s.io/", what].concat());
    if let Some(name) = within("persistentvolumeclaims") {
        takes.insert(name, ONE);
    }
    if let Some(size) = size {
        takes.insert("requests.storage".into(), size);
        if let Some(name) = within("requests.storage") {
            takes.insert(name, size);
        }
    }
    takes
}

fn of_a_service(service: &Value) -> Amounts {
    let mut takes = Amounts::from([("services".into(), ONE)]);
    let kind = string(service, "/spec/type");
    if kind == Some("LoadBalancer") {
        takes.insert("services.loadbalancers".into(), ONE);
    }
    let ports = service
        .pointer("/spec/ports")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let opened = match kind {
        Some("NodePort") => true,
        Some("LoadBalancer") => {
            service.pointer("/spec/allocateLoadBalancerNodePorts") != Some(&Value::Bool(false))
        }
        _ => false,
    };
    if opened {
        takes.insert(
            "services.nodeports".into(),
            i128::try_from(ports).unwrap_or(0) * ONE,
        );
    }
    takes
}

/// What one object takes of its namespace's share.
#[must_use]
pub fn takes(group: &str, kind: &str, plural: &str, object: &Value) -> Amounts {
    let mut takes = match (group, kind) {
        ("", "Pod") => of_a_pod(object),
        ("", "PersistentVolumeClaim") => of_a_claim(object),
        ("", "Service") => of_a_service(object),
        ("", "Secret" | "ConfigMap" | "ReplicationController" | "ResourceQuota") => {
            Amounts::from([(plural.to_string(), ONE)])
        }
        _ => Amounts::new(),
    };
    let counted = if group.is_empty() {
        ["count/", plural].concat()
    } else {
        ["count/", plural, ".", group].concat()
    };
    takes.insert(counted, ONE);
    takes
}

/// Whether the scopes of a quota take in an object. A quota with a scope is
/// about pods alone.
fn covers(quota: &Value, group: &str, kind: &str, object: &Value) -> bool {
    let plain = quota
        .pointer("/spec/scopes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|scope| Some((scope.as_str()?, "Exists", Vec::new())));
    let chosen = quota
        .pointer("/spec/scopeSelector/matchExpressions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|row| {
            let values = row
                .get("values")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            (
                string(row, "/scopeName").unwrap_or_default(),
                string(row, "/operator").unwrap_or_default(),
                values,
            )
        });
    let mut scopes = plain.chain(chosen).peekable();
    if scopes.peek().is_none() {
        return true;
    }
    if (group, kind) != ("", "Pod") {
        return false;
    }
    scopes.all(|(scope, operator, values)| in_scope(object, scope, operator, &values))
}

fn in_scope(pod: &Value, scope: &str, operator: &str, values: &[&str]) -> bool {
    let ends = pod
        .pointer("/spec/activeDeadlineSeconds")
        .is_some_and(Value::is_number);
    let best_effort = || {
        [Side::Requests, Side::Limits].into_iter().all(|side| {
            effective(pod, side, Some(&["cpu", "memory"]))
                .amounts
                .values()
                .all(|amount| *amount == 0)
        })
    };
    match scope {
        "Terminating" => ends,
        "NotTerminating" => !ends,
        "BestEffort" => best_effort(),
        "NotBestEffort" => !best_effort(),
        "PriorityClass" => {
            let class = string(pod, "/spec/priorityClassName").filter(|class| !class.is_empty());
            match operator {
                "In" => class.is_some_and(|class| values.contains(&class)),
                "NotIn" => class.is_none_or(|class| !values.contains(&class)),
                "DoesNotExist" => class.is_none(),
                _ => class.is_some(),
            }
        }
        "CrossNamespacePodAffinity" => ["podAffinity", "podAntiAffinity"].iter().any(|side| {
            pod.pointer(&["/spec/affinity/", side].concat())
                .is_some_and(names_another_namespace)
        }),
        _ => false,
    }
}

fn names_another_namespace(affinity: &Value) -> bool {
    match affinity {
        Value::Object(fields) => fields.iter().any(|(name, value)| match name.as_str() {
            "namespaces" => value.as_array().is_some_and(|all| !all.is_empty()),
            "namespaceSelector" => !value.is_null(),
            _ => names_another_namespace(value),
        }),
        Value::Array(all) => all.iter().any(names_another_namespace),
        _ => false,
    }
}

/// The compute resources every container must name once a quota counts them.
const MUST_BE_NAMED: [(&str, Side, &str); 6] = [
    ("cpu", Side::Requests, "cpu"),
    ("limits.cpu", Side::Limits, "cpu"),
    ("limits.memory", Side::Limits, "memory"),
    ("memory", Side::Requests, "memory"),
    ("requests.cpu", Side::Requests, "cpu"),
    ("requests.memory", Side::Requests, "memory"),
];

/// What `pod` leaves out that a quota on `hard` has to know.
fn unnamed(pod: &Value, hard: &Amounts) -> Option<String> {
    let mut missing: Vec<String> = Vec::new();
    for (counted, side, resource) in MUST_BE_NAMED {
        if !hard.contains_key(counted) {
            continue;
        }
        let at = ["/spec/resources/", side.field(), "/", resource].concat();
        if pod.pointer(&at).is_some() {
            continue;
        }
        let without: Vec<&str> = ["/spec/initContainers", "/spec/containers"]
            .iter()
            .filter_map(|list| pod.pointer(list)?.as_array())
            .flatten()
            .filter(|container| !of_container(container, side).contains_key(resource))
            .map(|container| string(container, "/name").unwrap_or_default())
            .collect();
        if !without.is_empty() {
            missing.push([counted, " for: ", &without.join(",")].concat());
        }
    }
    (!missing.is_empty()).then(|| missing.join("; "))
}

/// A kind whose objects a quota counts.
struct Counted {
    group: String,
    version: String,
    kind: String,
    plural: String,
}

/// Counts what the objects of a namespace take.
struct Counter<'a> {
    store: &'a StoreMesh,
    namespace: &'a str,
}

impl Counter<'_> {
    /// The kinds whose objects take something a quota on `hard` counts.
    async fn kinds(&self, hard: &Amounts) -> Vec<Counted> {
        let built_in = |group: &str, plural: &str| {
            RESOURCE_CATALOG
                .iter()
                .find(|d| d.group == group && d.plural == plural && d.namespaced)
                .map(|d| Counted {
                    group: d.group.into(),
                    version: d.version.into(),
                    kind: d.kind.into(),
                    plural: d.plural.into(),
                })
        };
        let mut wanted: BTreeSet<(String, String)> = BTreeSet::new();
        for name in hard.keys() {
            let (plural, group) = match name.strip_prefix("count/") {
                Some(counted) => counted.split_once('.').unwrap_or((counted, "")),
                None if name.contains("persistentvolumeclaims")
                    || name.ends_with("requests.storage") =>
                {
                    ("persistentvolumeclaims", "")
                }
                None if name.starts_with("services") => ("services", ""),
                None => match name.as_str() {
                    "secrets" | "configmaps" | "replicationcontrollers" | "resourcequotas" => {
                        (name.as_str(), "")
                    }
                    _ => ("pods", ""),
                },
            };
            wanted.insert((group.to_string(), plural.to_string()));
        }
        let mut kinds = Vec::new();
        for (group, plural) in wanted {
            match built_in(&group, &plural) {
                Some(kind) => kinds.push(kind),
                None => kinds.extend(self.custom(&group, &plural).await),
            }
        }
        kinds
    }

    async fn custom(&self, group: &str, plural: &str) -> Vec<Counted> {
        let crds = self
            .store
            .list(
                "apiextensions.k8s.io",
                "v1",
                "CustomResourceDefinition",
                None,
            )
            .await;
        let Some((_, crd)) = crds.into_iter().find(|(_, crd)| {
            string(crd, "/spec/group") == Some(group)
                && string(crd, "/spec/names/plural") == Some(plural)
        }) else {
            return Vec::new();
        };
        let versions = match KindVersions::of(&crd) {
            Some(kept) => vec![kept.kept_under],
            None => CustomKind::of(&crd).map_or_else(Vec::new, |kind| kind.versions),
        };
        let kind = string(&crd, "/spec/names/kind").unwrap_or_default();
        versions
            .into_iter()
            .map(|version| Counted {
                group: group.into(),
                version,
                kind: kind.into(),
                plural: plural.into(),
            })
            .collect()
    }

    /// What is taken now of what `quota` counts.
    async fn used(&self, quota: &Value, hard: &Amounts) -> Amounts {
        let mut used: Amounts = hard.keys().map(|name| (name.clone(), 0)).collect();
        for Counted {
            group,
            version,
            kind,
            plural,
        } in self.kinds(hard).await
        {
            let all = self
                .store
                .list(&group, &version, &kind, Some(self.namespace))
                .await;
            for (_, object) in &all {
                if !covers(quota, &group, &kind, object) {
                    continue;
                }
                let mut taken = takes(&group, &kind, &plural, object);
                taken.retain(|name, _| hard.contains_key(name));
                add(&mut used, &taken);
            }
        }
        used
    }
}

/// The patch that makes `status` say this, and nothing else.
fn status(quota: &Value, used: &Amounts) -> Value {
    let hard = quota.pointer("/spec/hard").cloned().unwrap_or_default();
    let whole = |side: &str, new: Map<String, Value>| {
        let mut patch: Map<String, Value> = quota
            .pointer(&["/status/", side].concat())
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter(|(name, _)| !new.contains_key(*name))
            .map(|(name, _)| (name.clone(), Value::Null))
            .collect();
        patch.extend(new);
        Value::Object(patch)
    };
    let shown = used
        .iter()
        .map(|(name, amount)| (name.clone(), Value::from(written(*amount, hard.get(name)))))
        .collect();
    let limits = hard.as_object().cloned().unwrap_or_default();
    serde_json::json!({ "status": {
        "hard": whole("hard", limits),
        "used": whole("used", shown),
    } })
}

/// Holds a namespace to its `ResourceQuota`s. It goes last in its chain:
/// nothing after it may refuse what it set aside room for.
pub struct ResourceQuotaPlugin {
    store: Arc<StoreMesh>,
    asks: Asks,
    said: Mutex<BTreeSet<String>>,
}

impl ResourceQuotaPlugin {
    #[allow(missing_docs)]
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, asks: Asks) -> Self {
        Self {
            store,
            asks,
            said: Mutex::default(),
        }
    }

    /// Set aside what the write takes. `Err` is why it may not be made.
    async fn set_aside(
        &self,
        name: &ResourceKey,
        request: &AdmissionRequest,
        object: &Value,
        more: &Amounts,
    ) -> Result<(), AdmissionDecision> {
        for _ in 0..ATTEMPTS {
            let Some((quota, meta)) = self.store.get_with_meta(name).await else {
                return Ok(());
            };
            let key = &request.key;
            let hard = amounts(quota.pointer("/spec/hard"));
            if !covers(&quota, &key.group, &key.kind, object) {
                return Ok(());
            }
            let refuse = |why: &[&str]| {
                Err(AdmissionDecision::Refused(
                    Refusal::Forbidden,
                    forbidden(key, &why.concat()),
                ))
            };
            if key.kind == "Pod"
                && key.group.is_empty()
                && request.current.is_none()
                && let Some(missing) = unnamed(object, &hard)
            {
                return refuse(&["failed quota: ", &name.name, ": must specify ", &missing]);
            }
            let asked: Amounts = more
                .iter()
                .filter(|(counted, amount)| hard.contains_key(*counted) && **amount > 0)
                .map(|(counted, amount)| (counted.clone(), *amount))
                .collect();
            if asked.is_empty() {
                return Ok(());
            }
            let known = quota.pointer("/status/hard") == quota.pointer("/spec/hard");
            let mut used = if known {
                amounts(quota.pointer("/status/used"))
            } else {
                Counter {
                    store: &self.store,
                    namespace: key.namespace.as_deref().unwrap_or_default(),
                }
                .used(&quota, &hard)
                .await
            };
            let before = used.clone();
            add(&mut used, &asked);
            let past: BTreeSet<String> = asked
                .keys()
                .filter(|counted| used[*counted] > hard[*counted])
                .cloned()
                .collect();
            if !past.is_empty() {
                let like = quota.pointer("/spec/hard").cloned().unwrap_or_default();
                return refuse(&[
                    "exceeded quota: ",
                    &name.name,
                    ", requested: ",
                    &listed(&asked, &past, &like),
                    ", used: ",
                    &listed(&before, &past, &like),
                    ", limited: ",
                    &listed(&hard, &past, &like),
                ]);
            }
            if request.dry_run || self.asks == Asks::Audit {
                return Ok(());
            }
            let applied = self
                .store
                .propose(ResourceCommand::patch_cas(
                    name.clone(),
                    status(&quota, &used),
                    Some(meta.mod_revision),
                    Reason::Controller,
                ))
                .await
                .map_err(|e| AdmissionDecision::Unanswered(e.to_string()))?;
            if !matches!(Effect::of(applied.op), Effect::Rejected(Rejected::Conflict)) {
                return Ok(());
            }
        }
        Err(AdmissionDecision::Unanswered(
            ["quota ", &name.name, " keeps changing; try again"].concat(),
        ))
    }
}

#[async_trait]
impl AdmissionWebhook for ResourceQuotaPlugin {
    fn name(&self) -> &'static str {
        "resource-quotas"
    }

    fn half(&self) -> Half {
        Half::Judge
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        let key = &request.key;
        let (Some(namespace), Some(object)) = (&key.namespace, &request.value) else {
            return Ok(AdmissionDecision::Allow);
        };
        if self.asks == Asks::Off
            || request.under.is_some()
            || !matches!(
                request.action,
                AdmissionAction::Put | AdmissionAction::Patch
            )
        {
            return Ok(AdmissionDecision::Allow);
        }
        let quotas = self
            .store
            .list("", "v1", "ResourceQuota", Some(namespace))
            .await;
        if quotas.is_empty() {
            return Ok(AdmissionDecision::Allow);
        }
        let plural = match plural_of(&key.group, &key.kind) {
            Some(plural) => plural.to_string(),
            None => match custom_plural(&self.store, &key.group, &key.kind).await {
                Some(plural) => plural,
                None => return Ok(AdmissionDecision::Allow),
            },
        };
        let pod = key.group.is_empty() && key.kind == "Pod";
        if pod && request.current.is_some() {
            return Ok(AdmissionDecision::Allow);
        }
        let given = if pod && self.asks == Asks::Audit {
            &limit_range::filled(&self.store, namespace, object).await
        } else {
            object
        };
        let mut more = takes(&key.group, &key.kind, &plural, given);
        if let Some(current) = &request.current {
            for (name, had) in takes(&key.group, &key.kind, &plural, current) {
                if let Some(amount) = more.get_mut(&name) {
                    *amount -= had;
                }
            }
        }
        for (name, _) in &quotas {
            let refused = match self.set_aside(name, request, given, &more).await {
                Ok(()) => continue,
                Err(refused) => refused,
            };
            if self.asks == Asks::Enforce {
                return Ok(refused);
            }
            if first(&self.said, &[namespace, &name.name, &key.kind]) {
                tracing::warn!(object = %key.label(), would = ?refused, "under runtime.namespace_limits: enforce");
            }
        }
        Ok(AdmissionDecision::Allow)
    }
}

async fn custom_plural(store: &StoreMesh, group: &str, kind: &str) -> Option<String> {
    let crds = store
        .list(
            "apiextensions.k8s.io",
            "v1",
            "CustomResourceDefinition",
            None,
        )
        .await;
    let (_, crd) = crds.iter().find(|(_, crd)| {
        string(crd, "/spec/group") == Some(group) && string(crd, "/spec/names/kind") == Some(kind)
    })?;
    Some(string(crd, "/spec/names/plural")?.to_string())
}

/// Keeps `status.used` of every quota true.
pub struct ResourceQuotaController {
    store: Arc<StoreMesh>,
    namespace: Option<String>,
    /// The revision each quota was last seen at, and since when.
    seen: Mutex<HashMap<ResourceKey, (Revision, Instant)>>,
}

impl ResourceQuotaController {
    #[allow(missing_docs)]
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, namespace: Option<String>) -> Self {
        Self {
            store,
            namespace,
            seen: Mutex::default(),
        }
    }

    fn settled(&self, key: &ResourceKey, at: Revision) -> bool {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let since = seen
            .entry(key.clone())
            .and_modify(|(was, since)| {
                if *was != at {
                    (*was, *since) = (at, Instant::now());
                }
            })
            .or_insert_with(|| (at, Instant::now()));
        since.1.elapsed() >= SETTLED
    }
}

/// `count/…` can name any kind.
impl DeclaresReads for ResourceQuotaController {
    fn reads(&self) -> Reads {
        Reads::every()
    }
}

#[async_trait]
impl Controller for ResourceQuotaController {
    fn name(&self) -> &'static str {
        "resource-quota"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let quotas = self
            .store
            .list("", "v1", "ResourceQuota", self.namespace.as_deref())
            .await;
        let mut report = ReconcileReport {
            objects_examined: quotas.len(),
            ..ReconcileReport::default()
        };
        let mut again = false;
        let there: BTreeSet<&ResourceKey> = quotas.iter().map(|(key, _)| key).collect();
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|key, _| there.contains(key));
        for (key, _) in &quotas {
            let Some((quota, meta)) = self.store.get_with_meta(key).await else {
                continue;
            };
            let hard = amounts(quota.pointer("/spec/hard"));
            let mut used = Counter {
                store: &self.store,
                namespace: key.namespace.as_deref().unwrap_or_default(),
            }
            .used(&quota, &hard)
            .await;
            let said = amounts(quota.pointer("/status/used"));
            if !self.settled(key, meta.mod_revision) {
                for (name, amount) in &mut used {
                    if let Some(higher) = said.get(name).filter(|said| *said > amount) {
                        *amount = *higher;
                        again = true;
                    }
                }
            }
            if used == said && quota.pointer("/status/hard") == quota.pointer("/spec/hard") {
                continue;
            }
            let applied = self
                .store
                .propose(ResourceCommand::patch_cas(
                    key.clone(),
                    status(&quota, &used),
                    Some(meta.mod_revision),
                    Reason::Controller,
                ))
                .await?;
            report.record(Effect::of(applied.op));
        }
        let result = if again {
            ReconcileResult::Requeue(SETTLED)
        } else {
            ReconcileResult::Done
        };
        Ok(ReconcileOutcome::new(report, result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pod(resources: Value) -> Value {
        json!({ "spec": { "containers": [{ "name": "main", "resources": resources }] } })
    }

    fn sized() -> Value {
        pod(json!({
            "requests": { "cpu": "500m", "memory": "1Gi", "x.io/gpu": "2" },
            "limits": { "cpu": "1", "x.io/gpu": "2" }
        }))
    }

    #[test]
    fn an_object_takes_what_upstream_says_it_takes() {
        let taken = takes("", "Pod", "pods", &sized());
        let of = |name: &str| taken.get(name).copied();
        assert_eq!(of("pods"), Some(1000));
        assert_eq!(of("count/pods"), Some(1000));
        assert_eq!((of("cpu"), of("requests.cpu")), (Some(500), Some(500)));
        assert_eq!(of("limits.cpu"), Some(1000));
        assert_eq!(
            (of("requests.x.io/gpu"), of("x.io/gpu")),
            (Some(2000), None)
        );

        let mut over = sized();
        over["status"] = json!({ "phase": "Succeeded" });
        assert_eq!(
            takes("", "Pod", "pods", &over),
            Amounts::from([("count/pods".into(), 1000)]),
            "one that has ended still counts as an object"
        );

        let claim = json!({ "spec": {
            "storageClassName": "fast", "resources": { "requests": { "storage": "1Gi" } }
        } });
        let taken = takes(
            "",
            "PersistentVolumeClaim",
            "persistentvolumeclaims",
            &claim,
        );
        assert_eq!(taken["requests.storage"], (1 << 30) * 1000);
        assert_eq!(
            taken["fast.storageclass.storage.k8s.io/requests.storage"],
            (1 << 30) * 1000
        );
        let service = json!({ "spec": { "type": "LoadBalancer", "ports": [{}, {}] } });
        let taken = takes("", "Service", "services", &service);
        assert_eq!(taken["services.loadbalancers"], 1000);
        assert_eq!(taken["services.nodeports"], 2000);
        assert_eq!(
            takes("apps", "Deployment", "deployments", &json!({})),
            Amounts::from([("count/deployments.apps".into(), 1000)])
        );
    }

    #[test]
    fn a_scope_chooses_the_pods_it_is_about() {
        let mut ends = sized();
        ends["spec"]["activeDeadlineSeconds"] = json!(5);
        ends["spec"]["priorityClassName"] = json!("high");
        let quota = |spec: Value| json!({ "spec": spec });
        let class = |operator: &str| {
            quota(json!({ "scopeSelector": { "matchExpressions": [
                { "scopeName": "PriorityClass", "operator": operator, "values": ["high"] }
            ] } }))
        };
        for (quota, it, other) in [
            (quota(json!({})), true, true),
            (quota(json!({ "scopes": ["Terminating"] })), true, false),
            (quota(json!({ "scopes": ["NotTerminating"] })), false, true),
            (quota(json!({ "scopes": ["BestEffort"] })), false, true),
            (quota(json!({ "scopes": ["NotBestEffort"] })), true, false),
            (class("In"), true, false),
            (class("NotIn"), false, true),
        ] {
            assert_eq!(covers(&quota, "", "Pod", &ends), it, "{quota}");
            assert_eq!(covers(&quota, "", "Pod", &pod(json!({}))), other, "{quota}");
        }
        let scoped = quota(json!({ "scopes": ["Terminating"] }));
        assert!(!covers(&scoped, "", "Service", &json!({})));
    }

    #[test]
    fn a_pod_must_name_what_is_counted() {
        let hard = |name: &str| Amounts::from([(name.to_string(), 1)]);
        assert_eq!(unnamed(&sized(), &hard("cpu")), None);
        assert_eq!(
            unnamed(&sized(), &hard("limits.memory")).as_deref(),
            Some("limits.memory for: main")
        );
        assert_eq!(unnamed(&pod(json!({})), &hard("pods")), None);
    }

    #[test]
    fn an_amount_is_written_whole_and_in_the_same_family() {
        let mi = 1024 * 1024 * 1000;
        let like = json!("1Gi");
        for (amount, like, says) in [
            (300 * mi, Some(&like), "300Mi"),
            (1024 * mi, Some(&like), "1Gi"),
            (1500, Some(&like), "1500m"),
            (0, Some(&like), "0"),
            (2000, None, "2"),
        ] {
            assert_eq!(written(amount, like), says);
            assert_eq!(milli(&json!(says)), Some(amount));
        }
    }
}
