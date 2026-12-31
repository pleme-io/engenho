//! Pod Security admission: a namespace says with a label how much its pods may
//! ask of the machine, and a pod that asks for more is refused.
//!
//! The labels are upstream's, `pod-security.kubernetes.io/{enforce,audit,warn}`
//! and their `-version`. What a level holds is decided in blue
//! (`blue/pod_security/pod_security.b`); here is only who is asked about and
//! what is done with the answer. Only a pod is refused. What makes pods is
//! told, so a `Deployment` is warned about before its pods fail one by one.
//!
//! A namespace that enforces a level and gets no verdict takes no pod: the
//! request is to be tried again.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use engenho_blue::BlueWorker;
use engenho_controllers::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Half,
    Refusal,
};
use engenho_controllers::admission_webhook::{Asks, first};
use engenho_controllers::label_selector::labels_of;
use engenho_controllers::resource_quota::forbidden;
use engenho_controllers::warned::warn;
use engenho_store::{ResourceKey, StoreMesh};
use serde::Deserialize;
use serde_json::{Value, json};

const FILES: &[(&str, &str)] = &[(
    "pod_security/pod_security.b",
    include_str!("../blue/pod_security/pod_security.b"),
)];
const ENTRY: &str = "use(\"pod_security\")\n";
const LABELS: &str = "pod-security.kubernetes.io/";
const ENFORCE: &str = "pod-security.kubernetes.io/enforce";
/// How many running pods are looked at when a namespace is tightened, as
/// upstream bounds it.
const LOOKED_AT: usize = 3000;

/// What is said of a pod under its namespace's labels.
#[derive(Debug, Deserialize)]
struct Verdict {
    refused: Option<String>,
    warned: Option<String>,
    audited: Option<String>,
}

/// What is said of a namespace's own labels: each wrong one with its value and
/// why, and what whoever tightened it is told.
#[derive(Debug, Deserialize)]
struct Labelled {
    wrong: Vec<(String, String, String)>,
    was_wrong: Vec<(String, String, String)>,
    told: Vec<String>,
}

/// Holds the pods of a namespace to the level its labels name.
pub struct PodSecurityPlugin {
    store: Arc<StoreMesh>,
    asks: Asks,
    policy: Result<BlueWorker, String>,
    said: Mutex<BTreeSet<String>>,
}

impl PodSecurityPlugin {
    #[allow(missing_docs)]
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, asks: Asks) -> Self {
        let policy = BlueWorker::start("pod-security", ENTRY, FILES);
        if let Err(why) = &policy {
            tracing::error!(%why, "the pod security policy did not load; a namespace that enforces a level takes no pod");
        }
        Self {
            store,
            asks,
            policy,
            said: Mutex::default(),
        }
    }

    async fn ask<T: for<'de> Deserialize<'de>>(
        &self,
        word: &'static str,
        facts: &Value,
    ) -> Result<T, String> {
        match &self.policy {
            Ok(policy) => policy.ask(word, facts.to_string()).await,
            Err(why) => Err(why.clone()),
        }
    }

    fn log(&self, key: &ResourceKey, would: &str, what: &'static str) {
        let namespace = key.namespace.as_deref().unwrap_or(&key.name);
        if first(&self.said, &[what, namespace, would]) {
            tracing::warn!(object = %key.label(), %would, "{what}");
        }
    }

    /// Refuse, or under `audit` only say so.
    fn refuse(
        &self,
        key: &ResourceKey,
        why: String,
        decision: impl FnOnce(String) -> AdmissionDecision,
    ) -> AdmissionDecision {
        if self.asks == Asks::Audit {
            self.log(key, &why, "under runtime.pod_security: enforce");
            return AdmissionDecision::Allow;
        }
        decision(why)
    }

    async fn pod(&self, request: &AdmissionRequest, namespace: &str) -> AdmissionDecision {
        let key = &request.key;
        let Some(object) = &request.value else {
            return AdmissionDecision::Allow;
        };
        let Some(made) = pod_in(&key.group, &key.kind, object) else {
            return AdmissionDecision::Allow;
        };
        let home = ResourceKey::cluster_scoped("", "v1", "Namespace", namespace);
        let labels = match self.store.get(&home).await {
            Some(namespace) => own(&namespace),
            None => return AdmissionDecision::Allow,
        };
        if labels.is_empty() {
            return AdmissionDecision::Allow;
        }
        let is_pod = key.kind == "Pod";
        let before = request
            .current
            .as_ref()
            .filter(|_| is_pod)
            .map(|current| current.get("spec").cloned().unwrap_or_else(|| json!({})));
        let facts = json!({
            "labels": labels,
            "pod": facts_of(made),
            "before": before,
            "enforce": is_pod,
        });
        let said: Verdict = match self.ask("pod_security::verdict", &facts).await {
            Ok(said) => said,
            Err(why) => {
                tracing::error!(object = %key.label(), %why, "the pod security policy did not answer");
                if is_pod && labels.contains_key(ENFORCE) {
                    return self.refuse(
                        key,
                        "the pod security policy did not answer".into(),
                        AdmissionDecision::Unanswered,
                    );
                }
                return AdmissionDecision::Allow;
            }
        };
        if let Some(audited) = &said.audited {
            let would = ["would violate PodSecurity ", audited].concat();
            self.log(key, &would, "pod security audit");
        }
        if let Some(warned) = &said.warned {
            warn(["would violate PodSecurity ", warned].concat());
        }
        match said.refused {
            Some(refused) => self.refuse(
                key,
                forbidden(key, &["violates PodSecurity ", &refused].concat()),
                |why| AdmissionDecision::Refused(Refusal::Forbidden, why),
            ),
            None => AdmissionDecision::Allow,
        }
    }

    async fn namespace(&self, request: &AdmissionRequest) -> AdmissionDecision {
        let key = &request.key;
        let of = |object: &Option<Value>| object.as_ref().map(own).unwrap_or_default();
        let (before, after) = (of(&request.current), of(&request.value));
        if before == after {
            return AdmissionDecision::Allow;
        }
        let running = if request.current.is_some() && after.contains_key(ENFORCE) {
            self.store.list("", "v1", "Pod", Some(&key.name)).await
        } else {
            Vec::new()
        };
        let pods: Vec<Value> = running
            .iter()
            .take(LOOKED_AT)
            .map(|(at, pod)| {
                let mut facts = facts_of(pod);
                facts["name"] = json!(at.name);
                facts
            })
            .collect();
        let facts = json!({
            "name": key.name,
            "before": before,
            "after": after,
            "pods": pods,
            "running": running.len(),
        });
        let said: Labelled = match self.ask("pod_security::namespace", &facts).await {
            Ok(said) => said,
            Err(why) => {
                tracing::error!(object = %key.label(), %why, "the pod security policy did not answer");
                return AdmissionDecision::Allow;
            }
        };
        if !said.wrong.is_empty() && said.wrong != said.was_wrong {
            return self.refuse(key, invalid(&key.name, &said.wrong), |why| {
                AdmissionDecision::Refused(Refusal::Invalid, why)
            });
        }
        for line in said.told {
            warn(line);
        }
        AdmissionDecision::Allow
    }
}

/// The labels of a namespace that speak of this.
fn own(namespace: &Value) -> BTreeMap<String, String> {
    let mut labels = labels_of(namespace);
    labels.retain(|name, _| name.starts_with(LABELS));
    labels
}

/// The pod an object is, or the one it makes.
fn pod_in<'a>(group: &str, kind: &str, object: &'a Value) -> Option<&'a Value> {
    let at = match (group, kind) {
        ("", "Pod") => return Some(object),
        ("", "PodTemplate") => "/template",
        ("", "ReplicationController")
        | ("apps", "Deployment" | "ReplicaSet" | "DaemonSet" | "StatefulSet")
        | ("batch", "Job") => "/spec/template",
        ("batch", "CronJob") => "/spec/jobTemplate/spec/template",
        _ => return None,
    };
    object.pointer(at).filter(|made| made.is_object())
}

/// What the policy reads of a pod.
fn facts_of(pod: &Value) -> Value {
    json!({
        "annotations": pod.pointer("/metadata/annotations").cloned().unwrap_or_else(|| json!({})),
        "spec": pod.get("spec").cloned().unwrap_or_else(|| json!({})),
    })
}

/// `Namespace "team" is invalid: …`, as upstream words it.
fn invalid(name: &str, wrong: &[(String, String, String)]) -> String {
    let each: Vec<String> = wrong
        .iter()
        .map(|(label, value, why)| {
            format!("metadata.labels[{label}]: Invalid value: {value:?}: {why}")
        })
        .collect();
    let all = match each.as_slice() {
        [one] => one.clone(),
        many => ["[", &many.join(", "), "]"].concat(),
    };
    format!("Namespace {name:?} is invalid: {all}")
}

#[async_trait]
impl AdmissionWebhook for PodSecurityPlugin {
    fn name(&self) -> &'static str {
        "pod-security"
    }

    fn half(&self) -> Half {
        Half::Judge
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        let written = request.under.is_none()
            && matches!(
                request.action,
                AdmissionAction::Put | AdmissionAction::Patch
            );
        if self.asks == Asks::Off || !written {
            return Ok(AdmissionDecision::Allow);
        }
        let key = &request.key;
        Ok(match &key.namespace {
            Some(namespace) => self.pod(request, namespace).await,
            None if key.group.is_empty() && key.kind == "Namespace" => {
                self.namespace(request).await
            }
            None => AdmissionDecision::Allow,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UPSTREAM: &str = include_str!("../blue/pod_security/upstream.json");

    #[derive(Deserialize)]
    struct Upstream {
        says: Vec<String>,
        pods: Vec<Judged>,
    }

    /// A pod, and for each level the versions between which upstream says the
    /// same of it.
    #[derive(Deserialize)]
    struct Judged {
        pod: Value,
        baseline: Vec<(u32, u32, usize)>,
        restricted: Vec<(u32, u32, usize)>,
    }

    fn policy() -> BlueWorker {
        BlueWorker::start("pod-security", ENTRY, FILES).unwrap()
    }

    #[tokio::test]
    async fn every_pod_upstream_tests_with_is_judged_in_upstreams_words() {
        let upstream: Upstream = serde_json::from_str(UPSTREAM).unwrap();
        let policy = policy();
        let mut judged = 0;
        for Judged {
            pod,
            baseline,
            restricted,
        } in &upstream.pods
        {
            for (level, spans) in [("baseline", baseline), ("restricted", restricted)] {
                for (from, to, says) in spans {
                    for minor in BTreeSet::from([from, to]) {
                        let facts = json!({
                            "labels": {
                                ENFORCE: level,
                                "pod-security.kubernetes.io/enforce-version": format!("v1.{minor}"),
                            },
                            "pod": pod, "before": null, "enforce": true,
                        });
                        let said: Verdict = policy
                            .ask("pod_security::verdict", facts.to_string())
                            .await
                            .unwrap();
                        let theirs = Some(&upstream.says[*says])
                            .filter(|says| !says.is_empty())
                            .map(|says| format!("\"{level}:v1.{minor}\": {says}"));
                        assert_eq!(said.refused, theirs, "{level} v1.{minor} {pod}");
                        judged += 1;
                    }
                }
            }
        }
        assert!(judged > 1500, "{judged}");
    }

    #[test]
    fn whatever_makes_pods_is_known_by_the_pod_it_makes() {
        let spec = json!({ "hostPID": true });
        let template = json!({ "spec": spec });
        for (group, kind, object) in [
            ("", "Pod", template.clone()),
            ("", "PodTemplate", json!({ "template": template })),
            (
                "apps",
                "Deployment",
                json!({ "spec": { "template": template } }),
            ),
            (
                "apps",
                "StatefulSet",
                json!({ "spec": { "template": template } }),
            ),
            ("batch", "Job", json!({ "spec": { "template": template } })),
            (
                "batch",
                "CronJob",
                json!({ "spec": { "jobTemplate": { "spec": { "template": template } } } }),
            ),
        ] {
            let made = pod_in(group, kind, &object).map(facts_of);
            assert_eq!(made.unwrap()["spec"], spec, "{kind}");
        }
        assert!(pod_in("", "ConfigMap", &template).is_none());
        assert!(
            pod_in(
                "example.io",
                "Deployment",
                &json!({ "spec": { "template": template } })
            )
            .is_none()
        );
    }

    #[test]
    fn a_wrong_label_is_named_with_its_value() {
        let wrong = |label: &str| (label.to_string(), "tight".to_string(), "no".to_string());
        assert_eq!(
            invalid("team", &[wrong("a")]),
            "Namespace \"team\" is invalid: metadata.labels[a]: Invalid value: \"tight\": no"
        );
        assert!(invalid("team", &[wrong("a"), wrong("b")]).ends_with("no]"));
    }
}
