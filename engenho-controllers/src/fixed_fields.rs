//! What of an object stays as it was made.
//!
//! Upstream refuses a write that changes one of these: whoever made the thing
//! has long read it, so the object would say what is not so. A pod whose
//! command is changed goes on with the old one.

use std::collections::BTreeSet;
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use serde_json::Value;

use crate::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Half,
    Refusal,
};
use crate::admission_webhook::Asks;

/// A field that stays, and what below it does not.
struct Fixed {
    field: &'static str,
    but: &'static [&'static str],
}

const fn fixed(field: &'static str) -> Fixed {
    Fixed { field, but: &[] }
}

const POD: &[Fixed] = &[Fixed {
    field: "/spec",
    but: &[
        "containers/*/image",
        "initContainers/*/image",
        "activeDeadlineSeconds",
        "terminationGracePeriodSeconds",
        "tolerations",
        "ephemeralContainers",
        "schedulingGates",
    ],
}];
const STATEFUL_SET: &[Fixed] = &[Fixed {
    field: "/spec",
    but: &[
        "replicas",
        "ordinals",
        "template",
        "updateStrategy",
        "revisionHistoryLimit",
        "persistentVolumeClaimRetentionPolicy",
        "minReadySeconds",
    ],
}];
const CLAIM: &[Fixed] = &[Fixed {
    field: "/spec",
    but: &["resources", "volumeAttributesClassName", "volumeName"],
}];
const SELECTOR: &[Fixed] = &[fixed("/spec/selector")];
const ROLE_REF: &[Fixed] = &[fixed("/roleRef")];
const SECRET: &[Fixed] = &[fixed("/type")];
const CLASS: &[Fixed] = &[
    fixed("/provisioner"),
    fixed("/parameters"),
    fixed("/reclaimPolicy"),
    fixed("/volumeBindingMode"),
];
const PRIORITY: &[Fixed] = &[fixed("/value"), fixed("/preemptionPolicy")];
/// Of a `Secret` or `ConfigMap` that says `immutable`.
const CONTENT: &[Fixed] = &[fixed("/data"), fixed("/binaryData"), fixed("/immutable")];

fn stays(group: &str, kind: &str, was: &Value) -> Vec<&'static [Fixed]> {
    let mut all: Vec<&'static [Fixed]> = Vec::new();
    match (group, kind) {
        ("", "Pod") => all.push(POD),
        ("", "PersistentVolumeClaim") => all.push(CLAIM),
        ("", "Secret") => all.push(SECRET),
        ("apps", "StatefulSet") => all.push(STATEFUL_SET),
        ("apps", "Deployment" | "ReplicaSet" | "DaemonSet") | ("batch", "Job") => {
            all.push(SELECTOR);
        }
        ("rbac.authorization.k8s.io", "RoleBinding" | "ClusterRoleBinding") => all.push(ROLE_REF),
        ("scheduling.k8s.io", "PriorityClass") => all.push(PRIORITY),
        ("storage.k8s.io", "StorageClass") => all.push(CLASS),
        _ => {}
    }
    if group.is_empty() && matches!(kind, "Secret" | "ConfigMap") && was["immutable"] == true {
        all.push(CONTENT);
    }
    all
}

/// What of `now` is not as it `was`, by its path. A field one side leaves out
/// is not judged: it was filled in on the other.
fn differs(was: &Value, now: &Value, at: &str, but: &[&str], all: &mut Vec<String>) {
    let free = |path: &str| {
        but.iter().any(|free| {
            let (mut free, mut path) = (free.split('/'), path.trim_start_matches('/').split('/'));
            loop {
                match (free.next(), path.next()) {
                    (None, _) => return true,
                    (Some(a), Some(b)) if a == "*" || a == b => {}
                    _ => return false,
                }
            }
        })
    };
    if !at.is_empty() && free(at) {
        return;
    }
    let below = |name: &str| [at, "/", name].concat();
    match (was, now) {
        (Value::Object(a), Value::Object(b)) => {
            for (name, a) in a {
                if let Some(b) = b.get(name) {
                    differs(a, b, &below(name), but, all);
                }
            }
        }
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (n, (a, b)) in a.iter().zip(b).enumerate() {
                differs(a, b, &below(&n.to_string()), but, all);
            }
        }
        _ if was == now => {}
        _ => all.push(at.trim_start_matches('/').replace('/', ".")),
    }
}

/// The fields of an object that a write changed and that stay as they were.
#[must_use]
pub fn changed(group: &str, kind: &str, was: &Value, now: &Value) -> Vec<String> {
    let mut all = Vec::new();
    for field in stays(group, kind, was).into_iter().flatten() {
        let (a, b) = (was.pointer(field.field), now.pointer(field.field));
        let name = field.field.trim_start_matches('/').replace('/', ".");
        let content = CONTENT.iter().any(|c| c.field == field.field);
        match (a, b) {
            (Some(a), Some(b)) if !content => {
                let mut below = Vec::new();
                differs(a, b, "", field.but, &mut below);
                all.extend(below.into_iter().map(|at| {
                    if at.is_empty() {
                        name.clone()
                    } else {
                        [&name, ".", &at].concat()
                    }
                }));
            }
            (a, b) if content && a != b => all.push(name),
            _ => {}
        }
    }
    all
}

/// Refuses a write that changes what stays.
pub struct FixedFieldsPlugin {
    asks: Asks,
    logged: Mutex<BTreeSet<String>>,
}

impl FixedFieldsPlugin {
    #[allow(missing_docs)]
    #[must_use]
    pub fn new(asks: Asks) -> Self {
        Self {
            asks,
            logged: Mutex::default(),
        }
    }
}

#[async_trait]
impl AdmissionWebhook for FixedFieldsPlugin {
    fn name(&self) -> &'static str {
        "fixed-fields"
    }

    fn half(&self) -> Half {
        Half::Judge
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        let key = &request.key;
        let (true, Some(was), Some(now)) = (
            self.asks != Asks::Off
                && matches!(
                    request.action,
                    AdmissionAction::Put | AdmissionAction::Patch
                ),
            &request.current,
            &request.value,
        ) else {
            return Ok(AdmissionDecision::Allow);
        };
        let fields = changed(&key.group, &key.kind, was, now);
        if fields.is_empty() {
            return Ok(AdmissionDecision::Allow);
        }
        let why = [
            &key.kind,
            " \"",
            &key.name,
            "\" is invalid: ",
            &fields.join(", "),
            ": Forbidden: field is immutable: it may not be changed after the object is made",
        ]
        .concat();
        if self.asks == Asks::Audit {
            let once = [&key.kind, " ", &fields.join(" ")].concat();
            let mut logged = self.logged.lock().unwrap_or_else(PoisonError::into_inner);
            if logged.insert(once) {
                tracing::warn!(object = %key.label(), would = %why, "under runtime.fixed_fields: enforce");
            }
            return Ok(AdmissionDecision::Allow);
        }
        Ok(AdmissionDecision::Refused(Refusal::Invalid, why))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_pod_keeps_its_spec_but_for_what_upstream_lets_change() {
        let pod = |command: &str, image: &str| json!({ "spec": { "nodeName": "n", "containers": [{ "name": "c", "image": image, "command": [command] }] } });
        let was = pod("a", "x");
        let of = |now: &Value| changed("", "Pod", &was, now);
        assert!(of(&was).is_empty());
        assert!(of(&pod("a", "y")).is_empty());
        assert_eq!(of(&pod("b", "x")), ["spec.containers.0.command.0"]);
        let mut now = was.clone();
        now["spec"]["nodeName"] = json!("m");
        assert_eq!(of(&now), ["spec.nodeName"]);
        now = was.clone();
        now["spec"]["containers"]
            .as_array_mut()
            .unwrap()
            .push(json!({ "name": "d" }));
        assert_eq!(of(&now), ["spec.containers"]);
        now = was.clone();
        now["spec"]["ephemeralContainers"] = json!([{ "name": "e" }]);
        now["spec"]["tolerations"] = json!([{ "key": "k" }]);
        now["spec"]["restartPolicy"] = json!("Always");
        assert!(
            of(&now).is_empty(),
            "what one side leaves out was filled in"
        );
    }

    #[test]
    fn what_says_it_is_immutable_is() {
        let secret = |immutable: Value, data: &str| json!({ "type": "Opaque", "immutable": immutable, "data": { "a": data } });
        let of = |was: &Value, now: &Value| changed("", "Secret", was, now);
        let (open, shut) = (secret(Value::Null, "1"), secret(json!(true), "1"));
        assert!(of(&open, &secret(json!(true), "2")).is_empty());
        assert_eq!(of(&shut, &secret(json!(true), "2")), ["data"]);
        assert_eq!(of(&shut, &secret(json!(false), "1")), ["immutable"]);
        assert_eq!(
            of(&shut, &json!({ "type": "Opaque", "immutable": true })),
            ["data"]
        );
        let mut typed = open.clone();
        typed["type"] = json!("kubernetes.io/tls");
        assert_eq!(of(&open, &typed), ["type"]);
    }

    #[test]
    fn a_binding_keeps_its_role_and_a_set_its_selector() {
        let to =
            |name: &str| json!({ "roleRef": { "kind": "Role", "name": name }, "subjects": [] });
        let rbac = "rbac.authorization.k8s.io";
        assert_eq!(
            changed(rbac, "RoleBinding", &to("a"), &to("b")),
            ["roleRef.name"]
        );
        let set = |app: &str, replicas: i64| json!({ "spec": { "replicas": replicas, "selector": { "matchLabels": { "app": app } } } });
        assert!(changed("apps", "Deployment", &set("a", 1), &set("a", 2)).is_empty());
        for kind in ["Deployment", "StatefulSet"] {
            let fields = changed("apps", kind, &set("a", 1), &set("b", 1));
            assert_eq!(fields, ["spec.selector.matchLabels.app"], "{kind}");
        }
        assert!(changed("apps", "StatefulSet", &set("a", 1), &set("a", 2)).is_empty());
    }
}
