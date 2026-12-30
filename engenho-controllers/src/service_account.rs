//! The account a pod runs under, written into the pod when it is made, as
//! upstream's `ServiceAccount` admission does it: the account's name, and the
//! volume its token, the cluster's certificate and its namespace come in. The
//! kubelet puts those files there for every pod by itself; the volume says so
//! to whoever reads the pod.

use std::sync::Arc;

use async_trait::async_trait;
use engenho_store::{StoreMesh, resource::ResourceKey};
use serde_json::{Value, json};

use crate::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook,
};

/// Where a client in a pod looks for its account.
pub const MOUNTED_AT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
/// The volume, by the name upstream gives it with its five random letters.
pub const VOLUME: &str = "kube-api-access-token";
const DEFAULT: &str = "default";

/// The admission half of `ServiceAccount`.
pub struct ServiceAccountPlugin {
    store: Arc<StoreMesh>,
}

impl ServiceAccountPlugin {
    #[must_use]
    pub fn new(store: Arc<StoreMesh>) -> Self {
        Self { store }
    }
}

fn volume() -> Value {
    json!({ "name": VOLUME, "projected": { "defaultMode": 420, "sources": [
        { "serviceAccountToken": { "expirationSeconds": 3607, "path": "token" } },
        { "configMap": { "name": "kube-root-ca.crt",
            "items": [{ "key": "ca.crt", "path": "ca.crt" }] } },
        { "downwardAPI": { "items": [{ "path": "namespace",
            "fieldRef": { "apiVersion": "v1", "fieldPath": "metadata.namespace" } }] } },
    ] } })
}

/// `pod` with its account named and, where it takes the token, the volume.
fn with_account(pod: &Value, account: Option<&Value>) -> Value {
    let mut pod = pod.clone();
    let wants = pod["spec"]["automountServiceAccountToken"]
        .as_bool()
        .or_else(|| account?["automountServiceAccountToken"].as_bool())
        .unwrap_or(true);
    let name = name_of(&pod).to_string();
    let Some(spec) = pod.get_mut("spec").and_then(Value::as_object_mut) else {
        return pod;
    };
    spec.insert("serviceAccountName".into(), json!(name));
    spec.insert("serviceAccount".into(), json!(name));
    if !wants {
        return pod;
    }
    let mut mounted = false;
    for list in ["initContainers", "containers"] {
        for container in spec
            .get_mut(list)
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
            .filter_map(Value::as_object_mut)
        {
            let mounts = container.entry("volumeMounts").or_insert(Value::Null);
            if mounts.is_null() {
                *mounts = json!([]);
            }
            let Some(mounts) = mounts.as_array_mut() else {
                continue;
            };
            if mounts.iter().any(|m| m["mountPath"] == MOUNTED_AT) {
                continue;
            }
            mounts.push(json!({ "name": VOLUME, "mountPath": MOUNTED_AT, "readOnly": true }));
            mounted = true;
        }
    }
    let volumes = spec.entry("volumes").or_insert(Value::Null);
    if volumes.is_null() {
        *volumes = json!([]);
    }
    if let Some(volumes) = volumes.as_array_mut()
        && mounted
        && !volumes.iter().any(|v| v["name"] == VOLUME)
    {
        volumes.push(volume());
    }
    pod
}

fn name_of(pod: &Value) -> &str {
    ["serviceAccountName", "serviceAccount"]
        .into_iter()
        .filter_map(|field| pod["spec"][field].as_str())
        .find(|name| !name.is_empty())
        .unwrap_or(DEFAULT)
}

#[async_trait]
impl AdmissionWebhook for ServiceAccountPlugin {
    fn name(&self) -> &'static str {
        "service-account"
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        let key = &request.key;
        let made = key.group.is_empty()
            && key.kind == "Pod"
            && request.current.is_none()
            && request.under.is_none()
            && request.action == AdmissionAction::Put;
        let (true, Some(namespace), Some(pod)) = (made, &key.namespace, &request.value) else {
            return Ok(AdmissionDecision::Allow);
        };
        let account = ResourceKey::namespaced("", "v1", "ServiceAccount", namespace, name_of(pod));
        let account = self.store.get(&account).await;
        let next = with_account(pod, account.as_ref());
        Ok(if next == *pod {
            AdmissionDecision::Allow
        } else {
            AdmissionDecision::Mutate(next)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pod_says_which_account_it_has_and_where_its_token_is() {
        let pod = json!({ "spec": { "containers": [
            { "name": "a" }, { "name": "b", "volumeMounts": [{ "mountPath": MOUNTED_AT }] }] } });
        let made = with_account(&pod, None);
        assert_eq!(made["spec"]["serviceAccountName"], "default");
        assert_eq!(
            made["spec"]["containers"][0]["volumeMounts"][0]["mountPath"],
            MOUNTED_AT
        );
        assert_eq!(made["spec"]["containers"][1], pod["spec"]["containers"][1]);
        assert_eq!(made["spec"]["volumes"][0]["name"], VOLUME);
        assert_eq!(with_account(&made, None), made);
    }

    #[test]
    fn the_pod_has_the_last_word_on_the_token_and_then_the_account() {
        let pod = |automount: Value| {
            json!({ "spec": { "automountServiceAccountToken": automount,
                "containers": [{ "name": "a" }] } })
        };
        let account = json!({ "automountServiceAccountToken": false });
        let has = |pod: &Value| !with_account(pod, Some(&account))["spec"]["volumes"].is_null();
        assert!(!has(&pod(Value::Null)));
        assert!(has(&pod(json!(true))));
        assert!(!has(&pod(json!(false))));
    }
}
