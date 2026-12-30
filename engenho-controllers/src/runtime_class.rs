//! What a pod's `runtimeClassName` is held to when it is made, as upstream's
//! `RuntimeClass` admission does it: the class has to exist, and the pod gets
//! the overhead and the node selector it declares.

use std::sync::Arc;

use async_trait::async_trait;
use engenho_store::{StoreMesh, resource::ResourceKey};
use serde_json::{Value, json};

use crate::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Refusal,
};
use crate::admission_webhook::Asks;
use crate::resource_quota::forbidden;

/// The admission half of `RuntimeClass`.
pub struct RuntimeClassPlugin {
    store: Arc<StoreMesh>,
    /// The classes this machine's own configuration serves, for which there
    /// need be no object.
    configured: Vec<String>,
    asks: Asks,
}

impl RuntimeClassPlugin {
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, configured: Vec<String>, asks: Asks) -> Self {
        Self {
            store,
            configured,
            asks,
        }
    }
}

/// `pod` under `class`, or why it cannot be.
fn under(pod: &Value, class: &Value) -> Result<Value, String> {
    let mut pod = pod.clone();
    let declared = &class["overhead"]["podFixed"];
    let stated = &pod["spec"]["overhead"];
    if !stated.is_null() && stated != declared {
        return Err(
            "pod rejected: Pod's Overhead doesn't match RuntimeClass's defined Overhead".into(),
        );
    }
    if !declared.is_null() {
        pod["spec"]["overhead"] = declared.clone();
    }
    for (key, value) in class["scheduling"]["nodeSelector"]
        .as_object()
        .into_iter()
        .flatten()
    {
        let selector = &mut pod["spec"]["nodeSelector"];
        if selector.is_null() {
            *selector = json!({});
        }
        if !selector[key].is_null() && selector[key] != *value {
            return Err(format!(
                "pod rejected: conflict: runtimeClass.scheduling.nodeSelector[{key}] is not the pod's"
            ));
        }
        selector[key] = value.clone();
    }
    for toleration in class["scheduling"]["tolerations"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let held = &mut pod["spec"]["tolerations"];
        if held.is_null() {
            *held = json!([]);
        }
        if let Some(held) = held.as_array_mut()
            && !held.contains(toleration)
        {
            held.push(toleration.clone());
        }
    }
    Ok(pod)
}

#[async_trait]
impl AdmissionWebhook for RuntimeClassPlugin {
    fn name(&self) -> &'static str {
        "runtime-class"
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
        let (true, Some(pod)) = (made && self.asks != Asks::Off, &request.value) else {
            return Ok(AdmissionDecision::Allow);
        };
        let Some(name) = pod["spec"]["runtimeClassName"]
            .as_str()
            .filter(|name| !name.is_empty())
        else {
            return Ok(AdmissionDecision::Allow);
        };
        let of = ResourceKey::cluster_scoped("node.k8s.io", "v1", "RuntimeClass", name);
        let why = match self.store.get(&of).await {
            Some(class) => match under(pod, &class) {
                Ok(next) if next == *pod || self.asks == Asks::Audit => {
                    return Ok(AdmissionDecision::Allow);
                }
                Ok(next) => return Ok(AdmissionDecision::Mutate(next)),
                Err(why) => why,
            },
            None if self.configured.iter().any(|c| c == name) => {
                return Ok(AdmissionDecision::Allow);
            }
            None => format!("pod rejected: RuntimeClass \"{name}\" not found"),
        };
        if self.asks == Asks::Audit {
            tracing::warn!(object = %key.label(), would = %why, "under runtime.runtime_class_admission: enforce");
            return Ok(AdmissionDecision::Allow);
        }
        Ok(AdmissionDecision::Refused(
            Refusal::Forbidden,
            forbidden(key, &why),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pod_gets_what_its_class_declares_and_may_not_say_otherwise() {
        let class = json!({ "overhead": { "podFixed": { "cpu": "1" } }, "scheduling": {
            "nodeSelector": { "a": "b" }, "tolerations": [{ "key": "t" }] } });
        let pod = under(&json!({ "spec": {} }), &class).unwrap();
        assert_eq!(
            pod["spec"],
            json!({ "overhead": { "cpu": "1" }, "nodeSelector": { "a": "b" },
                "tolerations": [{ "key": "t" }] })
        );
        assert_eq!(under(&pod, &class).unwrap(), pod);
        assert!(under(&json!({ "spec": { "overhead": { "cpu": "2" } } }), &class).is_err());
        assert!(under(&json!({ "spec": { "nodeSelector": { "a": "c" } } }), &class).is_err());
    }
}
