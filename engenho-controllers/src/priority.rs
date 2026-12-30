//! How much a pod matters, as upstream's `Priority` admission writes it: the
//! number of the `PriorityClass` it names, or of the one for pods that name
//! none. The scheduler reads the number and never the name.

use std::sync::Arc;

use async_trait::async_trait;
use engenho_store::{ListScope, StoreMesh, resource::ResourceKey};
use serde_json::{Value, json};

use crate::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Half,
    Refusal,
};
use crate::admission_webhook::Asks;
use crate::resource_quota::forbidden;

/// The classes every system has.
pub const GIVEN: [(&str, i64, &str); 2] = [
    (
        "system-cluster-critical",
        2_000_000_000,
        "Used for system critical pods that must run in the cluster, but can be moved to another node if necessary.",
    ),
    (
        "system-node-critical",
        2_000_001_000,
        "Used for system critical pods that must not be moved from their current node.",
    ),
];

/// A class that is given, as an object.
#[must_use]
pub fn given(name: &str, value: i64, says: &str) -> Value {
    json!({
        "apiVersion": "scheduling.k8s.io/v1",
        "kind": "PriorityClass",
        "metadata": { "name": name },
        "value": value,
        "preemptionPolicy": "PreemptLowerPriority",
        "description": says,
    })
}

/// The admission of a pod's priority.
pub struct PriorityPlugin {
    store: Arc<StoreMesh>,
    asks: Asks,
}

impl PriorityPlugin {
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, asks: Asks) -> Self {
        Self { store, asks }
    }

    async fn class(&self, name: &str) -> Option<Value> {
        let key = ResourceKey::cluster_scoped("scheduling.k8s.io", "v1", "PriorityClass", name);
        let held = self.store.get(&key).await;
        held.or_else(|| {
            let own = GIVEN.iter().find(|(given, ..)| *given == name);
            own.map(|(name, value, says)| given(name, *value, says))
        })
    }

    /// The class of the pods that name none: of several, the one that puts
    /// them lowest.
    async fn usual(&self) -> Option<Value> {
        let scope = ListScope::new("scheduling.k8s.io", "v1", "PriorityClass", None);
        let usual = self
            .store
            .list_where(scope, |class| class["globalDefault"] == true)
            .await;
        usual
            .into_iter()
            .map(|(_, class)| class)
            .min_by_key(|class| class["value"].as_i64())
    }
}

/// `pod` in `class`, or why it cannot be.
fn under(pod: &Value, class: Option<&Value>) -> Result<Value, String> {
    let number = class.and_then(|c| c["value"].as_i64()).unwrap_or(0);
    let policy = class.map_or(&Value::Null, |c| &c["preemptionPolicy"]);
    let policy = policy.as_str().unwrap_or("PreemptLowerPriority");
    let stated = &pod["spec"]["priority"];
    if stated.as_i64().is_some_and(|stated| stated != number) {
        return Err(format!(
            "the integer value of priority ({stated}) must not be provided in pod spec; priority \
             admission controller computed {number} from the given PriorityClass name"
        ));
    }
    let own = &pod["spec"]["preemptionPolicy"];
    if own.as_str().is_some_and(|own| own != policy) {
        return Err(format!(
            "the string value of PreemptionPolicy ({}) must not be provided in pod spec; priority \
             admission controller computed {policy} from the given PriorityClass name",
            own.as_str().unwrap_or_default()
        ));
    }
    let mut pod = pod.clone();
    if let (Some(class), true) = (class, pod["spec"]["priorityClassName"].is_null()) {
        pod["spec"]["priorityClassName"] = class["metadata"]["name"].clone();
    }
    pod["spec"]["priority"] = json!(number);
    pod["spec"]["preemptionPolicy"] = json!(policy);
    Ok(pod)
}

#[async_trait]
impl AdmissionWebhook for PriorityPlugin {
    fn name(&self) -> &'static str {
        "priority"
    }

    fn half(&self) -> Half {
        Half::Fill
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
        let name = pod["spec"]["priorityClassName"].as_str().unwrap_or("");
        let class = if name.is_empty() {
            self.usual().await
        } else {
            self.class(name).await
        };
        let done = if class.is_none() && !name.is_empty() {
            Err(format!("no PriorityClass with name {name} was found"))
        } else {
            under(pod, class.as_ref())
        };
        match done {
            Ok(next) if next == *pod => Ok(AdmissionDecision::Allow),
            Ok(next) => Ok(AdmissionDecision::Mutate(next)),
            Err(why) if self.asks == Asks::Audit => {
                tracing::warn!(object = %key.label(), would = %why, "under runtime.priority_admission: enforce");
                Ok(AdmissionDecision::Allow)
            }
            Err(why) => Ok(AdmissionDecision::Refused(
                Refusal::Forbidden,
                forbidden(key, &why),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pod_gets_the_number_of_its_class_and_may_not_say_another() {
        let class = json!({ "metadata": { "name": "high" }, "value": 7 });
        let pod = under(&json!({ "spec": {} }), Some(&class)).unwrap();
        assert_eq!(
            pod["spec"],
            json!({ "priorityClassName": "high", "priority": 7,
                "preemptionPolicy": "PreemptLowerPriority" })
        );
        assert_eq!(under(&pod, Some(&class)).unwrap(), pod);
        assert!(under(&json!({ "spec": { "priority": 8 } }), Some(&class)).is_err());
        let none = under(&json!({ "spec": {} }), None).unwrap();
        assert_eq!(none["spec"]["priority"], 0);
        assert!(under(&json!({ "spec": { "priority": 1 } }), None).is_err());
    }
}
