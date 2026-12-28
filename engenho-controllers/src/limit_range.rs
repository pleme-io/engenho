//! `LimitRange`: what a container, a pod or a claim of a namespace gets when
//! it names no amount, and the least and the most it may name.
//!
//! One hook writes the missing amounts and goes first in its chain. Another
//! judges and goes near the end, over what the others made of the object.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use engenho_store::StoreMesh;
use engenho_types::pod_resources::{Amounts, Side, effective, milli, name_requests, of_container};
use serde_json::{Map, Value, json};

use crate::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Refusal,
};
use crate::admission_webhook::{Asks, first};
use crate::resource_quota::{amounts, forbidden};

const POD_LISTS: [&str; 2] = ["initContainers", "containers"];

/// Which half of the work a hook does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Half {
    /// Write the amounts a container did not name.
    Fill,
    /// Refuse what is too little or too much.
    Judge,
}

/// Holds what is made in a namespace to its `LimitRange`s.
pub struct LimitRangePlugin {
    store: Arc<StoreMesh>,
    half: Half,
    asks: Asks,
    said: Mutex<BTreeSet<String>>,
}

impl LimitRangePlugin {
    #[allow(missing_docs)]
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, half: Half, asks: Asks) -> Self {
        Self {
            store,
            half,
            asks,
            said: Mutex::default(),
        }
    }
}

/// `pod` with the amounts its namespace gives to what names none.
pub(crate) async fn filled(store: &StoreMesh, namespace: &str, pod: &Value) -> Value {
    let mut filled = pod.clone();
    for (_, range) in store.list("", "v1", "LimitRange", Some(namespace)).await {
        fill(&mut filled, &range);
    }
    filled
}

fn items<'a>(range: &'a Value, of: &'a str) -> impl Iterator<Item = &'a Value> {
    range
        .pointer("/spec/limits")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(move |item| item.get("type").and_then(Value::as_str) == Some(of))
}

/// The amounts an item gives a container that names none: the limit, and the
/// request. Upstream fills the first from `max` and the second from the first
/// or `min`.
fn given(item: &Value) -> (Map<String, Value>, Map<String, Value>) {
    let of = |field: &str| {
        item.get(field)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default()
    };
    let mut limits = of("default");
    for (name, most) in of("max") {
        limits.entry(name).or_insert(most);
    }
    let mut requests = of("defaultRequest");
    for (name, amount) in limits.iter().map(|(n, a)| (n.clone(), a.clone())) {
        requests.entry(name).or_insert(amount);
    }
    for (name, least) in of("min") {
        requests.entry(name).or_insert(least);
    }
    (limits, requests)
}

/// Write what `range` gives the containers of `pod` that name no amount.
fn fill(pod: &mut Value, range: &Value) {
    for item in items(range, "Container") {
        let (limits, requests) = given(item);
        for list in POD_LISTS {
            let containers = pod
                .get_mut("spec")
                .and_then(|spec| spec.get_mut(list))
                .and_then(Value::as_array_mut);
            for container in containers.into_iter().flatten() {
                name_requests(container);
                let Some(container) = container.as_object_mut() else {
                    continue;
                };
                let resources = container.entry("resources").or_insert_with(|| json!({}));
                for (side, given) in [(Side::Limits, &limits), (Side::Requests, &requests)] {
                    let Some(resources) = resources.as_object_mut() else {
                        continue;
                    };
                    if given.is_empty() {
                        continue;
                    }
                    let named = resources.entry(side.field()).or_insert_with(|| json!({}));
                    if let Some(named) = named.as_object_mut() {
                        for (name, amount) in given {
                            named.entry(name.clone()).or_insert_with(|| amount.clone());
                        }
                    }
                }
            }
        }
    }
}

/// What is wrong with one thing of type `what`, against one item.
fn outside(item: &Value, what: &str, requests: &Amounts, limits: &Amounts) -> Vec<String> {
    let mut wrong = Vec::new();
    let bound = |field: &str| {
        item.get(field)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default()
    };
    let shown = |amount: &Value| amount.as_str().map_or(amount.to_string(), str::to_string);
    let mut say = |edge: &str, name: &str, amount: &Value, but: &str| {
        wrong.push(
            [
                edge,
                " ",
                name,
                " usage per ",
                what,
                " is ",
                &shown(amount),
                but,
            ]
            .concat(),
        );
    };
    for (name, least) in bound("min") {
        let Some(edge) = milli(&least) else { continue };
        match (requests.get(&name), limits.get(&name)) {
            (None, None) => say("minimum", &name, &least, ".  No request is specified"),
            (Some(asked), _) if *asked < edge => {
                say("minimum", &name, &least, ", but request is less");
            }
            (_, Some(limit)) if *limit < edge => {
                say("minimum", &name, &least, ", but limit is less");
            }
            _ => {}
        }
    }
    for (name, most) in bound("max") {
        let Some(edge) = milli(&most) else { continue };
        match (requests.get(&name), limits.get(&name)) {
            (_, None) if name != "storage" => {
                say("maximum", &name, &most, ".  No limit is specified");
            }
            (_, Some(limit)) if *limit > edge => {
                say("maximum", &name, &most, ", but limit is more");
            }
            (Some(asked), _) if *asked > edge => {
                say("maximum", &name, &most, ", but request is more");
            }
            _ => {}
        }
    }
    for (name, ratio) in bound("maxLimitRequestRatio") {
        let Some(edge) = milli(&ratio) else { continue };
        match (requests.get(&name), limits.get(&name)) {
            (Some(asked), Some(limit)) if *asked > 0 => {
                if limit.saturating_mul(1000) > edge.saturating_mul(*asked) {
                    say(
                        "maximum limit to request ratio of",
                        &name,
                        &ratio,
                        ", but it is more",
                    );
                }
            }
            _ => say(
                "maximum limit to request ratio of",
                &name,
                &ratio,
                ", but no request is specified or request is 0",
            ),
        }
    }
    wrong
}

/// What is wrong with `object` of `kind` under `range`.
fn judge(kind: &str, object: &Value, range: &Value) -> Vec<String> {
    if kind == "PersistentVolumeClaim" {
        let requests = amounts(object.pointer("/spec/resources/requests"));
        return items(range, "PersistentVolumeClaim")
            .flat_map(|item| outside(item, "PersistentVolumeClaim", &requests, &Amounts::new()))
            .collect();
    }
    let mut wrong = Vec::new();
    for item in items(range, "Container") {
        for list in POD_LISTS {
            let containers = object
                .pointer(&["/spec/", list].concat())
                .and_then(Value::as_array);
            for container in containers.into_iter().flatten() {
                wrong.extend(outside(
                    item,
                    "Container",
                    &of_container(container, Side::Requests),
                    &of_container(container, Side::Limits),
                ));
            }
        }
    }
    for item in items(range, "Pod") {
        wrong.extend(outside(
            item,
            "Pod",
            &effective(object, Side::Requests, None).amounts,
            &effective(object, Side::Limits, None).amounts,
        ));
    }
    wrong
}

#[async_trait]
impl AdmissionWebhook for LimitRangePlugin {
    fn name(&self) -> &'static str {
        "limit-ranges"
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        let key = &request.key;
        let about = key.group.is_empty()
            && match key.kind.as_str() {
                "Pod" => request.current.is_none(),
                "PersistentVolumeClaim" => self.half == Half::Judge,
                _ => false,
            }
            && request.under.is_none()
            && matches!(
                request.action,
                AdmissionAction::Put | AdmissionAction::Patch
            );
        let (Some(namespace), Some(object), true) = (&key.namespace, &request.value, about) else {
            return Ok(AdmissionDecision::Allow);
        };
        if self.asks == Asks::Off || (self.asks == Asks::Audit && self.half == Half::Fill) {
            return Ok(AdmissionDecision::Allow);
        }
        let ranges = self
            .store
            .list("", "v1", "LimitRange", Some(namespace))
            .await;
        if ranges.is_empty() {
            return Ok(AdmissionDecision::Allow);
        }
        let given = if key.kind == "Pod" && (self.half == Half::Fill || self.asks == Asks::Audit) {
            filled(&self.store, namespace, object).await
        } else {
            object.clone()
        };
        if self.half == Half::Fill {
            return Ok(AdmissionDecision::Mutate(given));
        }
        let wrong: Vec<String> = ranges
            .iter()
            .flat_map(|(_, range)| judge(&key.kind, &given, range))
            .collect();
        if wrong.is_empty() {
            return Ok(AdmissionDecision::Allow);
        }
        let said = match wrong.as_slice() {
            [one] => one.clone(),
            many => ["[", &many.join(", "), "]"].concat(),
        };
        if self.asks == Asks::Audit {
            if first(&self.said, &[namespace, &said]) {
                tracing::warn!(object = %key.label(), would = %said, "under runtime.namespace_limits: enforce");
            }
            return Ok(AdmissionDecision::Allow);
        }
        Ok(AdmissionDecision::Refused(
            Refusal::Forbidden,
            forbidden(key, &said),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(item: Value) -> Value {
        json!({ "spec": { "limits": [item] } })
    }

    fn pod(resources: Value) -> Value {
        json!({ "spec": { "containers": [{ "name": "a", "resources": resources }] } })
    }

    #[test]
    fn a_container_that_names_nothing_gets_what_the_range_gives() {
        for (item, limit, request) in [
            (
                json!({ "default": { "cpu": "2" }, "defaultRequest": { "cpu": "1" } }),
                Some("2"),
                "1",
            ),
            (json!({ "default": { "cpu": "2" } }), Some("2"), "2"),
            (json!({ "max": { "cpu": "3" } }), Some("3"), "3"),
            (json!({ "min": { "cpu": "1" } }), None, "1"),
        ] {
            let mut item = item;
            item["type"] = json!("Container");
            let mut filled = pod(json!({}));
            fill(&mut filled, &range(item));
            let resources = &filled["spec"]["containers"][0]["resources"];
            assert_eq!(resources["limits"]["cpu"].as_str(), limit);
            assert_eq!(resources["requests"]["cpu"], request);
        }
        let mut own = pod(json!({ "limits": { "cpu": "5" }, "requests": { "cpu": "4" } }));
        let before = own.clone();
        fill(
            &mut own,
            &range(json!({ "type": "Container", "default": { "cpu": "2" } })),
        );
        assert_eq!(own, before);
    }

    #[test]
    fn too_little_and_too_much_are_refused() {
        let item = json!({
            "min": { "cpu": "100m" }, "max": { "cpu": "1" },
            "maxLimitRequestRatio": { "cpu": "2" }
        });
        for (of, request, limit, wrong) in [
            ("Container", "500m", "1", 0),
            ("Container", "50m", "100m", 1),
            ("Container", "1", "1100m", 1),
            ("Container", "400m", "900m", 1),
            ("Pod", "500m", "1", 0),
            ("Pod", "500m", "2", 2),
        ] {
            let mut item = item.clone();
            item["type"] = json!(of);
            let object = pod(json!({ "limits": { "cpu": limit }, "requests": { "cpu": request } }));
            let said = judge("Pod", &object, &range(item));
            assert_eq!(said.len(), wrong, "{of} {request} {limit}: {said:?}");
        }
        let claim =
            |size: &str| json!({ "spec": { "resources": { "requests": { "storage": size } } } });
        let item = json!({
            "type": "PersistentVolumeClaim", "min": { "storage": "1Gi" }, "max": { "storage": "2Gi" }
        });
        for (size, wrong) in [("1Gi", 0), ("2Gi", 0), ("1Mi", 1), ("3Gi", 1)] {
            let said = judge("PersistentVolumeClaim", &claim(size), &range(item.clone()));
            assert_eq!(said.len(), wrong, "{size}: {said:?}");
        }
    }
}
