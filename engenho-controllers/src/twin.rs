//! Built-in kinds that upstream serves under two names: one set of objects,
//! kept once, told in the words of the group and version they are asked in.
//! An Event of `events.k8s.io/v1` is the core Event, a
//! `HorizontalPodAutoscaler` of `autoscaling/v1` the one of `autoscaling/v2`.

use serde_json::{Map, Value, json};

use crate::crd_conversion::{KindVersions, Strategy};

/// A kind with a second name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Twin {
    Event,
    HorizontalPodAutoscaler,
}

impl Twin {
    pub const ALL: &'static [Self] = &[Self::Event, Self::HorizontalPodAutoscaler];

    #[must_use]
    pub fn kind(self) -> &'static str {
        match self {
            Self::Event => "Event",
            Self::HorizontalPodAutoscaler => "HorizontalPodAutoscaler",
        }
    }

    /// The group and version it is kept in.
    #[must_use]
    pub fn kept(self) -> (&'static str, &'static str) {
        match self {
            Self::Event => ("", "v1"),
            Self::HorizontalPodAutoscaler => ("autoscaling", "v2"),
        }
    }

    /// The group and version it is served in besides.
    #[must_use]
    pub fn also(self) -> (&'static str, &'static str) {
        match self {
            Self::Event => ("events.k8s.io", "v1"),
            Self::HorizontalPodAutoscaler => ("autoscaling", "v1"),
        }
    }

    #[must_use]
    pub fn versions(self) -> KindVersions {
        let (group, version) = self.kept();
        KindVersions {
            kept_group: Some(group.to_string()),
            kept_under: version.to_string(),
            stored: version.to_string(),
            strategy: Strategy::Twin(self),
        }
    }

    /// `object` in the words of `api_version`, one of the two it has.
    #[must_use]
    pub fn told_in(self, api_version: &str, object: Value) -> Value {
        let Value::Object(mut object) = object else {
            return object;
        };
        if object.get("apiVersion").and_then(Value::as_str) == Some(api_version) {
            return Value::Object(object);
        }
        object.insert("apiVersion".into(), json!(api_version));
        match (self, api_version) {
            (Self::Event, "v1") => {
                for (core, other) in EVENT_WORDS {
                    rename(&mut object, other, core);
                }
            }
            (Self::Event, _) => {
                for (core, other) in EVENT_WORDS {
                    rename(&mut object, core, other);
                }
            }
            (Self::HorizontalPodAutoscaler, "autoscaling/v2") => autoscaler_as_kept(&mut object),
            (Self::HorizontalPodAutoscaler, _) => autoscaler_in_v1(&mut object),
        }
        Value::Object(object)
    }
}

/// What an Event's fields are called in core and in `events.k8s.io`.
const EVENT_WORDS: &[(&str, &str)] = &[
    ("involvedObject", "regarding"),
    ("message", "note"),
    ("reportingComponent", "reportingController"),
    ("source", "deprecatedSource"),
    ("firstTimestamp", "deprecatedFirstTimestamp"),
    ("lastTimestamp", "deprecatedLastTimestamp"),
    ("count", "deprecatedCount"),
];

fn rename(object: &mut Map<String, Value>, from: &str, to: &str) {
    if let Some(value) = object.remove(from) {
        object.insert(to.into(), value);
    }
}

/// Where `autoscaling/v1` carries what it has no field for, so that a write
/// in v1 loses nothing of it.
const BESIDES: &str = "engenho.io/autoscaling-v2";

fn of_cpu(metric: &Value) -> bool {
    metric["type"] == "Resource" && metric["resource"]["name"] == "cpu"
}

fn autoscaler_in_v1(object: &mut Map<String, Value>) {
    let mut besides = Map::new();
    if let Some(spec) = object.get_mut("spec").and_then(Value::as_object_mut) {
        let mut metrics = match spec.remove("metrics") {
            Some(Value::Array(metrics)) => metrics,
            _ => Vec::new(),
        };
        let share = |m: &Value| m["resource"]["target"]["averageUtilization"].as_i64();
        if let Some(at) = metrics.iter().position(|m| of_cpu(m) && share(m).is_some()) {
            let cpu = metrics.remove(at);
            spec.insert("targetCPUUtilizationPercentage".into(), json!(share(&cpu)));
        }
        if !metrics.is_empty() {
            besides.insert("metrics".into(), Value::Array(metrics));
        }
        if let Some(behavior) = spec.remove("behavior") {
            besides.insert("behavior".into(), behavior);
        }
    }
    if let Some(status) = object.get_mut("status").and_then(Value::as_object_mut) {
        status.remove("conditions");
        let current = status.remove("currentMetrics").unwrap_or_default();
        let cpu = current.as_array().into_iter().flatten().find(|m| of_cpu(m));
        if let Some(share) = cpu.map(|m| &m["resource"]["current"]["averageUtilization"])
            && !share.is_null()
        {
            status.insert("currentCPUUtilizationPercentage".into(), share.clone());
        }
    }
    if !besides.is_empty()
        && let Some(metadata) = object.get_mut("metadata").and_then(Value::as_object_mut)
    {
        let annotations = metadata.entry("annotations").or_insert_with(|| json!({}));
        if annotations.is_null() {
            *annotations = json!({});
        }
        if let Some(annotations) = annotations.as_object_mut() {
            let said = Value::Object(besides).to_string();
            annotations.insert(BESIDES.into(), json!(said));
        }
    }
}

fn autoscaler_as_kept(object: &mut Map<String, Value>) {
    let annotations = object
        .get_mut("metadata")
        .and_then(|m| m.get_mut("annotations"))
        .and_then(Value::as_object_mut);
    let besides: Value = annotations
        .and_then(|a| a.remove(BESIDES))
        .and_then(|said| serde_json::from_str(said.as_str()?).ok())
        .unwrap_or_default();
    if let Some(spec) = object.get_mut("spec").and_then(Value::as_object_mut) {
        let mut metrics = Vec::new();
        if let Some(share) = spec.remove("targetCPUUtilizationPercentage")
            && !share.is_null()
        {
            metrics.push(json!({ "type": "Resource", "resource": { "name": "cpu",
                "target": { "type": "Utilization", "averageUtilization": share } } }));
        }
        metrics.extend(besides["metrics"].as_array().into_iter().flatten().cloned());
        if !metrics.is_empty() {
            spec.insert("metrics".into(), Value::Array(metrics));
        }
        if !besides["behavior"].is_null() {
            spec.insert("behavior".into(), besides["behavior"].clone());
        }
    }
    if let Some(status) = object.get_mut("status").and_then(Value::as_object_mut)
        && let Some(share) = status.remove("currentCPUUtilizationPercentage")
    {
        let current = json!([{ "type": "Resource", "resource": { "name": "cpu",
            "current": { "averageUtilization": share } } }]);
        status.insert("currentMetrics".into(), current);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_event_is_told_in_the_words_of_either_group() {
        let core = json!({ "apiVersion": "v1", "kind": "Event", "message": "m", "count": 2,
            "involvedObject": { "name": "p" }, "source": { "component": "c" }, "reason": "r" });
        let other = Twin::Event.told_in("events.k8s.io/v1", core.clone());
        assert_eq!(
            (&other["note"], &other["regarding"]["name"]),
            (&json!("m"), &json!("p"))
        );
        assert!(other["message"].is_null());
        assert_eq!(Twin::Event.told_in("v1", other), core);
    }

    #[test]
    fn an_autoscaler_loses_nothing_on_its_way_through_v1() {
        let kept = json!({ "apiVersion": "autoscaling/v2", "metadata": { "name": "h", "annotations": {} },
            "spec": { "maxReplicas": 3, "behavior": { "scaleUp": {} }, "metrics": [
                { "type": "Resource", "resource": { "name": "cpu",
                    "target": { "type": "Utilization", "averageUtilization": 50 } } },
                { "type": "Pods", "pods": { "metric": { "name": "x" } } }] } });
        let twin = Twin::HorizontalPodAutoscaler;
        let old = twin.told_in("autoscaling/v1", kept.clone());
        assert_eq!(
            old["spec"],
            json!({ "maxReplicas": 3, "targetCPUUtilizationPercentage": 50 })
        );
        assert_eq!(twin.told_in("autoscaling/v2", old), kept);
    }
}
