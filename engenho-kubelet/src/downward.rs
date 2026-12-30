//! What a pod may be told of itself: a field of its own object, or what a
//! container of it asks for and may use. The environment of a container and a
//! `downwardAPI` volume read the same answers here.

use serde_json::Value;

use crate::backend::{QuantityUnit, ResourceBound};

/// The place in a pod's sources where its machine's own object is kept.
pub const THE_NODE: (&str, &str) = ("Node", "");

/// A pod, and the machine it runs on where that is known.
#[derive(Clone, Copy)]
pub struct Told<'a> {
    #[allow(missing_docs)]
    pub pod: &'a Value,
    #[allow(missing_docs)]
    pub node: Option<&'a Value>,
}

fn quoted(entries: Option<&Value>) -> String {
    let mut lines: Vec<String> = entries
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .map(|(key, value)| format!("{key}={}", Value::from(value.as_str().unwrap_or_default())))
        .collect();
    lines.sort_unstable();
    lines.join("\n")
}

impl Told<'_> {
    fn at(&self, path: &str) -> Option<String> {
        self.pod
            .pointer(path)
            .and_then(Value::as_str)
            .map(String::from)
    }

    fn addresses(&self, list: &str, field: &str) -> Option<String> {
        let all: Vec<&str> = self
            .pod
            .pointer(list)?
            .as_array()?
            .iter()
            .filter_map(|one| one[field].as_str())
            .collect();
        Some(all.join(","))
    }

    /// The field at `path`; `None` while it has no value yet.
    ///
    /// # Errors
    /// Nothing is told under that name.
    pub fn field(&self, path: &str) -> Result<Option<String>, String> {
        for (whole, held) in [
            ("metadata.labels", "/metadata/labels"),
            ("metadata.annotations", "/metadata/annotations"),
        ] {
            let Some(rest) = path.strip_prefix(whole) else {
                continue;
            };
            let entries = self.pod.pointer(held);
            if rest.is_empty() {
                return Ok(Some(quoted(entries)));
            }
            if let Some(key) = rest.strip_prefix("['").and_then(|r| r.strip_suffix("']")) {
                return Ok(entries
                    .and_then(|e| e.get(key))
                    .and_then(Value::as_str)
                    .map(String::from));
            }
        }
        Ok(match path {
            "metadata.name" => self.at("/metadata/name"),
            "metadata.namespace" => self.at("/metadata/namespace"),
            "metadata.uid" => self.at("/metadata/uid"),
            "spec.nodeName" => self.at("/spec/nodeName"),
            "spec.serviceAccountName" => Some(
                self.at("/spec/serviceAccountName")
                    .unwrap_or("default".into()),
            ),
            "status.podIP" => self.at("/status/podIP"),
            "status.hostIP" => self.at("/status/hostIP"),
            "status.podIPs" => self.addresses("/status/podIPs", "ip"),
            "status.hostIPs" => self.addresses("/status/hostIPs", "ip"),
            other => {
                return Err(format!(
                    "unsupported fieldRef path {other:?}; there is metadata.labels, \
                     metadata.annotations, metadata.name, metadata.namespace, metadata.uid, \
                     spec.nodeName, spec.serviceAccountName, status.podIP, status.podIPs, \
                     status.hostIP and status.hostIPs"
                ));
            }
        })
    }

    /// The amount `reference`, a `resourceFieldRef`, names. A limit nobody set
    /// is all its machine can give, as upstream says it.
    ///
    /// # Errors
    /// What is wrong with the reference, or with the amount.
    pub fn resource(&self, reference: &Value, own: &str) -> Result<String, String> {
        let resource = reference["resource"]
            .as_str()
            .ok_or("resourceFieldRef has no resource")?;
        let wanted = reference["containerName"]
            .as_str()
            .filter(|name| !name.is_empty())
            .unwrap_or(own);
        let container = ["containers", "initContainers", "ephemeralContainers"]
            .iter()
            .filter_map(|list| self.pod["spec"][list].as_array())
            .flatten()
            .find(|c| c["name"] == wanted)
            .ok_or_else(|| {
                format!(
                    "resourceFieldRef names container {wanted}, which this pod does not declare"
                )
            })?;
        let (side, name) = resource
            .split_once('.')
            .filter(|(side, _)| matches!(*side, "limits" | "requests"))
            .ok_or_else(|| {
                format!(
                    "resourceFieldRef resource {resource:?} is not <limits|requests>.<resource>"
                )
            })?;
        let unit = if name == "cpu" {
            QuantityUnit::MilliCores
        } else {
            QuantityUnit::Bytes
        };
        let asked = &container["resources"];
        let of_the_node = self.node.map(|node| &node["status"]["allocatable"]);
        let amount = match ResourceBound::read(asked.get(side), name, unit) {
            ResourceBound::Unset if side == "limits" => {
                ResourceBound::read(of_the_node, name, unit)
            }
            ResourceBound::Unset => match ResourceBound::read(asked.get("limits"), name, unit) {
                ResourceBound::Unset => ResourceBound::Set(0),
                limit => limit,
            },
            said => said,
        };
        let amount = match amount {
            ResourceBound::Set(n) => n,
            ResourceBound::Unset => {
                return Err(format!(
                    "resourceFieldRef wants {resource} of container {wanted}, it declares none and \
                     its machine does not say what it has"
                ));
            }
            ResourceBound::Unparseable(said) => {
                return Err(format!(
                    "{resource} of container {wanted} is {said:?}, which is no quantity"
                ));
            }
        };
        let divisor = match &reference["divisor"] {
            Value::String(s) if !s.is_empty() && s != "0" => s.clone(),
            Value::Number(n) if n.as_f64() != Some(0.0) => n.to_string(),
            _ => "1".to_string(),
        };
        let by = match ResourceBound::read(Some(&serde_json::json!({ "d": divisor })), "d", unit) {
            ResourceBound::Set(n) if n > 0 => n,
            _ => {
                return Err(format!(
                    "resourceFieldRef divisor {divisor:?} is no positive quantity"
                ));
            }
        };
        Ok((amount.div_euclid(by) + i64::from(amount.rem_euclid(by) != 0)).to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pod() -> Value {
        json!({
            "metadata": { "name": "p", "labels": { "b": "2", "a": "one \"1\"" } },
            "spec": { "containers": [
                { "name": "c", "resources": { "limits": { "cpu": "1250m" }, "requests": { "memory": "32Mi" } } },
                { "name": "bare" }
            ] },
            "status": { "podIPs": [{ "ip": "10.0.0.1" }, { "ip": "fd00::1" }] },
        })
    }

    #[test]
    fn a_pod_is_told_its_labels_whole_and_one_by_one() {
        let pod = pod();
        let told = Told {
            pod: &pod,
            node: None,
        };
        assert_eq!(
            told.field("metadata.labels"),
            Ok(Some("a=\"one \\\"1\\\"\"\nb=\"2\"".into()))
        );
        assert_eq!(told.field("metadata.labels['b']"), Ok(Some("2".into())));
        assert_eq!(told.field("metadata.annotations['x']"), Ok(None));
        assert_eq!(
            told.field("status.podIPs"),
            Ok(Some("10.0.0.1,fd00::1".into()))
        );
        assert!(told.field("spec.containers").is_err());
    }

    #[test]
    fn a_limit_nobody_set_is_what_the_machine_can_give() {
        let (pod, node) = (
            pod(),
            json!({ "status": { "allocatable": { "cpu": "4", "memory": "1Gi" } } }),
        );
        let told = Told {
            pod: &pod,
            node: Some(&node),
        };
        let of = |resource: &str, container: &str| {
            told.resource(
                &json!({ "resource": resource, "containerName": container }),
                "c",
            )
        };
        assert_eq!(of("limits.cpu", "c"), Ok("2".into()));
        assert_eq!(of("limits.cpu", "bare"), Ok("4".into()));
        assert_eq!(of("limits.memory", "c"), Ok("1073741824".into()));
        assert_eq!(of("requests.memory", ""), Ok("33554432".into()));
        assert!(of("limits.cpu", "nobody").is_err());
        let in_millis = json!({ "resource": "limits.cpu", "divisor": "1m" });
        assert_eq!(told.resource(&in_millis, "c"), Ok("1250".into()));
        assert!(
            Told {
                pod: &pod,
                node: None
            }
            .resource(&json!({ "resource": "limits.cpu" }), "bare")
            .is_err()
        );
    }
}
