//! What a pod asks for and what it may use, as one amount for each resource.
//!
//! This follows upstream's `PodRequests` and `PodLimits`
//! (k8s.io/component-helpers/resource): the app containers together, or the
//! most that is held at once while the pod starts if that is more; what the
//! pod itself names for cpu, memory and huge pages in place of that; and the
//! overhead of its runtime class on top. A resource with a limit and no
//! request asks for its limit.

use std::collections::BTreeMap;
use std::str::FromStr;

use serde_json::{Value, json};

use crate::primitives::Quantity;

/// An amount of each resource, in thousandths.
pub type Amounts = BTreeMap<String, i128>;

/// Which of the two lists of a container is read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(missing_docs)]
pub enum Side {
    Requests,
    Limits,
}

impl Side {
    /// Its field under `resources`.
    #[must_use]
    pub const fn field(self) -> &'static str {
        match self {
            Self::Requests => "requests",
            Self::Limits => "limits",
        }
    }
}

/// What a pod comes to.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Effective {
    /// The best reading of what could be read.
    pub amounts: Amounts,
    /// Some amount, or how an init container restarts, could not be read.
    pub malformed: bool,
}

/// One quantity in thousandths. Strings and numbers are both quantities on
/// the wire; anything else, and an amount below zero, is `None`.
#[must_use]
pub fn milli(value: &Value) -> Option<i128> {
    match value {
        Value::String(s) => Quantity::from_str(s).ok(),
        Value::Number(n) => Quantity::from_str(&n.to_string()).ok(),
        _ => None,
    }
    .and_then(|q| q.milli_value())
    .filter(|milli| *milli >= 0)
}

struct Reader<'a> {
    side: Side,
    only: Option<&'a [&'a str]>,
    malformed: bool,
}

impl Reader<'_> {
    fn list(&mut self, list: Option<&Value>) -> Amounts {
        let mut read = Amounts::new();
        for (name, value) in list.and_then(Value::as_object).into_iter().flatten() {
            if self.only.is_some_and(|only| !only.contains(&name.as_str())) {
                continue;
            }
            match milli(value) {
                Some(amount) => {
                    read.insert(name.clone(), amount);
                }
                None => {
                    self.malformed = true;
                    read.insert(name.clone(), 0);
                }
            }
        }
        read
    }

    fn of(&mut self, resources: Option<&Value>) -> Amounts {
        let field = self.side.field();
        self.list(resources.and_then(|r| r.get(field)))
    }

    fn container(&mut self, container: &Value) -> Amounts {
        let resources = container.get("resources");
        let mut own = self.of(resources);
        if self.side == Side::Requests {
            for (name, limit) in self.list(resources.and_then(|r| r.get("limits"))) {
                own.entry(name).or_insert(limit);
            }
        }
        own
    }

    /// Whether an init container keeps running beside the others. A value
    /// upstream refuses is malformed, and read as the one that costs more.
    fn stays(&mut self, container: &Value) -> bool {
        match container.get("restartPolicy") {
            None | Some(Value::Null) => false,
            Some(policy) => {
                self.malformed |= policy != "Always";
                true
            }
        }
    }
}

/// What one container comes to on one side.
#[must_use]
pub fn of_container(container: &Value, side: Side) -> Amounts {
    let mut reader = Reader {
        side,
        only: None,
        malformed: false,
    };
    reader.container(container)
}

/// Write the limit of `container` as its request where it names none, as
/// upstream does before anybody judges a pod.
pub fn name_requests(container: &mut Value) {
    let Some(limits) = container
        .pointer("/resources/limits")
        .and_then(Value::as_object)
        .filter(|limits| !limits.is_empty())
        .cloned()
    else {
        return;
    };
    let requests = container["resources"]
        .as_object_mut()
        .map(|resources| resources.entry("requests").or_insert_with(|| json!({})));
    if let Some(requests) = requests.and_then(Value::as_object_mut) {
        for (name, limit) in limits {
            requests.entry(name).or_insert(limit);
        }
    }
}

/// `into` and `more` together.
pub fn add(into: &mut Amounts, more: &Amounts) {
    for (name, amount) in more {
        let held = into.entry(name.clone()).or_default();
        *held = held.saturating_add(*amount);
    }
}

fn most(into: &mut Amounts, other: &Amounts) {
    for (name, amount) in other {
        let held = into.entry(name.clone()).or_default();
        *held = (*held).max(*amount);
    }
}

/// What `pod` comes to on one side, of the resources in `only` or of all.
#[must_use]
pub fn effective(pod: &Value, side: Side, only: Option<&[&str]>) -> Effective {
    let mut reader = Reader {
        side,
        only,
        malformed: false,
    };
    let spec = pod.get("spec").unwrap_or(&Value::Null);
    let listed = |field: &str| {
        spec.get(field)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
    };

    let mut together = Amounts::new();
    for container in listed("containers") {
        add(&mut together, &reader.container(container));
    }
    let mut staying = Amounts::new();
    let mut starting = Amounts::new();
    for container in listed("initContainers") {
        let mut own = reader.container(container);
        if reader.stays(container) {
            add(&mut together, &own);
            add(&mut staying, &own);
            most(&mut starting, &staying);
        } else {
            add(&mut own, &staying);
            most(&mut starting, &own);
        }
    }
    most(&mut together, &starting);
    let mut whole = reader.of(spec.get("resources"));
    if side == Side::Requests {
        for (name, limit) in reader.list(spec.pointer("/resources/limits")) {
            if !together.contains_key(&name) {
                whole.entry(name).or_insert(limit);
            }
        }
    }
    for (name, amount) in whole {
        if matches!(name.as_str(), "cpu" | "memory") || name.starts_with("hugepages-") {
            together.insert(name, amount);
        }
    }
    let mut overhead = reader.list(spec.get("overhead"));
    if side == Side::Limits {
        overhead.retain(|name, _| together.contains_key(name));
    }
    add(&mut together, &overhead);
    Effective {
        amounts: together,
        malformed: reader.malformed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn asks(cpu: &str) -> Value {
        json!({ "requests": { "cpu": cpu }, "limits": { "cpu": cpu, "x.io/a": 1 } })
    }

    #[test]
    fn a_pod_comes_to_the_most_it_holds_at_once() {
        let pod = json!({ "spec": {
            "overhead": { "cpu": "10m", "memory": "1Ki" },
            "initContainers": [
                { "resources": asks("300m") },
                { "restartPolicy": "Always", "resources": asks("100m") },
                { "resources": asks("500m") }
            ],
            "containers": [{ "resources": asks("200m") }, { "resources": asks("200m") }]
        } });
        let requests = effective(&pod, Side::Requests, None);
        assert_eq!(requests.amounts["cpu"], 610);
        assert_eq!(requests.amounts["memory"], 1_024_000);
        let limits = effective(&pod, Side::Limits, None);
        assert_eq!(limits.amounts["cpu"], 610);
        assert_eq!(limits.amounts["x.io/a"], 3000);
        assert!(
            !limits.amounts.contains_key("memory"),
            "overhead is no limit"
        );
        let only = effective(&pod, Side::Limits, Some(&["cpu"]));
        assert_eq!(only.amounts.len(), 1);
    }

    #[test]
    fn what_the_pod_names_replaces_what_its_containers_come_to() {
        let pod = json!({ "spec": {
            "resources": { "requests": { "cpu": "1", "x.io/a": 9 } },
            "containers": [{ "resources": { "requests": { "cpu": "2", "x.io/a": 1 } } }]
        } });
        let requests = effective(&pod, Side::Requests, None);
        assert_eq!(requests.amounts["cpu"], 1000);
        assert_eq!(requests.amounts["x.io/a"], 1000);
        assert!(!requests.malformed);
    }

    #[test]
    fn a_limit_with_no_request_is_the_request() {
        let mut container = json!({ "resources": {
            "limits": { "cpu": "2", "memory": "1Ki" }, "requests": { "cpu": "1" }
        } });
        let pod = json!({ "spec": { "containers": [container.clone()] } });
        let requests = effective(&pod, Side::Requests, None);
        assert_eq!(requests.amounts["cpu"], 1000);
        assert_eq!(requests.amounts["memory"], 1_024_000);
        assert_eq!(of_container(&container, Side::Requests), requests.amounts);
        name_requests(&mut container);
        assert_eq!(
            container["resources"]["requests"],
            json!({ "cpu": "1", "memory": "1Ki" })
        );
        let pod = json!({ "spec": {
            "resources": { "limits": { "cpu": "3" } }, "containers": [{}]
        } });
        assert_eq!(effective(&pod, Side::Requests, None).amounts["cpu"], 3000);
    }

    #[test]
    fn what_cannot_be_read_is_said() {
        for broken in [json!("much"), json!("-1"), json!([1])] {
            let pod = json!({ "spec": { "containers": [
                { "resources": { "requests": { "cpu": broken } } }
            ] } });
            assert!(effective(&pod, Side::Requests, None).malformed);
            assert!(!effective(&pod, Side::Requests, Some(&["memory"])).malformed);
        }
    }
}
