//! What a node says about which pods may stand on it: its name, its labels,
//! a cordon and its taints.
//!
//! One set of rules for whoever places a pod: the scheduler, whose Filter
//! stage runs each as a plugin, and the `DaemonSet` controller, which binds
//! its own. What cannot be read excludes the node, so the pod stays Pending
//! and is seen, and is not started where nobody meant it to be.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::label_selector::{LabelSelector, labels_of};

/// Upstream's taint effects.
///
/// `PreferNoSchedule` is deliberately NOT treated as a hard filter: it is a
/// SCORING signal, and demoting it to a filter would make a soft preference
/// silently behave as a hard exclusion — turning a hint into an outage when
/// every node carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaintEffect {
    NoSchedule,
    PreferNoSchedule,
    NoExecute,
}

impl TaintEffect {
    fn parse(s: &str) -> Option<Self> {
        match s {
            "NoSchedule" => Some(Self::NoSchedule),
            "PreferNoSchedule" => Some(Self::PreferNoSchedule),
            "NoExecute" => Some(Self::NoExecute),
            _ => None,
        }
    }

    /// Does this effect block scheduling outright?
    #[must_use]
    pub fn blocks_scheduling(self) -> bool {
        matches!(self, Self::NoSchedule | Self::NoExecute)
    }
}

/// Is the node accepting new pods at all?
///
/// `spec.unschedulable` is what `kubectl cordon` sets, and it is the most
/// direct instruction an operator can give a scheduler. Ignoring it means
/// draining a node for maintenance does not actually stop work arriving.
#[must_use]
pub fn is_cordoned(node: &Value) -> bool {
    node.get("spec")
        .and_then(|s| s.get("unschedulable"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// Does the node satisfy the pod's `spec.nodeSelector`?
///
/// Every key must be present on the node's labels with the exact value —
/// upstream's semantics are AND across keys and exact string equality, not
/// a subset or a pattern match.
#[must_use]
pub fn matches_node_selector(pod: &Value, node: &Value) -> bool {
    let Some(sel) = pod
        .get("spec")
        .and_then(|s| s.get("nodeSelector"))
        .and_then(Value::as_object)
    else {
        return true; // no selector ⇒ every node qualifies
    };
    let labels = node.get("metadata").and_then(|m| m.get("labels"));
    sel.iter().all(|(k, want)| {
        labels
            .and_then(|l| l.get(k))
            .is_some_and(|have| have == want)
    })
}

/// Does the node satisfy the pod's required node affinity?
///
/// One term is enough, and all of a term must hold. A pod that asks for no
/// term at all may stand anywhere.
#[must_use]
pub fn matches_node_affinity(pod: &Value, node: &Value) -> bool {
    pod.pointer("/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution")
        .filter(|required| !required.is_null())
        .is_none_or(|required| {
            let terms = required.get("nodeSelectorTerms").and_then(Value::as_array);
            terms.is_some_and(|terms| terms.iter().any(|term| node_term_matches(term, node)))
        })
}

/// Does all of one node selector term hold of `node`? An empty one does not.
fn node_term_matches(term: &Value, node: &Value) -> bool {
    const NAME: &str = "metadata.name";
    let rows = |field: &str| {
        let rows = term.get(field).and_then(Value::as_array);
        rows.map_or(&[][..], Vec::as_slice)
    };
    let (labels, fields) = (rows("matchExpressions"), rows("matchFields"));
    let known = fields
        .iter()
        .all(|row| row.get("key").and_then(Value::as_str) == Some(NAME));
    let name = node.pointer("/metadata/name").and_then(Value::as_str);
    let named = BTreeMap::from([(NAME.to_string(), name.unwrap_or_default().to_string())]);
    !(labels.is_empty() && fields.is_empty())
        && known
        && LabelSelector::of_node(labels).matches(&labels_of(node))
        && LabelSelector::of_node(fields).matches(&named)
}

/// How much the pod's preferred node affinity speaks for `node`.
#[must_use]
pub fn node_preference(pod: &Value, node: &Value) -> i64 {
    let rows = pod
        .pointer("/spec/affinity/nodeAffinity/preferredDuringSchedulingIgnoredDuringExecution")
        .and_then(Value::as_array);
    rows.into_iter()
        .flatten()
        .filter(|row| {
            row.get("preference")
                .is_some_and(|term| node_term_matches(term, node))
        })
        .filter_map(|row| row.get("weight").and_then(Value::as_i64))
        .sum()
}

/// Does `spec.nodeName` pin this pod to a specific node?
///
/// A pinned pod bypasses scoring entirely but NOT the other predicates:
/// upstream still refuses to run it where a taint forbids it, and quietly
/// honouring the pin would let a pin defeat a taint.
#[must_use]
pub fn node_name_matches(pod: &Value, node: &Value) -> bool {
    let Some(want) = pod
        .get("spec")
        .and_then(|s| s.get("nodeName"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return true;
    };
    node.get("metadata")
        .and_then(|m| m.get("name"))
        .and_then(Value::as_str)
        == Some(want)
}

/// One taint the pod must tolerate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Taint {
    pub key: String,
    pub value: Option<String>,
    pub effect: TaintEffect,
}

/// Read a node's taints.
///
/// One with an effect nobody knows is read as `NoSchedule`: it was put there
/// deliberately, and is honoured rather than ignored.
#[must_use]
pub fn taints(node: &Value) -> Vec<Taint> {
    let taints = node.pointer("/spec/taints").and_then(Value::as_array);
    taints
        .into_iter()
        .flatten()
        .filter_map(|taint| {
            let text = |field: &str| taint.get(field).and_then(Value::as_str);
            Some(Taint {
                key: text("key")?.to_string(),
                value: text("value").map(ToString::to_string),
                effect: text("effect")
                    .and_then(TaintEffect::parse)
                    .unwrap_or(TaintEffect::NoSchedule),
            })
        })
        .collect()
}

/// A node's taints that keep a pod off.
#[must_use]
pub fn blocking_taints(node: &Value) -> Vec<Taint> {
    let mut taints = taints(node);
    taints.retain(|taint| taint.effect.blocks_scheduling());
    taints
}

/// How many `PreferNoSchedule` taints of `node` the pod does not tolerate.
#[must_use]
pub fn discouraging_taints(pod: &Value, node: &Value) -> usize {
    taints(node)
        .iter()
        .filter(|taint| !taint.effect.blocks_scheduling() && !tolerates(pod, taint))
        .count()
}

/// Does the pod tolerate `taint`?
///
/// Upstream's operators: `Equal` (default) matches key AND value; `Exists`
/// matches the key whatever its value. An empty toleration `key` with
/// `Exists` tolerates EVERYTHING — that is the wildcard control-plane
/// components use, and omitting it would make them unschedulable on the
/// very nodes they must run on.
#[must_use]
pub fn tolerates(pod: &Value, taint: &Taint) -> bool {
    tolerations_for(pod, taint).next().is_some()
}

/// The tolerations of `pod` that are about `taint`.
pub(crate) fn tolerations_for<'a>(
    pod: &'a Value,
    taint: &'a Taint,
) -> impl Iterator<Item = &'a Value> {
    let all = pod.pointer("/spec/tolerations").and_then(Value::as_array);
    all.into_iter().flatten().filter(move |t| {
        let op = t.get("operator").and_then(Value::as_str).unwrap_or("Equal");
        let key = t.get("key").and_then(Value::as_str).unwrap_or_default();
        // A toleration naming an effect only tolerates THAT effect; one
        // naming none tolerates every effect for its key.
        if let Some(e) = t
            .get("effect")
            .and_then(Value::as_str)
            .filter(|e| !e.is_empty())
            && TaintEffect::parse(e) != Some(taint.effect)
        {
            return false;
        }
        match op {
            "Exists" => key.is_empty() || key == taint.key,
            // "Equal" and anything unrecognised: an unknown operator must
            // not accidentally tolerate, so it falls through to the strict
            // comparison rather than to `true`.
            _ => {
                key == taint.key
                    && t.get("value")
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                        == taint.value
            }
        }
    })
}

/// The first scheduling-blocking taint on `node` that `pod` does not
/// tolerate, or `None` when the pod tolerates them all.
///
/// "First" is the node's own taint order, so the taint a rejection names is
/// stable across ticks.
#[must_use]
pub fn untolerated_taint(pod: &Value, node: &Value) -> Option<Taint> {
    blocking_taints(node)
        .into_iter()
        .find(|taint| !tolerates(pod, taint))
}

/// What a daemon pod tolerates whatever its template says, as upstream's
/// controller adds it: it serves the node, so it is there while the node is
/// cordoned, silent or short of something.
const DAEMON_TOLERATES: [(&str, &str); 6] = [
    ("node.kubernetes.io/not-ready", "NoExecute"),
    ("node.kubernetes.io/unreachable", "NoExecute"),
    ("node.kubernetes.io/disk-pressure", "NoSchedule"),
    ("node.kubernetes.io/memory-pressure", "NoSchedule"),
    ("node.kubernetes.io/pid-pressure", "NoSchedule"),
    ("node.kubernetes.io/unschedulable", "NoSchedule"),
];

/// The tolerations of a daemon pod with this `spec`: its own, and
/// what every daemon pod tolerates.
#[must_use]
pub fn daemon_tolerations(spec: &Value) -> Vec<Value> {
    let own = spec.get("tolerations").and_then(Value::as_array);
    let mut all = own.cloned().unwrap_or_default();
    let on_host = spec.get("hostNetwork").and_then(Value::as_bool) == Some(true);
    let network = ("node.kubernetes.io/network-unavailable", "NoSchedule");
    let added = DAEMON_TOLERATES
        .into_iter()
        .chain(on_host.then_some(network));
    for (key, effect) in added {
        let row = serde_json::json!({ "key": key, "operator": "Exists", "effect": effect });
        if !all.contains(&row) {
            all.push(row);
        }
    }
    all
}

/// Whether a daemon pod belongs on a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DaemonPlace {
    /// It is started there.
    Start,
    /// It is not started there, and one that runs there stays.
    Stay,
    /// It is not there.
    Off,
}

/// On a node, the word that even its daemons end now: it is leaving, and every
/// other pod is off it.
pub const DAEMONS_END: &str = "engenho.io/daemons-end";

/// Where the daemon `pod` stands with `node`: `pod` carries the template's
/// `spec` with [`daemon_tolerations`].
#[must_use]
pub fn daemon_place(pod: &Value, node: &Value) -> DaemonPlace {
    let ends = node
        .get("metadata")
        .and_then(|meta| meta.get("annotations"))
        .is_some_and(|said| said.get(DAEMONS_END).is_some());
    if ends {
        return DaemonPlace::Off;
    }
    if !(node_name_matches(pod, node)
        && matches_node_selector(pod, node)
        && matches_node_affinity(pod, node))
    {
        return DaemonPlace::Off;
    }
    let untolerated: Vec<Taint> = blocking_taints(node)
        .into_iter()
        .filter(|taint| !tolerates(pod, taint))
        .collect();
    if untolerated.is_empty() {
        DaemonPlace::Start
    } else if untolerated
        .iter()
        .any(|taint| taint.effect == TaintEffect::NoExecute)
    {
        DaemonPlace::Off
    } else {
        DaemonPlace::Stay
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn node(name: &str, extra: Value) -> Value {
        let mut n = json!({ "metadata": { "name": name }, "spec": {}, "status": {} });
        if let (Some(o), Some(e)) = (n.as_object_mut(), extra.as_object()) {
            for (k, v) in e {
                o.insert(k.clone(), v.clone());
            }
        }
        n
    }

    fn pod(spec: Value) -> Value {
        json!({ "metadata": { "name": "p" }, "spec": spec })
    }

    fn untolerated_key(pod: &Value, node: &Value) -> Option<String> {
        untolerated_taint(pod, node).map(|t| t.key)
    }

    #[test]
    fn a_bare_pod_passes_every_predicate_on_a_bare_node() {
        // Anti-vacuity: predicates that rejected everything would pass every
        // negative test below.
        let (p, n) = (pod(json!({})), node("n", json!({})));
        assert!(!is_cordoned(&n));
        assert!(node_name_matches(&p, &n));
        assert!(matches_node_selector(&p, &n));
        assert_eq!(untolerated_taint(&p, &n), None);
    }

    #[test]
    fn a_cordon_is_an_explicit_true_and_nothing_else() {
        // kubectl cordon is the most direct instruction an operator can
        // give a scheduler; ignoring it means draining does not drain. An
        // absent or non-boolean field is not a cordon.
        assert!(is_cordoned(&node(
            "n",
            json!({ "spec": { "unschedulable": true } })
        )));
        for spec in [
            json!({}),
            json!({ "unschedulable": false }),
            json!({ "unschedulable": "true" }),
        ] {
            assert!(
                !is_cordoned(&node("n", json!({ "spec": spec.clone() }))),
                "{spec}"
            );
        }
    }

    #[test]
    fn node_selector_requires_every_key_to_match_exactly() {
        let gpu = node(
            "gpu",
            json!({ "metadata": { "name": "gpu", "labels": { "gpu": "true", "zone": "a" } } }),
        );
        let plain = node("plain", json!({}));

        let wants_gpu = pod(json!({ "nodeSelector": { "gpu": "true" } }));
        assert!(matches_node_selector(&wants_gpu, &gpu));
        assert!(!matches_node_selector(&wants_gpu, &plain));

        // AND across keys, and EXACT value — not a subset, not a prefix.
        let wants_two = pod(json!({ "nodeSelector": { "gpu": "true", "zone": "b" } }));
        assert!(!matches_node_selector(&wants_two, &gpu));
        let wrong_value = pod(json!({ "nodeSelector": { "gpu": "yes" } }));
        assert!(!matches_node_selector(&wrong_value, &gpu));
    }

    #[test]
    fn an_untolerated_taint_is_found_and_named() {
        let tainted = node(
            "cp",
            json!({ "spec": { "taints": [
                { "key": "node-role.kubernetes.io/control-plane", "effect": "NoSchedule" }
            ] } }),
        );
        assert_eq!(
            untolerated_key(&pod(json!({})), &tainted).as_deref(),
            Some("node-role.kubernetes.io/control-plane")
        );
    }

    #[test]
    fn the_first_untolerated_taint_in_node_order_is_the_one_named() {
        let tainted = node(
            "n",
            json!({ "spec": { "taints": [
                { "key": "tolerated", "effect": "NoSchedule" },
                { "key": "second", "effect": "NoSchedule" },
                { "key": "third", "effect": "NoExecute" }
            ] } }),
        );
        let p = pod(json!({ "tolerations": [ { "key": "tolerated", "operator": "Exists" } ] }));
        assert_eq!(untolerated_key(&p, &tainted).as_deref(), Some("second"));
    }

    #[test]
    fn a_matching_toleration_admits_the_pod() {
        let tainted = node(
            "cp",
            json!({ "spec": { "taints": [
                { "key": "dedicated", "value": "db", "effect": "NoSchedule" }
            ] } }),
        );
        let exact = pod(json!({ "tolerations": [
            { "key": "dedicated", "operator": "Equal", "value": "db", "effect": "NoSchedule" }
        ] }));
        assert_eq!(untolerated_taint(&exact, &tainted), None);

        // Wrong value must NOT tolerate.
        let wrong = pod(json!({ "tolerations": [
            { "key": "dedicated", "operator": "Equal", "value": "cache" }
        ] }));
        assert!(untolerated_taint(&wrong, &tainted).is_some());
    }

    #[test]
    fn the_empty_key_exists_toleration_is_the_wildcard_control_planes_need() {
        // Omitting this makes control-plane components unschedulable on the
        // very nodes they must run on.
        let tainted = node(
            "cp",
            json!({ "spec": { "taints": [
                { "key": "anything", "effect": "NoSchedule" },
                { "key": "else", "effect": "NoExecute" }
            ] } }),
        );
        let wildcard = pod(json!({ "tolerations": [ { "operator": "Exists" } ] }));
        assert_eq!(untolerated_taint(&wildcard, &tainted), None);
    }

    #[test]
    fn prefer_no_schedule_is_a_score_signal_not_a_filter() {
        // Demoting a soft preference to a hard exclusion turns a hint into
        // an outage when every node carries it.
        let soft = node(
            "n",
            json!({ "spec": { "taints": [
                { "key": "spot", "effect": "PreferNoSchedule" }
            ] } }),
        );
        assert_eq!(untolerated_taint(&pod(json!({})), &soft), None);
        assert!(blocking_taints(&soft).is_empty());
    }

    #[test]
    fn an_unrecognised_taint_effect_is_honoured_not_ignored() {
        // It was put there deliberately. The safe reading of "I do not
        // understand this restriction" is to obey it.
        let weird = node(
            "n",
            json!({ "spec": { "taints": [ { "key": "k", "effect": "Mystery" } ] } }),
        );
        assert!(untolerated_taint(&pod(json!({})), &weird).is_some());
    }

    #[test]
    fn an_effect_scoped_toleration_does_not_tolerate_other_effects() {
        let no_execute = node(
            "n",
            json!({ "spec": { "taints": [ { "key": "k", "effect": "NoExecute" } ] } }),
        );
        // Tolerates NoSchedule only — must NOT admit a NoExecute taint.
        let scoped = pod(json!({ "tolerations": [
            { "key": "k", "operator": "Exists", "effect": "NoSchedule" }
        ] }));
        assert!(untolerated_taint(&scoped, &no_execute).is_some());
    }

    #[test]
    fn a_node_name_pin_matches_only_its_own_node() {
        let target = node("target", json!({}));
        assert!(node_name_matches(
            &pod(json!({ "nodeName": "target" })),
            &target
        ));
        assert!(!node_name_matches(
            &pod(json!({ "nodeName": "other" })),
            &target
        ));
        // An empty pin is no pin.
        assert!(node_name_matches(&pod(json!({ "nodeName": "" })), &target));
    }

    #[test]
    fn node_affinity_takes_any_term_and_all_of_it() {
        let ssd = node(
            "a",
            json!({ "metadata": { "name": "a", "labels": { "disk": "ssd", "gen": "4" } } }),
        );
        let row = |key: &str, op: &str, values: Value| json!({ "key": key, "operator": op, "values": values });
        let on = |terms: Value| {
            pod(json!({ "affinity": { "nodeAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": { "nodeSelectorTerms": terms }
            } } }))
        };
        let disk = row("disk", "In", json!(["ssd"]));
        let tape = row("disk", "In", json!(["tape"]));
        for (terms, want) in [
            (json!([{ "matchExpressions": [disk] }]), true),
            (json!([{ "matchExpressions": [disk, tape] }]), false),
            (
                json!([{ "matchExpressions": [tape] }, { "matchExpressions": [disk] }]),
                true,
            ),
            (
                json!([{ "matchExpressions": [row("gen", "Gt", json!(["3"]))] }]),
                true,
            ),
            (
                json!([{ "matchExpressions": [row("gen", "Lt", json!(["4"]))] }]),
                false,
            ),
            (
                json!([{ "matchExpressions": [row("disk", "Gt", json!(["3"]))] }]),
                false,
            ),
            (
                json!([{ "matchExpressions": [row("disk", "Like", json!(["ssd"]))] }]),
                false,
            ),
            (
                json!([{ "matchFields": [row("metadata.name", "In", json!(["a"]))] }]),
                true,
            ),
            (
                json!([{ "matchFields": [row("metadata.name", "In", json!(["b"]))] }]),
                false,
            ),
            (
                json!([{ "matchFields": [row("metadata.uid", "NotIn", json!(["b"]))] }]),
                false,
            ),
            (json!([{}]), false),
            (json!([]), false),
        ] {
            assert_eq!(
                matches_node_affinity(&on(terms.clone()), &ssd),
                want,
                "{terms}"
            );
        }
        assert!(matches_node_affinity(&pod(json!({ "affinity": {} })), &ssd));
    }

    #[test]
    fn a_daemon_pod_is_where_its_template_lets_it_be() {
        let daemon = |mut spec: Value| {
            spec["tolerations"] = Value::Array(daemon_tolerations(&spec));
            pod(spec)
        };
        let tainted = |key: &str, effect: &str| {
            node(
                "n",
                json!({ "spec": { "taints": [{ "key": key, "effect": effect }] } }),
            )
        };
        let bare = daemon(json!({}));
        for (node, want) in [
            (
                node("n", json!({ "spec": { "unschedulable": true } })),
                DaemonPlace::Start,
            ),
            (
                tainted("node.kubernetes.io/unschedulable", "NoSchedule"),
                DaemonPlace::Start,
            ),
            (
                tainted("node.kubernetes.io/unreachable", "NoExecute"),
                DaemonPlace::Start,
            ),
            (tainted("dedicated", "NoSchedule"), DaemonPlace::Stay),
            (tainted("dedicated", "NoExecute"), DaemonPlace::Off),
            (tainted("dedicated", "PreferNoSchedule"), DaemonPlace::Start),
        ] {
            assert_eq!(daemon_place(&bare, &node), want, "{node}");
        }
        let picky = daemon(json!({ "nodeSelector": { "gpu": "true" } }));
        assert_eq!(
            daemon_place(&picky, &node("n", json!({}))),
            DaemonPlace::Off
        );
        let twice = json!({ "tolerations": daemon_tolerations(&json!({})) });
        assert_eq!(daemon_tolerations(&twice).len(), 6);
    }
}
