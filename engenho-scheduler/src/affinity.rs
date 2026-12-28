//! The rules of placement that name other pods: affinity, anti-affinity and
//! topology spread.
//!
//! [`Around`] is what stands on the nodes at one tick, and [`Around::rules`]
//! is what that means for one pod: which domains refuse it, which it must be
//! in, and which it would rather be in. The `InterPodAffinity` and
//! `PodTopologySpread` plugins of [`crate::filter`] read the first two, and
//! [`Rules::prefer`] the last.
//!
//! A domain is a value of a node label, `kubernetes.io/hostname` for one node
//! and `topology.kubernetes.io/zone` for a zone. A node without the label is
//! in no domain: it cannot be where an affinity or a spread asks to be, and
//! no anti-affinity can be broken on it.
//!
//! What is required filters and what is preferred only ranks. A rule that
//! cannot be read is neither: the pod is refused everywhere, and says so.

use std::collections::{BTreeMap, BTreeSet};

use engenho_controllers::label_selector::{LabelSelector, labels_of};
use engenho_controllers::placement;
use serde_json::Value;

use crate::filter::{Candidate, Rejection};
use crate::ledger::{holds_capacity, node_name_of};

const REQUIRED: &str = "requiredDuringSchedulingIgnoredDuringExecution";
const PREFERRED: &str = "preferredDuringSchedulingIgnoredDuringExecution";

type Labels = BTreeMap<String, String>;
type Domain = (String, String);

/// The value `node` has for a topology key, `None` when it is in no domain.
#[must_use]
pub fn topology_domain<'a>(node: &'a Value, topology_key: &str) -> Option<&'a str> {
    node.get("metadata")?
        .get("labels")?
        .get(topology_key)?
        .as_str()
}

fn domain_at(node: &Value, topology_key: &str) -> Option<Domain> {
    let value = topology_domain(node, topology_key)?;
    Some((topology_key.to_string(), value.to_string()))
}

fn stands_in(node: &Value, domains: &BTreeSet<Domain>) -> bool {
    domains
        .iter()
        .any(|(key, value)| topology_domain(node, key) == Some(value.as_str()))
}

fn rows<'v>(value: &'v Value, path: &str) -> &'v [Value] {
    let rows = value.pointer(path).and_then(Value::as_array);
    rows.map_or(&[], Vec::as_slice)
}

fn names(value: &Value, field: &str) -> Vec<String> {
    let names = value.get(field).and_then(Value::as_array);
    let names = names.into_iter().flatten().filter_map(Value::as_str);
    names.map(str::to_string).collect()
}

fn namespace_of(pod: &Value) -> &str {
    let namespace = pod.pointer("/metadata/namespace").and_then(Value::as_str);
    namespace.unwrap_or("default")
}

/// The label selector of `rule`, narrowed by its `matchLabelKeys` and
/// `mismatchLabelKeys` to what `own` has. The outer `None` is one that cannot
/// be read, the inner one a rule with no selector, which no pod meets.
#[allow(clippy::option_option)]
fn selector_of(rule: &Value, own: &Labels) -> Option<Option<LabelSelector>> {
    let Some(selector) = rule.get("labelSelector").filter(|s| !s.is_null()) else {
        return Some(None);
    };
    let mut selector = LabelSelector::read(selector);
    for key in names(rule, "matchLabelKeys") {
        if let Some(value) = own.get(&key) {
            selector = selector.and_in(&key, value);
        }
    }
    for key in names(rule, "mismatchLabelKeys") {
        if let Some(value) = own.get(&key) {
            selector = selector.and_not_in(&key, value);
        }
    }
    (!selector.unreadable()).then_some(Some(selector))
}

/// One term of an affinity: which pods, and how near.
#[derive(Debug, Clone)]
struct Term {
    selector: Option<LabelSelector>,
    namespaces: BTreeSet<String>,
    any_namespace: Option<LabelSelector>,
    topology_key: String,
}

impl Term {
    fn read(pod: &Value, term: &Value) -> Option<Self> {
        let topology_key = term.get("topologyKey").and_then(Value::as_str)?;
        let any_namespace = term
            .get("namespaceSelector")
            .filter(|s| !s.is_null())
            .map(LabelSelector::read);
        if topology_key.is_empty()
            || any_namespace
                .as_ref()
                .is_some_and(LabelSelector::unreadable)
        {
            return None;
        }
        let mut namespaces: BTreeSet<String> = names(term, "namespaces").into_iter().collect();
        if namespaces.is_empty() && any_namespace.is_none() {
            namespaces.insert(namespace_of(pod).to_string());
        }
        Some(Self {
            selector: selector_of(term, &labels_of(pod))?,
            namespaces,
            any_namespace,
            topology_key: topology_key.to_string(),
        })
    }

    fn matches(&self, namespace: &str, labels: &Labels, of_namespace: &Labels) -> bool {
        let in_reach = self.namespaces.contains(namespace)
            || self
                .any_namespace
                .as_ref()
                .is_some_and(|any| any.matches(of_namespace));
        in_reach && self.selector.as_ref().is_some_and(|s| s.matches(labels))
    }
}

fn required(pod: &Value, kind: &str) -> Option<Vec<Term>> {
    rows(pod, &["/spec/affinity/", kind, "/", REQUIRED].concat())
        .iter()
        .map(|term| Term::read(pod, term))
        .collect()
}

/// What `pod` would rather be near, and with a negative weight, not near.
fn wishes(pod: &Value) -> Option<Vec<(i64, Term)>> {
    let mut wishes = Vec::new();
    for (kind, sign) in [("podAffinity", 1), ("podAntiAffinity", -1)] {
        for row in rows(pod, &["/spec/affinity/", kind, "/", PREFERRED].concat()) {
            let weight = row.get("weight").and_then(Value::as_i64)?;
            wishes.push((sign * weight, Term::read(pod, row.get("podAffinityTerm")?)?));
        }
    }
    Some(wishes)
}

/// One `topologySpreadConstraints` row.
#[derive(Debug, Clone)]
struct Constraint {
    topology_key: String,
    max_skew: i64,
    hard: bool,
    selector: Option<LabelSelector>,
    min_domains: usize,
    honours_affinity: bool,
    honours_taints: bool,
}

impl Constraint {
    fn read(pod: &Value, row: &Value) -> Option<Self> {
        let text = |field: &str| row.get(field).and_then(Value::as_str);
        let hard = match text("whenUnsatisfiable") {
            None | Some("DoNotSchedule") => true,
            Some("ScheduleAnyway") => false,
            Some(_) => return None,
        };
        let min_domains = row.get("minDomains").and_then(Value::as_u64).unwrap_or(1);
        Some(Self {
            topology_key: text("topologyKey").filter(|k| !k.is_empty())?.to_string(),
            max_skew: row
                .get("maxSkew")
                .and_then(Value::as_i64)
                .filter(|skew| *skew >= 1)?,
            hard,
            selector: selector_of(row, &labels_of(pod))?,
            min_domains: usize::try_from(min_domains).ok()?,
            honours_affinity: text("nodeAffinityPolicy") != Some("Ignore"),
            honours_taints: text("nodeTaintsPolicy") == Some("Honor"),
        })
    }

    fn counts(&self, labels: &Labels) -> bool {
        self.selector.as_ref().is_some_and(|s| s.matches(labels))
    }
}

/// A pod that stands on a node.
#[derive(Debug, Clone)]
struct Neighbour {
    namespace: String,
    labels: Labels,
    node: String,
    leaving: bool,
    keeps_off: Vec<Term>,
    wishes: Vec<(i64, Term)>,
}

impl Neighbour {
    fn of(pod: &Value, node: &str) -> Self {
        let leaving = pod.pointer("/metadata/deletionTimestamp");
        Self {
            namespace: namespace_of(pod).to_string(),
            labels: labels_of(pod),
            node: node.to_string(),
            leaving: leaving.is_some_and(|at| !at.is_null()),
            keeps_off: required(pod, "podAntiAffinity").unwrap_or_default(),
            wishes: wishes(pod).unwrap_or_default(),
        }
    }
}

/// What stands on the nodes at one tick.
#[derive(Debug, Clone, Default)]
pub struct Around<'n> {
    nodes: BTreeMap<&'n str, &'n Value>,
    namespaces: BTreeMap<String, Labels>,
    pods: Vec<Neighbour>,
}

impl<'n> Around<'n> {
    /// The pods that are bound to a node and have not finished, over `nodes`.
    pub fn of<'v>(
        nodes: impl IntoIterator<Item = &'n Value>,
        pods: impl IntoIterator<Item = &'v Value>,
        namespaces: impl IntoIterator<Item = &'v Value>,
    ) -> Self {
        let mut around = Self {
            nodes: nodes
                .into_iter()
                .filter_map(|node| Some((node_name_of(node)?, node)))
                .collect(),
            namespaces: namespaces
                .into_iter()
                .filter_map(|namespace| {
                    let name = node_name_of(namespace)?.to_string();
                    Some((name, labels_of(namespace)))
                })
                .collect(),
            pods: Vec::new(),
        };
        for pod in pods {
            let node = pod.pointer("/spec/nodeName").and_then(Value::as_str);
            if let Some(node) = node.filter(|n| !n.is_empty())
                && holds_capacity(pod).holds()
            {
                around.place(pod, node);
            }
        }
        around
    }

    /// `pod` stands on `node` from now on.
    pub fn place(&mut self, pod: &Value, node: &str) {
        self.pods.push(Neighbour::of(pod, node));
    }

    /// What the pods that stand here mean for `pod`.
    #[must_use]
    pub fn rules(&self, pod: &Value) -> Rules {
        self.read(pod).unwrap_or(Rules {
            unreadable: true,
            ..Rules::default()
        })
    }

    fn read(&self, pod: &Value) -> Option<Rules> {
        let nothing = Labels::new();
        let of_namespace = |name: &str| self.namespaces.get(name).unwrap_or(&nothing);
        let (namespace, own) = (namespace_of(pod), labels_of(pod));
        let itself = |term: &Term| term.matches(namespace, &own, of_namespace(namespace));
        let keeps_off = required(pod, "podAntiAffinity")?;
        let near = required(pod, "podAffinity")?;
        let wishes = wishes(pod)?;

        let mut rules = Rules::default();
        for other in &self.pods {
            let Some(node) = self.nodes.get(other.node.as_str()) else {
                continue;
            };
            let met = |term: &Term| {
                term.matches(
                    &other.namespace,
                    &other.labels,
                    of_namespace(&other.namespace),
                )
            };
            for term in other.keeps_off.iter().filter(|term| itself(term)) {
                rules.taken.extend(domain_at(node, &term.topology_key));
            }
            for term in keeps_off.iter().filter(|term| met(term)) {
                rules.kept_off.extend(domain_at(node, &term.topology_key));
            }
            if near.iter().all(met) {
                for term in &near {
                    rules.near.extend(domain_at(node, &term.topology_key));
                }
            }
            let pulls = wishes.iter().filter(|(_, term)| met(term));
            let pulls = pulls.chain(other.wishes.iter().filter(|(_, term)| itself(term)));
            for (weight, term) in pulls {
                if let Some(domain) = domain_at(node, &term.topology_key) {
                    *rules.pulls.entry(domain).or_default() += weight;
                }
            }
        }
        // The first of a group that must stand together has nobody to stand
        // beside yet.
        rules.first = rules.near.is_empty() && near.iter().all(itself);
        rules.near_by = near.into_iter().map(|term| term.topology_key).collect();

        let constraints: Vec<Constraint> = rows(pod, "/spec/topologySpreadConstraints")
            .iter()
            .map(|row| Constraint::read(pod, row))
            .collect::<Option<_>>()?;
        for constraint in &constraints {
            let beside = constraints.iter().filter(|c| c.hard == constraint.hard);
            let keys: Vec<&str> = beside.map(|c| c.topology_key.as_str()).collect();
            let spread = self.spread(pod, namespace, constraint, &keys);
            rules.spread.push(Spread {
                own: i64::from(constraint.counts(&own)),
                ..spread
            });
        }
        Some(rules)
    }

    /// How the pods `constraint` counts stand over the domains `pod` may use.
    fn spread(
        &self,
        pod: &Value,
        namespace: &str,
        constraint: &Constraint,
        keys: &[&str],
    ) -> Spread {
        let usable = |node: &Value| {
            keys.iter().all(|key| topology_domain(node, key).is_some())
                && (!constraint.honours_affinity
                    || (placement::matches_node_selector(pod, node)
                        && placement::matches_node_affinity(pod, node)))
                && (!constraint.honours_taints || placement::untolerated_taint(pod, node).is_none())
        };
        let domains: BTreeMap<&str, &str> = self
            .nodes
            .iter()
            .filter(|(_, node)| usable(node))
            .filter_map(|(name, node)| {
                Some((*name, topology_domain(node, &constraint.topology_key)?))
            })
            .collect();
        let mut counts: BTreeMap<String, i64> = domains
            .values()
            .map(|domain| ((*domain).to_string(), 0))
            .collect();
        for other in &self.pods {
            let counted =
                !other.leaving && other.namespace == namespace && constraint.counts(&other.labels);
            if let Some(domain) = domains.get(other.node.as_str()).filter(|_| counted) {
                *counts.entry((*domain).to_string()).or_default() += 1;
            }
        }
        let least = counts.values().copied().min().unwrap_or(0);
        Spread {
            topology_key: constraint.topology_key.clone(),
            max_skew: constraint.max_skew,
            hard: constraint.hard,
            least: if counts.len() < constraint.min_domains {
                0
            } else {
                least
            },
            own: 0,
            counts,
        }
    }
}

#[derive(Debug, Clone)]
struct Spread {
    topology_key: String,
    max_skew: i64,
    hard: bool,
    counts: BTreeMap<String, i64>,
    least: i64,
    own: i64,
}

/// What the pods that stand on the nodes mean for one pod.
#[derive(Debug, Clone, Default)]
pub struct Rules {
    unreadable: bool,
    /// Domains whose pods keep this one off.
    taken: BTreeSet<Domain>,
    /// Domains this one keeps off.
    kept_off: BTreeSet<Domain>,
    near_by: Vec<String>,
    near: BTreeSet<Domain>,
    first: bool,
    spread: Vec<Spread>,
    pulls: BTreeMap<Domain, i64>,
}

impl Rules {
    /// Whether `node` keeps the pod's required affinity and anti-affinity,
    /// and those of the pods that stand there.
    ///
    /// # Errors
    ///
    /// The [`Rejection`] naming the rule that would be broken.
    pub fn admit_beside(&self, node: &Value) -> Result<(), Rejection> {
        if self.unreadable {
            return Err(Rejection::UnreadableRule);
        }
        let near = self.near_by.iter().all(|key| {
            domain_at(node, key).is_some_and(|at| self.first || self.near.contains(&at))
        });
        if !near {
            return Err(Rejection::AffinityUnsatisfied);
        }
        if stands_in(node, &self.kept_off) {
            return Err(Rejection::AntiAffinityViolated);
        }
        if stands_in(node, &self.taken) {
            return Err(Rejection::ExistingAntiAffinityViolated);
        }
        Ok(())
    }

    /// Whether the pod's `DoNotSchedule` constraints hold with it on `node`.
    ///
    /// # Errors
    ///
    /// The [`Rejection`] naming why not.
    pub fn admit_spread(&self, node: &Value) -> Result<(), Rejection> {
        for spread in self.spread.iter().filter(|spread| spread.hard) {
            let Some(domain) = topology_domain(node, &spread.topology_key) else {
                return Err(Rejection::SpreadUnlabelled);
            };
            let here = spread.counts.get(domain).copied().unwrap_or(0);
            if here + spread.own - spread.least > spread.max_skew {
                return Err(Rejection::SpreadExceeded);
            }
        }
        Ok(())
    }

    /// The candidates that suit `pod` best by what it prefers, in the order
    /// they came. All of them when it prefers nothing.
    #[must_use]
    pub fn prefer<'n>(&self, pod: &Value, candidates: Vec<Candidate<'n>>) -> Vec<Candidate<'n>> {
        // Upstream's default weights: node affinity, taints, pods, spread.
        const WEIGHTS: [i64; 4] = [2, 3, 2, 2];
        let raw: Vec<[i64; 4]> = candidates
            .iter()
            .map(|candidate| {
                let node = candidate.node().value();
                let discouraged = placement::discouraging_taints(pod, node);
                [
                    placement::node_preference(pod, node),
                    -i64::try_from(discouraged).unwrap_or(i64::MAX),
                    self.pull(node),
                    -self.crowd(node),
                ]
            })
            .collect();
        let mut totals = vec![0; raw.len()];
        for (column, weight) in WEIGHTS.iter().enumerate() {
            let values = || raw.iter().map(move |row| row[column]);
            let (least, most) = (values().min().unwrap_or(0), values().max().unwrap_or(0));
            if most > least {
                for (total, value) in totals.iter_mut().zip(values()) {
                    *total += weight * (value - least) * 100 / (most - least);
                }
            }
        }
        let best = totals.iter().copied().max().unwrap_or(0);
        let kept = candidates.into_iter().zip(totals);
        kept.filter(|(_, total)| *total == best)
            .map(|(candidate, _)| candidate)
            .collect()
    }

    fn pull(&self, node: &Value) -> i64 {
        let here = self
            .pulls
            .iter()
            .filter(|((key, value), _)| topology_domain(node, key) == Some(value.as_str()));
        here.map(|(_, weight)| weight).sum()
    }

    fn crowd(&self, node: &Value) -> i64 {
        let soft = self.spread.iter().filter(|spread| !spread.hard);
        soft.map(|spread| match topology_domain(node, &spread.topology_key) {
            Some(domain) => spread.counts.get(domain).copied().unwrap_or(0),
            None => spread.counts.values().copied().max().unwrap_or(0) + 1,
        })
        .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const HOST: &str = "kubernetes.io/hostname";
    const ZONE: &str = "topology.kubernetes.io/zone";

    fn node(name: &str, zone: Option<&str>) -> Value {
        let mut labels = json!({ HOST: name });
        if let Some(zone) = zone {
            labels[ZONE] = json!(zone);
        }
        json!({ "metadata": { "name": name, "labels": labels } })
    }

    fn pod(app: &str, spec: Value) -> Value {
        json!({
            "metadata": { "name": app, "namespace": "ns", "labels": { "app": app } },
            "spec": spec
        })
    }

    fn on(node: &str, mut pod: Value) -> Value {
        pod["spec"]["nodeName"] = json!(node);
        pod
    }

    fn web() -> Value {
        json!({ "matchLabels": { "app": "web" } })
    }

    fn required_term(kind: &str, term: Value) -> Value {
        json!({ "affinity": { kind: { REQUIRED: [term] } } })
    }

    fn keeps_off(key: &str) -> Value {
        required_term(
            "podAntiAffinity",
            json!({ "labelSelector": web(), "topologyKey": key }),
        )
    }

    fn stays_by(key: &str) -> Value {
        required_term(
            "podAffinity",
            json!({ "labelSelector": web(), "topologyKey": key }),
        )
    }

    fn beside(pod: &Value, at: &Value, nodes: &[Value], pods: &[Value]) -> Result<(), Rejection> {
        Around::of(nodes, pods, []).rules(pod).admit_beside(at)
    }

    fn spreads(pod: &Value, at: &Value, nodes: &[Value], pods: &[Value]) -> Result<(), Rejection> {
        Around::of(nodes, pods, []).rules(pod).admit_spread(at)
    }

    #[test]
    fn a_bare_pod_goes_anywhere() {
        let nodes = [node("a", Some("z1"))];
        let pods = [on("a", pod("web", json!({})))];
        let bare = pod("bare", json!({}));
        assert_eq!(beside(&bare, &nodes[0], &nodes, &pods), Ok(()));
        assert_eq!(spreads(&bare, &nodes[0], &nodes, &pods), Ok(()));
    }

    #[test]
    fn anti_affinity_keeps_replicas_out_of_one_domain() {
        let nodes = [
            node("a", Some("z1")),
            node("b", Some("z1")),
            node("c", None),
        ];
        let pods = [on("a", pod("web", json!({})))];
        let by_host = pod("web", keeps_off(HOST));
        let violated = Err(Rejection::AntiAffinityViolated);
        assert_eq!(beside(&by_host, &nodes[0], &nodes, &pods), violated);
        assert_eq!(beside(&by_host, &nodes[1], &nodes, &pods), Ok(()));
        let by_zone = pod("web", keeps_off(ZONE));
        assert_eq!(beside(&by_zone, &nodes[1], &nodes, &pods), violated);
        assert_eq!(beside(&by_zone, &nodes[2], &nodes, &pods), Ok(()));
    }

    #[test]
    fn a_pod_that_stands_there_keeps_off_whom_it_said() {
        let nodes = [node("a", None), node("b", None)];
        let pods = [on("a", pod("loner", keeps_off(HOST)))];
        let web = pod("web", json!({}));
        assert_eq!(
            beside(&web, &nodes[0], &nodes, &pods),
            Err(Rejection::ExistingAntiAffinityViolated)
        );
        assert_eq!(beside(&web, &nodes[1], &nodes, &pods), Ok(()));
        let other = pod("other", json!({}));
        assert_eq!(beside(&other, &nodes[0], &nodes, &pods), Ok(()));
    }

    #[test]
    fn affinity_wants_a_match_in_the_domain() {
        let nodes = [node("a", None), node("b", None)];
        let pods = [on("a", pod("web", json!({})))];
        let cache = pod("cache", stays_by(HOST));
        assert_eq!(beside(&cache, &nodes[0], &nodes, &pods), Ok(()));
        let unmet = Err(Rejection::AffinityUnsatisfied);
        assert_eq!(beside(&cache, &nodes[1], &nodes, &pods), unmet);
        assert_eq!(beside(&cache, &nodes[0], &nodes, &[]), unmet);
    }

    #[test]
    fn the_first_of_a_group_that_stands_together_is_let_in() {
        let nodes = [node("a", None)];
        let first = pod("web", stays_by(HOST));
        assert_eq!(beside(&first, &nodes[0], &nodes, &[]), Ok(()));
        let by_zone = pod("web", stays_by(ZONE));
        assert_eq!(
            beside(&by_zone, &nodes[0], &nodes, &[]),
            Err(Rejection::AffinityUnsatisfied),
            "the node is in no zone"
        );
    }

    #[test]
    fn a_finished_pod_and_a_pod_of_another_namespace_do_not_count() {
        let nodes = [node("a", None)];
        let mut finished = on("a", pod("web", json!({})));
        finished["status"] = json!({ "phase": "Succeeded" });
        let mut elsewhere = on("a", pod("web", json!({})));
        elsewhere["metadata"]["namespace"] = json!("other");
        let loner = pod("web", keeps_off(HOST));
        let pods = [finished, elsewhere.clone()];
        assert_eq!(beside(&loner, &nodes[0], &nodes, &pods), Ok(()));

        let reaching = |reach: Value| {
            let mut term = json!({ "labelSelector": web(), "topologyKey": HOST });
            term.as_object_mut()
                .unwrap()
                .extend(reach.as_object().unwrap().clone());
            pod("web", required_term("podAntiAffinity", term))
        };
        let namespaces = [json!({ "metadata": { "name": "other", "labels": { "team": "blue" } } })];
        let blue = |team: &str| json!({ "matchLabels": { "team": team } });
        for (reach, met) in [
            (json!({ "namespaces": ["other"] }), true),
            (json!({ "namespaceSelector": {} }), true),
            (json!({ "namespaceSelector": blue("blue") }), true),
            (json!({ "namespaceSelector": blue("red") }), false),
        ] {
            let pod = reaching(reach.clone());
            let rules = Around::of(&nodes, [&elsewhere], &namespaces).rules(&pod);
            assert_eq!(rules.admit_beside(&nodes[0]).is_err(), met, "{reach}");
        }
    }

    #[test]
    fn a_rule_that_cannot_be_read_refuses_every_node() {
        let nodes = [node("a", None)];
        let odd = json!({ "matchExpressions": [{ "key": "app", "operator": "Near" }] });
        for spec in [
            required_term(
                "podAntiAffinity",
                json!({ "labelSelector": odd, "topologyKey": HOST }),
            ),
            required_term("podAffinity", json!({ "labelSelector": web() })),
            json!({ "topologySpreadConstraints": [{ "maxSkew": 0, "topologyKey": HOST }] }),
            json!({ "topologySpreadConstraints": [
                { "maxSkew": 1, "topologyKey": HOST, "whenUnsatisfiable": "Never" }
            ] }),
        ] {
            assert_eq!(
                beside(&pod("web", spec.clone()), &nodes[0], &nodes, &[]),
                Err(Rejection::UnreadableRule),
                "{spec}"
            );
        }
    }

    fn spread(when: &str, more: Value) -> Value {
        let mut row = json!({
            "maxSkew": 1, "topologyKey": ZONE,
            "whenUnsatisfiable": when, "labelSelector": web()
        });
        row.as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        json!({ "topologySpreadConstraints": [row] })
    }

    #[test]
    fn spread_keeps_the_domains_within_the_skew() {
        let nodes = [
            node("a", Some("z1")),
            node("b", Some("z2")),
            node("c", None),
        ];
        let pods = [on("a", pod("web", json!({})))];
        let hard = pod("web", spread("DoNotSchedule", json!({})));
        let exceeded = Err(Rejection::SpreadExceeded);
        assert_eq!(spreads(&hard, &nodes[0], &nodes, &pods), exceeded);
        assert_eq!(spreads(&hard, &nodes[1], &nodes, &pods), Ok(()));
        assert_eq!(
            spreads(&hard, &nodes[2], &nodes, &pods),
            Err(Rejection::SpreadUnlabelled)
        );
        let batch = [on("a", pod("batch", json!({})))];
        assert_eq!(spreads(&hard, &nodes[0], &nodes, &batch), Ok(()));
        let soft = pod("web", spread("ScheduleAnyway", json!({})));
        assert_eq!(spreads(&soft, &nodes[0], &nodes, &pods), Ok(()));
    }

    #[test]
    fn spread_counts_the_domains_the_pod_may_use() {
        let mut nodes = [node("a", Some("z1")), node("b", Some("z2"))];
        nodes[0]["metadata"]["labels"]["disk"] = json!("ssd");
        let pods = [on("a", pod("web", json!({})))];
        let mut picky = spread("DoNotSchedule", json!({}));
        picky["nodeSelector"] = json!({ "disk": "ssd" });
        assert_eq!(
            spreads(&pod("web", picky.clone()), &nodes[0], &nodes, &pods),
            Ok(()),
            "the empty zone is not one it could use"
        );
        picky["topologySpreadConstraints"][0]["nodeAffinityPolicy"] = json!("Ignore");
        assert_eq!(
            spreads(&pod("web", picky), &nodes[0], &nodes, &pods),
            Err(Rejection::SpreadExceeded)
        );
        let three = pod("web", spread("DoNotSchedule", json!({ "minDomains": 3 })));
        let both = [
            on("a", pod("web", json!({}))),
            on("b", pod("web", json!({}))),
        ];
        assert_eq!(
            spreads(&three, &nodes[0], &nodes, &both),
            Err(Rejection::SpreadExceeded),
            "too few zones reads as an empty one"
        );
    }
}
