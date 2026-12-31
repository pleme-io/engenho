//! What may reach each pod of this node and what each may reach, worked out
//! from the network policies of the system. Pure: objects go in, addresses and
//! ports come out, and [`crate::policy_walls`] puts them into the kernel.
//!
//! A pod nobody selects in a direction is open in it. One that is selected is
//! shut in it but for what the policies that select it allow, added together.
//! What cannot be read allows nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;

use engenho_cni::Cidr;
use serde_json::Value;

use crate::label_selector::{LabelSelector, labels_of};
use crate::network_policy::Direction;
use crate::network_policy_controller::effective_policy_types;

type Labels = BTreeMap<String, String>;

/// The annotation of a pod that starts only where its network is held.
const HELD: &str = "/metadata/annotations/kakoi.pleme.io~1network";

/// What a port is a port of.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Protocol {
    /// TCP, which a policy that names none means.
    Tcp,
    /// UDP.
    Udp,
    /// SCTP.
    Sctp,
}

impl Protocol {
    fn read(named: Option<&Value>) -> Option<Self> {
        match named.map(Value::as_str) {
            None | Some(Some("TCP")) => Some(Self::Tcp),
            Some(Some("UDP")) => Some(Self::Udp),
            Some(Some("SCTP")) => Some(Self::Sctp),
            Some(_) => None,
        }
    }

    /// Its name in a rule of the kernel.
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Udp => "udp",
            Self::Sctp => "sctp",
        }
    }
}

/// Ports next to each other, both ends in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Ports {
    /// What they are ports of.
    pub protocol: Protocol,
    /// The first.
    pub first: u16,
    /// The last.
    pub last: u16,
}

/// One way that is open.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Way {
    /// Who is at the other end; none is anybody.
    pub other: Option<Cidr>,
    /// Which ports; none is all of every protocol.
    pub ports: Option<Ports>,
}

/// The rules of one pod. A direction without any is open.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PodRules {
    /// What may arrive.
    pub arriving: Option<BTreeSet<Way>>,
    /// What may leave.
    pub leaving: Option<BTreeSet<Way>>,
    /// The one namespace whose names it may learn; none is all of them.
    pub names: Option<String>,
}

/// The annotation by which a namespace says which names its pods may learn.
/// Its one value is `own`: those of their own namespace.
pub const NAMES_ANNOTATION: &str = "engenho.io/names";

/// The annotation by which a namespace is airgapped: `closed` or `off`. Its
/// pods reach each other and who answers names, whatever a policy allows them,
/// and learn no name but their own.
pub const AIRGAP_ANNOTATION: &str = "engenho.io/airgap";

/// What `namespace` says of its airgap.
#[must_use]
pub fn airgap_of(namespace: &Value) -> Option<&str> {
    namespace["metadata"]["annotations"][AIRGAP_ANNOTATION].as_str()
}

/// Whether what a namespace says of its airgap closes it. A word that is not
/// known does: it asked for something.
#[must_use]
pub fn closes(said: &str) -> bool {
    said != "off"
}

impl PodRules {
    /// Whether the pod may send to anything that is neither in `ours`, the
    /// ranges of the system, nor on its own machine.
    #[must_use]
    pub fn leads_out(&self, ours: &[Cidr]) -> bool {
        const ITS_MACHINE: [Cidr; 2] = [
            Cidr {
                network: Ipv4Addr::new(169, 254, 0, 0),
                prefix: 16,
            },
            Cidr {
                network: Ipv4Addr::new(127, 0, 0, 0),
                prefix: 8,
            },
        ];
        let inside = |block: Cidr| {
            ours.iter()
                .chain(&ITS_MACHINE)
                .any(|range| range.prefix <= block.prefix && range.contains(block.network))
        };
        self.leaving
            .as_ref()
            .is_none_or(|ways| ways.iter().any(|way| !way.other.is_some_and(inside)))
    }
}

/// The rules of every pod of a node, by its address.
pub type NodeRules = BTreeMap<Ipv4Addr, PodRules>;

/// Which pods the rules of one node are about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scope<'a> {
    /// The node.
    pub node: &'a str,
    /// What the addresses of pods are cut from. A pod found anywhere else has
    /// no address of its own, and a rule for it would be about its machine.
    pub range: Cidr,
    /// A pod no policy selects is shut too.
    pub every: bool,
    /// Where the names of the system are answered, which no pod does. A policy
    /// finds it as it finds the pods that do so elsewhere: `k8s-app: kube-dns`
    /// in `kube-system`.
    pub names: Option<Ipv4Addr>,
}

fn who_answers_names() -> Value {
    serde_json::json!({
        "metadata": {"namespace": "kube-system", "labels": {"k8s-app": "kube-dns"}},
        "spec": {"containers": [{"ports": [
            {"name": "dns", "containerPort": 53, "protocol": "UDP"},
            {"name": "dns-tcp", "containerPort": 53, "protocol": "TCP"}
        ]}]}
    })
}

/// The objects the rules come from.
#[derive(Clone, Debug, Default)]
pub struct Objects {
    /// Every pod of the system.
    pub pods: Vec<Value>,
    /// Every namespace.
    pub namespaces: Vec<Value>,
    /// Every `NetworkPolicy`.
    pub policies: Vec<Value>,
}

struct Pod<'a> {
    object: &'a Value,
    namespace: &'a str,
    labels: Labels,
    address: Ipv4Addr,
}

impl<'a> Pod<'a> {
    /// `None` for one that no rule can be about: it has the network of its
    /// machine, no address yet, or an address that is another's by now.
    fn read(object: &'a Value, range: Cidr, told: &BTreeMap<String, Ipv4Addr>) -> Option<Self> {
        let text = |at: &str| object.pointer(at).and_then(Value::as_str);
        let ended = matches!(text("/status/phase"), Some("Succeeded" | "Failed"));
        let of_its_machine = object.pointer("/spec/hostNetwork") == Some(&Value::Bool(true));
        if ended || of_its_machine {
            return None;
        }
        let address = text("/metadata/uid")
            .and_then(|uid| told.get(uid).copied())
            .or_else(|| text("/status/podIP")?.parse().ok())
            .filter(|address| range.contains(*address))?;
        Some(Self {
            object,
            namespace: namespace_of(object),
            labels: labels_of(object),
            address,
        })
    }

    fn is_on(&self, node: &str) -> bool {
        self.object
            .pointer("/spec/nodeName")
            .and_then(Value::as_str)
            == Some(node)
    }

    fn asks_to_be_held(&self) -> bool {
        self.object.pointer(HELD).is_some()
    }

    /// The number of the port `name` of one of its containers.
    fn port(&self, name: &str, protocol: Protocol) -> Option<u16> {
        ["/spec/containers", "/spec/initContainers"]
            .iter()
            .filter_map(|at| self.object.pointer(at)?.as_array())
            .flatten()
            .filter_map(|container| container.get("ports")?.as_array())
            .flatten()
            .find(|port| {
                port.get("name").and_then(Value::as_str) == Some(name)
                    && Protocol::read(port.get("protocol")) == Some(protocol)
            })
            .and_then(|port| u16::try_from(port.get("containerPort")?.as_u64()?).ok())
    }
}

fn namespace_of(object: &Value) -> &str {
    object
        .pointer("/metadata/namespace")
        .and_then(Value::as_str)
        .unwrap_or("default")
}

/// `block` without `except`, as the fewest blocks.
#[must_use]
pub fn without(block: Cidr, except: &[Cidr]) -> Vec<Cidr> {
    if except
        .iter()
        .any(|out| out.prefix <= block.prefix && out.touches(block))
    {
        return Vec::new();
    }
    if !except.iter().any(|out| out.touches(block)) {
        return vec![block];
    }
    let half = block.prefix + 1;
    [0, 1]
        .into_iter()
        .flat_map(|n| without(block.nth(half, n), except))
        .collect()
}

/// Who one entry of `from` or `to` means.
enum Others<'a> {
    Anybody,
    Blocks(Vec<Cidr>),
    Pods(Vec<&'a Pod<'a>>),
}

impl<'a> Others<'a> {
    fn read(
        entry: &Value,
        own_namespace: &str,
        pods: &'a [Pod<'a>],
        namespaces: &BTreeMap<&str, Labels>,
    ) -> Self {
        if let Some(block) = entry.get("ipBlock") {
            return Self::Blocks(blocks_of(block).unwrap_or_default());
        }
        let read = |field: &str| entry.get(field).map(LabelSelector::read);
        let (of_pods, of_namespaces) = (read("podSelector"), read("namespaceSelector"));
        if of_pods.is_none() && of_namespaces.is_none() {
            return Self::Blocks(Vec::new());
        }
        Self::Pods(
            pods.iter()
                .filter(|pod| match &of_namespaces {
                    Some(selector) => namespaces
                        .get(pod.namespace)
                        .is_some_and(|labels| selector.matches(labels)),
                    None => pod.namespace == own_namespace,
                })
                .filter(|pod| {
                    of_pods
                        .as_ref()
                        .is_none_or(|selector| selector.matches(&pod.labels))
                })
                .collect(),
        )
    }

    fn blocks(&self) -> Vec<Option<Cidr>> {
        match self {
            Self::Anybody => vec![None],
            Self::Blocks(blocks) => blocks.iter().copied().map(Some).collect(),
            Self::Pods(pods) => pods.iter().map(|pod| Some(only(pod.address))).collect(),
        }
    }

    /// Those of `pods` that are among them, for a port that has a name: only
    /// a pod says what number it is.
    fn pods(&self, pods: &'a [Pod<'a>]) -> Vec<&'a Pod<'a>> {
        match self {
            Self::Anybody => pods.iter().collect(),
            Self::Blocks(blocks) => pods
                .iter()
                .filter(|pod| blocks.iter().any(|block| block.contains(pod.address)))
                .collect(),
            Self::Pods(some) => some.clone(),
        }
    }
}

/// One that cannot be read whole allows nothing: a part of what it leaves out
/// could be what was to stay shut.
fn blocks_of(block: &Value) -> Option<Vec<Cidr>> {
    let whole = Cidr::parse(block.get("cidr")?.as_str()?).ok()?;
    let except: Option<Vec<Cidr>> = match block.get("except") {
        None | Some(Value::Null) => Some(Vec::new()),
        Some(said) => said
            .as_array()?
            .iter()
            .map(|one| Cidr::parse(one.as_str()?).ok())
            .collect(),
    };
    Some(without(whole, &except?))
}

const fn only(address: Ipv4Addr) -> Cidr {
    Cidr {
        network: address,
        prefix: 32,
    }
}

fn list<'v>(rule: &'v Value, field: &str) -> &'v [Value] {
    rule.get(field)
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

/// The ways one rule opens for `own`.
fn opened<'a>(
    rule: &Value,
    direction: Direction,
    own: &Pod<'_>,
    policy_namespace: &str,
    pods: &'a [Pod<'a>],
    namespaces: &BTreeMap<&str, Labels>,
) -> BTreeSet<Way> {
    let entries = list(
        rule,
        match direction {
            Direction::Ingress => "from",
            Direction::Egress => "to",
        },
    );
    let others: Vec<Others<'a>> = if entries.is_empty() {
        vec![Others::Anybody]
    } else {
        entries
            .iter()
            .map(|entry| Others::read(entry, policy_namespace, pods, namespaces))
            .collect()
    };
    let ports = list(rule, "ports");
    let mut open = BTreeSet::new();
    for other in &others {
        let all = |ports: Option<Ports>| {
            other
                .blocks()
                .into_iter()
                .map(move |other| Way { other, ports })
        };
        if ports.is_empty() {
            open.extend(all(None));
        }
        for port in ports {
            let Some(protocol) = Protocol::read(port.get("protocol")) else {
                continue;
            };
            let some = |first, last| {
                Some(Ports {
                    protocol,
                    first,
                    last,
                })
            };
            match port.get("port") {
                None | Some(Value::Null) => open.extend(all(some(0, u16::MAX))),
                Some(Value::String(name)) => match direction {
                    Direction::Ingress => {
                        if let Some(number) = own.port(name, protocol) {
                            open.extend(all(some(number, number)));
                        }
                    }
                    Direction::Egress => {
                        open.extend(other.pods(pods).into_iter().filter_map(|pod| {
                            let number = pod.port(name, protocol)?;
                            Some(Way {
                                other: Some(only(pod.address)),
                                ports: some(number, number),
                            })
                        }));
                    }
                },
                Some(number) => {
                    let read = |said: &Value| u16::try_from(said.as_u64()?).ok();
                    let Some(first) = read(number) else { continue };
                    let last = match port.get("endPort") {
                        None | Some(Value::Null) => Some(first),
                        Some(said) => read(said).filter(|last| *last >= first),
                    };
                    if let Some(last) = last {
                        open.extend(all(some(first, last)));
                    }
                }
            }
        }
    }
    open
}

/// Of `ways`, what leads to one of `inside`.
fn only_to(inside: &[Ipv4Addr], ways: &BTreeSet<Way>) -> BTreeSet<Way> {
    ways.iter()
        .flat_map(|way| {
            inside
                .iter()
                .filter(|address| way.other.is_none_or(|block| block.contains(**address)))
                .map(|address| Way {
                    other: Some(only(*address)),
                    ports: way.ports,
                })
        })
        .collect()
}

/// The rules of every pod on the node of `scope`. `told` has the addresses of
/// pods that do not show theirs yet, by uid. A pod that asked for its network
/// to be enforced is shut even where no policy selects it.
#[must_use]
pub fn rules_of(
    objects: &Objects,
    scope: Scope<'_>,
    told: &BTreeMap<String, Ipv4Addr>,
) -> NodeRules {
    let answers = who_answers_names();
    let pods: Vec<Pod<'_>> = objects
        .pods
        .iter()
        .filter_map(|pod| Pod::read(pod, scope.range, told))
        .chain(scope.names.map(|address| Pod {
            object: &answers,
            namespace: namespace_of(&answers),
            labels: labels_of(&answers),
            address,
        }))
        .collect();
    let namespaces: BTreeMap<&str, Labels> = objects
        .namespaces
        .iter()
        .filter_map(|one| {
            let name = one.pointer("/metadata/name")?.as_str()?;
            Some((name, labels_of(one)))
        })
        .collect();
    let those = |says: &dyn Fn(&Value) -> bool| -> BTreeSet<&str> {
        objects
            .namespaces
            .iter()
            .filter(|one| says(one))
            .filter_map(|one| one.pointer("/metadata/name")?.as_str())
            .collect()
    };
    let airgapped = those(&|one| airgap_of(one).is_some_and(closes));
    let keep_to_their_own = those(&|one| {
        one["metadata"]["annotations"][NAMES_ANNOTATION] == "own"
            || airgap_of(one).is_some_and(closes)
    });
    let policies: Vec<(&str, &Value, LabelSelector)> = objects
        .policies
        .iter()
        .filter_map(|policy| {
            let spec = policy.get("spec").filter(|spec| spec.is_object())?;
            let selector = LabelSelector::read(spec.get("podSelector").unwrap_or(&Value::Null));
            Some((namespace_of(policy), spec, selector))
        })
        .collect();
    let of = |pod: &Pod<'_>, direction: Direction| {
        let airgapped = airgapped.contains(pod.namespace);
        let mut open = (scope.every || airgapped || pod.asks_to_be_held()).then(BTreeSet::new);
        for (namespace, spec, selector) in &policies {
            let (ingress, egress) = effective_policy_types(spec);
            let (says, field) = match direction {
                Direction::Ingress => (ingress, "ingress"),
                Direction::Egress => (egress, "egress"),
            };
            if !says || *namespace != pod.namespace || !selector.matches(&pod.labels) {
                continue;
            }
            let open = open.get_or_insert_default();
            for rule in list(spec, field) {
                open.extend(opened(rule, direction, pod, namespace, &pods, &namespaces));
            }
        }
        if !airgapped {
            return open;
        }
        let inside: Vec<Ipv4Addr> = pods
            .iter()
            .filter(|other| other.namespace == pod.namespace)
            .map(|other| other.address)
            .chain(scope.names)
            .collect();
        open.map(|ways| only_to(&inside, &ways))
    };
    pods.iter()
        .filter(|pod| pod.is_on(scope.node))
        .map(|pod| {
            let rules = PodRules {
                arriving: of(pod, Direction::Ingress),
                leaving: of(pod, Direction::Egress),
                names: keep_to_their_own
                    .contains(pod.namespace)
                    .then(|| pod.namespace.to_owned()),
            };
            (pod.address, rules)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cidr(text: &str) -> Cidr {
        Cidr::parse(text).expect("a block")
    }

    fn here(every: bool) -> Scope<'static> {
        Scope {
            node: "here",
            range: cidr("10.0.0.0/24"),
            every,
            names: None,
        }
    }

    fn pod(namespace: &str, name: &str, last: u8) -> Value {
        json!({
            "metadata": {"namespace": namespace, "name": name, "uid": name, "labels": {"app": name}},
            "spec": {"nodeName": "here", "containers": [
                {"ports": [{"name": "web", "containerPort": 8000 + u16::from(last)}]}
            ]},
            "status": {"phase": "Running", "podIP": Ipv4Addr::new(10, 0, 0, last).to_string()}
        })
    }

    fn objects(spec: Value) -> Objects {
        Objects {
            pods: vec![pod("a", "own", 1), pod("a", "near", 2), pod("b", "far", 3)],
            namespaces: ["a", "b"]
                .map(|name| json!({"metadata": {"name": name, "labels": {"ns": name}}}))
                .to_vec(),
            policies: vec![json!({"metadata": {"namespace": "a", "name": "p"}, "spec": spec})],
        }
    }

    fn own(spec: Value) -> PodRules {
        let rules = rules_of(&objects(spec), here(false), &BTreeMap::new());
        rules[&Ipv4Addr::new(10, 0, 0, 1)].clone()
    }

    fn arriving(from: Value) -> Vec<Option<Cidr>> {
        let spec = json!({
            "podSelector": {"matchLabels": {"app": "own"}}, "ingress": [{"from": from}]
        });
        let ways = own(spec).arriving.expect("shut");
        ways.into_iter().map(|way| way.other).collect()
    }

    fn at(last: u8) -> Option<Cidr> {
        Some(only(Ipv4Addr::new(10, 0, 0, last)))
    }

    #[test]
    fn a_pod_is_shut_only_in_a_direction_it_is_selected_in() {
        let mine = json!({"matchLabels": {"app": "own"}});
        let shut = Some(BTreeSet::new());
        let arriving = own(json!({"podSelector": mine}));
        assert_eq!((&arriving.arriving, &arriving.leaving), (&shut, &None));
        let leaving = own(json!({"podSelector": mine, "policyTypes": ["Egress"]}));
        assert_eq!((&leaving.arriving, &leaving.leaving), (&None, &shut));
        let other = own(json!({"podSelector": {"matchLabels": {"app": "near"}}}));
        assert_eq!(other, PodRules::default());
        let all = rules_of(
            &objects(json!({"podSelector": {}})),
            here(false),
            &BTreeMap::new(),
        );
        assert_eq!(all[&Ipv4Addr::new(10, 0, 0, 2)].arriving, shut);
        assert_eq!(
            all[&Ipv4Addr::new(10, 0, 0, 3)].arriving,
            None,
            "a policy holds the pods of its own namespace"
        );
    }

    #[test]
    fn an_expression_selects_as_a_label_does() {
        let not_near = json!({"matchExpressions": [
            {"key": "app", "operator": "NotIn", "values": ["near"]}
        ]});
        let rules = rules_of(
            &objects(json!({"podSelector": not_near})),
            here(false),
            &BTreeMap::new(),
        );
        assert!(rules[&Ipv4Addr::new(10, 0, 0, 1)].arriving.is_some());
        assert!(rules[&Ipv4Addr::new(10, 0, 0, 2)].arriving.is_none());
    }

    #[test]
    fn a_pod_selector_means_this_namespace_and_both_together_mean_both() {
        assert_eq!(arriving(json!([])), [None], "an empty list is anybody");
        assert_eq!(arriving(json!([{"podSelector": {}}])), [at(1), at(2)]);
        let b = json!({"matchLabels": {"ns": "b"}});
        assert_eq!(arriving(json!([{"namespaceSelector": b}])), [at(3)]);
        let both = |app: &str| json!([{"namespaceSelector": b, "podSelector": {"matchLabels": {"app": app}}}]);
        assert_eq!(arriving(both("far")), [at(3)]);
        assert_eq!(arriving(both("near")), []);
        assert_eq!(arriving(json!([{"somethingNew": {}}])), []);
    }

    #[test]
    fn a_block_leaves_out_what_it_excepts() {
        assert_eq!(
            without(cidr("10.0.0.0/30"), &[cidr("10.0.0.1/32")]),
            [cidr("10.0.0.0/32"), cidr("10.0.0.2/31")]
        );
        assert_eq!(without(cidr("0.0.0.0/0"), &[cidr("10.0.0.0/8")]).len(), 8);
        assert_eq!(without(cidr("10.0.0.0/8"), &[cidr("0.0.0.0/0")]), []);
        let unreadable = json!([{"ipBlock": {"cidr": "10.0.0.0/8", "except": ["x"]}}]);
        assert_eq!(arriving(unreadable), []);
    }

    #[test]
    fn a_named_port_is_the_number_the_receiving_pod_gives_it() {
        let numbers = |ways: Option<BTreeSet<Way>>| -> Vec<(Option<Cidr>, u16, u16)> {
            ways.expect("shut")
                .into_iter()
                .filter_map(|way| way.ports.map(|ports| (way.other, ports.first, ports.last)))
                .collect()
        };
        let mine = json!({"matchLabels": {"app": "own"}});
        let web = json!([{"port": "web"}]);
        let arrives = own(json!({"podSelector": mine, "ingress": [{"ports": web}]}));
        assert_eq!(numbers(arrives.arriving), [(None, 8001, 8001)]);
        let leaves = own(json!({
            "podSelector": mine, "policyTypes": ["Egress"],
            "egress": [{"to": [{"podSelector": {"matchLabels": {"app": "near"}}}], "ports": web}]
        }));
        assert_eq!(numbers(leaves.leaving), [(at(2), 8002, 8002)]);
        let ranged = own(json!({"podSelector": mine, "ingress": [{"ports": [
            {"port": 80, "endPort": 90}, {"port": 9, "endPort": 8}, {"port": "none"},
            {"port": 7, "protocol": "ICMP"}
        ]}]}));
        assert_eq!(numbers(ranged.arriving), [(None, 80, 90)]);
    }

    #[test]
    fn a_pod_is_held_that_nobody_selected_when_all_are_or_it_asked() {
        let nobody = json!({"podSelector": {"matchLabels": {"app": "nobody"}}});
        let shut = PodRules {
            arriving: Some(BTreeSet::new()),
            leaving: Some(BTreeSet::new()),
            names: None,
        };
        let mut objects = objects(nobody);
        let first = Ipv4Addr::new(10, 0, 0, 1);
        let all = rules_of(&objects, here(true), &BTreeMap::new());
        assert!(all.values().all(|rules| *rules == shut));
        objects.pods[0]["metadata"]["annotations"] = json!({"kakoi.pleme.io/network": "enforce"});
        let one = rules_of(&objects, here(false), &BTreeMap::new());
        assert_eq!(one[&first], shut);
        assert_eq!(one[&Ipv4Addr::new(10, 0, 0, 2)], PodRules::default());
    }

    #[test]
    fn a_policy_finds_who_answers_names_as_it_does_elsewhere() {
        let dns = Ipv4Addr::new(169, 254, 20, 10);
        let mut objects = objects(json!({
            "podSelector": {}, "policyTypes": ["Egress"],
            "egress": [{
                "to": [{
                    "namespaceSelector": {"matchLabels": {"ns": "kube-system"}},
                    "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}}
                }],
                "ports": [{"port": "dns", "protocol": "UDP"}, {"port": 53}]
            }]
        }));
        objects
            .namespaces
            .push(json!({"metadata": {"name": "kube-system", "labels": {"ns": "kube-system"}}}));
        let scope = Scope {
            names: Some(dns),
            ..here(false)
        };
        let rules = rules_of(&objects, scope, &BTreeMap::new());
        assert!(!rules.contains_key(&dns), "no rule is about it");
        let way = |protocol| Way {
            other: Some(only(dns)),
            ports: Some(Ports {
                protocol,
                first: 53,
                last: 53,
            }),
        };
        assert_eq!(
            rules[&Ipv4Addr::new(10, 0, 0, 1)].leaving,
            Some(BTreeSet::from([way(Protocol::Tcp), way(Protocol::Udp)]))
        );
    }

    #[test]
    fn a_namespace_says_which_names_its_pods_may_learn() {
        let mut objects = objects(json!({"podSelector": {}}));
        for (said, wanted) in [("own", Some("a".to_owned())), ("all", None)] {
            objects.namespaces[0]["metadata"]["annotations"] = json!({NAMES_ANNOTATION: said});
            let rules = rules_of(&objects, here(false), &BTreeMap::new());
            assert_eq!(rules[&Ipv4Addr::new(10, 0, 0, 1)].names, wanted, "{said}");
            assert_eq!(rules[&Ipv4Addr::new(10, 0, 0, 3)].names, None, "{said}");
        }
    }

    #[test]
    fn a_policy_of_an_airgapped_namespace_opens_nothing_beyond_it() {
        let dns = Ipv4Addr::new(169, 254, 20, 10);
        let scope = Scope {
            names: Some(dns),
            ..here(false)
        };
        let any = json!({
            "podSelector": {}, "policyTypes": ["Ingress", "Egress"],
            "ingress": [{}], "egress": [{}, {"to": [{"ipBlock": {"cidr": "0.0.0.0/0"}}]}]
        });
        let nobody = json!({"podSelector": {"matchLabels": {"app": "nobody"}}});
        let first = Ipv4Addr::new(10, 0, 0, 1);
        let far = Ipv4Addr::new(10, 0, 0, 3);
        let inside: BTreeSet<Way> = [at(1), at(2), Some(only(dns))]
            .into_iter()
            .map(|other| Way { other, ports: None })
            .collect();
        for (spec, wanted) in [(any, inside), (nobody, BTreeSet::new())] {
            let mut objects = objects(spec);
            for said in ["closed", "of a word nobody knows"] {
                objects.namespaces[0]["metadata"]["annotations"] = json!({AIRGAP_ANNOTATION: said});
                let rules = rules_of(&objects, scope, &BTreeMap::new());
                let shut = PodRules {
                    arriving: Some(wanted.clone()),
                    leaving: Some(wanted.clone()),
                    names: Some("a".to_owned()),
                };
                assert_eq!(rules[&first], shut, "{said}");
                assert_eq!(rules[&far], PodRules::default(), "{said}");
            }
            objects.namespaces[0]["metadata"]["annotations"] = json!({AIRGAP_ANNOTATION: "off"});
            let open = rules_of(&objects, scope, &BTreeMap::new());
            assert_eq!(open[&first].names, None);
            assert_ne!(open[&first].leaving, Some(wanted));
        }
    }

    #[test]
    fn a_way_out_leaves_the_system() {
        let ours = [cidr("10.0.0.0/16"), cidr("10.96.0.0/12")];
        let to = |egress: Value| {
            let all = json!({"podSelector": {}, "policyTypes": ["Egress"], "egress": egress});
            own(all).leads_out(&ours)
        };
        assert!(PodRules::default().leads_out(&ours), "nothing holds it");
        assert!(!to(json!([])));
        assert!(!to(json!([{"to": [{"podSelector": {}}]}])));
        for block in ["169.254.20.10/32", "10.96.0.10/32", "10.0.0.0/16"] {
            assert!(
                !to(json!([{"to": [{"ipBlock": {"cidr": block}}]}])),
                "{block}"
            );
        }
        for block in ["10.0.0.0/8", "192.168.1.0/24", "0.0.0.0/0"] {
            assert!(
                to(json!([{"to": [{"ipBlock": {"cidr": block}}]}])),
                "{block}"
            );
        }
        assert!(to(json!([{"ports": [{"port": 53, "protocol": "UDP"}]}])));
    }

    #[test]
    fn no_rule_is_about_an_address_that_is_not_the_pods() {
        let mut objects = objects(json!({"podSelector": {}}));
        objects.pods[0]["status"] = json!({"phase": "Pending"});
        objects.pods[1]["status"]["phase"] = json!("Succeeded");
        objects.pods[2]["spec"]["hostNetwork"] = json!(true);
        assert_eq!(rules_of(&objects, here(true), &BTreeMap::new()).len(), 0);
        let told = BTreeMap::from([("own".to_owned(), Ipv4Addr::new(10, 0, 0, 9))]);
        let rules = rules_of(&objects, here(false), &told);
        assert!(rules[&Ipv4Addr::new(10, 0, 0, 9)].arriving.is_some());
        let elsewhere = Scope {
            node: "elsewhere",
            ..here(true)
        };
        assert_eq!(rules_of(&objects, elsewhere, &told).len(), 0);
        objects.pods[0]["status"] = json!({"phase": "Running", "podIP": "192.168.1.5"});
        assert_eq!(
            rules_of(&objects, here(true), &BTreeMap::new()).len(),
            0,
            "a rule about the address of the machine would cut the machine off"
        );
    }
}
