//! What a `NetworkPolicy` lets through, held by the packet filter of the
//! machine a pod runs on.
//!
//! A pod some policy selects is closed in the directions the policy names, and
//! open to what the policies that select it list. What goes from one pod to
//! another must be let out by the one and let in by the other. The machine a
//! pod runs on always reaches it: a probe comes from there.
//!
//! A pod that shares its machine's address cannot be told from the machine,
//! so no policy holds it, as upstream's network plugins have it.

use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;
use std::process::Stdio;

use async_trait::async_trait;
use engenho_cni::Cidr;
use engenho_types::egress::IptablesScript;
use serde_json::Value;
use tokio::io::AsyncWriteExt;

use crate::label_selector::{LabelSelector, labels_of};
use crate::network_policy_controller::effective_policy_types;

type Labels = BTreeMap<String, String>;

/// A pod as the rules see it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PodAt {
    /// Its namespace.
    pub namespace: String,
    /// Its labels.
    pub labels: Labels,
    /// Its address.
    pub ip: Ipv4Addr,
    /// It has the address of its machine.
    pub shares: bool,
    /// Its named ports: name, protocol in small letters, number.
    pub ports: Vec<(String, String, u16)>,
    /// The machine it runs on.
    pub node: String,
}

impl PodAt {
    /// A pod that runs and has an address; `None` for any other.
    #[must_use]
    pub fn read(pod: &Value) -> Option<Self> {
        let text = |at: &str| pod.pointer(at).and_then(Value::as_str);
        if matches!(text("/status/phase"), Some("Succeeded" | "Failed")) {
            return None;
        }
        let ip = text("/status/podIP")?.parse().ok()?;
        let containers = pod.pointer("/spec/containers").and_then(Value::as_array);
        let ports = containers
            .into_iter()
            .flatten()
            .filter_map(|c| c.get("ports")?.as_array())
            .flatten()
            .filter_map(|p| {
                Some((
                    p.get("name")?.as_str()?.to_string(),
                    protocol_of(p),
                    u16::try_from(p.get("containerPort")?.as_u64()?).ok()?,
                ))
            })
            .collect();
        Some(Self {
            namespace: text("/metadata/namespace")?.to_string(),
            labels: labels_of(pod),
            shares: pod.pointer("/spec/hostNetwork") == Some(&Value::Bool(true))
                || text("/status/hostIP") == text("/status/podIP"),
            ip,
            ports,
            node: text("/spec/nodeName").unwrap_or_default().to_string(),
        })
    }
}

fn protocol_of(port: &Value) -> String {
    port.get("protocol")
        .and_then(Value::as_str)
        .unwrap_or("TCP")
        .to_ascii_lowercase()
}

/// What is let through: from or to `peer`, on `ports` of one protocol.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Way {
    /// `None` is everybody.
    pub peer: Option<Cidr>,
    /// `None` is every protocol; no ports is every port of it.
    pub port: Option<(String, Option<(u16, u16)>)>,
}

/// What is let through to a pod and from it. `None` is a direction no policy
/// closes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Closed {
    /// What may come in.
    pub ingress: Option<BTreeSet<Way>>,
    /// What may go out.
    pub egress: Option<BTreeSet<Way>>,
}

/// The addresses of `all` that are not in `out`.
fn without(all: Cidr, out: Cidr) -> Vec<Cidr> {
    let bits = |c: Cidr| u32::from(c.network);
    let within = |inner: Cidr, outer: Cidr| {
        inner.prefix >= outer.prefix
            && (outer.prefix == 0 || (bits(inner) ^ bits(outer)) >> (32 - outer.prefix) == 0)
    };
    if within(all, out) {
        return Vec::new();
    }
    if !within(out, all) {
        return vec![all];
    }
    let prefix = all.prefix + 1;
    let upper = Ipv4Addr::from(bits(all) | (1 << (32 - prefix)));
    [all.network, upper]
        .into_iter()
        .flat_map(|network| without(Cidr { network, prefix }, out))
        .collect()
}

/// A peer of a rule: whole addresses, or pods that are known.
enum Peer<'a> {
    Range(Option<Cidr>),
    Pod(&'a PodAt),
}

fn peers<'a>(
    entry: &Value,
    own: &str,
    pods: &'a [PodAt],
    namespaces: &BTreeMap<String, Labels>,
) -> Vec<Peer<'a>> {
    let cidr = |v: &Value| v.as_str().and_then(|c| Cidr::parse(c).ok());
    if let Some(block) = entry.get("ipBlock") {
        let Some(all) = block.get("cidr").and_then(cidr) else {
            return Vec::new();
        };
        let except = block.get("except").and_then(Value::as_array);
        let mut left = vec![all];
        for out in except.into_iter().flatten().filter_map(cidr) {
            left = left.into_iter().flat_map(|c| without(c, out)).collect();
        }
        return left.into_iter().map(|c| Peer::Range(Some(c))).collect();
    }
    let selector = |field: &str| entry.get(field).filter(|v| !v.is_null());
    let (of_pods, of_spaces) = (selector("podSelector"), selector("namespaceSelector"));
    if of_pods.is_none() && of_spaces.is_none() {
        return Vec::new();
    }
    let of_pods = of_pods.map(LabelSelector::read);
    let of_spaces = of_spaces.map(LabelSelector::read);
    let none = Labels::new();
    pods.iter()
        .filter(|pod| match &of_spaces {
            Some(s) => s.matches(namespaces.get(&pod.namespace).unwrap_or(&none)),
            None => pod.namespace == own,
        })
        .filter(|pod| of_pods.as_ref().is_none_or(|s| s.matches(&pod.labels)))
        .map(Peer::Pod)
        .collect()
}

fn numbered(port: &Value, at: &[(String, String, u16)]) -> Option<Option<(u16, u16)>> {
    let small = |v: &Value| u16::try_from(v.as_u64()?).ok();
    match port.get("port") {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(name)) => {
            let protocol = protocol_of(port);
            let found = at.iter().find(|(n, p, _)| n == name && *p == protocol)?;
            Some(Some((found.2, found.2)))
        }
        Some(number) => {
            let first = small(number)?;
            let last = port.get("endPort").and_then(small).unwrap_or(first);
            Some(Some((first, last)))
        }
    }
}

fn ways(rule: &Value, peer: &Peer<'_>, into: Option<&PodAt>) -> Vec<Way> {
    let address = match peer {
        Peer::Range(range) => *range,
        Peer::Pod(pod) => Some(Cidr {
            network: pod.ip,
            prefix: 32,
        }),
    };
    let named = match (into, peer) {
        (Some(pod), _) => pod.ports.as_slice(),
        (None, Peer::Pod(pod)) => pod.ports.as_slice(),
        (None, Peer::Range(_)) => &[],
    };
    match rule.get("ports").and_then(Value::as_array) {
        None => vec![Way {
            peer: address,
            port: None,
        }],
        Some(ports) if ports.is_empty() => vec![Way {
            peer: address,
            port: None,
        }],
        Some(ports) => ports
            .iter()
            .filter_map(|port| {
                Some(Way {
                    peer: address,
                    port: Some((protocol_of(port), numbered(port, named)?)),
                })
            })
            .collect(),
    }
}

/// Whether `policy` selects `pod`.
#[must_use]
pub fn selects(policy: &Value, pod: &PodAt) -> bool {
    policy
        .pointer("/metadata/namespace")
        .and_then(Value::as_str)
        == Some(&pod.namespace)
        && policy.get("spec").is_some_and(|spec| {
            spec.is_object()
                && LabelSelector::read(spec.get("podSelector").unwrap_or(&Value::Null))
                    .matches(&pod.labels)
        })
}

/// What each pod of `node` that a policy selects is closed to.
#[must_use]
pub fn closed(
    policies: &[&Value],
    pods: &[PodAt],
    namespaces: &BTreeMap<String, Labels>,
    node: &str,
) -> BTreeMap<Ipv4Addr, Closed> {
    let mut all = BTreeMap::new();
    for pod in pods.iter().filter(|p| p.node == node && !p.shares) {
        let mut made = Closed::default();
        for policy in policies.iter().filter(|policy| selects(policy, pod)) {
            let spec = &policy["spec"];
            let (ingress, egress) = effective_policy_types(spec);
            for (closes, field, side, held, into) in [
                (ingress, "ingress", "from", &mut made.ingress, Some(pod)),
                (egress, "egress", "to", &mut made.egress, None),
            ] {
                if !closes {
                    continue;
                }
                let held = held.get_or_insert_default();
                for rule in spec
                    .get(field)
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let listed = rule.get(side).and_then(Value::as_array);
                    let among = match listed.map(Vec::as_slice) {
                        None | Some([]) => vec![Peer::Range(None)],
                        Some(entries) => entries
                            .iter()
                            .flat_map(|e| peers(e, &pod.namespace, pods, namespaces))
                            .collect(),
                    };
                    held.extend(among.iter().flat_map(|peer| ways(rule, peer, into)));
                }
            }
        }
        if made != Closed::default() {
            all.insert(pod.ip, made);
        }
    }
    all
}

/// The chain every packet from or to a pod is put to.
pub const ROOT: &str = "ENGENHO-NETPOL";
const OF_A_POD: &str = "ENGENHO-NP";

fn chain_of(ip: Ipv4Addr, side: char) -> String {
    let [a, b, c, d] = ip.octets();
    let address: String = [a, b, c, d]
        .iter()
        .flat_map(|o| [o >> 4, o & 15])
        .filter_map(|n| char::from_digit(u32::from(n), 16))
        .collect();
    [OF_A_POD, &side.to_string(), "-", &address.to_uppercase()].concat()
}

fn chains(wanted: &BTreeMap<Ipv4Addr, Closed>) -> BTreeSet<String> {
    let mut all = BTreeSet::new();
    for (ip, closed) in wanted {
        all.extend(closed.egress.as_ref().map(|_| chain_of(*ip, 'E')));
        all.extend(closed.ingress.as_ref().map(|_| chain_of(*ip, 'I')));
    }
    all
}

/// The filter table that holds `wanted`, taking away the chains of `there`
/// that nobody wants.
#[must_use]
pub fn render(wanted: &BTreeMap<Ipv4Addr, Closed>, there: &BTreeSet<String>) -> String {
    let mut script = IptablesScript::new();
    script.table("filter").chain(ROOT);
    let kept = chains(wanted);
    let mut filled = Vec::new();
    for (ip, closed) in wanted {
        for (side, flag, peer, ways) in [
            ('E', "-s", "-d", &closed.egress),
            ('I', "-d", "-s", &closed.ingress),
        ] {
            if let Some(ways) = ways {
                let chain = chain_of(*ip, side);
                script.chain(&chain);
                filled.push((ip.to_string(), flag, peer, chain, ways));
            }
        }
    }
    let gone: Vec<&String> = there.iter().filter(|c| !kept.contains(*c)).collect();
    for chain in &gone {
        script.chain(chain.as_str());
    }
    script.append(
        ROOT,
        &[
            "-m",
            "conntrack",
            "--ctstate",
            "RELATED,ESTABLISHED",
            "-j",
            "RETURN",
        ],
    );
    for ip in wanted.keys().map(ToString::to_string) {
        script.append(ROOT, &["-s", &ip, "-d", &ip, "-j", "RETURN"]);
    }
    for (ip, flag, peer, chain, ways) in &filled {
        script.append(ROOT, &[*flag, ip.as_str(), "-j", chain.as_str()]);
        for way in *ways {
            let mut args: Vec<String> = Vec::new();
            if let Some(range) = way.peer.filter(|r| r.prefix > 0) {
                args.extend([(*peer).to_string(), range.to_string()]);
            }
            if let Some((protocol, ports)) = &way.port {
                args.extend(["-p".into(), protocol.clone()]);
                if let Some((first, last)) = ports {
                    args.extend(["-m".into(), protocol.clone(), "--dport".into()]);
                    args.push([&first.to_string(), ":", &last.to_string()].concat());
                }
            }
            args.extend(["-j".into(), "RETURN".into()]);
            script.append(chain, &args);
        }
        script.append(chain, &["-j", "DROP"]);
    }
    for chain in &gone {
        script.delete_chain(chain);
    }
    script.commit();
    script.to_string()
}

/// Why the filter does not hold.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct NotHeld(pub String);

/// What holds the packets of a machine.
#[async_trait]
pub trait PacketFilter: Send + Sync {
    /// Hold `wanted` and nothing else. Says whether it changed anything.
    ///
    /// # Errors
    /// [`NotHeld`] with why.
    async fn settle(&self, wanted: &BTreeMap<Ipv4Addr, Closed>) -> Result<bool, NotHeld>;
}

/// The packet filter of a Linux machine, through `iptables`.
#[derive(Default)]
pub struct Iptables {
    last: tokio::sync::Mutex<Option<String>>,
}

const FROM_BRIDGES: &str = "/proc/sys/net/bridge/bridge-nf-call-iptables";
const BRIDGE: &str = "/sys/class/net/engenho0/bridge";

impl Iptables {
    async fn run(program: &str, args: &[&str], stdin: Option<&str>) -> Result<String, NotHeld> {
        let told = |e: &dyn std::fmt::Display| NotHeld([program, ": ", &e.to_string()].concat());
        let mut child = tokio::process::Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| told(&e))?;
        if let (Some(mut to), Some(text)) = (child.stdin.take(), stdin) {
            to.write_all(text.as_bytes()).await.map_err(|e| told(&e))?;
            to.shutdown().await.map_err(|e| told(&e))?;
        }
        let out = child.wait_with_output().await.map_err(|e| told(&e))?;
        if out.status.success() {
            Ok(String::from_utf8_lossy(&out.stdout).into_owned())
        } else {
            Err(told(&String::from_utf8_lossy(&out.stderr).trim()))
        }
    }

    /// Two pods on one bridge reach each other without the filter being
    /// asked, unless the kernel is told to ask it.
    async fn sees_the_bridge() -> Result<(), NotHeld> {
        if tokio::fs::metadata(BRIDGE).await.is_err() {
            return Ok(());
        }
        let now = tokio::fs::read_to_string(FROM_BRIDGES).await;
        if now.as_ref().is_ok_and(|now| now.trim() == "1") {
            return Ok(());
        }
        if now.is_ok() && tokio::fs::write(FROM_BRIDGES, "1").await.is_ok() {
            return Ok(());
        }
        Err(NotHeld(
            "pods share the bridge engenho0 and the kernel does not show it to the packet \
             filter: load br_netfilter, or set networking.pod_attachment: routed"
                .into(),
        ))
    }

    async fn there() -> Result<(BTreeSet<String>, Vec<&'static str>), NotHeld> {
        let rules = Self::run("iptables", &["-w", "-t", "filter", "-S"], None).await?;
        let chains = rules
            .lines()
            .filter_map(|line| line.strip_prefix("-N "))
            .filter(|chain| chain.starts_with(OF_A_POD))
            .map(str::to_string)
            .collect();
        let hooked = |hook: &str| {
            let first = rules
                .lines()
                .find(|line| line.starts_with(&["-A ", hook, " "].concat()));
            first.is_some_and(|line| line == ["-A ", hook, " -j ", ROOT].concat())
        };
        Ok((
            chains,
            ["FORWARD", "INPUT"]
                .into_iter()
                .filter(|h| !hooked(h))
                .collect(),
        ))
    }
}

#[async_trait]
impl PacketFilter for Iptables {
    async fn settle(&self, wanted: &BTreeMap<Ipv4Addr, Closed>) -> Result<bool, NotHeld> {
        let mut last = self.last.lock().await;
        let (there, unhooked) = Self::there().await?;
        let script = render(wanted, &there);
        let same = render(wanted, &BTreeSet::new());
        let whole = chains(wanted).iter().all(|chain| there.contains(chain));
        let rests = last.as_ref() == Some(&same) && unhooked.is_empty() && whole && script == same;
        if !rests {
            Self::run("iptables-restore", &["-w", "--noflush"], Some(&script)).await?;
            for hook in unhooked {
                let drop = ["-w", "-t", "filter", "-D", hook, "-j", ROOT];
                while Self::run("iptables", &drop, None).await.is_ok() {}
                let put = ["-w", "-t", "filter", "-I", hook, "1", "-j", ROOT];
                Self::run("iptables", &put, None).await?;
            }
            *last = Some(same);
        }
        if !wanted.is_empty() {
            Self::sees_the_bridge().await?;
        }
        Ok(!rests)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cidr(text: &str) -> Cidr {
        Cidr::parse(text).expect("a range")
    }

    fn pod(namespace: &str, app: &str, ip: &str) -> PodAt {
        PodAt::read(&json!({
            "metadata": { "namespace": namespace, "labels": { "app": app } },
            "spec": { "nodeName": "here", "containers": [
                { "ports": [{ "name": "web", "containerPort": 8080 }] }
            ] },
            "status": { "podIP": ip, "hostIP": "10.0.0.1", "phase": "Running" }
        }))
        .expect("a pod")
    }

    fn world() -> (Vec<PodAt>, BTreeMap<String, Labels>) {
        let pods = vec![
            pod("a", "db", "10.1.0.1"),
            pod("a", "web", "10.1.0.2"),
            pod("b", "web", "10.1.0.3"),
        ];
        let label = |v: &str| Labels::from([("team".to_string(), v.to_string())]);
        (
            pods,
            BTreeMap::from([("a".into(), label("one")), ("b".into(), label("two"))]),
        )
    }

    fn of(spec: &Value) -> BTreeMap<Ipv4Addr, Closed> {
        let (pods, namespaces) = world();
        let policy = json!({ "metadata": { "name": "p", "namespace": "a" }, "spec": spec });
        closed(&[&policy], &pods, &namespaces, "here")
    }

    fn at(ip: &str) -> Ipv4Addr {
        ip.parse().expect("an address")
    }

    fn who(ways: Option<&BTreeSet<Way>>) -> Vec<String> {
        ways.expect("closed")
            .iter()
            .map(|w| w.peer.map_or("*".into(), |p| p.to_string()))
            .collect()
    }

    #[test]
    fn a_policy_with_no_rule_closes_what_it_selects_and_nothing_else() {
        let all = of(&json!({ "podSelector": { "matchLabels": { "app": "db" } } }));
        assert_eq!(all.len(), 1);
        let db = &all[&at("10.1.0.1")];
        assert_eq!(db.ingress, Some(BTreeSet::new()));
        assert_eq!(db.egress, None);
        let expressed = json!({
            "podSelector": { "matchExpressions": [{ "key": "app", "operator": "NotIn", "values": ["db"] }] },
            "policyTypes": ["Egress"]
        });
        let all = of(&expressed);
        assert_eq!(all.keys().collect::<Vec<_>>(), [&at("10.1.0.2")]);
        assert_eq!(all[&at("10.1.0.2")].ingress, None);
    }

    #[test]
    fn a_peer_is_both_its_namespace_and_its_pod_when_both_are_named() {
        let from = |peer: Value| {
            let all = of(&json!({ "podSelector": { "matchLabels": { "app": "db" } },
                "ingress": [{ "from": [peer] }] }));
            who(all[&at("10.1.0.1")].ingress.as_ref())
        };
        let web = json!({ "matchLabels": { "app": "web" } });
        let two = json!({ "matchLabels": { "team": "two" } });
        assert_eq!(from(json!({ "podSelector": web })), ["10.1.0.2/32"]);
        assert_eq!(from(json!({ "namespaceSelector": two })), ["10.1.0.3/32"]);
        assert_eq!(
            from(json!({ "namespaceSelector": {}, "podSelector": web })),
            ["10.1.0.2/32", "10.1.0.3/32"]
        );
        let nobody = json!({ "matchLabels": { "app": "none" } });
        assert!(from(json!({ "podSelector": nobody })).is_empty());
        assert!(from(json!({})).is_empty());
    }

    #[test]
    fn an_excepted_range_is_cut_out() {
        let left = without(cidr("10.0.0.0/8"), cidr("10.128.0.0/10"));
        assert_eq!(left, [cidr("10.0.0.0/9"), cidr("10.192.0.0/10")]);
        assert_eq!(without(cidr("10.0.0.0/8"), cidr("192.168.0.0/16")).len(), 1);
        assert!(without(cidr("10.1.0.0/16"), cidr("10.0.0.0/8")).is_empty());
        assert_eq!(
            without(cidr("0.0.0.0/0"), cidr("169.254.169.254/32")).len(),
            32
        );
    }

    #[test]
    fn a_named_port_is_the_one_of_the_pod_that_is_reached() {
        let all = of(&json!({ "podSelector": { "matchLabels": { "app": "db" } },
            "policyTypes": ["Ingress", "Egress"],
            "ingress": [{ "ports": [{ "port": "web" }, { "port": "none" }] }],
            "egress": [{ "to": [{ "namespaceSelector": {} }], "ports": [{ "port": "web" }] },
                       { "ports": [{ "protocol": "UDP", "port": 53, "endPort": 54 }] }] }));
        let db = &all[&at("10.1.0.1")];
        let web = Some(("tcp".to_string(), Some((8080, 8080))));
        let ingress: Vec<_> = db.ingress.iter().flatten().cloned().collect();
        assert_eq!(
            ingress,
            [Way {
                peer: None,
                port: web.clone()
            }]
        );
        let egress = db.egress.as_ref().expect("closed");
        assert!(egress.contains(&Way {
            peer: Some(cidr("10.1.0.3/32")),
            port: web
        }));
        assert!(egress.contains(&Way {
            peer: None,
            port: Some(("udp".into(), Some((53, 54))))
        }));
        assert_eq!(egress.len(), 4);
    }

    #[test]
    fn two_policies_let_through_what_either_does() {
        let (pods, namespaces) = world();
        let policy = |app: &str| {
            json!({ "metadata": { "name": app, "namespace": "a" },
                "spec": { "podSelector": { "matchLabels": { "app": "db" } }, "ingress": [
                    { "from": [{ "podSelector": { "matchLabels": { "app": app } } }] }] } })
        };
        let (web, db) = (policy("web"), policy("db"));
        let all = closed(&[&web, &db], &pods, &namespaces, "here");
        assert_eq!(
            who(all[&at("10.1.0.1")].ingress.as_ref()),
            ["10.1.0.1/32", "10.1.0.2/32"]
        );
        assert!(closed(&[&web], &pods, &namespaces, "elsewhere").is_empty());
    }

    #[test]
    fn a_pod_with_the_address_of_its_machine_is_held_by_nothing() {
        let (mut pods, namespaces) = world();
        pods[0].shares = true;
        let all =
            json!({ "metadata": { "name": "p", "namespace": "a" }, "spec": { "podSelector": {} } });
        let held = closed(&[&all], &pods, &namespaces, "here");
        assert_eq!(held.keys().collect::<Vec<_>>(), [&at("10.1.0.2")]);
    }

    #[test]
    fn the_filter_drops_what_no_way_lets_through() {
        let all = of(&json!({ "podSelector": { "matchLabels": { "app": "db" } },
            "ingress": [{ "from": [{ "podSelector": {} }], "ports": [{ "port": 5432 }] }] }));
        let gone = BTreeSet::from(["ENGENHO-NPE-0A010001".to_string()]);
        let want = "\
*filter
:ENGENHO-NETPOL - [0:0]
:ENGENHO-NPI-0A010001 - [0:0]
:ENGENHO-NPE-0A010001 - [0:0]
-A ENGENHO-NETPOL -m conntrack --ctstate RELATED,ESTABLISHED -j RETURN
-A ENGENHO-NETPOL -s 10.1.0.1 -d 10.1.0.1 -j RETURN
-A ENGENHO-NETPOL -d 10.1.0.1 -j ENGENHO-NPI-0A010001
-A ENGENHO-NPI-0A010001 -s 10.1.0.1/32 -p tcp -m tcp --dport 5432:5432 -j RETURN
-A ENGENHO-NPI-0A010001 -s 10.1.0.2/32 -p tcp -m tcp --dport 5432:5432 -j RETURN
-A ENGENHO-NPI-0A010001 -j DROP
-X ENGENHO-NPE-0A010001
COMMIT
";
        assert_eq!(render(&all, &gone), want);
    }
}
