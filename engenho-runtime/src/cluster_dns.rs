//! The names of the system, answered by every node from its own copy of the
//! history. Nothing is kept beside the store, so a name is as new as the
//! store is, and a node that lost the others still answers. A name that is not
//! the system's is asked of the machine's own resolver, but not for a pod that
//! may send nothing outside: whoever is asked learns what was asked. A pod whose
//! namespace keeps to its own names is told of no other namespace.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Weak};
use std::time::Duration;

use engenho_cni::Cidr;
use engenho_controllers::dns::srv_records_for_service;
use engenho_controllers::policy_walls::{Asker, PolicyWalls};
use engenho_kubelet::pod_sandbox::PodDnsConfig;
use engenho_store::StoreMesh;
use engenho_store::resource::ResourceKey;
use hickory_proto::op::{Edns, Message, MessageType, OpCode, ResponseCode};
use hickory_proto::rr::rdata::{A, CNAME, PTR, SOA, SRV, TXT};
use hickory_proto::rr::{Name, RData, Record, RecordType};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::{info, warn};

/// How long an answer may be kept, in seconds: what CoreDNS says for names of
/// a cluster.
const KEPT: u32 = 5;
const SCHEMA: &str = "1.1.0";
const RESOLV_CONF: &str = "/etc/resolv.conf";
const ONE_SERVER: Duration = Duration::from_secs(2);
const IDLE: Duration = Duration::from_secs(10);
const AT_ONCE: usize = 1024;
/// The largest answer that crosses any network in one piece.
const ONE_PIECE: u16 = 1232;
const PLAIN: u16 = 512;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Road {
    Udp,
    Tcp,
}

/// What a name is.
#[derive(Debug, PartialEq)]
enum Found {
    /// It is there, with all of these.
    Here(Vec<RData>),
    /// It would be the system's, and there is no such name.
    Missing,
    /// It is somebody else's.
    Elsewhere,
}

/// Whether this daemon can take the port of names and route to what it says.
pub(crate) fn may_serve() -> bool {
    rustix::process::geteuid().is_root()
}

/// Who answers.
#[derive(Clone)]
pub(crate) struct ClusterDns {
    store: Weak<StoreMesh>,
    domain: String,
    ours: Vec<Cidr>,
    walls: Arc<PolicyWalls>,
}

/// An address behind a Service, and the name it has there.
struct Behind {
    host: String,
    at: Ipv4Addr,
}

fn text<'a>(object: &'a Value, path: &str) -> &'a str {
    object.pointer(path).and_then(Value::as_str).unwrap_or("")
}

fn rows<'a>(object: &'a Value, path: &str) -> impl Iterator<Item = &'a Value> {
    object
        .pointer(path)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

fn behind(endpoints: &Value) -> Vec<Behind> {
    rows(endpoints, "/subsets")
        .flat_map(|subset| rows(subset, "/addresses"))
        .filter_map(|address| {
            let at: Ipv4Addr = text(address, "/ip").parse().ok()?;
            let host = match text(address, "/hostname") {
                "" => at.to_string().replace('.', "-"),
                host => host.to_owned(),
            };
            Some(Behind { host, at })
        })
        .collect()
}

fn is_headless(service: &Value) -> bool {
    text(service, "/spec/clusterIP") == "None"
}

fn srv(port: u16, target: &str) -> Option<RData> {
    Name::from_ascii([target, "."].concat())
        .ok()
        .map(|target| RData::SRV(SRV::new(0, 100, port, target)))
}

impl ClusterDns {
    /// Names under `domain`; an address in one of `ours` has its name here.
    /// `walls` say which pods may ask outside.
    pub(crate) fn new(
        store: &Arc<StoreMesh>,
        domain: &str,
        ours: Vec<Cidr>,
        walls: Arc<PolicyWalls>,
    ) -> Self {
        Self {
            store: Arc::downgrade(store),
            domain: domain.trim_matches('.').to_lowercase(),
            ours,
            walls,
        }
    }

    fn name_of(&self, parts: &[&str]) -> String {
        [parts.join(".").as_str(), &self.domain].join(".")
    }

    async fn find(&self, store: &StoreMesh, asked: &str, asker: &Asker) -> Found {
        if let Some(at) = reversed(asked) {
            return if self.ours.iter().any(|range| range.contains(at)) {
                self.who_is(store, at, asker).await
            } else {
                Found::Elsewhere
            };
        }
        let Some(rest) = asked.strip_suffix(self.domain.as_str()) else {
            return Found::Elsewhere;
        };
        if rest.is_empty() {
            return Found::Here(Vec::new());
        }
        let Some(rest) = rest.strip_suffix('.') else {
            return Found::Elsewhere;
        };
        let parts: Vec<&str> = rest.split('.').collect();
        let found = match parts.as_slice() {
            [.., ns, "svc" | "pod"] if !may_learn(asker, ns) => None,
            ["dns-version"] => Some(vec![RData::TXT(TXT::new(vec![SCHEMA.to_owned()]))]),
            ["svc" | "pod"] => Some(Vec::new()),
            [ns, "svc" | "pod"] => store
                .get(&ResourceKey::cluster_scoped("", "v1", "Namespace", *ns))
                .await
                .map(|_| Vec::new()),
            [ip, _, "pod"] => ip
                .replace('-', ".")
                .parse()
                .ok()
                .map(|at| vec![RData::A(A(at))]),
            [service, ns, "svc"] => self.service(store, ns, service).await,
            [port, protocol, service, ns, "svc"]
                if port.starts_with('_') && protocol.starts_with('_') =>
            {
                self.port(store, ns, service, port, protocol).await
            }
            [host, service, ns, "svc"] => {
                let at: Vec<RData> = self
                    .endpoints(store, ns, service)
                    .await
                    .into_iter()
                    .filter(|one| one.host == *host)
                    .map(|one| RData::A(A(one.at)))
                    .collect();
                (!at.is_empty()).then_some(at)
            }
            _ => None,
        };
        found.map_or(Found::Missing, Found::Here)
    }

    async fn service(&self, store: &StoreMesh, ns: &str, name: &str) -> Option<Vec<RData>> {
        let service = store
            .get(&ResourceKey::namespaced("", "v1", "Service", ns, name))
            .await?;
        if text(&service, "/spec/type") == "ExternalName" {
            let target = text(&service, "/spec/externalName").trim_end_matches('.');
            let target = Name::from_ascii([target, "."].concat()).ok()?;
            return Some(vec![RData::CNAME(CNAME(target))]);
        }
        let mut found: Vec<RData> = if is_headless(&service) {
            self.endpoints(store, ns, name)
                .await
                .into_iter()
                .map(|one| RData::A(A(one.at)))
                .collect()
        } else {
            text(&service, "/spec/clusterIP")
                .parse()
                .map(|at| RData::A(A(at)))
                .into_iter()
                .collect()
        };
        for port in rows(&service, "/spec/ports") {
            found.extend(self.ports_of(store, ns, name, &service, port).await);
        }
        Some(found)
    }

    async fn port(
        &self,
        store: &StoreMesh,
        ns: &str,
        name: &str,
        port: &str,
        protocol: &str,
    ) -> Option<Vec<RData>> {
        let service = store
            .get(&ResourceKey::namespaced("", "v1", "Service", ns, name))
            .await?;
        let named = rows(&service, "/spec/ports").find(|said| {
            let speaks = match text(said, "/protocol") {
                "" => "TCP",
                protocol => protocol,
            };
            text(said, "/name").eq_ignore_ascii_case(&port[1..])
                && speaks.eq_ignore_ascii_case(&protocol[1..])
        })?;
        Some(self.ports_of(store, ns, name, &service, named).await)
    }

    /// Where one port of a Service is: at the Service, or, with no address of
    /// its own, at each of the pods behind it.
    async fn ports_of(
        &self,
        store: &StoreMesh,
        ns: &str,
        name: &str,
        service: &Value,
        port: &Value,
    ) -> Vec<RData> {
        let label = text(port, "/name");
        if !is_headless(service) {
            let said = srv_records_for_service(service, &self.domain, KEPT);
            return said
                .iter()
                .filter(|record| record.fqdn.starts_with(&["_", label, "._"].concat()))
                .filter_map(|record| srv(record.port, &record.target))
                .collect();
        }
        let Some(endpoints) = self.endpoints_object(store, ns, name).await else {
            return Vec::new();
        };
        let mut found = Vec::new();
        for subset in rows(&endpoints, "/subsets") {
            let there = rows(subset, "/ports")
                .find(|said| text(said, "/name") == label && !label.is_empty())
                .and_then(|said| u16::try_from(said["port"].as_u64()?).ok());
            let Some(there) = there else { continue };
            let alone = serde_json::json!({ "subsets": [subset] });
            found.extend(behind(&alone).into_iter().filter_map(|one| {
                srv(there, &self.name_of(&[one.host.as_str(), name, ns, "svc"]))
            }));
        }
        found
    }

    async fn endpoints_object(&self, store: &StoreMesh, ns: &str, name: &str) -> Option<Value> {
        store
            .get(&ResourceKey::namespaced("", "v1", "Endpoints", ns, name))
            .await
    }

    async fn endpoints(&self, store: &StoreMesh, ns: &str, name: &str) -> Vec<Behind> {
        self.endpoints_object(store, ns, name)
            .await
            .map(|object| behind(&object))
            .unwrap_or_default()
    }

    async fn who_is(&self, store: &StoreMesh, at: Ipv4Addr, asker: &Asker) -> Found {
        let wanted = at.to_string();
        let mut named = Vec::new();
        let learns = asker.names.as_deref();
        for (key, service) in store.list("", "v1", "Service", learns).await {
            if text(&service, "/spec/clusterIP") == wanted {
                named.push(self.name_of(&[
                    key.name.as_str(),
                    key.namespace.as_deref().unwrap_or(""),
                    "svc",
                ]));
            }
        }
        if named.is_empty() {
            for (key, endpoints) in store.list("", "v1", "Endpoints", learns).await {
                let ns = key.namespace.as_deref().unwrap_or("");
                named.extend(
                    behind(&endpoints)
                        .iter()
                        .filter(|one| one.at == at)
                        .map(|one| {
                            self.name_of(&[one.host.as_str(), key.name.as_str(), ns, "svc"])
                        }),
                );
            }
        }
        let found: Vec<RData> = named
            .iter()
            .filter_map(|name| Name::from_ascii([name.as_str(), "."].concat()).ok())
            .map(|name| RData::PTR(PTR(name)))
            .collect();
        if found.is_empty() {
            Found::Missing
        } else {
            Found::Here(found)
        }
    }

    /// The whole answer, or `None` when the name is somebody else's.
    async fn answer(&self, query: &Message, road: Road, asker: &Asker) -> Option<Message> {
        let mut said = Message::response(query.metadata.id, query.metadata.op_code);
        said.metadata.recursion_desired = query.metadata.recursion_desired;
        said.metadata.recursion_available = true;
        said.add_queries(query.queries.iter().cloned());
        if query.edns.is_some() {
            let mut edns = Edns::new();
            edns.set_max_payload(ONE_PIECE);
            said.set_edns(edns);
        }
        if query.metadata.op_code != OpCode::Query {
            said.metadata.response_code = ResponseCode::NotImp;
            return Some(said);
        }
        let [asked] = query.queries.as_slice() else {
            said.metadata.response_code = ResponseCode::FormErr;
            return Some(said);
        };
        let Some(store) = self.store.upgrade() else {
            said.metadata.response_code = ResponseCode::ServFail;
            return Some(said);
        };
        let kind = asked.query_type();
        let name = plain(asked.name());
        let found = self.find(&store, &name, asker).await;
        drop(store);
        let found = match found {
            Found::Elsewhere => return None,
            Found::Missing => {
                said.metadata.response_code = ResponseCode::NXDomain;
                Vec::new()
            }
            Found::Here(found) => found,
        };
        said.metadata.authoritative = true;
        let alias = found.iter().find_map(|one| match one {
            RData::CNAME(to) => Some(to.0.clone()),
            _ => None,
        });
        let mut wanted: Vec<RData> = found
            .into_iter()
            .filter(|one| kind == RecordType::ANY || one.record_type() == kind || alias.is_some())
            .collect();
        if wanted.len() > 1 {
            let turn = usize::from(query.metadata.id) % wanted.len();
            wanted.rotate_left(turn);
        }
        said.add_answers(
            wanted
                .into_iter()
                .map(|one| Record::from_rdata(asked.name().clone(), KEPT, one)),
        );
        if let Some(to) = alias.filter(|_| kind != RecordType::CNAME) {
            said.add_answers(self.follow(to, kind, road, asker).await);
        }
        if said.answers.is_empty() {
            said.add_authorities(self.authority());
        }
        Some(said)
    }

    /// Where an alias leads: a resolver in a pod does not ask again.
    async fn follow(&self, to: Name, kind: RecordType, road: Road, asker: &Asker) -> Vec<Record> {
        let mut query = Message::query();
        query.metadata.recursion_desired = true;
        query.add_query(hickory_proto::op::Query::query(to.clone(), kind));
        let Some(store) = self.store.upgrade() else {
            return Vec::new();
        };
        match self.find(&store, &plain(&to), asker).await {
            Found::Here(found) => {
                return found
                    .into_iter()
                    .filter(|one| one.record_type() == kind)
                    .map(|one| Record::from_rdata(to.clone(), KEPT, one))
                    .collect();
            }
            Found::Elsewhere if asker.out => drop(store),
            Found::Missing | Found::Elsewhere => return Vec::new(),
        }
        let Ok(bytes) = query.to_vec() else {
            return Vec::new();
        };
        ask_the_machines(&bytes, road)
            .await
            .and_then(|bytes| Message::from_vec(&bytes).ok())
            .map(|said| said.answers)
            .unwrap_or_default()
    }

    /// Said with "no": who says it, and how long it may be kept.
    fn authority(&self) -> Option<Record> {
        let zone = Name::from_ascii([self.domain.as_str(), "."].concat()).ok()?;
        let from = Name::from_ascii(["ns.dns.", &self.domain, "."].concat()).ok()?;
        let who = Name::from_ascii(["hostmaster.", &self.domain, "."].concat()).ok()?;
        let soa = SOA::new(from, who, 1, 7200, 1800, 86400, KEPT);
        Some(Record::from_rdata(zone, KEPT, RData::SOA(soa)))
    }

    /// The bytes to send back to whoever is at `from`; none for what is no
    /// question.
    async fn reply(&self, asked: &[u8], road: Road, from: IpAddr) -> Option<Vec<u8>> {
        let query = Message::from_vec(asked).ok()?;
        if query.metadata.message_type != MessageType::Query {
            return None;
        }
        let asker = self.walls.asker(from, &self.ours).await;
        let out = asker.out;
        let Some(said) = self.answer(&query, road, &asker).await else {
            if out && let Some(theirs) = ask_the_machines(asked, road).await {
                return Some(theirs);
            }
            let why = if out {
                ResponseCode::ServFail
            } else {
                ResponseCode::Refused
            };
            let mut said = Message::error_msg(query.metadata.id, query.metadata.op_code, why);
            said.add_queries(query.queries);
            return said.to_vec().ok();
        };
        let bytes = said.to_vec().ok()?;
        let room = query
            .edns
            .as_ref()
            .map_or(PLAIN, |edns| edns.max_payload().clamp(PLAIN, ONE_PIECE));
        if road == Road::Udp && bytes.len() > usize::from(room) {
            return said.truncate().to_vec().ok();
        }
        Some(bytes)
    }

    /// Answer at `addr` until a socket fails.
    pub(crate) async fn serve(self, addr: String) {
        let at: SocketAddr = match addr.parse() {
            Ok(at) => at,
            Err(why) => {
                warn!(%addr, %why, "networking.dns_listen_addr is no address");
                return;
            }
        };
        if let IpAddr::V4(ip) = at.ip()
            && ip.is_link_local()
            && let Err(why) = engenho_controllers::pod_network::hold_address(ip).await
        {
            warn!(%ip, %why, "the address for the names of the system is not on this machine");
        }
        let doors = match (UdpSocket::bind(at).await, TcpListener::bind(at).await) {
            (Ok(udp), Ok(tcp)) => (Arc::new(udp), tcp),
            (Err(why), _) | (_, Err(why)) => {
                warn!(%at, %why, "the names of the system are not answered here");
                return;
            }
        };
        info!(%at, domain = %self.domain, "answering the names of the system");
        let why = self.answer_all(doors.0, doors.1).await;
        warn!(%at, %why, "the names of the system are no longer answered here");
    }

    async fn answer_all(&self, udp: Arc<UdpSocket>, tcp: TcpListener) -> std::io::Error {
        let mut asked = vec![0; usize::from(u16::MAX)];
        let mut open = JoinSet::new();
        loop {
            tokio::select! {
                got = udp.recv_from(&mut asked) => {
                    let (len, from) = match got {
                        Ok(got) => got,
                        Err(why) => return why,
                    };
                    if open.len() >= AT_ONCE {
                        continue;
                    }
                    let (dns, udp, bytes) = (self.clone(), udp.clone(), asked[..len].to_vec());
                    open.spawn(async move {
                        if let Some(said) = dns.reply(&bytes, Road::Udp, from.ip()).await {
                            let _ = udp.send_to(&said, from).await;
                        }
                    });
                }
                got = tcp.accept() => {
                    let (stream, from) = match got {
                        Ok(got) => got,
                        Err(why) => return why,
                    };
                    if open.len() >= AT_ONCE {
                        continue;
                    }
                    let dns = self.clone();
                    open.spawn(async move { dns.talk(stream, from.ip()).await });
                }
                Some(_) = open.join_next() => {}
            }
        }
    }

    async fn talk(&self, mut stream: TcpStream, from: IpAddr) {
        while let Ok(Some(asked)) = timeout(IDLE, read_one(&mut stream)).await {
            let Some(said) = self.reply(&asked, Road::Tcp, from).await else {
                return;
            };
            if !matches!(timeout(IDLE, write_one(&mut stream, &said)).await, Ok(true)) {
                return;
            }
        }
    }
}

fn plain(name: &Name) -> String {
    name.to_ascii().trim_end_matches('.').to_lowercase()
}

fn may_learn(asker: &Asker, namespace: &str) -> bool {
    asker.names.as_deref().is_none_or(|own| own == namespace)
}

/// The address a reverse name asks about.
fn reversed(asked: &str) -> Option<Ipv4Addr> {
    let mut parts: Vec<&str> = asked.strip_suffix(".in-addr.arpa")?.split('.').collect();
    parts.reverse();
    parts.join(".").parse().ok()
}

async fn read_one(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let len = stream.read_u16().await.ok()?;
    let mut bytes = vec![0; usize::from(len)];
    stream.read_exact(&mut bytes).await.ok()?;
    Some(bytes)
}

async fn write_one(stream: &mut TcpStream, bytes: &[u8]) -> bool {
    let Ok(len) = u16::try_from(bytes.len()) else {
        return false;
    };
    let whole = [&len.to_be_bytes(), bytes].concat();
    stream.write_all(&whole).await.is_ok()
}

/// Ask the resolvers this machine uses, the first that answers.
async fn ask_the_machines(query: &[u8], road: Road) -> Option<Vec<u8>> {
    let conf = tokio::fs::read_to_string(RESOLV_CONF).await.ok()?;
    let servers = PodDnsConfig::from_resolv_conf(&conf).nameservers;
    for server in servers.iter().filter_map(|text| text.parse().ok()) {
        let at = SocketAddr::new(server, 53);
        if let Ok(Some(said)) = timeout(ONE_SERVER, ask(at, query, road)).await {
            return Some(said);
        }
    }
    None
}

async fn ask(at: SocketAddr, query: &[u8], road: Road) -> Option<Vec<u8>> {
    if road == Road::Tcp {
        let mut stream = TcpStream::connect(at).await.ok()?;
        return match write_one(&mut stream, query).await {
            true => read_one(&mut stream).await,
            false => None,
        };
    }
    let from: SocketAddr = match at {
        SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
        SocketAddr::V6(_) => (std::net::Ipv6Addr::UNSPECIFIED, 0).into(),
    };
    let socket = UdpSocket::bind(from).await.ok()?;
    socket.connect(at).await.ok()?;
    socket.send(query).await.ok()?;
    let mut said = vec![0; usize::from(u16::MAX)];
    loop {
        let len = socket.recv(&mut said).await.ok()?;
        if said[..len].get(..2) == query.get(..2) {
            said.truncate(len);
            return Some(said);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engenho_controllers::policy_walls::{Holds, KnownFilter};
    use engenho_store::{Reason, ResourceCommand};
    use hickory_proto::op::Query;
    use serde_json::json;

    async fn put(store: &StoreMesh, kind: &str, ns: Option<&str>, name: &str, mut value: Value) {
        value["metadata"] = json!({"name": name, "namespace": ns});
        let key = match ns {
            Some(ns) => ResourceKey::namespaced("", "v1", kind, ns, name),
            None => ResourceKey::cluster_scoped("", "v1", kind, name),
        };
        write(store, key, value).await;
    }

    async fn write(store: &StoreMesh, key: ResourceKey, value: Value) {
        store
            .propose(ResourceCommand::Put {
                key,
                value,
                expected: None,
                reason: Reason::Controller,
            })
            .await
            .expect("put");
    }

    async fn system() -> Arc<StoreMesh> {
        let store = crate::testing::single_voter_store("cluster-dns").await;
        put(&store, "Namespace", None, "shop", json!({})).await;
        let ports = json!([{"name": "http", "port": 80, "targetPort": 8080}]);
        let web = json!({"spec": {"clusterIP": "10.96.0.7", "ports": ports}});
        put(&store, "Service", Some("shop"), "web", web).await;
        let db = json!({"spec": {"clusterIP": "None", "ports": [{"name": "sql", "port": 5432}]}});
        put(&store, "Service", Some("shop"), "db", db).await;
        let away =
            json!({"spec": {"type": "ExternalName", "externalName": "web.shop.svc.cluster.local"}});
        put(&store, "Service", Some("shop"), "away", away).await;
        let behind = json!({"subsets": [{
            "addresses": [{"ip": "10.244.1.4", "hostname": "db-0"}, {"ip": "10.244.2.9"}],
            "ports": [{"name": "sql", "port": 5432, "protocol": "TCP"}]
        }]});
        put(&store, "Endpoints", Some("shop"), "db", behind).await;
        store
    }

    const HERE: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    fn dns(store: &Arc<StoreMesh>) -> ClusterDns {
        held(store, None)
    }

    fn held(store: &Arc<StoreMesh>, range: Option<&str>) -> ClusterDns {
        let walls = PolicyWalls::new(
            "here".into(),
            range.map(|range| Holds {
                every: false,
                names: None,
                range: Cidr::parse(range).expect("a range"),
            }),
            Arc::new(KnownFilter::default()),
        );
        walls.read_from(store);
        let ours = ["10.96.0.0/12", "10.244.0.0/16"]
            .iter()
            .map(|text| Cidr::parse(text).expect("a range"))
            .collect();
        ClusterDns::new(store, "cluster.local", ours, Arc::new(walls))
    }

    fn asks(name: &str, kind: RecordType) -> Message {
        let mut query = Message::query();
        query.metadata.id = 2;
        query.add_query(Query::query(Name::from_ascii(name).expect("a name"), kind));
        query
    }

    async fn said(dns: &ClusterDns, name: &str, kind: RecordType) -> (ResponseCode, Vec<String>) {
        let answer = dns.answer(&asks(name, kind), Road::Udp, &Asker::FREE).await;
        let answer = answer.unwrap_or_else(|| panic!("{name} is ours"));
        assert_eq!(answer.authorities.is_empty(), !answer.answers.is_empty());
        let mut all: Vec<String> = answer.answers.iter().map(|r| r.data.to_string()).collect();
        all.sort();
        (answer.metadata.response_code, all)
    }

    #[tokio::test]
    async fn every_kind_of_name_is_answered_from_the_store() {
        let store = system().await;
        let dns = dns(&store);
        let there = ResponseCode::NoError;
        for (name, kind, wanted) in [
            (
                "web.shop.svc.cluster.local.",
                RecordType::A,
                vec!["10.96.0.7"],
            ),
            (
                "WEB.Shop.svc.Cluster.LOCAL.",
                RecordType::A,
                vec!["10.96.0.7"],
            ),
            ("web.shop.svc.cluster.local.", RecordType::AAAA, vec![]),
            (
                "_http._tcp.web.shop.svc.cluster.local.",
                RecordType::SRV,
                vec!["0 100 80 web.shop.svc.cluster.local."],
            ),
            (
                "db.shop.svc.cluster.local.",
                RecordType::A,
                vec!["10.244.1.4", "10.244.2.9"],
            ),
            (
                "db-0.db.shop.svc.cluster.local.",
                RecordType::A,
                vec!["10.244.1.4"],
            ),
            (
                "10-244-2-9.db.shop.svc.cluster.local.",
                RecordType::A,
                vec!["10.244.2.9"],
            ),
            (
                "_sql._tcp.db.shop.svc.cluster.local.",
                RecordType::SRV,
                vec![
                    "0 100 5432 10-244-2-9.db.shop.svc.cluster.local.",
                    "0 100 5432 db-0.db.shop.svc.cluster.local.",
                ],
            ),
            (
                "away.shop.svc.cluster.local.",
                RecordType::A,
                vec!["10.96.0.7", "web.shop.svc.cluster.local."],
            ),
            (
                "10-9-8-7.shop.pod.cluster.local.",
                RecordType::A,
                vec!["10.9.8.7"],
            ),
            (
                "7.0.96.10.in-addr.arpa.",
                RecordType::PTR,
                vec!["web.shop.svc.cluster.local."],
            ),
            (
                "4.1.244.10.in-addr.arpa.",
                RecordType::PTR,
                vec!["db-0.db.shop.svc.cluster.local."],
            ),
            ("shop.svc.cluster.local.", RecordType::A, vec![]),
        ] {
            let wanted: Vec<String> = wanted.into_iter().map(str::to_owned).collect();
            assert_eq!(said(&dns, name, kind).await, (there, wanted), "{name}");
        }
        crate::etcd_facade::tests::stop(store).await;
    }

    #[tokio::test]
    async fn a_name_that_is_not_there_is_refused_and_one_that_is_not_ours_is_passed_on() {
        let store = system().await;
        let dns = dns(&store);
        for name in [
            "gone.shop.svc.cluster.local.",
            "web.other.svc.cluster.local.",
            "_ftp._tcp.web.shop.svc.cluster.local.",
            "web-0.web.shop.svc.cluster.local.",
            "8.0.96.10.in-addr.arpa.",
            "web.cluster.local.",
        ] {
            let nothing = (ResponseCode::NXDomain, vec![]);
            assert_eq!(said(&dns, name, RecordType::A).await, nothing, "{name}");
        }
        for name in [
            "example.com.",
            "notcluster.local.",
            "1.1.168.192.in-addr.arpa.",
        ] {
            let answer = dns
                .answer(&asks(name, RecordType::A), Road::Udp, &Asker::FREE)
                .await;
            assert!(answer.is_none(), "{name}");
        }
        crate::etcd_facade::tests::stop(store).await;
    }

    #[tokio::test]
    async fn a_pod_with_no_way_out_cannot_ask_for_a_name_outside_either() {
        let store = system().await;
        for (name, at) in [("shut", 5), ("open", 6)] {
            let key = ResourceKey::namespaced("", "v1", "Pod", "shop", name);
            let value = json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": name, "namespace": "shop", "uid": name, "labels": {"app": name}},
                "spec": {"nodeName": "here", "containers": [{"name": "a", "image": "a"}]},
                "status": {"phase": "Running", "podIP": Ipv4Addr::new(10, 244, 1, at).to_string()}
            });
            write(&store, key, value).await;
        }
        let policy = json!({
            "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
            "metadata": {"name": "p", "namespace": "shop"},
            "spec": {
                "podSelector": {"matchLabels": {"app": "shut"}}, "policyTypes": ["Egress"],
                "egress": [{"to": [{"ipBlock": {"cidr": "169.254.20.10/32"}}]}]
            }
        });
        let key = ResourceKey::namespaced("networking.k8s.io", "v1", "NetworkPolicy", "shop", "p");
        write(&store, key, policy).await;
        let away = json!({"spec": {"type": "ExternalName", "externalName": "example.com"}});
        put(&store, "Service", Some("shop"), "outside", away).await;

        let dns = held(&store, Some("10.244.0.0/16"));
        let from = |last| IpAddr::V4(Ipv4Addr::new(10, 244, 1, last));
        let shut = async |name: &str| {
            let bytes = asks(name, RecordType::A).to_vec().expect("bytes");
            let said = dns.reply(&bytes, Road::Udp, from(5)).await.expect("said");
            let said = Message::from_vec(&said).expect("a message");
            (said.metadata.response_code, said.answers.len())
        };
        assert_eq!(shut("example.com.").await, (ResponseCode::Refused, 0));
        assert_eq!(
            shut("web.shop.svc.cluster.local.").await,
            (ResponseCode::NoError, 1),
            "the names of the system are no way out"
        );
        assert_eq!(
            shut("outside.shop.svc.cluster.local.").await,
            (ResponseCode::NoError, 1),
            "where an alias leads is not asked"
        );
        for (last, out) in [(5, false), (6, true), (7, false)] {
            assert_eq!(
                dns.walls.asker(from(last), &dns.ours).await.out,
                out,
                "{last}"
            );
        }
        assert!(dns.walls.asker(HERE, &dns.ours).await.out);
        assert!(self::dns(&store).walls.asker(from(5), &dns.ours).await.out);
        crate::etcd_facade::tests::stop(store).await;
    }

    #[tokio::test]
    async fn a_namespace_that_keeps_to_its_own_names_is_told_of_no_other() {
        let store = system().await;
        let own = json!({"metadata": {"name": "own", "annotations": {"engenho.io/names": "own"}}});
        write(
            &store,
            ResourceKey::cluster_scoped("", "v1", "Namespace", "own"),
            own,
        )
        .await;
        for (kind, name, spec) in [
            (
                "Service",
                "near",
                json!({"spec": {"clusterIP": "10.96.0.8"}}),
            ),
            (
                "Service",
                "away",
                json!({"spec": {"type": "ExternalName", "externalName": "web.shop.svc.cluster.local"}}),
            ),
        ] {
            put(&store, kind, Some("own"), name, spec).await;
        }
        for (namespace, at) in [("own", 5), ("shop", 6)] {
            let key = ResourceKey::namespaced("", "v1", "Pod", namespace, "asks");
            let value = json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "asks", "namespace": namespace, "uid": namespace},
                "spec": {"nodeName": "here", "containers": [{"name": "a", "image": "a"}]},
                "status": {"phase": "Running", "podIP": Ipv4Addr::new(10, 244, 1, at).to_string()}
            });
            write(&store, key, value).await;
        }
        let dns = held(&store, Some("10.244.0.0/16"));
        let learns = async |last: u8, name: &str, kind: RecordType| {
            let bytes = asks(name, kind).to_vec().expect("bytes");
            let from = IpAddr::V4(Ipv4Addr::new(10, 244, 1, last));
            let said = dns.reply(&bytes, Road::Udp, from).await.expect("said");
            let said = Message::from_vec(&said).expect("a message");
            said.answers.iter().any(|one| one.record_type() == kind)
        };
        for (name, kind, own, other) in [
            ("near.own.svc.cluster.local.", RecordType::A, true, true),
            ("web.shop.svc.cluster.local.", RecordType::A, false, true),
            (
                "db-0.db.shop.svc.cluster.local.",
                RecordType::A,
                false,
                true,
            ),
            (
                "_http._tcp.web.shop.svc.cluster.local.",
                RecordType::SRV,
                false,
                true,
            ),
            (
                "10-244-1-6.shop.pod.cluster.local.",
                RecordType::A,
                false,
                true,
            ),
            ("away.own.svc.cluster.local.", RecordType::A, false, true),
            ("8.0.96.10.in-addr.arpa.", RecordType::PTR, true, true),
            ("7.0.96.10.in-addr.arpa.", RecordType::PTR, false, true),
            ("4.1.244.10.in-addr.arpa.", RecordType::PTR, false, true),
        ] {
            assert_eq!(learns(5, name, kind).await, own, "{name} from its own");
            assert_eq!(learns(6, name, kind).await, other, "{name} from another");
        }
        crate::etcd_facade::tests::stop(store).await;
    }

    #[tokio::test]
    async fn an_answer_too_long_for_one_piece_says_so_and_comes_whole_by_tcp() {
        let store = system().await;
        let many: Vec<Value> = (1..200)
            .map(|n| json!({"ip": Ipv4Addr::new(10, 244, 3, n).to_string()}))
            .collect();
        let behind = json!({"subsets": [{"addresses": many, "ports": []}]});
        put(&store, "Endpoints", Some("shop"), "db", behind).await;
        let dns = dns(&store);
        let query = asks("db.shop.svc.cluster.local.", RecordType::A);
        let bytes = query.to_vec().expect("bytes");
        for (road, whole) in [(Road::Udp, false), (Road::Tcp, true)] {
            let said = dns.reply(&bytes, road, HERE).await.expect("a reply");
            let said = Message::from_vec(&said).expect("a message");
            assert_eq!(said.metadata.truncation, !whole);
            assert_eq!(said.answers.len(), if whole { 199 } else { 0 });
            assert_eq!(said.metadata.id, 2);
        }
        let mut answer = query;
        answer.metadata.message_type = MessageType::Response;
        let bytes = answer.to_vec().expect("bytes");
        assert_eq!(dns.reply(&bytes, Road::Udp, HERE).await, None);
        crate::etcd_facade::tests::stop(store).await;
    }
}
