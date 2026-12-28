//! Where a request engenho makes on a cluster object's behalf goes.
//!
//! An admission webhook, a conversion webhook and an aggregated API server
//! name their server the same two ways: a `url`, or a Service of this
//! cluster. A Service is dialled at one of its ready endpoints and never at
//! its cluster IP: only a node with a kernel datapath can reach a cluster IP,
//! and a Mac has none. The name the certificate is checked against stays the
//! Service's own, `<name>.<namespace>.svc`.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use engenho_store::StoreMesh;
use engenho_store::resource::ResourceKey;
use serde_json::Value;

/// A Service reference: `{namespace, name, path?, port?}`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[allow(missing_docs)]
pub struct ServiceRef {
    pub namespace: String,
    pub name: String,
    pub path: Option<String>,
    pub port: Option<u16>,
}

impl ServiceRef {
    /// Read a `clientConfig.service` object.
    #[must_use]
    pub fn read(service: &Value) -> Option<Self> {
        let text = |key: &str| service.get(key).and_then(Value::as_str).map(str::to_string);
        Some(Self {
            namespace: text("namespace")?,
            name: text("name")?,
            path: text("path"),
            port: service
                .get("port")
                .and_then(Value::as_u64)
                .and_then(|p| u16::try_from(p).ok()),
        })
    }

    /// The Service port to reach; 443 unless said.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port.unwrap_or(443)
    }

    /// The name its certificate must carry.
    #[must_use]
    pub fn host(&self) -> String {
        [self.name.as_str(), self.namespace.as_str(), "svc"].join(".")
    }

    fn url(&self) -> String {
        let path = self.path.as_deref().unwrap_or("/");
        let slash = if path.starts_with('/') { "" } else { "/" };
        ["https://", &self.host(), slash, path].concat()
    }
}

/// A server to call: the URL, whose host is the name its certificate must
/// carry, and the address to dial when that name is not one DNS knows.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(missing_docs)]
pub struct Destination {
    pub url: String,
    pub dial: Option<SocketAddr>,
}

impl Destination {
    /// A server named by a URL.
    #[must_use]
    pub fn url(url: &str) -> Self {
        Self {
            url: url.to_string(),
            dial: None,
        }
    }

    /// `service`, dialled at `address`.
    #[must_use]
    pub fn service(service: &ServiceRef, address: SocketAddr) -> Self {
        Self {
            url: service.url(),
            dial: Some(address),
        }
    }
}

/// Finds an address that serves a Service port.
#[async_trait]
pub trait ServiceResolver: Send + Sync {
    /// # Errors
    /// Why nothing serves it.
    async fn address(&self, service: &ServiceRef) -> Result<SocketAddr, String>;
}

/// Reads the Service and its endpoints from the store, and takes turns
/// between the ready ones.
pub struct StoreServiceResolver {
    store: Arc<StoreMesh>,
    turn: AtomicUsize,
}

impl StoreServiceResolver {
    #[allow(missing_docs)]
    #[must_use]
    pub fn new(store: Arc<StoreMesh>) -> Self {
        Self {
            store,
            turn: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl ServiceResolver for StoreServiceResolver {
    async fn address(&self, wanted: &ServiceRef) -> Result<SocketAddr, String> {
        let key = |kind| ResourceKey::namespaced("", "v1", kind, &wanted.namespace, &wanted.name);
        let service = self.store.get(&key("Service")).await;
        let endpoints = self.store.get(&key("Endpoints")).await;
        ready_address(
            service.as_ref(),
            endpoints.as_ref(),
            wanted.port(),
            self.turn.fetch_add(1, Ordering::Relaxed),
        )
    }
}

/// The `turn`-th ready address behind `port` of `service`.
///
/// # Errors
/// Which of the four things was missing.
pub fn ready_address(
    service: Option<&Value>,
    endpoints: Option<&Value>,
    port: u16,
    turn: usize,
) -> Result<SocketAddr, String> {
    let service = service.ok_or_else(|| "the Service does not exist".to_string())?;
    let rows = |at: Option<&Value>| at.and_then(Value::as_array).cloned().unwrap_or_default();
    let named = |row: &Value| {
        row.get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let number = |row: &Value| {
        row.get("port")
            .and_then(Value::as_u64)
            .and_then(|p| u16::try_from(p).ok())
    };
    let name = rows(service.pointer("/spec/ports"))
        .iter()
        .find(|row| number(row) == Some(port))
        .map(named)
        .ok_or_else(|| ["the Service has no port ", &port.to_string()].concat())?;
    let mut ready: Vec<SocketAddr> = Vec::new();
    for subset in rows(endpoints.and_then(|e| e.get("subsets"))) {
        let Some(target) = rows(subset.get("ports"))
            .iter()
            .find(|row| named(row) == name)
            .and_then(number)
        else {
            continue;
        };
        ready.extend(
            rows(subset.get("addresses"))
                .iter()
                .filter_map(|a| a.get("ip")?.as_str()?.parse::<IpAddr>().ok())
                .map(|ip| SocketAddr::new(ip, target)),
        );
    }
    ready
        .get(turn.checked_rem(ready.len()).unwrap_or_default())
        .copied()
        .ok_or_else(|| "the Service has no ready endpoint".to_string())
}

/// A resolver over a fixed table, for tests.
#[derive(Clone, Default)]
pub struct MockServiceResolver {
    addresses: std::collections::BTreeMap<(String, String), IpAddr>,
}

impl MockServiceResolver {
    #[allow(missing_docs)]
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// `namespace/name` is served at `ip`, on the port asked for.
    ///
    /// # Panics
    /// When `ip` is not an address.
    #[must_use]
    pub fn with(mut self, namespace: &str, name: &str, ip: &str) -> Self {
        self.addresses.insert(
            (namespace.to_string(), name.to_string()),
            ip.parse().expect("an address"),
        );
        self
    }
}

#[async_trait]
impl ServiceResolver for MockServiceResolver {
    async fn address(&self, wanted: &ServiceRef) -> Result<SocketAddr, String> {
        self.addresses
            .get(&(wanted.namespace.clone(), wanted.name.clone()))
            .map(|ip| SocketAddr::new(*ip, wanted.port()))
            .ok_or_else(|| "the Service has no ready endpoint".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn service() -> Value {
        json!({ "spec": { "ports": [
            { "name": "metrics", "port": 9000 },
            { "name": "https", "port": 443, "targetPort": 9443 }
        ] } })
    }

    #[test]
    fn a_service_is_reached_on_the_port_its_pods_serve() {
        let endpoints = json!({ "subsets": [{
            "addresses": [{ "ip": "10.0.0.1" }, { "ip": "10.0.0.2" }],
            "ports": [{ "name": "metrics", "port": 9090 }, { "name": "https", "port": 9443 }]
        }] });
        let at = |turn| ready_address(Some(&service()), Some(&endpoints), 443, turn).unwrap();
        assert_eq!(at(0), "10.0.0.1:9443".parse().unwrap());
        assert_eq!(at(1), "10.0.0.2:9443".parse().unwrap());
        assert_eq!(at(2), at(0), "the ready ones take turns");
    }

    #[test]
    fn what_is_missing_is_said() {
        let none_ready = json!({ "subsets": [{
            "notReadyAddresses": [{ "ip": "10.0.0.1" }],
            "ports": [{ "name": "https", "port": 9443 }]
        }] });
        for (service, endpoints, port, says) in [
            (None, None, 443, "does not exist"),
            (Some(service()), None, 8443, "no port 8443"),
            (Some(service()), None, 443, "no ready endpoint"),
            (Some(service()), Some(none_ready), 443, "no ready endpoint"),
        ] {
            let refused = ready_address(service.as_ref(), endpoints.as_ref(), port, 0).unwrap_err();
            assert!(refused.contains(says), "{refused}");
        }
    }

    #[test]
    fn the_name_checked_is_the_services_own() {
        let service = ServiceRef::read(&json!({
            "namespace": "mesh", "name": "injector", "path": "mutate"
        }))
        .unwrap();
        let to = Destination::service(&service, "10.0.0.1:9443".parse().unwrap());
        assert_eq!(to.url, "https://injector.mesh.svc/mutate");
    }
}
