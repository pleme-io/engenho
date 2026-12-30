//! `EndpointsController` — materializes Endpoints **and** `EndpointSlice`
//! objects from Service selectors + matching Pod IPs.
//!
//! K8s rule: for each Service, find Pods in the same namespace
//! whose labels satisfy `service.spec.selector` AND are ready
//! AND have a `status.podIP`. Materialize one Endpoints object
//! (same name + namespace as the Service) with the Pod IPs in
//! `subsets[].addresses`.
//!
//! ## `EndpointSlice` (discovery.k8s.io/v1)
//!
//! In addition to the legacy Endpoints object, the controller emits ONE
//! `discovery.k8s.io/v1` `EndpointSlice` per Service — the modern endpoint-
//! publishing kind kube-proxy + many controllers consume. Both objects
//! are derived from the SAME selector→pod resolution (no fork): the slice
//! is a parallel projection of the identical `(ip, pod_name)` set. The
//! slice carries the upstream-required `kubernetes.io/service-name` label
//! + an owner reference back to the Service, and is named `<service>`
//! (engenho emits exactly one slice per Service; upstream shards into
//! `<service>-<hash>` only above 1000 endpoints — a typed follow-up).
//!
//! This is the FIRST selector-based controller in engenho-controllers
//! (vs the owner-ref-based ReplicaSet/Deployment/GC). It validates
//! that the Controller trait is general — the trait knows nothing
//! about ownership; selector matching is just a different
//! reconciliation predicate.

use std::sync::Arc;

use async_trait::async_trait;
use engenho_store::{
    StoreMesh,
    command::{Reason, ResourceCommand},
    resource::ResourceKey,
};
use serde_json::{Value, json};
use tracing::debug;

use crate::controller::{Controller, ReconcileOutcome};
use crate::create_stamp::{CreateClock, stamp_create_timestamp, wall_clock};
use crate::effect::Effect;
use crate::error::ControllerError;
use crate::event_recorder::Reason as EventReason;
use crate::meta::ObjectMeta;
use crate::owner::{owner_ref_for, set_owner_reference};
use crate::reads::{DeclaresReads, Reads, gvk};
use crate::selector::{matches_labels, service_selector};
use crate::status::pod_is_ready;
use crate::sweep::{ObjectOutcome, Sweep, impl_sweep_event_sink};

pub struct EndpointsController {
    store: Arc<StoreMesh>,
    namespace: Option<String>,
    /// Boundary clock read ONCE per created Endpoints object to freeze
    /// `metadata.creationTimestamp` into the replicated `Put` (see
    /// [`crate::create_stamp`]). Production = [`wall_clock`]; unit tests
    /// pin a fixed instant via [`Self::with_clock`].
    create_clock: CreateClock,
    /// Per-Service isolation (`FailedToUpdateEndpoint` on an Item failure).
    sweep: Sweep,
    /// The port every member serves the API on, where others can reach it.
    api_port: Option<u16>,
}

/// The Service that stands for the API servers; no pod backs it.
fn is_api_server(key: &ResourceKey) -> bool {
    key.namespace.as_deref() == Some("default") && key.name == "kubernetes"
}

/// Where the nodes that are ready are found by others, in order.
fn node_addresses<'a>(nodes: impl Iterator<Item = &'a Value>) -> Vec<String> {
    let mut found: Vec<std::net::IpAddr> = nodes
        .filter(|node| pod_is_ready(node))
        .filter_map(|node| {
            node.pointer("/status/addresses")?
                .as_array()?
                .iter()
                .find(|a| a["type"] == "InternalIP")?["address"]
                .as_str()?
                .parse()
                .ok()
        })
        .filter(|ip: &std::net::IpAddr| ip.is_ipv4() && !ip.is_loopback() && !ip.is_unspecified())
        .collect();
    found.sort_unstable();
    found.dedup();
    found.iter().map(ToString::to_string).collect()
}

impl_sweep_event_sink!(EndpointsController);

impl EndpointsController {
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, namespace: Option<String>) -> Self {
        Self::with_clock(store, namespace, wall_clock)
    }

    /// Construct with a pinned [`CreateClock`] — the unit-test determinism seam
    /// for the `creationTimestamp` boundary stamp.
    #[must_use]
    pub fn with_clock(
        store: Arc<StoreMesh>,
        namespace: Option<String>,
        clock: CreateClock,
    ) -> Self {
        Self {
            store,
            namespace,
            create_clock: clock,
            sweep: Sweep::new("endpoint-controller", EventReason::FailedToUpdateEndpoint),
            api_port: None,
        }
    }

    /// Say where the API servers are, under the Service `kubernetes`, on this
    /// port. `None` says nothing: nobody but this machine can reach them.
    #[must_use]
    pub const fn with_api_port(mut self, port: Option<u16>) -> Self {
        self.api_port = port;
        self
    }

    async fn reconcile_api_servers(&self, port: u16) -> Result<ObjectOutcome, ControllerError> {
        let nodes = self.store.list("", "v1", "Node", None).await;
        let addresses = node_addresses(nodes.iter().map(|(_, node)| node));
        if addresses.is_empty() {
            return Ok(ObjectOutcome::SKIPPED);
        }
        let ports = json!([{ "name": "https", "port": port, "protocol": "TCP" }]);
        let told: Vec<Value> = addresses.iter().map(|ip| json!({ "ip": ip })).collect();
        let endpoints = json!({
            "kind": "Endpoints",
            "apiVersion": "v1",
            "metadata": { "name": "kubernetes", "namespace": "default",
                "labels": { "endpointslice.kubernetes.io/skip-mirror": "true" } },
            "subsets": [{ "addresses": told, "ports": ports }],
        });
        let slice = json!({
            "kind": "EndpointSlice",
            "apiVersion": "discovery.k8s.io/v1",
            "metadata": { "name": "kubernetes", "namespace": "default",
                "labels": { "kubernetes.io/service-name": "kubernetes" } },
            "addressType": "IPv4",
            "endpoints": [{ "addresses": addresses, "conditions": { "ready": true } }],
            "ports": ports,
        });
        let first = self
            .put_when_changed(endpoints, "", "Endpoints", subsets_equivalent)
            .await?;
        let second = self
            .put_when_changed(
                slice,
                "discovery.k8s.io",
                "EndpointSlice",
                slice_bodies_equivalent,
            )
            .await?;
        Ok(ObjectOutcome::from(first.and(second)))
    }

    async fn put_when_changed(
        &self,
        mut body: Value,
        group: &str,
        kind: &str,
        same: fn(&Value, &Value) -> bool,
    ) -> Result<Effect, ControllerError> {
        let key = ResourceKey::namespaced(group, "v1", kind, "default", "kubernetes");
        match self.store.get(&key).await {
            Some(held) if same(&held, &body) => return Ok(Effect::Unchanged),
            Some(_) => {}
            None => {
                stamp_create_timestamp(&mut body, self.create_clock);
            }
        }
        let applied = self
            .store
            .propose(ResourceCommand::put(key, body, Reason::Controller))
            .await?;
        Ok(Effect::of(applied.op))
    }

    /// Pod's IP from `status.podIP`. Returns None for unbound
    /// pods (no status yet) or for pods missing the field.
    fn pod_ip(pod: &Value) -> Option<&str> {
        pod.get("status")
            .and_then(|s| s.get("podIP"))
            .and_then(|i| i.as_str())
    }

    /// The name a pod has under the Service its `subdomain` names.
    fn hostname_under<'a>(pod: &'a Value, service: &str) -> Option<&'a str> {
        let said = |path: &str| pod.pointer(path).and_then(Value::as_str);
        said("/spec/hostname")
            .filter(|name| !name.is_empty() && said("/spec/subdomain") == Some(service))
    }

    /// Whether a pod is told to those who ask for the Service: when it is
    /// ready, or at once where the Service says so and the pod has not ended.
    /// One that is being deleted is told to nobody.
    fn is_told(service: &Value, pod: &Value) -> bool {
        let phase = pod.pointer("/status/phase").and_then(Value::as_str);
        if pod.is_terminating() {
            return false;
        }
        pod_is_ready(pod)
            || (service.pointer("/spec/publishNotReadyAddresses") == Some(&Value::Bool(true))
                && !matches!(phase, Some("Succeeded" | "Failed")))
    }

    /// Resolve a Service's ports to the POD-SIDE ports an Endpoints object
    /// must publish.
    ///
    /// **`subsets[].ports[].port` is the TARGET port, not the service port.**
    /// Getting this wrong does not produce an error anywhere: the Endpoints
    /// object is well-formed, the Service looks healthy, and the datapath
    /// faithfully DNATs to a port nothing listens on. Measured on rio
    /// 2026-09-15 — Flux's source-controller Service is
    /// `port: 80, targetPort: "http"` and the container serves 9090.
    /// engenho published `port: 80`, so every connection to the `ClusterIP`
    /// was refused while the pod answered 200 on its real port, and
    /// kustomize-controller could never fetch an artifact.
    ///
    /// Three cases, and the middle one is the one that bites:
    ///   * `targetPort` absent      -> the service port (upstream's default)
    ///   * `targetPort` a STRING    -> the containerPort with that NAME
    ///   * `targetPort` an integer  -> itself
    ///
    /// A named port is resolved against the pods actually backing the
    /// Service. If no backing container declares the name, the port is
    /// dropped rather than guessed: publishing a wrong number produces a
    /// silent blackhole, publishing nothing produces a Service with no port,
    /// which is at least visible.
    fn resolve_service_ports(svc: &Value, pods: &[&Value]) -> Vec<Value> {
        svc.get("spec")
            .and_then(|s| s.get("ports"))
            .and_then(|p| p.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|p| {
                        let protocol = p.get("protocol").cloned().unwrap_or_else(|| json!("TCP"));
                        let name = p.get("name").cloned().unwrap_or(Value::Null);
                        let resolved = match p.get("targetPort") {
                            None | Some(Value::Null) => p.get("port").and_then(Value::as_i64),
                            Some(Value::Number(n)) => n.as_i64(),
                            Some(Value::String(named)) => Self::container_port_named(pods, named),
                            Some(_) => None,
                        }?;
                        Some(json!({ "name": name, "port": resolved, "protocol": protocol }))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The `containerPort` declared under `name` by any container of any
    /// backing pod. Upstream resolves per-pod; engenho publishes one subset,
    /// so the first match wins — which is correct whenever the backing pods
    /// share a template, and every Service selecting a single workload does.
    fn container_port_named(pods: &[&Value], name: &str) -> Option<i64> {
        pods.iter()
            .filter_map(|pod| pod.get("spec")?.get("containers")?.as_array())
            .flatten()
            .filter_map(|c| c.get("ports")?.as_array())
            .flatten()
            .find(|port| port.get("name").and_then(Value::as_str) == Some(name))
            .and_then(|port| port.get("containerPort").and_then(Value::as_i64))
    }

    /// The pods a Service sends to, together where they answer on the same
    /// ports: a named port may be another number in each of them.
    fn groups<'a>(svc: &Value, pods: &[&'a Value]) -> Vec<(Vec<Value>, Vec<&'a Value>)> {
        let mut groups: Vec<(Vec<Value>, Vec<&Value>)> = Vec::new();
        for pod in pods {
            let ports = Self::resolve_service_ports(svc, &[pod]);
            match groups.iter_mut().find(|(held, _)| *held == ports) {
                Some((_, members)) => members.push(pod),
                None => groups.push((ports, vec![pod])),
            }
        }
        for (_, members) in &mut groups {
            members.sort_by_key(|pod| (Self::pod_ip(pod), pod.name()));
        }
        groups.sort_by_key(|(ports, _)| Value::from(ports.clone()).to_string());
        groups
    }

    fn target_ref(pod: &Value) -> Value {
        let mut target = json!({ "kind": "Pod", "name": pod.name() });
        for (field, value) in [("namespace", pod.namespace()), ("uid", pod.uid())] {
            if let Some(value) = value {
                target[field] = json!(value);
            }
        }
        target
    }

    /// The Endpoints of a Service from the pods it may send to. One that is
    /// not ready is told apart from those that are.
    fn endpoints_of(svc: &Value, pods: &[&Value]) -> Value {
        let name = svc.name().unwrap_or_default();
        let addresses = |members: &[&Value], ready: bool| -> Vec<Value> {
            members
                .iter()
                .filter(|pod| Self::is_told(svc, pod) == ready)
                .filter_map(|pod| {
                    let mut address = json!({
                        "ip": Self::pod_ip(pod)?,
                        "targetRef": Self::target_ref(pod),
                    });
                    if let Some(node) = pod.pointer("/spec/nodeName") {
                        address["nodeName"] = node.clone();
                    }
                    if let Some(hostname) = Self::hostname_under(pod, name) {
                        address["hostname"] = json!(hostname);
                    }
                    Some(address)
                })
                .collect()
        };
        let subsets: Vec<Value> = Self::groups(svc, pods)
            .into_iter()
            .filter_map(|(ports, members)| {
                let mut subset = json!({ "ports": ports });
                let (ready, not_ready) = (addresses(&members, true), addresses(&members, false));
                if ready.is_empty() && not_ready.is_empty() {
                    return None;
                }
                if !ready.is_empty() {
                    subset["addresses"] = Value::Array(ready);
                }
                if !not_ready.is_empty() {
                    subset["notReadyAddresses"] = Value::Array(not_ready);
                }
                Some(subset)
            })
            .collect();
        let mut endpoints = json!({
            "kind": "Endpoints",
            "apiVersion": "v1",
            "metadata": {
                "name": name,
                "labels": labels_with(svc, [(MANAGED_BY_ENDPOINTS, "endpoint-controller")]),
            },
        });
        if !subsets.is_empty() {
            endpoints["subsets"] = Value::Array(subsets);
        }
        endpoints
    }

    /// The same as slices: one for each set of ports, and one with nobody in
    /// it when nobody answers.
    fn slices_of(svc: &Value, pods: &[&Value]) -> Vec<Value> {
        let name = svc.name().unwrap_or_default();
        let mut groups = Self::groups(svc, pods);
        if groups.is_empty() {
            groups.push((Vec::new(), Vec::new()));
        }
        groups
            .into_iter()
            .enumerate()
            .map(|(at, (ports, members))| {
                let endpoints: Vec<Value> = members
                    .iter()
                    .filter_map(|pod| {
                        let serving = pod_is_ready(pod);
                        let mut endpoint = json!({
                            "addresses": [Self::pod_ip(pod)?],
                            "conditions": {
                                "ready": Self::is_told(svc, pod),
                                "serving": serving,
                                "terminating": pod.is_terminating(),
                            },
                            "targetRef": Self::target_ref(pod),
                        });
                        if let Some(node) = pod.pointer("/spec/nodeName") {
                            endpoint["nodeName"] = node.clone();
                        }
                        if let Some(hostname) = Self::hostname_under(pod, name) {
                            endpoint["hostname"] = json!(hostname);
                        }
                        Some(endpoint)
                    })
                    .collect();
                json!({
                    "kind": "EndpointSlice",
                    "apiVersion": "discovery.k8s.io/v1",
                    "metadata": {
                        "name": slice_name(name, at, &ports),
                        "labels": labels_with(
                            svc,
                            [(SERVICE_NAME, name), (MANAGED_BY, SLICES_OF_SERVICES)],
                        ),
                    },
                    "addressType": "IPv4",
                    "endpoints": endpoints,
                    "ports": named_ports(&ports),
                })
            })
            .collect()
    }

    /// The slices that say what an Endpoints somebody else wrote says.
    fn mirrored(service: &str, endpoints: &Value) -> Vec<Value> {
        let conditions = |ready: bool| json!({ "ready": ready });
        endpoints["subsets"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(at, subset)| {
                let ports = subset["ports"].as_array().cloned().unwrap_or_default();
                let told = [("addresses", true), ("notReadyAddresses", false)]
                    .into_iter()
                    .flat_map(|(field, ready)| {
                        subset[field]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .map(move |address| {
                                let mut endpoint = json!({
                                    "addresses": [address["ip"]],
                                    "conditions": conditions(ready),
                                });
                                for field in ["targetRef", "nodeName", "hostname"] {
                                    if !address[field].is_null() {
                                        endpoint[field] = address[field].clone();
                                    }
                                }
                                endpoint
                            })
                    })
                    .collect::<Vec<_>>();
                let hash = blake3::hash(format!("{service}/{at}").as_bytes()).to_hex();
                json!({
                    "kind": "EndpointSlice",
                    "apiVersion": "discovery.k8s.io/v1",
                    "metadata": {
                        "name": format!("{service}-{}", &hash.as_str()[..5]),
                        "labels": labels_with(
                            endpoints,
                            [(SERVICE_NAME, service), (MANAGED_BY, SLICES_OF_ENDPOINTS)],
                        ),
                    },
                    "addressType": "IPv4",
                    "endpoints": told,
                    "ports": named_ports(&ports),
                })
            })
            .collect()
    }

    /// Make the slices `manager` keeps for a Service these and no others.
    async fn settle_slices(
        &self,
        namespace: &str,
        service: &str,
        manager: &str,
        wanted: Vec<Value>,
        owner: Option<crate::owner::OwnerReference>,
    ) -> Result<Effect, ControllerError> {
        let scope = engenho_store::ListScope::new(
            "discovery.k8s.io",
            "v1",
            "EndpointSlice",
            Some(namespace),
        );
        let ours = |slice: &Value| {
            let labels = &slice["metadata"]["labels"];
            labels[SERVICE_NAME] == service
                && (labels[MANAGED_BY] == manager
                    || (labels[MANAGED_BY].is_null()
                        && manager == SLICES_OF_SERVICES
                        && slice.name() == Some(service)))
        };
        let held = self.store.list_where(scope, ours).await;
        let mut effect = Effect::Unchanged;
        for mut slice in wanted.iter().cloned() {
            let name = slice.name().unwrap_or_default().to_string();
            let live = held.iter().find(|(key, _)| key.name == name);
            if let Some((_, live)) = live
                && slice_bodies_equivalent(live, &slice)
                && live["metadata"]["labels"] == slice["metadata"]["labels"]
            {
                continue;
            }
            if let Some(owner) = &owner {
                set_owner_reference(&mut slice, owner.clone())?;
            }
            if live.is_none() {
                stamp_create_timestamp(&mut slice, self.create_clock);
            }
            let key = ResourceKey::namespaced(
                "discovery.k8s.io",
                "v1",
                "EndpointSlice",
                namespace,
                &name,
            );
            let put = ResourceCommand::put(key, slice, Reason::Controller);
            effect = effect.and(Effect::of(self.store.propose(put).await?.op));
        }
        for (key, _) in held {
            if !wanted.iter().any(|slice| slice.name() == Some(&key.name)) {
                let gone = ResourceCommand::delete(key, Reason::Controller);
                effect = effect.and(Effect::of(self.store.propose(gone).await?.op));
            }
        }
        Ok(effect)
    }
}

const SERVICE_NAME: &str = "kubernetes.io/service-name";
const MANAGED_BY: &str = "endpointslice.kubernetes.io/managed-by";
const MANAGED_BY_ENDPOINTS: &str = "endpoints.kubernetes.io/managed-by";
const SLICES_OF_SERVICES: &str = "endpointslice-controller.k8s.io";
const SLICES_OF_ENDPOINTS: &str = "endpointslicemirroring-controller.k8s.io";
const NOT_MIRRORED: &str = "endpointslice.kubernetes.io/skip-mirror";

fn labels_with<const N: usize>(of: &Value, more: [(&str, &str); N]) -> Value {
    let mut labels = of["metadata"]["labels"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    labels.extend(more.map(|(name, value)| (name.to_string(), json!(value))));
    Value::Object(labels)
}

fn slice_name(service: &str, at: usize, ports: &[Value]) -> String {
    if at == 0 {
        return service.to_string();
    }
    let hash = blake3::hash(Value::from(ports.to_vec()).to_string().as_bytes()).to_hex();
    format!("{service}-{}", &hash.as_str()[..5])
}

/// A slice names every port, one that has no name with an empty one.
fn named_ports(ports: &[Value]) -> Vec<Value> {
    ports
        .iter()
        .map(|port| {
            json!({
                "name": port["name"].as_str().unwrap_or_default(),
                "port": port["port"],
                "protocol": port["protocol"].as_str().unwrap_or("TCP"),
            })
        })
        .collect()
}

/// The Services it projects, the Pods their selectors match, and the
/// Endpoints and `EndpointSlice` it compares against before writing.
impl DeclaresReads for EndpointsController {
    fn reads(&self) -> Reads {
        Reads::of(&[
            gvk("", "v1", "Service"),
            gvk("", "v1", "Pod"),
            gvk("", "v1", "Node"),
            gvk("", "v1", "Endpoints"),
            gvk("discovery.k8s.io", "v1", "EndpointSlice"),
        ])
    }
}

#[async_trait]
impl Controller for EndpointsController {
    fn name(&self) -> &'static str {
        "endpoints"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let services = self
            .store
            .list("", "v1", "Service", self.namespace.as_deref())
            .await;
        // Each Service isolated: an Item failure is announced on that
        // Service and the rest still converge; a store failure ends the
        // tick, as before.
        let report = self
            .sweep
            .run(&services, |svc_key, svc_value| async move {
                ObjectOutcome::settle(self.reconcile_service(svc_key, svc_value).await)
            })
            .await?;
        Ok(ReconcileOutcome::from(report))
    }
}

impl EndpointsController {
    /// One Service's `Endpoints` + `EndpointSlice`.
    async fn reconcile_service(
        &self,
        svc_key: &ResourceKey,
        svc_value: &Value,
    ) -> Result<ObjectOutcome, ControllerError> {
        if let Some(port) = self.api_port
            && is_api_server(svc_key)
        {
            return self.reconcile_api_servers(port).await;
        }
        let endpoints_ns = svc_key.namespace.as_deref().unwrap_or("default");
        let svc_name = svc_value.name().unwrap_or("");
        let endpoints_key = ResourceKey::namespaced("", "v1", "Endpoints", endpoints_ns, svc_name);
        if svc_value["spec"]["type"] == "ExternalName" {
            return Ok(ObjectOutcome::SKIPPED);
        }
        let Some(selector) = service_selector(svc_value)
            .filter(|selector| selector.as_object().is_some_and(|s| !s.is_empty()))
        else {
            // Somebody else says who answers it, and is told the new way too.
            let endpoints = self
                .store
                .get(&endpoints_key)
                .await
                .filter(|e| e["metadata"]["labels"][NOT_MIRRORED] != "true");
            let wanted = endpoints
                .as_ref()
                .map(|endpoints| Self::mirrored(svc_name, endpoints))
                .unwrap_or_default();
            let owner = endpoints
                .as_ref()
                .and_then(|endpoints| owner_ref_for(endpoints, "v1", "Endpoints"));
            let effect = self
                .settle_slices(endpoints_ns, svc_name, SLICES_OF_ENDPOINTS, wanted, owner)
                .await?;
            return Ok(ObjectOutcome::from(effect));
        };
        let Some(owner_ref) = owner_ref_for(svc_value, "v1", "Service") else {
            return Ok(ObjectOutcome::SKIPPED);
        };
        let scope = engenho_store::ListScope::new("", "v1", "Pod", Some(endpoints_ns));
        let matched = self
            .store
            .list_where(scope, |pod| {
                matches_labels(pod, selector) && Self::pod_ip(pod).is_some() && !is_over(pod)
            })
            .await;
        let pods: Vec<&Value> = matched.iter().map(|(_, pod)| pod).collect();
        let slices = self
            .settle_slices(
                endpoints_ns,
                svc_name,
                SLICES_OF_SERVICES,
                Self::slices_of(svc_value, &pods),
                Some(owner_ref.clone()),
            )
            .await?;

        let staying: Vec<&Value> = pods.into_iter().filter(|p| !p.is_terminating()).collect();
        let existing = self.store.get(&endpoints_key).await;
        let mut new_endpoints = Self::endpoints_of(svc_value, &staying);
        set_owner_reference(&mut new_endpoints, owner_ref)?;
        if let Some(ref current) = existing {
            if subsets_equivalent(current, &new_endpoints)
                && current["metadata"]["labels"] == new_endpoints["metadata"]["labels"]
            {
                return Ok(ObjectOutcome::from(slices));
            }
        } else {
            stamp_create_timestamp(&mut new_endpoints, self.create_clock);
        }
        debug!(svc = %svc_key.label(), pods = staying.len(), "writing endpoints");
        let applied = self
            .store
            .propose(ResourceCommand::Put {
                key: endpoints_key,
                value: new_endpoints,
                expected: None,
                reason: Reason::Controller,
            })
            .await?;
        Ok(ObjectOutcome::from(slices.and(Effect::of(applied.op))))
    }
}

/// A pod that ran to its end answers nobody.
fn is_over(pod: &Value) -> bool {
    matches!(
        pod.pointer("/status/phase").and_then(Value::as_str),
        Some("Succeeded" | "Failed")
    )
}

/// Compare two Endpoints values for subset equivalence (ignores
/// metadata.resourceVersion, uid, etc. which the store auto-fills).
fn subsets_equivalent(a: &Value, b: &Value) -> bool {
    a.get("subsets") == b.get("subsets")
}

/// Compare two `EndpointSlice` values for body equivalence — the
/// `endpoints` + `ports` + `addressType` carry the load-bearing state;
/// metadata.resourceVersion/uid (store-filled) is ignored so a re-tick
/// with the same pods is a no-op.
fn slice_bodies_equivalent(a: &Value, b: &Value) -> bool {
    a.get("endpoints") == b.get("endpoints")
        && a.get("ports") == b.get("ports")
        && a.get("addressType") == b.get("addressType")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pod_ip_reads_status_podip() {
        let p = json!({"status": {"podIP": "10.0.0.1"}});
        assert_eq!(EndpointsController::pod_ip(&p), Some("10.0.0.1"));
    }

    #[test]
    fn pod_ip_none_when_missing() {
        assert!(EndpointsController::pod_ip(&json!({})).is_none());
        assert!(EndpointsController::pod_ip(&json!({"status": {}})).is_none());
    }

    #[test]
    fn pod_is_ready_true_when_condition_true() {
        let p = json!({
            "status": {
                "conditions": [{"type": "Ready", "status": "True"}]
            }
        });
        assert!(crate::status::pod_is_ready(&p));
    }

    #[test]
    fn pod_is_ready_false_when_condition_false() {
        let p = json!({
            "status": {
                "conditions": [{"type": "Ready", "status": "False"}]
            }
        });
        assert!(!crate::status::pod_is_ready(&p));
    }

    #[test]
    fn pod_is_ready_false_when_no_status() {
        let p = json!({"metadata": {"name": "p"}});
        assert!(!crate::status::pod_is_ready(&p));
    }

    /// The exact Service that broke rio: `port: 80, targetPort: "http"`, a
    /// container serving 9090. Publishing 80 gives a well-formed Endpoints,
    /// a healthy-looking Service, and a datapath that DNATs to a port
    /// nothing listens on.
    #[test]
    fn a_named_target_port_resolves_to_the_container_port() {
        let svc = json!({
            "metadata": {"name": "source-controller"},
            "spec": {
                "selector": {"app": "source-controller"},
                "ports": [{"name": "http", "port": 80, "targetPort": "http", "protocol": "TCP"}]
            }
        });
        let pod = json!({
            "metadata": {"name": "source-controller-0"},
            "spec": {"containers": [{"name": "manager", "ports": [{"name": "http", "containerPort": 9090}]}]}
        });
        let ports = EndpointsController::resolve_service_ports(&svc, &[&pod]);
        assert_eq!(ports.len(), 1);
        assert_eq!(
            ports[0].get("port").unwrap(),
            9090,
            "the pod-side port, not the service port: {ports:?}"
        );
        assert_eq!(ports[0].get("name").unwrap(), "http");
        assert_eq!(ports[0].get("protocol").unwrap(), "TCP");
    }

    #[test]
    fn slice_bodies_equivalent_ignores_metadata() {
        let a = json!({"metadata": {"resourceVersion": "5"},
                       "addressType": "IPv4", "endpoints": [{"addresses": ["10.0.0.1"]}],
                       "ports": [{"port": 80}]});
        let b = json!({"metadata": {"resourceVersion": "99"},
                       "addressType": "IPv4", "endpoints": [{"addresses": ["10.0.0.1"]}],
                       "ports": [{"port": 80}]});
        assert!(slice_bodies_equivalent(&a, &b));
        let c = json!({"addressType": "IPv4",
                       "endpoints": [{"addresses": ["10.0.0.2"]}], "ports": [{"port": 80}]});
        assert!(!slice_bodies_equivalent(&a, &c));
    }

    #[test]
    fn subsets_equivalent_compares_only_subsets() {
        let a = json!({"metadata": {"resourceVersion": "5"}, "subsets": [{"x": 1}]});
        let b = json!({"metadata": {"resourceVersion": "99"}, "subsets": [{"x": 1}]});
        assert!(subsets_equivalent(&a, &b));
        let c = json!({"subsets": [{"x": 2}]});
        assert!(!subsets_equivalent(&a, &c));
    }

    fn answering(name: &str, ip: &str, port: i64, ready: &str) -> Value {
        json!({
            "metadata": { "name": name, "namespace": "n", "uid": name },
            "spec": { "nodeName": "ant", "containers": [
                { "name": "c", "ports": [{ "name": "http", "containerPort": port }] }] },
            "status": { "podIP": ip, "conditions": [{ "type": "Ready", "status": ready }] },
        })
    }

    #[test]
    fn who_answers_a_service_is_told_both_ways_and_who_does_not_yet_apart() {
        let svc = json!({ "metadata": { "name": "web", "labels": { "tier": "front" } },
            "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": "http" }] } });
        let (b, a) = (
            answering("b", "10.0.0.2", 9090, "True"),
            answering("a", "10.0.0.1", 9090, "False"),
        );
        let endpoints = EndpointsController::endpoints_of(&svc, &[&b, &a]);
        let subset = &endpoints["subsets"][0];
        assert_eq!(subset["ports"][0]["port"], 9090);
        assert_eq!(subset["addresses"][0]["ip"], "10.0.0.2");
        assert_eq!(subset["addresses"][0]["targetRef"]["uid"], "b");
        assert_eq!(subset["notReadyAddresses"][0]["ip"], "10.0.0.1");
        let slices = EndpointsController::slices_of(&svc, &[&b, &a]);
        assert_eq!(slices.len(), 1);
        let labels = &slices[0]["metadata"]["labels"];
        assert_eq!(labels[SERVICE_NAME], "web");
        assert_eq!(labels[MANAGED_BY], SLICES_OF_SERVICES);
        assert_eq!(labels["tier"], "front");
        assert_eq!(slices[0]["ports"][0]["port"], 9090);
        let told = slices[0]["endpoints"].as_array().unwrap();
        assert_eq!(told[0]["conditions"]["ready"], false);
        assert_eq!(told[1]["conditions"]["ready"], true);
        assert_eq!(told[1]["nodeName"], "ant");
        let nobody = EndpointsController::slices_of(&svc, &[]);
        assert_eq!(nobody[0]["endpoints"], json!([]));
    }

    #[test]
    fn a_port_that_is_another_number_in_another_pod_is_told_apart() {
        let svc = json!({ "metadata": { "name": "web" },
            "spec": { "ports": [{ "name": "http", "port": 80, "targetPort": "http" }] } });
        let (a, b) = (
            answering("a", "10.0.0.1", 9090, "True"),
            answering("b", "10.0.0.2", 9091, "True"),
        );
        let endpoints = EndpointsController::endpoints_of(&svc, &[&a, &b]);
        assert_eq!(endpoints["subsets"].as_array().unwrap().len(), 2);
        let slices = EndpointsController::slices_of(&svc, &[&a, &b]);
        assert_eq!(slices.len(), 2);
        assert_ne!(slices[0]["metadata"]["name"], slices[1]["metadata"]["name"]);
    }

    #[test]
    fn endpoints_somebody_wrote_are_told_as_slices_too() {
        let written = json!({ "metadata": { "name": "web", "labels": { "a": "b" } },
            "subsets": [{ "addresses": [{ "ip": "10.1.2.3" }], "ports": [{ "port": 80 }] }] });
        let slices = EndpointsController::mirrored("web", &written);
        assert_eq!(slices.len(), 1);
        assert_eq!(
            slices[0]["metadata"]["labels"][MANAGED_BY],
            SLICES_OF_ENDPOINTS
        );
        assert_eq!(slices[0]["endpoints"][0]["addresses"], json!(["10.1.2.3"]));
        assert_eq!(
            slices[0]["ports"],
            json!([{ "name": "", "port": 80, "protocol": "TCP" }])
        );
    }

    #[test]
    fn an_api_server_is_told_where_others_find_its_node_and_never_on_loopback() {
        let node = |ip: &str, ready: &str| {
            json!({ "status": {
                "addresses": [{ "type": "InternalIP", "address": ip }],
                "conditions": [{ "type": "Ready", "status": ready }],
            } })
        };
        let nodes = [
            node("10.0.0.10", "True"),
            node("10.0.0.9", "True"),
            node("10.0.0.8", "Unknown"),
            node("127.0.0.1", "True"),
        ];
        assert_eq!(node_addresses(nodes.iter()), ["10.0.0.9", "10.0.0.10"]);
    }

    #[test]
    fn controller_name_is_stable() {
        struct Fake;
        #[async_trait]
        impl Controller for Fake {
            fn name(&self) -> &'static str {
                "endpoints"
            }
            async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
                Ok(crate::controller::ReconcileReport::default().into())
            }
        }
        assert_eq!(Fake.name(), "endpoints");
    }

    // ── creationTimestamp on controller-created Endpoints (Part B) ────────

    const FIXED_TS: &str = "2026-06-14T09:00:00Z";
    fn fixed_clock() -> String {
        FIXED_TS.to_string()
    }

    async fn live_store() -> Arc<StoreMesh> {
        use engenho_store::{InProcessRouter, default_config};
        use std::time::Duration;
        let router = InProcessRouter::new();
        let cfg = default_config("controllers-endpoints").unwrap();
        let store = Arc::new(
            StoreMesh::start(1, "in-process://1".into(), router, cfg)
                .await
                .unwrap(),
        );
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        store
    }

    #[tokio::test]
    async fn created_endpoints_carries_frozen_creation_timestamp() {
        let store = live_store().await;
        // A Service with a selector + a ready, ip-bearing Pod matching it.
        store
            .propose(ResourceCommand::put(
                ResourceKey::namespaced("", "v1", "Service", "ns1", "svc"),
                json!({"kind": "Service", "apiVersion": "v1",
                       "metadata": {"name": "svc", "namespace": "ns1"},
                       "spec": {"selector": {"app": "x"},
                                "ports": [{"port": 80, "targetPort": 80}]}}),
                Reason::Operator,
            ))
            .await
            .unwrap();
        store
            .propose(ResourceCommand::put(
                ResourceKey::namespaced("", "v1", "Pod", "ns1", "p"),
                json!({"kind": "Pod", "apiVersion": "v1",
                       "metadata": {"name": "p", "namespace": "ns1", "labels": {"app": "x"}},
                       "status": {"podIP": "10.0.0.1",
                                  "conditions": [{"type": "Ready", "status": "True"}]}}),
                Reason::Operator,
            ))
            .await
            .unwrap();

        let c = EndpointsController::with_clock(store.clone(), None, fixed_clock);
        c.tick().await.unwrap();

        let ep = store
            .get(&ResourceKey::namespaced(
                "",
                "v1",
                "Endpoints",
                "ns1",
                "svc",
            ))
            .await
            .expect("Endpoints created");
        assert_eq!(
            ep.get("metadata")
                .unwrap()
                .get("creationTimestamp")
                .unwrap(),
            FIXED_TS,
            "controller-created Endpoints must carry the frozen creationTimestamp"
        );

        // A subsequent tick that re-writes the subsets (e.g. a new pod) must
        // NOT bump creationTimestamp — it is preserved from the prior object.
        store
            .propose(ResourceCommand::put(
                ResourceKey::namespaced("", "v1", "Pod", "ns1", "p2"),
                json!({"kind": "Pod", "apiVersion": "v1",
                       "metadata": {"name": "p2", "namespace": "ns1", "labels": {"app": "x"}},
                       "status": {"podIP": "10.0.0.2",
                                  "conditions": [{"type": "Ready", "status": "True"}]}}),
                Reason::Operator,
            ))
            .await
            .unwrap();
        // Use a DIFFERENT clock to prove the update path never stamps.
        let c2 = EndpointsController::with_clock(store.clone(), None, || {
            "2099-01-01T00:00:00Z".to_string()
        });
        c2.tick().await.unwrap();
        let ep2 = store
            .get(&ResourceKey::namespaced(
                "",
                "v1",
                "Endpoints",
                "ns1",
                "svc",
            ))
            .await
            .unwrap();
        // The Endpoints was updated (now 2 addresses) but the timestamp held.
        // NOTE: the store preserves metadata.creationTimestamp across an
        // update Put (it carries the prior object's value); the controller's
        // create-only stamp simply never fires on the update path.
        assert_eq!(
            ep2.get("metadata")
                .unwrap()
                .get("creationTimestamp")
                .unwrap(),
            FIXED_TS,
            "creationTimestamp must be stable across the update (never bumped)"
        );
    }

    #[tokio::test]
    async fn controller_emits_endpoint_slice_alongside_endpoints() {
        let store = live_store().await;
        // A Service with a selector + a ready, ip-bearing Pod matching it.
        store
            .propose(ResourceCommand::put(
                ResourceKey::namespaced("", "v1", "Service", "ns1", "svc"),
                json!({"kind": "Service", "apiVersion": "v1",
                       "metadata": {"name": "svc", "namespace": "ns1",
                                    "uid": "svc-uid"},
                       "spec": {"selector": {"app": "x"},
                                "ports": [{"name": "http", "port": 80, "targetPort": 9898}]}}),
                Reason::Operator,
            ))
            .await
            .unwrap();
        store
            .propose(ResourceCommand::put(
                ResourceKey::namespaced("", "v1", "Pod", "ns1", "p"),
                json!({"kind": "Pod", "apiVersion": "v1",
                       "metadata": {"name": "p", "namespace": "ns1", "labels": {"app": "x"}},
                       "status": {"podIP": "10.0.0.1",
                                  "conditions": [{"type": "Ready", "status": "True"}]}}),
                Reason::Operator,
            ))
            .await
            .unwrap();

        let c = EndpointsController::with_clock(store.clone(), None, fixed_clock);
        c.tick().await.unwrap();

        // The legacy Endpoints object exists.
        let ep = store
            .get(&ResourceKey::namespaced(
                "",
                "v1",
                "Endpoints",
                "ns1",
                "svc",
            ))
            .await
            .expect("Endpoints created");
        assert_eq!(ep["subsets"][0]["addresses"][0]["ip"], "10.0.0.1");

        // The EndpointSlice exists in parallel, derived from the SAME pod.
        let slice = store
            .get(&ResourceKey::namespaced(
                "discovery.k8s.io",
                "v1",
                "EndpointSlice",
                "ns1",
                "svc",
            ))
            .await
            .expect("EndpointSlice created");
        assert_eq!(slice["kind"], "EndpointSlice");
        assert_eq!(
            slice["metadata"]["labels"]["kubernetes.io/service-name"],
            "svc"
        );
        assert_eq!(slice["endpoints"][0]["addresses"][0], "10.0.0.1");
        assert_eq!(slice["endpoints"][0]["conditions"]["ready"], true);
        // The slice carries the frozen creationTimestamp + an owner ref.
        assert_eq!(slice["metadata"]["creationTimestamp"], FIXED_TS);
        assert_eq!(slice["metadata"]["ownerReferences"][0]["kind"], "Service");

        // Idempotent: a re-tick with no pod change writes nothing new.
        c.tick().await.unwrap();
        let slice2 = store
            .get(&ResourceKey::namespaced(
                "discovery.k8s.io",
                "v1",
                "EndpointSlice",
                "ns1",
                "svc",
            ))
            .await
            .unwrap();
        assert_eq!(
            slice2["endpoints"], slice["endpoints"],
            "stable across re-tick"
        );
    }
}
