//! Service `ClusterIP` (VIP) allocator + the defaulting admission webhook
//! that stamps an allocated VIP onto a Service at create time.
//!
//! ## The gap this closes
//!
//! Before this module a Service stored in engenho kept whatever
//! `spec.clusterIP` the operator supplied — and `kubectl get svc`
//! reported `clusterIP: None` for the common case (operator supplies no
//! IP). Nothing ALLOCATED a virtual IP. `ServiceRoutingController`
//! (`service_router.rs`) already computes VIP→pod routing rules, the DNS
//! controller already answers `*.svc → clusterIP`, and the
//! `EndpointsController` already resolves selectors → pod IPs — every
//! one of them keyed on a `ClusterIP` that nothing produced. This module
//! is the producer.
//!
//! ## Shape (★★ TYPED-SPEC + INTERPRETER TRIPLET — Environment trait)
//!
//! The allocator core ([`ClusterIpAllocator`]) is a PURE typed value over
//! a parsed CIDR — no I/O, fully unit-testable. The defaulting webhook
//! ([`ClusterIpDefaultingWebhook`]) is an [`AdmissionWebhook`] whose ONE
//! side effect — "what VIPs are currently held by live Services?" — is
//! abstracted behind the [`ServiceIpSource`] trait (production: read the
//! store; test: a static list). That seam is also what makes the
//! allocation **restart-persistent + collision-free by construction**.
//!
//! ## Given once, whichever member is asked
//!
//! An address is held by an `IPAddress` object of its own name, as upstream's
//! allocator holds it, made only where none is there. So the history says who
//! has it: two members asked at one instant both try the lowest free address,
//! and the second to be written takes the next. An address whose Service is
//! gone, or was never written, is let go after [`GRANT_TTL`], by whoever next
//! needs one and has read as far as the system has.
//!
//! ## Rules (upstream parity)
//!
//!   * `type: ClusterIP` (the default) + `clusterIP` unset/"" ⇒ allocate
//!     a free VIP from the configured `service_cidr`, write it onto
//!     `spec.clusterIP` AND `spec.clusterIPs[0]`.
//!   * `clusterIP: "None"` (headless) ⇒ left untouched. No VIP.
//!   * `type: ExternalName` ⇒ left untouched. No VIP.
//!   * `clusterIP` already a concrete IP (operator pinned it) ⇒ left
//!     untouched, and refused when another Service has it.
//!   * a replaced Service that names no `clusterIP` ⇒ keeps the one it has.
//!   * Pool exhaustion ⇒ a typed [`Deny`] (NOT a silent unallocated
//!     Service) — the operator sees the exhaustion, never a half-built
//!     object.
//!
//! [`Deny`]: crate::admission::AdmissionDecision::Deny

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use engenho_config::parse_ipv4_cidr;
use engenho_store::StoreMesh;
use engenho_store::command::{Reason, ResourceCommand, TxnCompare, TxnOp};
use engenho_store::resource::ResourceKey;
use serde_json::{Value, json};
use thiserror::Error;

use crate::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Refusal,
};
use crate::effect::Effect;
use crate::status::resource_version_of;

// ═══════════════════════════════════════════════════════════════════════════
//  Errors.
// ═══════════════════════════════════════════════════════════════════════════

/// A typed failure from the allocator. No silent wrong answers.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum AllocatorError {
    /// The configured `service_cidr` is not a parseable IPv4 CIDR.
    #[error("invalid service CIDR: {0}")]
    InvalidCidr(String),
    /// Every assignable VIP in the CIDR is already held by a live
    /// Service — the pool is exhausted.
    #[error("service CIDR {cidr} is exhausted ({held} VIPs in use)")]
    PoolExhausted {
        /// The configured CIDR.
        cidr: String,
        /// How many VIPs are currently held.
        held: usize,
    },
}

engenho_substrate::impl_error_kind! {
    AllocatorError {
        (InvalidCidr(_)) => "invalid_cidr",
        { PoolExhausted { .. } } => "pool_exhausted",
    }
}

// ═══════════════════════════════════════════════════════════════════════════
//  The pure allocator core.
// ═══════════════════════════════════════════════════════════════════════════

/// A typed `ClusterIP` allocator over one IPv4 service CIDR.
///
/// PURE — holds the parsed CIDR bounds + an in-use VIP set. Construct it,
/// seed the in-use set from the live Service VIPs ([`Self::reserve`]),
/// then [`Self::allocate`] / [`Self::release`]. Collision-freedom is a
/// property of the in-use set: `allocate` never returns a held VIP and
/// inserts what it returns.
#[derive(Clone, Debug)]
pub struct ClusterIpAllocator {
    /// The original CIDR string (for error messages).
    cidr: String,
    /// Network base address as a u32 (host order).
    base: u32,
    /// First assignable host VIP (base + 1 — the network address itself
    /// is skipped per upstream convention).
    first: u32,
    /// Last assignable host VIP (broadcast - 1 for non-/31,/32; for /31
    /// and /32 the whole range is assignable).
    last: u32,
    /// VIPs currently held — the collision-free invariant lives here.
    in_use: BTreeSet<u32>,
}

impl ClusterIpAllocator {
    /// Construct an allocator over `cidr` (e.g. `10.96.0.0/12`).
    ///
    /// # Errors
    /// [`AllocatorError::InvalidCidr`] when `cidr` is not a parseable
    /// IPv4 CIDR.
    pub fn new(cidr: &str) -> Result<Self, AllocatorError> {
        let (base, prefix) = parse_ipv4_cidr(cidr).map_err(AllocatorError::InvalidCidr)?;
        // Host bits = 32 - prefix. The assignable host range is
        // (network+1)..=(broadcast-1) for the common case; for a /31 or
        // /32 the whole block is assignable (no separate net/broadcast).
        let host_bits = 32 - u32::from(prefix);
        let (first, last) = if prefix >= 31 {
            // /32 → single address; /31 → two addresses, both usable.
            let size = if host_bits == 0 { 1 } else { 2 };
            (base, base.saturating_add(size - 1))
        } else {
            let block_size = 1u64 << host_bits;
            let broadcast = u64::from(base) + block_size - 1;
            // Skip the network address (base) and the broadcast. The
            // last assignable host (broadcast - 1) is in-range by
            // construction (block_size >= 4 for prefix <= 30), so the
            // truncating cast back to u32 is exact.
            let last = u32::try_from(broadcast - 1).unwrap_or(u32::MAX);
            (base + 1, last)
        };
        Ok(Self {
            cidr: cidr.to_string(),
            base,
            first,
            last,
            in_use: BTreeSet::new(),
        })
    }

    /// Mark `ip` as in-use if it falls within this CIDR. Out-of-range or
    /// unparseable IPs are ignored (a live Service may carry a VIP from a
    /// different range after a CIDR reconfiguration; it's simply not
    /// drawn from this pool). Returns `true` iff the IP was reserved.
    pub fn reserve(&mut self, ip: &str) -> bool {
        match ip_to_u32(ip) {
            Some(v) if v >= self.base && v <= self.last => self.in_use.insert(v),
            _ => false,
        }
    }

    /// Whether `ip` is an address this pool gives to a Service.
    #[must_use]
    pub fn assigns(&self, ip: &str) -> bool {
        ip_to_u32(ip).is_some_and(|v| (self.first..=self.last).contains(&v))
    }

    /// Release `ip` back to the pool (reclaim on Service delete).
    pub fn release(&mut self, ip: &str) {
        if let Some(v) = ip_to_u32(ip) {
            self.in_use.remove(&v);
        }
    }

    /// Allocate the next free VIP, marking it in-use. Deterministic:
    /// always the lowest free assignable VIP, so the same in-use set
    /// yields the same allocation order (stable tests + diffs).
    ///
    /// # Errors
    /// [`AllocatorError::PoolExhausted`] when no assignable VIP is free.
    pub fn allocate(&mut self) -> Result<String, AllocatorError> {
        let mut candidate = self.first;
        while candidate <= self.last {
            if !self.in_use.contains(&candidate) {
                self.in_use.insert(candidate);
                return Ok(u32_to_ip(candidate));
            }
            // Guard the u32 add at the top of the range.
            if candidate == u32::MAX {
                break;
            }
            candidate += 1;
        }
        Err(AllocatorError::PoolExhausted {
            cidr: self.cidr.clone(),
            held: self.in_use.len(),
        })
    }

    /// Count of currently-held VIPs.
    #[must_use]
    pub fn held(&self) -> usize {
        self.in_use.len()
    }

    /// True iff `ip` is currently held.
    #[must_use]
    pub fn is_held(&self, ip: &str) -> bool {
        ip_to_u32(ip).is_some_and(|v| self.in_use.contains(&v))
    }
}

/// Parse a dotted-quad IPv4 into a host-order u32. `None` on malformed.
fn ip_to_u32(ip: &str) -> Option<u32> {
    let octets: Vec<&str> = ip.split('.').collect();
    if octets.len() != 4 {
        return None;
    }
    let mut v: u32 = 0;
    for oct in octets {
        let byte: u8 = oct.parse().ok()?;
        v = (v << 8) | u32::from(byte);
    }
    Some(v)
}

/// Render a host-order u32 as a dotted-quad IPv4 string. Built from typed
/// octets (no `format!()` of address structure — the four octets ARE the
/// typed pieces; `format!` of the `{}.{}.{}.{}` shape is the canonical
/// dotted-quad serializer, ★★ TYPED EMISSION allows it as the value's
/// render surface).
fn u32_to_ip(v: u32) -> String {
    format!(
        "{}.{}.{}.{}",
        (v >> 24) & 0xff,
        (v >> 16) & 0xff,
        (v >> 8) & 0xff,
        v & 0xff
    )
}

// ═══════════════════════════════════════════════════════════════════════════
//  Service classification — what kind of Service is this?
// ═══════════════════════════════════════════════════════════════════════════

/// How a Service relates to VIP allocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServiceVipDisposition {
    /// `type: ClusterIP` (or unset) with `clusterIP` unset/"" ⇒ allocate.
    NeedsAllocation,
    /// `clusterIP: "None"` (headless) ⇒ leave untouched.
    Headless,
    /// `type: ExternalName` ⇒ leave untouched.
    ExternalName,
    /// `clusterIP` is already a concrete IP ⇒ honored as-is.
    AlreadyAssigned,
}

/// Classify a Service object by its VIP disposition. Pure.
#[must_use]
pub fn classify_service(svc: &Value) -> ServiceVipDisposition {
    let spec = svc.get("spec");
    let svc_type = spec
        .and_then(|s| s.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("ClusterIP");
    if svc_type == "ExternalName" {
        return ServiceVipDisposition::ExternalName;
    }
    let cluster_ip = spec
        .and_then(|s| s.get("clusterIP"))
        .and_then(Value::as_str);
    match cluster_ip {
        Some("None") => ServiceVipDisposition::Headless,
        None | Some("") => ServiceVipDisposition::NeedsAllocation,
        Some(_concrete) => ServiceVipDisposition::AlreadyAssigned,
    }
}

/// Whether the addresses `svc` names are one Service's own: `clusterIPs` says
/// what `clusterIP` says, an `ExternalName` has none, and what it `had` stays
/// as long as it is no `ExternalName`. The field at fault and what is wrong.
fn addresses_are_its_own(svc: &Value, had: Option<&Value>) -> Result<(), (&'static str, String)> {
    let one = |of: &Value| {
        let ip = of.pointer("/spec/clusterIP").and_then(Value::as_str);
        ip.unwrap_or_default().to_owned()
    };
    let all = |of: &Value| of.pointer("/spec/clusterIPs").cloned().unwrap_or_default();
    let is_external = |of: &Value| classify_service(of) == ServiceVipDisposition::ExternalName;
    let asked = one(svc);
    let kept = had.is_some_and(|had| one(had) == asked && all(had) == all(svc));
    if kept {
        return Ok(());
    }
    if is_external(svc) {
        let gives_back = had.is_some_and(|had| one(had) == asked);
        return if asked.is_empty() || gives_back {
            Ok(())
        } else {
            let why = [&asked, ": may not be set for ExternalName services"].concat();
            Err(("spec.clusterIPs", why))
        };
    }
    if let Some(had) = had.filter(|had| !is_external(had)) {
        let had = one(had);
        if !had.is_empty() && !asked.is_empty() && had != asked {
            return Err(("spec.clusterIP", [&asked, ": field is immutable"].concat()));
        }
    }
    let differs = all(svc).as_array().is_some_and(|all| {
        !all.is_empty() && !asked.is_empty() && *all != [Value::String(asked.clone())]
    }) || (asked.is_empty()
        && had.is_none()
        && all(svc).as_array().is_some_and(|all| !all.is_empty()));
    if differs {
        let why = [
            &all(svc).to_string(),
            ": must be the one address of 'clusterIP'",
        ]
        .concat();
        return Err(("spec.clusterIPs", why));
    }
    Ok(())
}

// ═══════════════════════════════════════════════════════════════════════════
//  The Environment seam (restart-persistence + collision-freedom).
// ═══════════════════════════════════════════════════════════════════════════

/// The addresses of the service range that are held, and the way to hold one
/// more. Production is the store; a test is a list.
#[async_trait]
pub trait ServiceIpSource: Send + Sync {
    /// Every address that is held. May name "None", "" and addresses out of
    /// range, which [`ClusterIpAllocator::reserve`] ignores.
    async fn held_cluster_ips(&self) -> Vec<String>;

    /// Hold `ip` for the Service `by`. `false` when something else has it.
    ///
    /// # Errors
    ///
    /// The address could be neither taken nor found taken.
    async fn take(&self, ip: &str, by: &ResourceKey) -> Result<bool, AdmissionError>;
}

const GRANT_TTL: Duration = Duration::from_secs(120);
const CURRENT_WITHIN: Duration = Duration::from_secs(5);
const ADDRESS: (&str, &str, &str) = ("networking.k8s.io", "v1", "IPAddress");

/// Production [`ServiceIpSource`]: the Services and the `IPAddress` objects
/// of the store.
pub struct StoreServiceIpSource {
    store: Arc<StoreMesh>,
    grant_ttl: Duration,
}

impl StoreServiceIpSource {
    /// New source over `store`.
    #[must_use]
    pub fn new(store: Arc<StoreMesh>) -> Self {
        Self {
            store,
            grant_ttl: GRANT_TTL,
        }
    }

    /// The same source, letting an address go `ttl` after it was taken when
    /// no Service has it.
    #[must_use]
    pub fn with_grant_ttl(mut self, ttl: Duration) -> Self {
        self.grant_ttl = ttl;
        self
    }

    async fn in_services(&self) -> Vec<(ResourceKey, String)> {
        let services = self.store.list("", "v1", "Service", None).await;
        let mut held = Vec::new();
        for (key, service) in services {
            let one = service.pointer("/spec/clusterIP");
            let more = service
                .pointer("/spec/clusterIPs")
                .and_then(Value::as_array);
            let ips: BTreeSet<&str> = one
                .into_iter()
                .chain(more.into_iter().flatten())
                .filter_map(Value::as_str)
                .collect();
            held.extend(ips.into_iter().map(|ip| (key.clone(), ip.to_string())));
        }
        held
    }

    async fn served(&self) -> BTreeSet<String> {
        let held = self.in_services().await;
        held.into_iter().map(|(_, ip)| ip).collect()
    }

    /// Let `address` go as it was read. `false` when it moved or could not be.
    async fn let_go(&self, key: ResourceKey, address: &Value) -> bool {
        let Some(revision) = resource_version_of(address) else {
            return false;
        };
        let applied = self
            .store
            .propose(ResourceCommand::Txn {
                compares: vec![TxnCompare::ModRevisionEq {
                    key: key.clone(),
                    revision,
                }],
                success: vec![TxnOp::Delete {
                    key,
                    deletion_timestamp: None,
                }],
                failure: Vec::new(),
                reason: Reason::Admission,
            })
            .await;
        applied.is_ok_and(|applied| Effect::of(applied.op).landed())
    }
}

fn address_key(ip: &str) -> ResourceKey {
    let (group, version, kind) = ADDRESS;
    ResourceKey::cluster_scoped(group, version, kind, ip)
}

fn address_of(ip: &str, by: &ResourceKey) -> Value {
    json!({
        "apiVersion": "networking.k8s.io/v1",
        "kind": "IPAddress",
        "metadata": {
            "name": ip,
            "labels": {
                "ipaddress.kubernetes.io/managed-by": "ipallocator.k8s.io",
                "ipaddress.kubernetes.io/ip-family": "IPv4"
            }
        },
        "spec": { "parentRef": {
            "group": "", "resource": "services",
            "namespace": by.namespace, "name": by.name
        } }
    })
}

#[async_trait]
impl ServiceIpSource for StoreServiceIpSource {
    async fn held_cluster_ips(&self) -> Vec<String> {
        let (group, version, kind) = ADDRESS;
        let addresses = self.store.list(group, version, kind, None).await;
        let mut held = self.served().await;
        let (idle, taken): (Vec<_>, Vec<_>) = addresses.into_iter().partition(|(key, address)| {
            let made = address.pointer("/metadata/creationTimestamp");
            let age = made
                .and_then(Value::as_str)
                .and_then(engenho_types::time::age_since_rfc3339);
            !held.contains(&key.name) && age.is_some_and(|age| age >= self.grant_ttl)
        });
        held.extend(taken.into_iter().map(|(key, _)| key.name));
        if idle.is_empty() {
            return held.into_iter().collect();
        }
        // This member may be behind: its Service may be written and unread.
        let current = self.store.linearizable_revision(CURRENT_WITHIN).await;
        let served = self.served().await;
        for (key, address) in idle {
            let ip = key.name.clone();
            let free = current.is_ok() && !served.contains(&ip) && self.let_go(key, &address).await;
            if !free {
                held.insert(ip);
            }
        }
        held.into_iter().collect()
    }

    async fn take(&self, ip: &str, by: &ResourceKey) -> Result<bool, AdmissionError> {
        let served = self.in_services().await;
        if served.iter().any(|(key, held)| held == ip && key != by) {
            return Ok(false);
        }
        let key = address_key(ip);
        let ours = address_of(ip, by);
        let applied = self
            .store
            .propose(ResourceCommand::Txn {
                compares: vec![TxnCompare::NotExists { key: key.clone() }],
                success: vec![TxnOp::Put {
                    key: key.clone(),
                    value: ours.clone(),
                }],
                failure: Vec::new(),
                reason: Reason::Admission,
            })
            .await
            .map_err(|e| AdmissionError::Backend(e.to_string()))?;
        if Effect::of(applied.op).landed() {
            return Ok(true);
        }
        let there = self.store.get(&key).await;
        Ok(there.is_some_and(|there| there["spec"]["parentRef"] == ours["spec"]["parentRef"]))
    }
}

// ═══════════════════════════════════════════════════════════════════════════
//  The defaulting admission webhook.
// ═══════════════════════════════════════════════════════════════════════════

/// A defaulting [`AdmissionWebhook`] that allocates a `ClusterIP` for a
/// Service on create.
///
/// Fires on Put of a `v1/Service` (CREATE). It (1) reseeds a fresh
/// [`ClusterIpAllocator`] from the live Service VIPs, (2) classifies the
/// proposed Service, (3) for `NeedsAllocation` allocates a free VIP and
/// returns [`AdmissionDecision::Mutate`] with `spec.clusterIP` +
/// `spec.clusterIPs` set. Headless / `ExternalName` / already-assigned
/// Services + every non-Service kind pass through unchanged
/// ([`AdmissionDecision::Allow`]). Pool exhaustion is a typed
/// [`AdmissionDecision::Deny`].
pub struct ClusterIpDefaultingWebhook {
    /// The configured service CIDR.
    cidr: String,
    /// The live-VIP source (reseeded per allocation).
    source: Arc<dyn ServiceIpSource>,
}

impl ClusterIpDefaultingWebhook {
    /// New webhook over `cidr` reading live VIPs from `source`.
    #[must_use]
    pub fn new(cidr: impl Into<String>, source: Arc<dyn ServiceIpSource>) -> Self {
        Self {
            cidr: cidr.into(),
            source,
        }
    }

    /// Whether `key` names a core/v1 Service.
    fn is_service(key: &engenho_store::resource::ResourceKey) -> bool {
        key.group.is_empty() && key.version == "v1" && key.kind == "Service"
    }
}

#[async_trait]
impl AdmissionWebhook for ClusterIpDefaultingWebhook {
    fn name(&self) -> &'static str {
        "cluster-ip-allocator"
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        // A Service that is made, or changed into one that has an address.
        if !matches!(
            request.action,
            AdmissionAction::Put | AdmissionAction::Patch
        ) || !Self::is_service(&request.key)
            || request.under.is_some()
        {
            return Ok(AdmissionDecision::Allow);
        }
        let Some(svc) = &request.value else {
            return Ok(AdmissionDecision::Allow);
        };
        if let Err((field, why)) = addresses_are_its_own(svc, request.current.as_ref()) {
            return Ok(AdmissionDecision::Refused(
                Refusal::Invalid,
                [field, ": Invalid value: ", &why].concat(),
            ));
        }

        let named = |of: &Value| {
            let ip = of.pointer("/spec/clusterIP").and_then(Value::as_str);
            ip.unwrap_or_default().to_string()
        };
        let had = request.current.as_ref().map(named).unwrap_or_default();
        let mut allocator = ClusterIpAllocator::new(&self.cidr)
            .map_err(|e| AdmissionError::Backend(e.to_string()))?;
        let vip = match classify_service(svc) {
            ServiceVipDisposition::Headless | ServiceVipDisposition::ExternalName => {
                return Ok(AdmissionDecision::Allow);
            }
            ServiceVipDisposition::AlreadyAssigned => {
                let asked = named(svc);
                if asked == had {
                    return Ok(AdmissionDecision::Allow);
                }
                if !allocator.assigns(&asked) {
                    let why = [
                        "spec.clusterIPs: Invalid value: [\"",
                        &asked,
                        "\"]: failed to allocate IP ",
                        &asked,
                        ": the provided IP is not in the valid range. The range of valid IPs is ",
                        &self.cidr,
                    ];
                    return Ok(AdmissionDecision::Refused(Refusal::Invalid, why.concat()));
                }
                let ours = !request.dry_run;
                if ours {
                    // Lets go what no Service has any more, this one with it.
                    let _ = self.source.held_cluster_ips().await;
                }
                if ours && !self.source.take(&asked, &request.key).await? {
                    let why = [
                        "spec.clusterIPs: Invalid value: [\"",
                        &asked,
                        "\"]: failed to allocate IP ",
                        &asked,
                        ": provided IP is already allocated",
                    ];
                    return Ok(AdmissionDecision::Refused(Refusal::Invalid, why.concat()));
                }
                return Ok(AdmissionDecision::Allow);
            }
            ServiceVipDisposition::NeedsAllocation if ip_to_u32(&had).is_some() => had,
            ServiceVipDisposition::NeedsAllocation => {
                for ip in self.source.held_cluster_ips().await {
                    allocator.reserve(&ip);
                }
                loop {
                    let ip = match allocator.allocate() {
                        Ok(ip) => ip,
                        Err(e) => return Ok(AdmissionDecision::Deny(e.to_string())),
                    };
                    if request.dry_run || self.source.take(&ip, &request.key).await? {
                        break ip;
                    }
                }
            }
        };

        // Stamp the VIP onto a clone of the proposed object: spec.clusterIP
        // (legacy single) + spec.clusterIPs[0] (dual-stack-aware list).
        let mut mutated = svc.clone();
        let spec = mutated.as_object_mut().and_then(|o| {
            o.entry("spec")
                .or_insert_with(|| Value::Object(Default::default()))
                .as_object_mut()
        });
        let Some(spec) = spec else {
            // A non-object spec is malformed — surface it, don't paper over.
            return Ok(AdmissionDecision::Deny(
                "Service has a non-object spec; cannot assign clusterIP".to_string(),
            ));
        };
        spec.insert("clusterIP".to_string(), Value::String(vip.clone()));
        spec.insert(
            "clusterIPs".to_string(),
            Value::Array(vec![Value::String(vip)]),
        );
        Ok(AdmissionDecision::Mutate(mutated))
    }
}

/// A [`ServiceIpSource`] for tests: a list, and what was taken since.
#[derive(Default)]
pub struct StaticServiceIpSource {
    ips: Vec<String>,
    taken: std::sync::Mutex<std::collections::BTreeMap<String, ResourceKey>>,
}

impl StaticServiceIpSource {
    /// New source holding `ips`.
    #[must_use]
    pub fn new(ips: Vec<String>) -> Self {
        Self {
            ips,
            ..Self::default()
        }
    }
}

#[async_trait]
impl ServiceIpSource for StaticServiceIpSource {
    async fn held_cluster_ips(&self) -> Vec<String> {
        self.ips.clone()
    }

    async fn take(&self, ip: &str, by: &ResourceKey) -> Result<bool, AdmissionError> {
        let mut taken = self.taken.lock().map_err(|_| {
            AdmissionError::Backend("a test panicked while it took an address".into())
        })?;
        let holder = taken.entry(ip.to_string()).or_insert_with(|| by.clone());
        Ok(holder == by && !self.ips.iter().any(|held| held == ip))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── allocator core ───────────────────────────────────────────────

    #[test]
    fn allocate_starts_at_first_host() {
        let mut a = ClusterIpAllocator::new("10.96.0.0/12").unwrap();
        // Network address 10.96.0.0 is skipped; first host is 10.96.0.1.
        assert_eq!(a.allocate().unwrap(), "10.96.0.1");
    }

    #[test]
    fn two_allocations_are_distinct_and_sequential() {
        let mut a = ClusterIpAllocator::new("10.96.0.0/12").unwrap();
        let v1 = a.allocate().unwrap();
        let v2 = a.allocate().unwrap();
        assert_ne!(v1, v2, "collision-free");
        assert_eq!(v1, "10.96.0.1");
        assert_eq!(v2, "10.96.0.2");
    }

    #[test]
    fn reserve_skips_held_vips() {
        let mut a = ClusterIpAllocator::new("10.96.0.0/12").unwrap();
        a.reserve("10.96.0.1");
        a.reserve("10.96.0.2");
        // Next free is .3.
        assert_eq!(a.allocate().unwrap(), "10.96.0.3");
    }

    #[test]
    fn release_returns_vip_to_pool() {
        let mut a = ClusterIpAllocator::new("10.96.0.0/12").unwrap();
        let v1 = a.allocate().unwrap(); // .1
        assert_eq!(a.held(), 1);
        a.release(&v1);
        assert_eq!(a.held(), 0);
        // Re-allocates the freed VIP (lowest free).
        assert_eq!(a.allocate().unwrap(), "10.96.0.1");
    }

    #[test]
    fn reserve_ignores_out_of_range_and_non_vip() {
        let mut a = ClusterIpAllocator::new("10.96.0.0/24").unwrap();
        assert!(!a.reserve("None"));
        assert!(!a.reserve(""));
        assert!(!a.reserve("192.168.1.1")); // out of CIDR
        assert!(!a.reserve("not-an-ip"));
        assert_eq!(a.held(), 0);
    }

    #[test]
    fn small_cidr_exhausts_with_typed_error() {
        // /30 → 4 addresses; .0 net + .3 broadcast skipped ⇒ 2 assignable.
        let mut a = ClusterIpAllocator::new("10.0.0.0/30").unwrap();
        assert_eq!(a.allocate().unwrap(), "10.0.0.1");
        assert_eq!(a.allocate().unwrap(), "10.0.0.2");
        let err = a.allocate().unwrap_err();
        assert_eq!(err.kind(), "pool_exhausted");
    }

    #[test]
    fn invalid_cidr_is_typed_error() {
        let err = ClusterIpAllocator::new("nonsense").unwrap_err();
        assert_eq!(err.kind(), "invalid_cidr");
    }

    #[test]
    fn allocation_survives_restart_via_reseed() {
        // Simulate a restart: process 1 allocates two VIPs, they land on
        // live Services. Process 2 (fresh allocator) reseeds from those
        // live VIPs → never re-hands them out.
        let mut p1 = ClusterIpAllocator::new("10.96.0.0/16").unwrap();
        let held1 = p1.allocate().unwrap(); // .0.1
        let held2 = p1.allocate().unwrap(); // .0.2

        // Fresh allocator after "restart" — no in-memory counter survives.
        let mut p2 = ClusterIpAllocator::new("10.96.0.0/16").unwrap();
        p2.reserve(&held1);
        p2.reserve(&held2);
        let next = p2.allocate().unwrap();
        assert_ne!(next, held1);
        assert_ne!(next, held2);
        assert_eq!(next, "10.96.0.3", "recomputes from the durable set");
    }

    // ── classification ───────────────────────────────────────────────

    #[test]
    fn classify_default_service_needs_allocation() {
        let svc = json!({"spec": {"ports": [{"port": 80}]}});
        assert_eq!(
            classify_service(&svc),
            ServiceVipDisposition::NeedsAllocation
        );
        let svc2 = json!({"spec": {"type": "ClusterIP", "clusterIP": ""}});
        assert_eq!(
            classify_service(&svc2),
            ServiceVipDisposition::NeedsAllocation
        );
    }

    #[test]
    fn classify_headless_service() {
        let svc = json!({"spec": {"clusterIP": "None"}});
        assert_eq!(classify_service(&svc), ServiceVipDisposition::Headless);
    }

    #[test]
    fn classify_external_name_service() {
        let svc = json!({"spec": {"type": "ExternalName", "externalName": "db.example.com"}});
        assert_eq!(classify_service(&svc), ServiceVipDisposition::ExternalName);
    }

    #[test]
    fn classify_already_assigned() {
        let svc = json!({"spec": {"clusterIP": "10.96.5.5"}});
        assert_eq!(
            classify_service(&svc),
            ServiceVipDisposition::AlreadyAssigned
        );
    }

    // ── defaulting webhook ───────────────────────────────────────────

    fn svc_request(svc: Value) -> AdmissionRequest {
        AdmissionRequest {
            under: None,
            dry_run: false,
            action: AdmissionAction::Put,
            key: ResourceKey::namespaced("", "v1", "Service", "default", "podinfo"),
            value: Some(svc),
            current: None,
            user_info: engenho_types::auth::UserInfo::default(),
        }
    }

    #[tokio::test]
    async fn webhook_allocates_vip_for_default_service() {
        let source = Arc::new(StaticServiceIpSource::new(vec![]));
        let wh = ClusterIpDefaultingWebhook::new("10.96.0.0/12", source);
        let req = svc_request(json!({
            "kind": "Service", "apiVersion": "v1",
            "metadata": {"name": "podinfo"},
            "spec": {"selector": {"app": "podinfo"}, "ports": [{"port": 80}]}
        }));
        match wh.review(&req).await.unwrap() {
            AdmissionDecision::Mutate(v) => {
                let ip = v["spec"]["clusterIP"].as_str().unwrap();
                assert_eq!(ip, "10.96.0.1");
                // clusterIPs[0] mirrors clusterIP (dual-stack-aware list).
                assert_eq!(v["spec"]["clusterIPs"][0], "10.96.0.1");
            }
            other => panic!("expected Mutate, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn webhook_skips_held_vips_collision_free() {
        // Two live Services already hold .1 and .2; the new Service gets .3.
        let source = Arc::new(StaticServiceIpSource::new(vec![
            "10.96.0.1".into(),
            "10.96.0.2".into(),
        ]));
        let wh = ClusterIpDefaultingWebhook::new("10.96.0.0/12", source);
        let req = svc_request(json!({
            "kind": "Service", "apiVersion": "v1",
            "metadata": {"name": "new"}, "spec": {"ports": [{"port": 80}]}
        }));
        match wh.review(&req).await.unwrap() {
            AdmissionDecision::Mutate(v) => {
                assert_eq!(v["spec"]["clusterIP"], "10.96.0.3");
            }
            other => panic!("expected Mutate, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn webhook_leaves_headless_untouched() {
        let source = Arc::new(StaticServiceIpSource::new(vec![]));
        let wh = ClusterIpDefaultingWebhook::new("10.96.0.0/12", source);
        let req = svc_request(json!({
            "kind": "Service", "apiVersion": "v1",
            "metadata": {"name": "headless"},
            "spec": {"clusterIP": "None", "selector": {"app": "x"}}
        }));
        // Headless → Allow (unchanged); clusterIP stays None.
        assert!(matches!(
            wh.review(&req).await.unwrap(),
            AdmissionDecision::Allow
        ));
    }

    #[tokio::test]
    async fn webhook_leaves_external_name_untouched() {
        let source = Arc::new(StaticServiceIpSource::new(vec![]));
        let wh = ClusterIpDefaultingWebhook::new("10.96.0.0/12", source);
        let req = svc_request(json!({
            "kind": "Service", "apiVersion": "v1",
            "metadata": {"name": "ext"},
            "spec": {"type": "ExternalName", "externalName": "db.example.com"}
        }));
        assert!(matches!(
            wh.review(&req).await.unwrap(),
            AdmissionDecision::Allow
        ));
    }

    #[tokio::test]
    async fn webhook_honors_operator_pinned_clusterip() {
        let source = Arc::new(StaticServiceIpSource::new(vec![]));
        let wh = ClusterIpDefaultingWebhook::new("10.96.0.0/12", source);
        let req = svc_request(json!({
            "kind": "Service", "apiVersion": "v1",
            "metadata": {"name": "pinned"},
            "spec": {"clusterIP": "10.96.7.7", "ports": [{"port": 80}]}
        }));
        // Already-assigned → Allow (honored as-is, never reallocated).
        assert!(matches!(
            wh.review(&req).await.unwrap(),
            AdmissionDecision::Allow
        ));
    }

    #[tokio::test]
    async fn webhook_ignores_non_service_kinds() {
        let source = Arc::new(StaticServiceIpSource::new(vec![]));
        let wh = ClusterIpDefaultingWebhook::new("10.96.0.0/12", source);
        let req = AdmissionRequest {
            under: None,
            dry_run: false,
            action: AdmissionAction::Put,
            key: ResourceKey::namespaced("", "v1", "Pod", "default", "p"),
            value: Some(json!({"kind": "Pod"})),
            current: None,
            user_info: engenho_types::auth::UserInfo::default(),
        };
        assert!(matches!(
            wh.review(&req).await.unwrap(),
            AdmissionDecision::Allow
        ));
    }

    #[tokio::test]
    async fn webhook_denies_on_pool_exhaustion() {
        // A /30 with both assignable VIPs already held → Deny (not silent).
        let source = Arc::new(StaticServiceIpSource::new(vec![
            "10.0.0.1".into(),
            "10.0.0.2".into(),
        ]));
        let wh = ClusterIpDefaultingWebhook::new("10.0.0.0/30", source);
        let req = svc_request(json!({
            "kind": "Service", "apiVersion": "v1",
            "metadata": {"name": "doomed"}, "spec": {"ports": [{"port": 80}]}
        }));
        match wh.review(&req).await.unwrap() {
            AdmissionDecision::Deny(reason) => assert!(reason.contains("exhausted")),
            other => panic!("expected Deny, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn webhook_restart_persistence_via_store_reseed() {
        // The webhook reseeds from the source on EVERY call. Simulate a
        // restart by constructing a NEW webhook over a source reporting the
        // VIPs that landed on live Services — it never re-hands them out.
        let live_after_restart = Arc::new(StaticServiceIpSource::new(vec![
            "10.96.0.1".into(),
            "10.96.0.2".into(),
            "10.96.0.3".into(),
        ]));
        let wh = ClusterIpDefaultingWebhook::new("10.96.0.0/12", live_after_restart);
        let req = svc_request(json!({
            "kind": "Service", "apiVersion": "v1",
            "metadata": {"name": "post-restart"}, "spec": {"ports": [{"port": 80}]}
        }));
        match wh.review(&req).await.unwrap() {
            AdmissionDecision::Mutate(v) => {
                assert_eq!(v["spec"]["clusterIP"], "10.96.0.4");
            }
            other => panic!("expected Mutate, got {other:?}"),
        }
    }

    fn vip_of(decision: AdmissionDecision) -> String {
        match decision {
            AdmissionDecision::Mutate(v) => v["spec"]["clusterIP"].as_str().unwrap().to_string(),
            other => panic!("expected Mutate, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn concurrent_creates_never_share_a_vip_before_any_of_them_commits() {
        let source = Arc::new(StaticServiceIpSource::new(vec![]));
        let wh = Arc::new(ClusterIpDefaultingWebhook::new("10.97.0.0/16", source));
        let reviews = ["grafana", "kube-state-metrics", "operator"].map(|name| {
            let wh = wh.clone();
            tokio::spawn(async move {
                let mut req = svc_request(json!({
                    "kind": "Service", "apiVersion": "v1",
                    "metadata": {"name": name}, "spec": {"ports": [{"port": 80}]}
                }));
                req.key.name = name.into();
                vip_of(wh.review(&req).await.unwrap())
            })
        });
        let mut vips = BTreeSet::new();
        for r in reviews {
            vips.insert(r.await.unwrap());
        }
        assert_eq!(vips.len(), 3, "{vips:?}");
    }

    #[tokio::test]
    async fn an_address_named_by_two_services_is_refused_to_the_second() {
        let source = Arc::new(StaticServiceIpSource::new(vec![]));
        let wh = ClusterIpDefaultingWebhook::new("10.96.0.0/12", source);
        let pinned = json!({ "spec": { "clusterIP": "10.96.7.7" } });
        let mut req = svc_request(pinned.clone());
        assert_eq!(wh.review(&req).await.unwrap(), AdmissionDecision::Allow);
        req.key.name = "other".into();
        let refused = wh.review(&req).await.unwrap();
        assert!(
            matches!(&refused, AdmissionDecision::Refused(Refusal::Invalid, why)
                if why.contains("already allocated")),
            "{refused:?}"
        );
        req.current = Some(pinned);
        assert_eq!(wh.review(&req).await.unwrap(), AdmissionDecision::Allow);
    }

    #[tokio::test]
    async fn an_address_that_is_not_the_services_own_is_refused_on_every_write() {
        let held = "10.96.0.9";
        let service = |spec: Value| json!({ "spec": spec });
        let mine = service(json!({ "clusterIP": "10.96.0.4", "clusterIPs": ["10.96.0.4"] }));
        let was_outside = service(json!({ "clusterIP": "203.0.113.7" }));
        let external = service(json!({ "type": "ExternalName", "externalName": "e" }));
        for (what, current, spec, good) in [
            (
                "outside",
                None,
                json!({ "clusterIP": "169.254.169.254" }),
                false,
            ),
            (
                "the network",
                None,
                json!({ "clusterIP": "10.96.0.0" }),
                false,
            ),
            ("no address", None, json!({ "clusterIP": "x" }), false),
            ("another's", None, json!({ "clusterIP": held }), false),
            (
                "one more",
                None,
                json!({ "clusterIP": "10.96.0.5", "clusterIPs": ["10.96.0.5", held] }),
                false,
            ),
            (
                "only in the list",
                None,
                json!({ "clusterIPs": [held] }),
                false,
            ),
            (
                "headless with one",
                None,
                json!({ "clusterIP": "None", "clusterIPs": [held] }),
                false,
            ),
            (
                "external with one",
                None,
                json!({ "type": "ExternalName", "clusterIP": held }),
                false,
            ),
            (
                "changed",
                Some(&mine),
                json!({ "clusterIP": held, "clusterIPs": [held] }),
                false,
            ),
            (
                "changed to a free one",
                Some(&mine),
                json!({ "clusterIP": "10.96.0.5", "clusterIPs": ["10.96.0.5"] }),
                false,
            ),
            (
                "the list changed",
                Some(&mine),
                json!({ "clusterIP": "10.96.0.4", "clusterIPs": [held] }),
                false,
            ),
            (
                "made one of another's",
                Some(&external),
                json!({ "clusterIP": held }),
                false,
            ),
            ("free", None, json!({ "clusterIP": "10.96.0.6" }), true),
            (
                "headless",
                None,
                json!({ "clusterIP": "None", "clusterIPs": ["None"] }),
                true,
            ),
            ("unchanged", Some(&mine), mine["spec"].clone(), true),
            (
                "stored outside",
                Some(&was_outside),
                was_outside["spec"].clone(),
                true,
            ),
        ] {
            let source = Arc::new(StaticServiceIpSource::new(vec![held.into()]));
            let wh = ClusterIpDefaultingWebhook::new("10.96.0.0/12", source);
            let mut request = svc_request(service(spec));
            if let Some(current) = current {
                request.action = AdmissionAction::Patch;
                request.current = Some(current.clone());
            }
            let answer = wh.review(&request).await.unwrap();
            let refused = matches!(answer, AdmissionDecision::Refused(Refusal::Invalid, _));
            assert_eq!(refused, !good, "{what}: {answer:?}");
        }
    }

    #[tokio::test]
    async fn a_replaced_service_keeps_its_address() {
        let source = Arc::new(StaticServiceIpSource::new(vec!["10.96.0.9".into()]));
        let wh = ClusterIpDefaultingWebhook::new("10.96.0.0/12", source);
        let mut req = svc_request(json!({ "spec": { "ports": [{ "port": 80 }] } }));
        req.current = Some(json!({ "spec": { "clusterIP": "10.96.0.9" } }));
        assert_eq!(vip_of(wh.review(&req).await.unwrap()), "10.96.0.9");
    }

    #[test]
    fn u32_ip_roundtrip() {
        assert_eq!(u32_to_ip(ip_to_u32("10.96.0.1").unwrap()), "10.96.0.1");
        assert_eq!(
            u32_to_ip(ip_to_u32("255.255.255.255").unwrap()),
            "255.255.255.255"
        );
        assert_eq!(u32_to_ip(0), "0.0.0.0");
    }
}
