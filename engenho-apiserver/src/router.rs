//! Axum router that wires K8s REST URL patterns to
//! [`ResourceHandler`] trait methods.
//!
//! The router supports kubectl's canonical URLs across BOTH the core
//! group (`/api/v1/…`) and named groups (`/apis/<group>/<version>/…`)
//! through ONE coords → dispatch path: two catch-all routes select the
//! verb handler, the [`crate::coords::ResourceCoords`] extractor hands it the
//! coordinates the request-info layer classified ONCE (the same value authz
//! judged), and scope-agnostic per-method verb handlers resolve
//! a handler via ONE resolver ([`RouterState::lookup`]) then delegate to
//! the shared per-verb `do_*` bodies. This collapses the ~20 hand-fanned
//! per-scope/per-verb route wrappers (5 verbs × 4 scope/group shapes) into
//! one extractor + four method handlers (GET fans LIST/WATCH vs single-GET
//! internally on `coords.name`).
//!
//! Feeding routes:
//!   * `/api/v1/*rest`               → core group.
//!   * `/apis/:group/:version/*rest` → named group.
//!
//! [`crate::coords::RequestInfo::parse`] decomposes the percent-decoded path
//! into the six K8s resource URL shapes (namespaced/cluster ×
//! collection/instance, + an optional subresource segment); the verb handlers
//! pick list-vs-watch + collection-vs-instance from
//! [`crate::coords::RequestInfo::is_watch`] + `coords.name`. A handler-map
//! key is the full `(group, version, plural)` triple with `group=""`/
//! `version="v1"` as the core sentinel, so the old `lookup_core(p)` is
//! exactly `lookup("", "v1", p)` — the two resolvers fold into one.
//!
//! Discovery (`/api`, `/api/v1`, `/apis`, `/apis/<group>/<version>`) is
//! served by [`crate::discovery`] from the same handler set, so what is
//! advertised is exactly what is routable. Those routes are more-specific
//! (static or a shallower param leaf) than the catch-alls and take
//! precedence in matchit.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Json, Path, Query, State};
use axum::http::header::{ACCEPT, CONTENT_TYPE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use bytes::Bytes;
use engenho_controllers::admission::{AdmissionAction, Under};
use engenho_controllers::reads::gvk;
use engenho_kube_proto::{CONTENT_TYPE_PROTOBUF, Gvk, is_protobuf_content_type};
use engenho_store::revision::Change;
use engenho_store::{ChangeSignal, Revision, WatchEventKind, WatchStream, project};
use engenho_types::auth::UserInfo;
use engenho_types::generated_v1_34::Subresource;
use engenho_types::patch::PatchType;
use utoipa::OpenApi;

use crate::accept::{self, Served};
use crate::answer_age::{self, NewestReads};
use crate::discovery;
use crate::error::ApiError;
use crate::field_validation::{
    Directive, FieldValidation, KindRef, PatchBytes, PatchFields, Warnings, WriteOptions,
    subresource_directive,
};
use crate::handler::{Door, ResourceHandler, Sent};
use crate::health;
use crate::object_body::ObjectBody;
use crate::openapi::ApiDoc;
use crate::params::{
    DryRun, InitialEvents, ListWatchParams, ResumePoint, Selectors, error_line, gvk_ns_matches,
};
use crate::pod_stream::{PodStreamKind, StreamUpgrade, UpgradeRefusal};
use crate::proto_transcode::{self, Decoded, Losses};
use crate::watch_end::{AfterGone, WatchProgress};
use crate::watch_shape::{ShownAs, WatchShape};
use crate::watch_start::{WatchRefusal, WatchStart};

/// The dispatch key for a registered handler: `(group, version, plural)`.
/// `group` is `""` for the core group. Keying on the full triple (not the
/// plural alone) makes cross-group plural collisions impossible to
/// mis-route.
pub type HandlerKey = (String, String, String);

#[derive(Clone)]
pub struct RouterState {
    /// `(group, version, plural)` → handler. Lookup is O(1).
    ///
    /// Wrapped in an [`arc_swap::ArcSwap`] so the table is RUNTIME-MUTABLE:
    /// the hot read path ([`Self::lookup`], [`Self::handler_set`]) loads a
    /// snapshot lock-free (a cheap atomic load returning a guarded
    /// `Arc<HashMap>`), while [`Self::register`] / [`Self::unregister`] do a
    /// rare clone-insert-swap via `rcu` (read-copy-update, lost-write-safe
    /// under concurrent CrdController ticks). This is what lets the
    /// CrdController register a `StoreBackedHandler` for a freshly-installed
    /// CRD's served version at runtime — the swap is visible to in-flight
    /// requests immediately. The outer `Arc` makes `RouterState`
    /// cheaply-cloneable into axum `with_state` while every clone shares the
    /// SAME `ArcSwap`, so a `register()` from the controller task is seen by
    /// every per-request handler clone.
    pub handlers: Arc<arc_swap::ArcSwap<HashMap<HandlerKey, Arc<dyn ResourceHandler>>>>,
    /// The typed authenticator chain (X509 → SA → admin-token → anonymous).
    /// Shared (cheap `Arc` clone) into the authn middleware + the
    /// SelfSubjectReview route. Defaults to the bootstrap chain with NO admin
    /// token (every existing `RouterState::new` caller / test); the runtime
    /// installs the configured admin token via [`Self::with_authenticator`].
    pub authenticator: Arc<crate::authn::ChainAuthenticator>,
    /// The typed RBAC authorizer (Brick B). Shared (cheap `Arc` clone) into the
    /// authz middleware + the three SAR route handlers. Defaults to
    /// [`crate::authz::AllowAllAuthorizer`] (authorize-ALL — byte-identical to
    /// the pre-Brick-B behavior, so every existing `RouterState::new` caller /
    /// test is unchanged); the runtime installs the real
    /// [`crate::authz::RbacAuthorizer`] over the store via
    /// [`Self::with_authorizer`].
    pub authorizer: Arc<dyn crate::authz::Authorizer>,
    /// The ServiceAccount token MINTER, for `POST serviceaccounts/<n>/token`.
    ///
    /// `None` ⇒ the `/token` subresource answers a typed error rather than a
    /// token. That is the honest state for a server with no signing key, and
    /// it is deliberately NOT a fallback that mints an unsigned or
    /// fixed-string token — refusing to issue must never degrade into issuing
    /// something that does not authenticate.
    ///
    /// The verifying mirror of this lives in
    /// [`crate::authn::ServiceAccountTokenAuthenticator`]; the runtime builds
    /// both from ONE `SaKeypair`, so a mintable token is always a verifiable
    /// one.
    pub token_issuer: Option<Arc<crate::sa_token::SaIssuer>>,
    /// The process's rollout-gate ledger: what every gate in `Shadow` has
    /// allowed that `Enforce` would have refused. `/metrics` renders it as
    /// `engenho_would_reject_total{gate,reason}`.
    ///
    /// Defaults to a ledger private to this router that logs through
    /// [`crate::metrics::log_would_reject`]. The runtime installs the ONE
    /// ledger it shares with every other gate-owning component via
    /// [`Self::with_would_reject_ledger`], so one scrape shows every gate.
    pub would_reject: Arc<engenho_substrate::WouldRejectLedger>,
    /// What `/livez`, `/healthz` and `/readyz` are derived from: the
    /// runtime's supervised children, drain state and store.
    ///
    /// `None` ⇒ every health endpoint fails on a `liveness-source` check.
    /// That is the honest answer for a server nothing has told about its
    /// children, and it is deliberately NOT a default that reports ok: the
    /// constant `"ok"` is what this field replaced. The runtime installs its
    /// source via [`Self::with_liveness_source`].
    pub liveness: Option<Arc<dyn crate::health::LivenessSource>>,
    /// How long `/readyz` waits for the linearizable store read.
    /// Defaults to [`crate::health::DEFAULT_STORE_READ_TIMEOUT`].
    pub readyz_store_read_timeout: std::time::Duration,
    pub health_reasons: crate::health::FailureReasons,
    /// What `/metrics` renders the store revision, panic count, reconcile
    /// counts and last-tick timestamps from.
    ///
    /// `None` ⇒ those families are absent from the scrape (a dashboard
    /// reads "no data"), never rendered as zeros it would chart as real.
    pub metrics_source: Option<Arc<dyn crate::metrics::MetricsSource>>,
    /// Sends the groups other servers serve to them; `None` ⇒ only what
    /// engenho serves itself is served.
    pub aggregator: Option<Arc<crate::aggregated::Aggregator>>,
    /// Sends `pods/<name>/proxy` and `services/<name>/proxy` on. `None` serves
    /// neither.
    pub through_proxy: Option<Arc<crate::proxied::ThroughProxy>>,
    /// Makes requests take turns; `None` ⇒ each runs at once.
    pub fairness: Option<Arc<crate::fairness::Fairness>>,
    /// The API audit log, wrapped around every route by [`build`].
    ///
    /// `None` ⇒ nothing is recorded. The runtime installs one unless
    /// `runtime.api_audit` says `off`.
    pub audit_log: Option<Arc<crate::audit::AuditLog>>,
    /// What became of leaf certificate renewals, when this node renews.
    pub cert_renewals: Option<Arc<crate::pki_rotation::RenewalCounts>>,
    pub api_face: engenho_types::ApiFace,
    /// Whether `batch/v1` is served as protobuf. [`BatchProtobuf::Refused`]
    /// answers a protobuf body 415 and a protobuf-only `Accept` 406, as for
    /// a kind with no vendored message.
    pub batch_protobuf: BatchProtobuf,
    pub newest_reads: NewestReads,
    pub impersonation: crate::impersonation::Impersonation,
}

/// Whether `batch/v1` (`Job`, `CronJob`) is served as protobuf.
///
/// `Served` is the default: client-go creates a Job as protobuf and treats a
/// 415 as terminal (it falls back to JSON only from CBOR). `Refused` answers
/// `batch` as a kind with no vendored message: a protobuf body is 415, and a
/// response is JSON when the client takes JSON, else 406.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BatchProtobuf {
    #[default]
    Served,
    Refused,
}

/// The path prefix of the `batch` group.
const BATCH_PREFIX: &str = "/apis/batch/";

/// [`BatchProtobuf::Refused`]: a protobuf body under `/apis/batch/` is 415;
/// an `Accept` loses its protobuf ranges, and one with nothing left is 406.
async fn refuse_batch_protobuf(
    mut req: axum::http::Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    if !req.uri().path().starts_with(BATCH_PREFIX) {
        return next.run(req).await;
    }
    let refused = |what: &str| {
        format!(
            "no protobuf serialization for the batch group ({what}): runtime.batch_protobuf is refused"
        )
    };
    if req
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(is_protobuf_content_type)
    {
        return ApiError::UnsupportedMediaType(refused("request body")).into_response();
    }
    if let Some(accept) = req
        .headers()
        .get(axum::http::header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .filter(|a| a.contains(CONTENT_TYPE_PROTOBUF))
    {
        let rest: Vec<&str> = accept
            .split(',')
            .map(str::trim)
            .filter(|r| !is_protobuf_content_type(r))
            .collect();
        if rest.is_empty() {
            return ApiError::NotAcceptable(refused("response")).into_response();
        }
        match axum::http::HeaderValue::from_str(&rest.join(",")) {
            Ok(v) => {
                req.headers_mut().insert(axum::http::header::ACCEPT, v);
            }
            Err(_) => return ApiError::NotAcceptable(refused("response")).into_response(),
        }
    }
    next.run(req).await
}

impl RouterState {
    #[must_use]
    pub fn new(handlers: Vec<Arc<dyn ResourceHandler>>) -> Self {
        let map: HashMap<HandlerKey, Arc<dyn ResourceHandler>> = handlers
            .into_iter()
            .map(|h| (Self::key_of(&h), h))
            .collect();
        Self {
            handlers: Arc::new(arc_swap::ArcSwap::from_pointee(map)),
            // No admin token by default — an opaque bearer authenticates as
            // anonymous (preserving the existing anonymous-kubeconfig path).
            // The runtime overrides this with the configured admin token.
            authenticator: Arc::new(crate::authn::ChainAuthenticator::bootstrap(None)),
            // Authorize-ALL by default — byte-identical to the pre-Brick-B
            // behavior so every existing caller/test is unchanged. The runtime
            // installs the real RBAC authorizer via `with_authorizer`.
            authorizer: Arc::new(crate::authz::AllowAllAuthorizer),
            // No signing key by default: `/token` answers a typed error until
            // the runtime installs the cluster's keypair. NEVER a stub token.
            token_issuer: None,
            would_reject: Arc::new(engenho_substrate::WouldRejectLedger::new(
                crate::metrics::log_would_reject,
            )),
            // Unwired: health is red and the source-derived metric families
            // are absent until the runtime installs its sources.
            liveness: None,
            readyz_store_read_timeout: crate::health::DEFAULT_STORE_READ_TIMEOUT,
            health_reasons: crate::health::FailureReasons::default(),
            metrics_source: None,
            aggregator: None,
            through_proxy: None,
            fairness: None,
            audit_log: None,
            cert_renewals: None,
            api_face: engenho_types::ApiFace::VENDORED,
            batch_protobuf: BatchProtobuf::Served,
            newest_reads: NewestReads::Majority,
            impersonation: crate::impersonation::Impersonation::Served,
        }
    }

    #[must_use]
    pub fn with_impersonation(mut self, served: crate::impersonation::Impersonation) -> Self {
        self.impersonation = served;
        self
    }

    #[must_use]
    pub fn with_batch_protobuf(mut self, batch: BatchProtobuf) -> Self {
        self.batch_protobuf = batch;
        self
    }

    #[must_use]
    pub fn with_newest_reads(mut self, newest: NewestReads) -> Self {
        self.newest_reads = newest;
        self
    }

    #[must_use]
    pub fn with_api_face(mut self, face: engenho_types::ApiFace) -> Self {
        self.api_face = face;
        self
    }

    /// Install what the health endpoints are derived from. Builder style
    /// mirroring [`Self::with_authorizer`]. The runtime builds the source
    /// before starting the server and its children report into it after.
    #[must_use]
    pub fn with_liveness_source(mut self, source: Arc<dyn crate::health::LivenessSource>) -> Self {
        self.liveness = Some(source);
        self
    }

    /// Replace how long `/readyz` waits for its store read.
    #[must_use]
    pub fn with_readyz_store_read_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.readyz_store_read_timeout = timeout;
        self
    }

    #[must_use]
    pub fn with_health_reasons(mut self, reasons: crate::health::FailureReasons) -> Self {
        self.health_reasons = reasons;
        self
    }

    /// Install what `/metrics` reads the runtime's families from.
    #[must_use]
    pub fn with_metrics_source(mut self, source: Arc<dyn crate::metrics::MetricsSource>) -> Self {
        self.metrics_source = Some(source);
        self
    }

    /// Install the process-wide rollout-gate ledger. Builder style mirroring
    /// [`Self::with_authorizer`]; the runtime passes the same `Arc` to every
    /// component that owns a gate, so `/metrics` counts all of them.
    #[must_use]
    pub fn with_would_reject_ledger(
        mut self,
        ledger: Arc<engenho_substrate::WouldRejectLedger>,
    ) -> Self {
        self.would_reject = ledger;
        self
    }

    /// Install the ServiceAccount token minter. Builder style mirroring
    /// [`Self::with_authenticator`]; the runtime calls this with the SAME
    /// `SaKeypair` it hands the authenticator, so the server cannot mint a
    /// token it would then refuse.
    #[must_use]
    pub fn with_token_issuer(mut self, issuer: Arc<crate::sa_token::SaIssuer>) -> Self {
        self.token_issuer = Some(issuer);
        self
    }

    /// Install the typed authenticator chain (carrying the configured
    /// bootstrap admin token). Builder style; the runtime calls this so the
    /// admin bearer + admin client cert both resolve to the admin identity,
    /// while every other request path is unchanged.
    #[must_use]
    pub fn with_authenticator(
        mut self,
        authenticator: Arc<crate::authn::ChainAuthenticator>,
    ) -> Self {
        self.authenticator = authenticator;
        self
    }

    /// Install the typed RBAC authorizer (Brick B). Builder style mirroring
    /// [`Self::with_authenticator`]; the runtime calls this with
    /// `RbacAuthorizer::new(StoreRbacEnv::new(store.clone()))` so authz enforces
    /// the seeded bootstrap policy + bound roles. Until installed, the default
    /// [`crate::authz::AllowAllAuthorizer`] keeps every request allowed.
    #[must_use]
    pub fn with_authorizer(mut self, authorizer: Arc<dyn crate::authz::Authorizer>) -> Self {
        self.authorizer = authorizer;
        self
    }

    /// Reach the groups other servers serve. Builder style, before any clone
    /// of this state, because [`build`] reads it once.
    #[must_use]
    pub fn with_proxy(mut self, proxy: Arc<crate::proxied::ThroughProxy>) -> Self {
        self.through_proxy = Some(proxy);
        self
    }

    #[must_use]
    pub fn with_aggregator(mut self, aggregator: Arc<crate::aggregated::Aggregator>) -> Self {
        self.aggregator = Some(aggregator);
        self
    }

    /// Make requests take turns. Builder style, before any clone of this
    /// state, because [`build`] reads it once.
    #[must_use]
    pub fn with_fairness(mut self, fairness: Arc<crate::fairness::Fairness>) -> Self {
        self.fairness = Some(fairness);
        self
    }

    /// Install the API audit log. Builder style, before any clone of this
    /// state, because [`build`] reads it once.
    #[must_use]
    pub fn with_cert_renewals(mut self, counts: Arc<crate::pki_rotation::RenewalCounts>) -> Self {
        self.cert_renewals = Some(counts);
        self
    }

    /// Serve this node's API audit log.
    #[must_use]
    pub fn with_audit_log(mut self, log: Arc<crate::audit::AuditLog>) -> Self {
        self.audit_log = Some(log);
        self
    }

    /// The dispatch key `(group, version, plural)` for a handler.
    fn key_of(h: &Arc<dyn ResourceHandler>) -> HandlerKey {
        (
            h.group().to_string(),
            h.version().to_string(),
            h.plural().to_string(),
        )
    }

    /// Register a handler at runtime (clone-insert-swap via `rcu`). Used by
    /// the apiserver-side [`crate::DynamicHandlerSink`] impl when the
    /// `CrdController` observes a newly-served CRD version: it builds a
    /// `StoreBackedHandler` for `(group, version, plural)` + names and lands
    /// it here. `rcu` (read-copy-update) retries on a concurrent swap, so
    /// two racing register/unregister calls never lose a write. Idempotent:
    /// re-registering the same `(group, version, plural)` overwrites (a
    /// harmless refresh — the same GVK handler).
    pub fn register(&self, h: Arc<dyn ResourceHandler>) {
        let key = Self::key_of(&h);
        self.handlers.rcu(|cur| {
            let mut m = HashMap::clone(cur);
            m.insert(key.clone(), h.clone());
            m
        });
    }

    /// Unregister the handler keyed by `(group, version, plural)` (the CRD
    /// GC path: a deleted CRD ⇒ its CR handler is removed, so subsequent CR
    /// access resolves to a typed `NotFound`). Returns `true` iff a handler
    /// was present + removed. `rcu` makes the remove lost-write-safe under
    /// concurrent ticks.
    pub fn unregister(&self, group: &str, version: &str, plural: &str) -> bool {
        let key: HandlerKey = (group.to_string(), version.to_string(), plural.to_string());
        // Pre-check on a snapshot for the boolean report, then swap. The
        // window between the check + the rcu can only flip present→absent
        // (no concurrent re-register of the SAME deleted CRD key in the same
        // tick), so the reported bool matches the observed-desired transition
        // the CrdController acts on. The rcu itself is the authoritative,
        // lost-write-safe removal.
        let present = self.handlers.load().contains_key(&key);
        self.handlers.rcu(|cur| {
            let mut m = HashMap::clone(cur);
            m.remove(&key);
            m
        });
        present
    }

    /// The registered handlers, for discovery folding. Order is
    /// unspecified (HashMap); discovery sorts for determinism. Returns
    /// OWNED `Arc`s (cloned out of the loaded snapshot) because the
    /// `ArcSwap` guard borrow can't escape the call — discovery's three
    /// builders consume `h.as_ref()` / `h.group()` identically on an owned
    /// `Arc`. The fold reads ONE snapshot, so a CRD-registered handler
    /// appears in discovery AND routing atomically.
    #[must_use]
    pub fn handler_set(&self) -> Vec<Arc<dyn ResourceHandler>> {
        self.handlers.load().values().cloned().collect()
    }

    /// Resolve a CORE-group handler by plural (keyed on `("","v1",plural)`).
    /// A thin `#[inline]` shim over [`Self::lookup`] with the core sentinel
    /// — the canonical statement that `lookup_core(p)` IS `lookup("", "v1",
    /// p)`. The coords path folded both old resolvers onto [`Self::lookup`]
    /// directly, so the only remaining caller is the fold-equivalence test;
    /// `#[cfg(test)]`-gated so the production build has no dead method.
    ///
    /// # Errors
    ///
    /// [`ApiError::NotFound`] when no core handler is registered for `plural`.
    #[cfg(test)]
    #[inline]
    fn lookup_core(&self, plural: &str) -> Result<Arc<dyn ResourceHandler>, ApiError> {
        self.lookup("", "v1", plural)
    }

    /// Resolve a handler by the full `(group, version, plural)` triple.
    /// The ONE resolver both the core (`group=""`) and grouped scopes fold
    /// into — the map key is already the full triple with `group=""`/
    /// `version="v1"` as the core sentinel, so this subsumes the old
    /// `lookup_core`.
    ///
    /// Returns an OWNED `Arc<dyn ResourceHandler>` (cloned from the loaded
    /// snapshot) rather than `&Arc<…>`: the `ArcSwap` guard borrow can't
    /// escape, so the resolved handler is cloned out. Cloning an `Arc` is a
    /// single atomic refcount bump — negligible on the hot path, and the
    /// verb handlers already cloned for the watch-unfold path.
    ///
    /// The `NotFound` message text branches on whether `group` is the core
    /// sentinel so the core-plural-miss body stays `unknown core kind
    /// plural: {plural}` (behavior-preserving) while named-group misses
    /// keep `unknown kind: {g}/{v}/{plural}`.
    ///
    /// # Errors
    ///
    /// [`ApiError::NotFound`] when no handler is registered for the triple.
    fn lookup(
        &self,
        group: &str,
        version: &str,
        plural: &str,
    ) -> Result<Arc<dyn ResourceHandler>, ApiError> {
        let snap = self.handlers.load();
        snap.get(&(group.to_string(), version.to_string(), plural.to_string()))
            .cloned()
            .ok_or_else(|| {
                if group.is_empty() {
                    // Core-group miss — preserve the exact legacy text so
                    // the rendered Status body is byte-identical.
                    ApiError::NotFound(format!("unknown core kind plural: {plural}"))
                } else {
                    ApiError::NotFound(format!("unknown kind: {group}/{version}/{plural}"))
                }
            })
    }
}

pub fn build(state: RouterState) -> Router {
    // The authn middleware reads the verified client cert (from the TLS
    // acceptor) + the Authorization header into the typed authenticator chain,
    // writes the resolved `UserInfo` into request extensions, and lets the
    // request proceed. Authorize-ALL is retained — it NEVER 401/403s on authn
    // EXCEPT for a typed-bad credential (a structurally-SA bearer this brick
    // can't validate → 401). The SelfSubjectReview route is registered FIRST so
    // the layer wraps it too (kubectl auth whoami authenticates as anonymous
    // and still gets a typed answer).
    let authenticator = state.authenticator.clone();
    let authorizer = state.authorizer.clone();
    let act_as = (state.authorizer.clone(), state.impersonation);
    let audit_log = state.audit_log.clone();
    let batch_protobuf = state.batch_protobuf;
    let aggregator = state.aggregator.clone();
    let through_proxy = state.through_proxy.clone();
    let fairness = state.fairness.clone();
    let router = build_routes(state).layer(axum::middleware::from_fn(tell_what_was_said));
    let router = match aggregator {
        Some(aggregator) => router.layer(axum::middleware::from_fn(
            move |req: axum::http::Request<Body>, next: axum::middleware::Next| {
                crate::aggregated::aggregate(aggregator.clone(), req, next)
            },
        )),
        None => router,
    };
    let router = match through_proxy {
        Some(proxy) => router.layer(axum::middleware::from_fn(
            move |req: axum::http::Request<Body>, next: axum::middleware::Next| {
                crate::proxied::proxy(proxy.clone(), req, next)
            },
        )),
        None => router,
    };
    let router = match batch_protobuf {
        BatchProtobuf::Served => router,
        BatchProtobuf::Refused => router.layer(axum::middleware::from_fn(refuse_batch_protobuf)),
    };
    // Layer order (axum: the LAST `.layer()` is OUTERMOST), outside in:
    //
    //   1. request-info — classifies the request ONCE (method + decoded path +
    //      `watch`) into `Extension<RequestInfo>`; upstream runs
    //      `WithRequestInfo` before authentication too.
    //   2. authn — populates `Extension<UserInfo>`.
    //   3. impersonation — makes it whom the request asks to act as.
    //   4. fairness — holds the request until that user has a seat for it.
    //   5. authz — judges the stored RequestInfo as that user.
    //
    // All five wrap the WHOLE route table (discovery + SAR + health + the
    // fallback), and every route comes from `route_table`, so no route can be
    // reached without a classification. Dispatch reads the same stored value
    // (the `ResourceCoords` / `RequestInfo` extractors), so what authz judged
    // is what runs. The always-allow check is the first branch inside the
    // authz middleware after the lookup (health/version are pre-authz so they
    // work with an unseeded RBAC store).
    let router = router.layer(axum::middleware::from_fn(
        move |req: axum::http::Request<Body>, next: axum::middleware::Next| {
            let authorizer = authorizer.clone();
            async move { authz_middleware(authorizer, req, next).await }
        },
    ));
    let router = match fairness {
        Some(fairness) => router.layer(axum::middleware::from_fn(
            move |req: axum::http::Request<Body>, next: axum::middleware::Next| {
                crate::fairness::take_turns(fairness.clone(), req, next)
            },
        )),
        None => router,
    };
    let router = router
        .layer(axum::middleware::from_fn(
            move |req: axum::http::Request<Body>, next: axum::middleware::Next| {
                let (authorizer, served) = act_as.clone();
                crate::impersonation::act_as(authorizer, served, req, next)
            },
        ))
        .layer(axum::middleware::from_fn(
            move |req: axum::http::Request<Body>, next: axum::middleware::Next| {
                let authenticator = authenticator.clone();
                async move { authn_middleware(authenticator, req, next).await }
            },
        ))
        .layer(axum::middleware::from_fn(request_info_middleware));
    match audit_log {
        Some(log) => router.layer(axum::middleware::from_fn(
            move |req: axum::http::Request<Body>, next: axum::middleware::Next| {
                let log = log.clone();
                async move { audit_middleware(log, req, next).await }
            },
        )),
        None => router,
    }
}

/// Puts what the hooks of a request said to its sender on the answer.
async fn tell_what_was_said(
    req: axum::http::Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    let (mut response, said) = engenho_controllers::warned::listen(next.run(req)).await;
    let mut warnings = crate::field_validation::Warnings::default();
    for one in &said {
        warnings.add(one);
    }
    warnings.write_to(response.headers_mut());
    response
}

/// The audit middleware — the outermost layer. It reads only what the layers
/// below it copied into the response extensions, so it parses nothing and
/// disagrees with nothing, and it sees a request any of them refused. The query
/// string and the headers never reach the record.
async fn audit_middleware(
    log: Arc<crate::audit::AuditLog>,
    req: axum::http::Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    let method = req.method().as_str().to_ascii_lowercase();
    let path = req.uri().path().to_owned();
    let received = chrono::Utc::now();
    let (response, notes) = engenho_controllers::warned::noting(next.run(req)).await;
    let response_code = response.status().as_u16();
    let extensions = response.extensions();
    let info = extensions.get::<crate::coords::RequestInfo>();
    let object = info.and_then(|i| match i.target() {
        crate::coords::RequestTarget::Resource(c) => Some(crate::audit::ObjectRef {
            resource: &c.plural,
            subresource: c.subresource.as_deref(),
            namespace: c.namespace.as_deref(),
            name: c.name.as_deref(),
            api_group: c.group_key(),
            api_version: c.version_key(),
        }),
        crate::coords::RequestTarget::NonResource(_) => None,
    });
    let long_running =
        response_code == 101 || info.is_some_and(crate::coords::RequestInfo::is_watch);
    log.record(&crate::audit::AuditRequest {
        verb: info.map_or(method.as_str(), crate::coords::RequestInfo::verb),
        path: &path,
        object,
        user: extensions.get::<UserInfo>(),
        acted_as: extensions
            .get::<crate::impersonation::ActedAs>()
            .map(|whom| &whom.0),
        authorization: extensions.get::<crate::audit::Authorization>().copied(),
        notes: Some(&notes),
        classified: info.is_some(),
        response_code,
        stage: if long_running {
            crate::audit::Stage::ResponseStarted
        } else {
            crate::audit::Stage::ResponseComplete
        },
        received,
    })
    .await;
    response
}

/// The router built from [`route_table`], without the layers. Split out from
/// [`build`] so the layers wrap the WHOLE table — every route (incl.
/// discovery / health / selfsubjectreviews) is classified and authenticated
/// first.
fn build_routes(state: RouterState) -> Router {
    route_table()
        .into_iter()
        .fold(Router::new(), |router, (path, methods)| {
            router.route(path, methods)
        })
        .with_state(state)
}

/// Every route this server serves, as `(path pattern, methods)`. The ONE
/// source of routes: [`build_routes`] folds it into the router, and the
/// route-coverage test walks it to prove each route is classified before
/// authz. A route added anywhere else would escape both.
fn route_table() -> Vec<(&'static str, axum::routing::MethodRouter<RouterState>)> {
    vec![
        // ── resources: ONE coords→dispatch path, fed by two catch-alls ─
        //
        // The ~20 hand-fanned per-scope/per-verb wrappers collapse into
        // the [`ResourceCoords`] extractor + the scope-agnostic verb
        // handlers (one per HTTP method: GET handles both LIST/WATCH and
        // single-GET, branching on `coords.name`; POST/PATCH/DELETE map to
        // create/patch/delete). Two catch-all routes pick the HANDLER:
        //
        //   * `/api/v1/*rest`               → core group.
        //   * `/apis/:group/:version/*rest` → named group.
        //
        // The route params are never read. The coordinates come from the
        // request-info layer's one classification of the DECODED path (the
        // same value authz judged), so an encoded `/` in any segment moves
        // authz and dispatch together or not at all.
        //
        // Each catch-all registers EXACTLY the methods the K8s wire
        // supports for a resource path; `RequestInfo::is_watch` +
        // `coords.name` pick list-vs-watch + collection-vs-instance.
        // An unrouted method on a matched resource path yields axum's 405
        // — the same terminal semantics the legacy MethodRouter gave (e.g.
        // PUT was never registered, so it 405'd then too). The discovery /
        // openapi / health routes below are MORE-SPECIFIC (static or a
        // shallower param leaf) and take precedence over the catch-alls in
        // matchit (verified: `/api/v1` exact beats `/api/v1/*rest`, and
        // `/apis/:g/:v` coexists with the one-segment-deeper catch-all).
        (
            "/api/v1/*rest",
            get(resource_get_or_list)
                .post(resource_create)
                .put(resource_put)
                .patch(resource_patch)
                .delete(resource_delete),
        ),
        (
            "/apis/:group/:version/*rest",
            get(resource_get_or_list)
                .post(resource_create)
                .put(resource_put)
                .patch(resource_patch)
                .delete(resource_delete),
        ),
        // ── discovery ─────────────────────────────────────────────────
        ("/api", get(discovery::api_versions)),
        ("/api/v1", get(discovery::core_resources)),
        ("/apis", get(discovery::api_groups)),
        ("/api/", get(discovery::api_versions)),
        ("/api/v1/", get(discovery::core_resources)),
        ("/apis/", get(discovery::api_groups)),
        ("/apis/:group", get(discovery::one_group)),
        ("/apis/:group/", get(discovery::one_group)),
        ("/apis/:group/:version", get(discovery::group_resources)),
        ("/apis/:group/:version/", get(discovery::group_resources)),
        // ── openapi ───────────────────────────────────────────────────
        // `/openapi.json` keeps the utoipa-derived description of engenho's
        // own REST surface (SDK/codegen consumers). `/openapi/v3` is the
        // K8s OpenAPI-v3 DISCOVERY surface kubectl `apply --validate` +
        // `explain` consume — a typed index + per-group vendored schemas,
        // scoped to exactly the cataloged groups.
        ("/openapi.json", get(openapi_spec)),
        ("/openapi/v2", get(openapi_v2_document)),
        ("/openapi/v3", get(openapi_v3_index)),
        ("/openapi/v3/api/v1", get(openapi_v3_core)),
        ("/openapi/v3/apis/:group/:version", get(openapi_v3_group)),
        // ── authentication.k8s.io SelfSubjectReview (kubectl auth whoami) ──
        // A discovery-light special route (NOT a store-backed kind): it echoes
        // the authenticated identity from `Extension<UserInfo>` back as a typed
        // SelfSubjectReview. POST per the upstream API; the body is ignored
        // (the identity comes from the credential, not the body).
        (
            "/apis/authentication.k8s.io/v1/selfsubjectreviews",
            review(axum::routing::post(self_subject_review)),
        ),
        (
            "/apis/authentication.k8s.io/v1/tokenreviews",
            review(axum::routing::post(token_review)),
        ),
        // ── authorization.k8s.io SubjectAccessReview family (Brick B) ──────
        // Discovery-light special routes (NOT store-backed kinds), modeled on
        // the SelfSubjectReview route above. `kubectl auth can-i` POSTs to
        // these; they build Attributes from the spec (SAR) or the caller
        // (SelfSAR) + call the shared `state.authorizer`. They run AFTER authn
        // (Extension<UserInfo> = the caller) and through the authz layer (a
        // SubjectAccessReview create is itself authorized — granted to
        // system:masters + via the system:basic-user policy for self-reviews).
        (
            "/apis/authorization.k8s.io/v1/subjectaccessreviews",
            review(axum::routing::post(
                crate::authz::sar::subject_access_review,
            )),
        ),
        (
            "/apis/authorization.k8s.io/v1/namespaces/:namespace/localsubjectaccessreviews",
            review(axum::routing::post(
                crate::authz::sar::local_subject_access_review,
            )),
        ),
        (
            "/apis/authorization.k8s.io/v1/localsubjectaccessreviews",
            axum::routing::any(crate::authz::sar::local_review_without_a_namespace),
        ),
        (
            "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
            review(axum::routing::post(
                crate::authz::sar::self_subject_access_review,
            )),
        ),
        (
            "/apis/authorization.k8s.io/v1/selfsubjectrulesreviews",
            review(axum::routing::post(
                crate::authz::sar::self_subject_rules_review,
            )),
        ),
        // ── version + health (pre-authz; kubectl/client-go probe these
        //    before they will trust the server). Health reads the
        //    RouterState's liveness source: derived, never a constant. ───
        ("/version", get(health::version)),
        ("/readyz", get(health::readyz)),
        ("/livez", get(health::livez)),
        ("/healthz", get(health::healthz)),
        // Prometheus. RBAC already classified this as a non-resource URL
        // before anything served it — authz could authorize a path that
        // did not exist.
        ("/metrics", get(crate::metrics::metrics)),
        (
            crate::openid::CONFIGURATION,
            get(crate::openid::configuration),
        ),
        (crate::openid::KEYS, get(crate::openid::keys)),
    ]
}

/// A review: the answer to a question. It has no metadata, so it is no row of
/// a table, and a client that takes nothing else is told so.
fn review(
    asked: axum::routing::MethodRouter<RouterState>,
) -> axum::routing::MethodRouter<RouterState> {
    asked.layer(axum::middleware::from_fn(
        async |request: axum::extract::Request, next: axum::middleware::Next| {
            let accept = request.headers().get(ACCEPT);
            let accept = accept.and_then(|v| v.to_str().ok()).unwrap_or_default();
            let mut ranges = accept.split(',').filter(|range| !range.trim().is_empty());
            let only_tables = !accept.trim().is_empty() && ranges.all(crate::table::accept_wants_table);
            if only_tables {
                return ApiError::NotAcceptable("only the following media types are accepted: application/json, application/yaml, application/vnd.kubernetes.protobuf".to_owned()).into_response();
            }
            next.run(request).await
        },
    ))
}

/// The OpenAPI v3 spec — the central machine-readable description
/// from which gRPC, GraphQL, and downstream SDKs derive. Per the
/// multi-face plan in docs/API-SURFACE.md.
async fn openapi_spec() -> impl IntoResponse {
    Json(ApiDoc::openapi())
}

// ── authentication middleware + the typed UserInfo extractor ───────────────

/// A per-request extractor that yields the authenticated [`UserInfo`] from
/// request extensions (inserted by [`authn_middleware`]). Defaults to
/// [`UserInfo::anonymous`] when absent — so a handler reached WITHOUT the authn
/// layer (a direct-call test path) is robust, never a 500. Infallible.
pub struct ExtractUserInfo(pub UserInfo);

#[axum::async_trait]
impl<S> axum::extract::FromRequestParts<S> for ExtractUserInfo
where
    S: Send + Sync,
{
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        let user = parts
            .extensions
            .get::<UserInfo>()
            .cloned()
            .unwrap_or_else(UserInfo::anonymous);
        Ok(ExtractUserInfo(user))
    }
}

/// The authn middleware — the thin axum adapter over the typed
/// [`crate::authn::ChainAuthenticator`]. Extracts the request material into the
/// chain's MOCKABLE [`crate::authn::RequestCreds`] input (the verified client
/// cert from the TLS acceptor's extension + the `Authorization: Bearer` token),
/// runs the chain, and writes the resolved [`UserInfo`] into request
/// extensions for downstream handlers + admission.
///
/// Authorize-ALL is RETAINED: this NEVER 401/403s on authn EXCEPT a typed-bad
/// credential (a structurally-SA bearer this brick can't validate → 401). A
/// no-credential request resolves to anonymous and proceeds.
async fn authn_middleware(
    authenticator: Arc<crate::authn::ChainAuthenticator>,
    mut req: axum::http::Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    let creds = crate::authn::RequestCreds {
        // The TLS acceptor injected the verified peer cert as an extension when
        // the client presented one; absent for token/anonymous clients.
        client_cert: req
            .extensions()
            .get::<crate::pki::VerifiedClientCert>()
            .cloned(),
        bearer: bearer_from_headers(req.headers()),
    };
    match authenticator.admit(&creds).await {
        Ok(user_info) => {
            req.extensions_mut().insert(user_info.clone());
            let mut response = next.run(req).await;
            response.extensions_mut().insert(user_info);
            if creds.client_cert.is_none() && creds.bearer.is_none() {
                return response;
            }
            response.map(|body| {
                crate::still_good::while_good(body, move || {
                    let (authenticator, creds) = (Arc::clone(&authenticator), creds.clone());
                    async move { authenticator.admit(&creds).await.is_ok() }
                })
            })
        }
        // A typed-bad credential (e.g. a structurally-SA bearer this brick
        // can't validate) → a typed 401 K8s Status. This is the ONLY authn
        // rejection; everything else resolves to an identity + proceeds.
        Err(e) => ApiError::Unauthorized(e.to_string()).into_response(),
    }
}

// ── authorization middleware (Brick B) ─────────────────────────────────────

/// The pre-authz TIER-1 always-allow set: `/healthz`, `/livez`, `/readyz`,
/// `/version`. These read no RBAC state (health reads only the liveness
/// source); kubectl/client-go probe them BEFORE trusting the server, so they MUST work
/// even with an empty/unseeded RBAC store (e.g. during boot before
/// `seed_bootstrap_rbac` lands). This is the load-bearing reason they are a
/// fixed allow-list HERE (in the authz middleware) and NOT a binding.
///
/// Discovery (`/api`, `/apis`, `/openapi/v3`) is DELIBERATELY NOT here — it is
/// TIER-2 (binding-driven via the `system:discovery` + `system:public-info-viewer`
/// bootstrap ClusterRoleBindings), so anonymous discovery resolves THROUGH the
/// authorizer, not pre-authz.
fn is_always_allowed(path: &str) -> bool {
    matches!(path, "/healthz" | "/livez" | "/readyz" | "/version")
        // `/version/...` (e.g. a trailing slash) — kubectl hits `/version`
        // exactly, but be defensive about a trailing segment.
        || path.starts_with("/version/")
}

/// The request-info middleware — the ONE parse. Classifies the request from
/// its method + URI ([`crate::coords::RequestInfo::parse`]: percent-decoded
/// path, `watch` flag) and stores the result in the request extensions, where
/// authz and dispatch both read it. A path that is not UTF-8 once decoded is a
/// typed 400 here, before any identity is resolved.
async fn request_info_middleware(
    mut req: axum::http::Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    match crate::coords::RequestInfo::parse(req.method(), req.uri()) {
        Ok(info) => {
            req.extensions_mut().insert(info.clone());
            let mut response = next.run(req).await;
            response.extensions_mut().insert(info);
            response
        }
        Err(e) => ApiError::from(e).into_response(),
    }
}

/// The authz middleware — the thin axum adapter over the typed
/// [`crate::authz::Authorizer`]. Branch order:
///
///   0. Read the [`crate::coords::RequestInfo`] the request-info layer stored.
///      None → a typed 500 ([`crate::coords::RequestInfoError::Missing`]); the
///      path is never parsed here.
///   1. [`is_always_allowed`] (`/healthz`, `/livez`, `/readyz`, `/version`)
///      → proceed (pre-authz; works with an unseeded RBAC store).
///   2. Build [`crate::authz::Attributes`] from that `RequestInfo` + the
///      resolved [`UserInfo`] (inserted by the authn layer).
///   3. `authorizer.authorize(&attrs)` →
///      * [`crate::authz::Decision::Allow`] → `next.run(req)`.
///      * `Deny` / `NoOpinion` → a typed [`ApiError::AuthzForbidden`] 403
///        (the standard RBAC `Status` body via [`crate::error::forbidden_message`]).
async fn authz_middleware(
    authorizer: Arc<dyn crate::authz::Authorizer>,
    req: axum::http::Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    let attrs = match crate::coords::RequestInfo::from_extensions(req.extensions()) {
        Err(e) => return ApiError::from(e).into_response(),
        // TIER 1 — pre-authz always-allow (health/version).
        Ok(info) if info.non_resource_url().is_some_and(is_always_allowed) => None,
        Ok(info) => {
            let user = req
                .extensions()
                .get::<UserInfo>()
                .cloned()
                .unwrap_or_else(UserInfo::anonymous);
            Some(crate::authz::Attributes::for_request(user, info))
        }
    };
    let Some(attrs) = attrs else {
        let mut response = next.run(req).await;
        response
            .extensions_mut()
            .insert(crate::audit::Authorization::Allow);
        return response;
    };

    let (mut response, authorization) = match authorizer.authorize(&attrs).await {
        crate::authz::Decision::Allow => (next.run(req).await, crate::audit::Authorization::Allow),
        // NoOpinion (the RBAC default-deny) + an explicit Deny both render the
        // standard RBAC 403 with the typed `forbidden: User ... cannot ...`
        // message (NOT the admission `"admission denied:"` prefix).
        crate::authz::Decision::Deny | crate::authz::Decision::NoOpinion => (
            ApiError::AuthzForbidden(crate::error::forbidden_message(&attrs)).into_response(),
            crate::audit::Authorization::Forbid,
        ),
    };
    response.extensions_mut().insert(authorization);
    response
}

/// Extract the `Authorization: Bearer <token>` value, if present. Case-
/// insensitive on the `Bearer` scheme per RFC 6750.
fn bearer_from_headers(headers: &HeaderMap) -> Option<String> {
    let value = headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?;
    let rest = value.strip_prefix("Bearer ").or_else(|| {
        // Case-insensitive scheme match for robustness.
        value
            .split_once(' ')
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, tok)| tok)
    })?;
    let token = rest.trim();
    if token.is_empty() {
        None
    } else {
        Some(token.to_string())
    }
}

// ── authentication.k8s.io/v1 SelfSubjectReview (kubectl auth whoami) ────────

/// The typed `authentication.k8s.io/v1.SelfSubjectReview` response — what
/// `kubectl auth whoami` reads. Built with serde (TYPED EMISSION), never a
/// `json!()` of the wire. `status.userInfo` echoes the authenticated identity.
#[derive(serde::Serialize)]
struct SelfSubjectReview {
    #[serde(rename = "apiVersion")]
    api_version: &'static str,
    kind: &'static str,
    status: SelfSubjectReviewStatus,
}

/// The `status` block of a [`SelfSubjectReview`] — carries the resolved
/// [`UserInfo`] under `userInfo` (camelCase, matching authentication/v1).
#[derive(serde::Serialize)]
struct SelfSubjectReviewStatus {
    #[serde(rename = "userInfo")]
    user_info: UserInfo,
}

/// `POST /apis/authentication.k8s.io/v1/selfsubjectreviews` → echo the
/// authenticated identity. The body is ignored (the identity comes from the
/// credential, not the request body). Reached AFTER the authn layer, so
/// `Extension<UserInfo>` is the resolved identity (admin / anonymous / cert).
async fn self_subject_review(user_info: ExtractUserInfo) -> Result<Response, ApiError> {
    let review = SelfSubjectReview {
        api_version: "authentication.k8s.io/v1",
        kind: "SelfSubjectReview",
        status: SelfSubjectReviewStatus {
            user_info: user_info.0,
        },
    };
    Ok((StatusCode::CREATED, Json(review)).into_response())
}

/// `authentication.k8s.io/v1.TokenReview`: whom a token speaks for. A server
/// behind engenho asks it about the tokens it is sent.
#[derive(Default, serde::Serialize, serde::Deserialize)]
#[serde(default)]
struct TokenReview {
    #[serde(rename = "apiVersion")]
    api_version: String,
    kind: String,
    spec: TokenReviewSpec,
    #[serde(skip_deserializing)]
    status: TokenReviewStatus,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
#[serde(default)]
struct TokenReviewSpec {
    token: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    audiences: Vec<String>,
}

#[derive(Default, serde::Serialize)]
struct TokenReviewStatus {
    authenticated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    user: Option<UserInfo>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    audiences: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// `POST /apis/authentication.k8s.io/v1/tokenreviews`. Who may ask is the
/// authz layer's to say: it is granted by `system:auth-delegator`.
async fn token_review(
    State(state): State<RouterState>,
    headers: axum::http::HeaderMap,
    raw: axum::body::Bytes,
) -> Result<Response, ApiError> {
    let review: TokenReview = crate::authz::sar::decode_sar_body(&headers, &raw, "TokenReview")?;
    if review.spec.token.is_empty() {
        return Err(ApiError::BadRequest("spec.token is required".into()));
    }
    let status = match state
        .authenticator
        .review(&review.spec.token, &review.spec.audiences)
        .await
    {
        Ok(Some((user, audiences))) => TokenReviewStatus {
            authenticated: true,
            user: Some(user),
            audiences,
            error: None,
        },
        Ok(None) => TokenReviewStatus::default(),
        Err(why) => TokenReviewStatus {
            error: Some(why.to_string()),
            ..TokenReviewStatus::default()
        },
    };
    let said = TokenReview {
        api_version: "authentication.k8s.io/v1".into(),
        kind: "TokenReview".into(),
        spec: review.spec,
        status,
    };
    Ok((StatusCode::CREATED, Json(said)).into_response())
}

async fn openapi_v2_document(
    State(state): State<RouterState>,
    headers: axum::http::HeaderMap,
) -> Result<Response, ApiError> {
    let accept = headers.get(ACCEPT).and_then(|v| v.to_str().ok());
    let Some(encoding) = crate::openapi_v2::negotiate(accept) else {
        return Err(ApiError::NotAcceptable(
            "the OpenAPI v2 document is served as application/json or \
             application/com.github.proto-openapi.spec.v2.v1.0+protobuf"
                .to_owned(),
        ));
    };
    let handlers = state.handler_set();
    let custom: Vec<crate::openapi_v2::CustomResource<'_>> = handlers
        .iter()
        .filter_map(|h| {
            h.openapi_v3_schema()
                .map(|schema| crate::openapi_v2::CustomResource {
                    group: h.group(),
                    version: h.version(),
                    kind: h.kind(),
                    schema,
                })
        })
        .collect();
    let elsewhere = match &state.aggregator {
        Some(aggregator) => aggregator.definitions().await,
        None => std::collections::BTreeMap::new(),
    };
    let git_version = state.api_face.version().git_version();
    let body =
        match encoding {
            crate::openapi_v2::Encoding::Json => serde_json::to_vec(
                &crate::openapi_v2::json_document(git_version, &custom, &elsewhere),
            )
            .map_err(|e| ApiError::Internal(e.to_string()))?,
            crate::openapi_v2::Encoding::Protobuf => {
                crate::openapi_v2::protobuf_document(git_version, &custom, &elsewhere)
            }
        };
    Ok((
        StatusCode::OK,
        [
            (CONTENT_TYPE, encoding.content_type()),
            (axum::http::header::VARY, "Accept"),
        ],
        body,
    )
        .into_response())
}

// ── K8s OpenAPI-v3 discovery surface (/openapi/v3) ─────────────────────
//
// kubectl's client-side `--validate` path + `kubectl explain` fetch the K8s
// OpenAPI-v3 DISCOVERY document at `/openapi/v3` — a typed index mapping each
// served `(group, version)` to a `serverRelativeURL` — then GET each
// per-group schema document. We serve the BLAKE3-attested vendored bodies
// verbatim (already valid OpenAPI 3.0.0; NEVER round-tripped through utoipa),
// scoped to exactly the cataloged groups so the index advertises only what
// is routable + schema-served (mirroring the discovery invariant).

/// The `/openapi/v3` discovery document — `{ paths: { <key>:
/// { serverRelativeURL } } }`. Typed serde struct per the ★★ TYPED EMISSION
/// rule (NOT `json!()`). `paths` keys are `api/v1` for core and
/// `apis/<group>/<version>` for named groups.
#[derive(serde::Serialize)]
struct OpenApiV3Discovery {
    paths: std::collections::BTreeMap<String, OpenApiV3PathItem>,
}

/// One entry in the [`OpenApiV3Discovery`] index: the relative URL of the
/// per-group schema document, with the vendored BLAKE3 as the `?hash=`
/// cache key (kubectl caches the document keyed on this digest).
#[derive(serde::Serialize)]
struct OpenApiV3PathItem {
    #[serde(rename = "serverRelativeURL")]
    server_relative_url: String,
}

/// `GET /openapi/v3` → the K8s OpenAPI-v3 discovery index, built by
/// iterating the engenho-types `SERVED` table (the single source scoped to
/// the cataloged groups). Each entry's `serverRelativeURL` points at the
/// per-group document endpoint with the attested hash for caching. Custom
/// kinds are listed by version, and so is what another server lists for a
/// version it serves; what engenho serves itself has the last word.
async fn openapi_v3_index(State(state): State<RouterState>) -> impl IntoResponse {
    let mut paths = std::collections::BTreeMap::new();
    let handlers = state.handler_set();
    let mut listed: Vec<(String, String)> =
        crate::openapi_v3::hashes(&custom_kinds(&handlers, |_| true))
            .into_iter()
            .map(|((group, version), hash)| {
                (
                    ["apis/", &group, "/", &version].concat(),
                    ["hash=", &hash].concat(),
                )
            })
            .collect();
    if let Some(aggregator) = &state.aggregator {
        listed.extend(aggregator.documents().await);
    }
    for (key, query) in listed {
        let server_relative_url = ["/openapi/v3/", &key, "?", &query].concat();
        paths.insert(
            key,
            OpenApiV3PathItem {
                server_relative_url,
            },
        );
    }
    for d in engenho_types::openapi_v3::SERVED {
        let key = d.index_key();
        // serverRelativeURL = "/openapi/v3/<key>?hash=<blake3>". Built by
        // concatenation (no format! of the URL) — the pieces are all typed.
        let url = ["/openapi/v3/", &key, "?hash=", d.blake3].concat();
        paths.insert(
            key,
            OpenApiV3PathItem {
                server_relative_url: url,
            },
        );
    }
    Json(OpenApiV3Discovery { paths })
}

/// `GET /openapi/v3/api/v1` → the core group's vendored OpenAPI v3 document,
/// served verbatim as `application/json`.
async fn openapi_v3_core() -> Result<Response, ApiError> {
    serve_openapi_v3_document("", "v1")
}

/// `GET /openapi/v3/apis/<group>/<version>` → that group's vendored OpenAPI
/// v3 document verbatim, the document of the server that serves the version,
/// one of the custom kinds in it, or a 404 K8s Status.
async fn openapi_v3_group(
    State(state): State<RouterState>,
    Path((group, version)): Path<(String, String)>,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
) -> Result<Response, ApiError> {
    if engenho_types::openapi_v3::document_for(&group, &version).is_some() {
        return serve_openapi_v3_document(&group, &version);
    }
    if let Some(aggregator) = &state.aggregator {
        let theirs = aggregator
            .document(&group, &version, uri.query(), &headers)
            .await;
        if let Some(theirs) = theirs {
            return theirs;
        }
    }
    let handlers = state.handler_set();
    let kinds = custom_kinds(&handlers, |h| h.group() == group && h.version() == version);
    if kinds.is_empty() {
        return serve_openapi_v3_document(&group, &version);
    }
    let git_version = state.api_face.version().git_version();
    Ok(Json(crate::openapi_v3::document(git_version, &kinds)).into_response())
}

/// The custom kinds that have a schema, in one order whatever order they
/// were declared in.
fn custom_kinds(
    handlers: &[Arc<dyn ResourceHandler>],
    wanted: impl Fn(&dyn ResourceHandler) -> bool,
) -> Vec<crate::openapi_v3::CustomKind<'_>> {
    let mut kinds: Vec<_> = handlers
        .iter()
        .filter(|h| wanted(h.as_ref()))
        .filter_map(|h| {
            Some(crate::openapi_v3::CustomKind {
                group: h.group(),
                version: h.version(),
                kind: h.kind(),
                plural: h.plural(),
                namespaced: h.namespaced(),
                schema: h.openapi_v3_schema()?,
            })
        })
        .collect();
    kinds.sort_by_key(|k| (k.group, k.version, k.plural));
    kinds
}

/// Serve the vendored OpenAPI v3 document for `(group, version)` verbatim
/// (Content-Type `application/json`), or a typed 404 for an uncataloged
/// pair. The bytes are already valid OpenAPI 3.0.0 — emitted as-is, never
/// re-serialized.
fn serve_openapi_v3_document(group: &str, version: &str) -> Result<Response, ApiError> {
    match engenho_types::openapi_v3::document_for(group, version) {
        Some(body) => {
            Ok((StatusCode::OK, [(CONTENT_TYPE, "application/json")], body).into_response())
        }
        None => Err(ApiError::NotFound(format!(
            "no OpenAPI v3 document for group/version {group}/{version}"
        ))),
    }
}

// ── content negotiation (the protobuf <-> JSON boundary) ───────────────
//
// kubectl's typed clientset (imperative `kubectl create configmap/secret/
// deployment …`) negotiates `application/vnd.kubernetes.protobuf` ONCE at
// client construction and never renegotiates — a 415 is a TERMINAL error,
// not a fall-back-to-JSON trigger (proven empirically). So the write
// handlers extract the raw body + headers themselves and dispatch on
// Content-Type through the descriptor-driven transcoder
// (`crate::proto_transcode`), with a proper ApiError-rendered 415 K8s Status
// for anything else (NEVER axum's built-in plain-text JsonRejection). The
// downstream handler/store/admission/read-back pipeline stays
// serde_json::Value-typed.

/// The codec to use for a RESPONSE body, negotiated from the request
/// `Accept` header. kubectl's typed clientset sends
/// `Accept: application/vnd.kubernetes.protobuf,application/json`
/// (protobuf first); the dynamic/unstructured client sends
/// `Accept: application/json`.
#[derive(Clone, Copy)]
enum ResponseCodec {
    Json,
    /// Protobuf preferred, and whether the same `Accept` also takes JSON:
    /// the answer when this object has no exact protobuf form.
    Protobuf(JsonFallback),
    /// `Accept: application/json;as=Table;v=1;g=meta.k8s.io` — server-side
    /// printing. kubectl and k9s BOTH default to this for list views and let
    /// the server choose the columns; without it they receive a plain List and
    /// cannot draw a table at all.
    Table(crate::table::IncludeObject),
    /// `Accept: …;as=PartialObjectMetadataList;g=meta.k8s.io;v=1` — the
    /// metadata-only projection every controller-runtime METADATA cache asks
    /// for. A client requesting it installs a decoder for exactly that kind,
    /// so answering with the full List is undecodable, not a superset.
    PartialMetadata,
}

impl ResponseCodec {
    fn including(self, include_object: Option<&str>) -> Self {
        match self {
            Self::Table(_) => Self::Table(crate::table::IncludeObject::parse(include_object)),
            other => other,
        }
    }

    /// Negotiate from the request's `Accept`: protobuf when upstream's
    /// ranking puts a protobuf range first ([`accept::negotiate`]), JSON
    /// otherwise and when `Accept` is absent.
    ///
    /// # Errors
    /// [`ApiError::NotAcceptable`] (HTTP 406) when `Accept` is present and
    /// names NO type this server can produce. Measured 2026-08-28:
    /// `Accept: text/html` returned **200 with a JSON body** — the server
    /// ignored the header entirely and sent something the client had
    /// explicitly said it could not read.
    fn from_headers(headers: &HeaderMap) -> Result<Self, ApiError> {
        let accept = headers
            .get(ACCEPT)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        // An absent or empty Accept means "anything" — default to JSON, never
        // 406. Only an Accept that is PRESENT and names nothing servable is a
        // failed negotiation.
        let negotiated = accept::negotiate(accept);
        if !accept.trim().is_empty() && negotiated.is_none() {
            return Err(ApiError::NotAcceptable(
                [
                    "only the following media types are acceptable: application/json, \
                     application/yaml, ",
                    CONTENT_TYPE_PROTOBUF,
                    "; got ",
                    accept,
                ]
                .concat(),
            ));
        }
        // Table is checked BEFORE protobuf because kubectl sends both in one
        // Accept header (`...;as=Table;...,application/json`) and the Table
        // range is the specific request; falling through to protobuf/JSON
        // would silently ignore it.
        if crate::table::accept_wants_table(accept) {
            // `includeObject` is a query parameter, not part of Accept. The
            // upstream default (Metadata) is what kubectl and k9s rely on.
            Ok(ResponseCodec::Table(crate::table::IncludeObject::default()))
        } else if crate::table::accept_wants_partial_metadata(accept) {
            // BEFORE protobuf, for the same reason Table is: the metadata
            // client sends ONE Accept naming both
            // (`application/vnd.kubernetes.protobuf;as=PartialObjectMetadataList;…,application/json`),
            // and the `as=` range is the specific request. Falling through to
            // protobuf answered with a protobuf-encoded FULL list, which is
            // where `invalid character 'k'` came from — the JSON decoder
            // meeting the `k8s\0` protobuf magic.
            //
            // Served as JSON deliberately: the same Accept lists
            // `application/json`, and client-go selects its decoder from the
            // response Content-Type, so this is honest negotiation rather
            // than ignoring the preference.
            Ok(ResponseCodec::PartialMetadata)
        } else if negotiated == Some(Served::Protobuf) {
            Ok(ResponseCodec::Protobuf(JsonFallback::from_accept(accept)))
        } else {
            Ok(ResponseCodec::Json)
        }
    }
}

/// Whether a protobuf-preferring `Accept` also takes JSON.
///
/// Every client-go protobuf client sends
/// `application/vnd.kubernetes.protobuf,application/json` and picks its
/// decoder from the RESPONSE `Content-Type`, so for it a JSON answer is a
/// correct answer. That is what lets a kind with no vendored message (a
/// custom resource, `batch/v1`, …) and an object whose protobuf would lose
/// data both be served exactly, instead of a 400 or a silently smaller body.
///
/// Any range that takes JSON admits it, `q=0` included: upstream's
/// negotiator uses `q` only to rank, so it answers a kind with no protobuf
/// form in JSON even when JSON's range says `q=0` ([`accept`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JsonFallback {
    /// `Accept` also names `application/json`, `application/*` or `*/*`.
    Admitted,
    /// `Accept` names protobuf and nothing JSON satisfies.
    Refused,
}

impl JsonFallback {
    fn from_accept(accept: &str) -> Self {
        if accept::admits(accept, Served::Json) {
            Self::Admitted
        } else {
            Self::Refused
        }
    }
}

/// The GVK a handler speaks, as the K8s wire `(apiVersion, kind)` —
/// the key the protobuf codec uses to select the per-kind descriptor.
fn handler_gvk(h: &Arc<dyn ResourceHandler>) -> Gvk {
    Gvk::new(h.api_version(), h.kind())
}

/// Decode a write request body that is not stored as the object (a
/// `/status` or `/scale` PUT, a `TokenRequest`). See [`decode_body`]; what a
/// protobuf transcode could not carry is answered with warnings only where
/// the body IS the object ([`decode_object_body`]).
fn decode_write_body(headers: &HeaderMap, raw: &[u8]) -> Result<serde_json::Value, ApiError> {
    decode_body(headers, raw).map(|decoded| decoded.value)
}

/// Decode a protobuf request body through the descriptor-driven transcoder.
/// A kind with no vendored message is a 415, as a custom resource's
/// protobuf body is upstream.
pub(crate) fn decode_protobuf_body(raw: &[u8]) -> Result<Decoded, ApiError> {
    proto_transcode::decode(raw).map_err(proto_transcode::TranscodeError::into_request_error)
}

/// Decode a write request body into the `serde_json::Value` the handler
/// pipeline expects, dispatching on `Content-Type`:
///
///   * `application/json` (or absent → JSON) → `serde_json::from_slice`.
///   * `application/vnd.kubernetes.protobuf` → [`decode_protobuf_body`]
///     (magic + `runtime.Unknown` + the kind's message, transcoded to the
///     JSON upstream serves).
///   * anything else → a typed [`ApiError::UnsupportedMediaType`] (HTTP
///     415, proper K8s `Status` body) — NOT axum's plain-text rejection.
fn decode_body(headers: &HeaderMap, raw: &[u8]) -> Result<Decoded, ApiError> {
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let media = content_type.split(';').next().unwrap_or("").trim();
    if media.is_empty() || media.eq_ignore_ascii_case("application/json") {
        serde_json::from_slice(raw)
            .map(|value| Decoded {
                value,
                losses: Losses::default(),
            })
            .map_err(|e| ApiError::BadRequest(format!("invalid JSON request body: {e}")))
    } else if is_protobuf_content_type(content_type) {
        decode_protobuf_body(raw)
    } else {
        Err(ApiError::UnsupportedMediaType(format!(
            "the body of the request was in an unsupported format - \
             accepted media types are application/json, \
             {CONTENT_TYPE_PROTOBUF}; got {media:?}"
        )))
    }
}

/// Decode the body of a write that IS the stored object — a POST (create)
/// or a PUT on the main object (replace) — and normalize it at the border
/// (see [`crate::object_body`]). A mis-shaped `metadata` is upstream's 400.
///
/// Only these two verbs come through here. A PATCH body goes through
/// [`decode_patch`] and is never normalized: in a merge patch `null` means
/// "delete this field" (plan edge 9). A `/status` or `/scale` PUT body is not
/// the stored object either (only its status, or its replica count, is taken),
/// so it stays on [`decode_write_body`].
fn decode_object_body(
    h: &Arc<dyn ResourceHandler>,
    headers: &HeaderMap,
    raw: &[u8],
    border: &mut Border<'_>,
) -> Result<ObjectBody, ApiError> {
    let normalize = |body| {
        ObjectBody::normalize(h.group(), h.kind(), body)
            .map_err(|e| e.request_error(h.version(), h.kind()))
    };
    let Decoded { value, losses } = decode_body(headers, raw)?;
    // A protobuf body can carry what the transcode cannot keep (a field
    // number newer than the vendored descriptors): stored without it, and
    // the client is told, as a dropped JSON field is told under `Warn`.
    for loss in losses.iter() {
        border.warnings.add(&loss);
    }
    // A mis-shaped body is refused before its fields are judged: upstream's
    // decoder reports a type error instead of any strict error it collected.
    let mut body = normalize(value)?.into_value();
    border.check_object(h, headers, raw, &mut body)?;
    // Dropping a field leaves a normalized object normalized; this only
    // re-seals it as the `ObjectBody` the pipeline takes.
    let body = normalize(body)?;
    border.typed_decode(h, body.as_value())?;
    Ok(body)
}

/// A write's border, for the checks that answer to the client's
/// `?fieldValidation=` (T4.6): the directive, the warnings the response
/// carries, and the rollout ledger the typed decode counts into.
struct Border<'a> {
    directive: Directive,
    warnings: Warnings,
    ledger: &'a engenho_substrate::WouldRejectLedger,
}

impl<'a> Border<'a> {
    fn new(directive: Directive, state: &'a RouterState) -> Self {
        Self {
            directive,
            warnings: Warnings::default(),
            ledger: &state.would_reject,
        }
    }

    /// Judge a body that IS an object (POST, PUT, apply) and drop its
    /// unknown fields. Only JSON bytes are scanned: a protobuf body cannot
    /// name a field its message lacks, nor repeat one.
    fn check_object(
        &mut self,
        h: &Arc<dyn ResourceHandler>,
        headers: &HeaderMap,
        raw: &[u8],
        body: &mut serde_json::Value,
    ) -> Result<(), ApiError> {
        let api_version = h.api_version();
        let kind = KindRef {
            group: h.group(),
            version: h.version(),
            kind: h.kind(),
            api_version: &api_version,
        };
        let json = json_bytes(headers, raw);
        let Some(schema) = h.openapi_v3_schema() else {
            return crate::field_validation::check_object(
                self.directive,
                kind,
                json,
                body,
                &mut self.warnings,
            );
        };
        crate::field_validation::check_custom(
            self.directive,
            kind,
            schema,
            media_type(headers) == Some(PatchType::Apply),
            json,
            body,
            &mut self.warnings,
        )
    }

    /// An apply configuration that is YAML and no JSON, as JSON; a key it says
    /// twice is refused or told, as the client asked.
    fn from_yaml(&mut self, headers: &HeaderMap, raw: &[u8]) -> Result<Option<Vec<u8>>, ApiError> {
        if media_type(headers) != Some(PatchType::Apply)
            || serde_json::from_slice::<serde::de::IgnoredAny>(raw).is_ok()
        {
            return Ok(None);
        }
        let (value, repeated) = crate::yaml::read(raw)
            .map_err(|e| ApiError::BadRequest(format!("error decoding YAML: {e}")))?;
        match self.directive.mode() {
            FieldValidation::Strict if !repeated.is_empty() => {
                let said: Vec<String> = repeated.iter().map(ToString::to_string).collect();
                return Err(ApiError::BadRequest(format!(
                    "error decoding YAML: {}",
                    said.join(", ")
                )));
            }
            FieldValidation::Ignore => {}
            FieldValidation::Warn | FieldValidation::Strict => {
                for key in &repeated {
                    self.warnings.add(key);
                }
            }
        }
        Ok(Some(value.to_string().into_bytes()))
    }

    /// Decode an object body into its row's generated struct, through the
    /// shadow gate: counted, never refused while the gate is Shadow.
    fn typed_decode(
        &self,
        h: &Arc<dyn ResourceHandler>,
        body: &serde_json::Value,
    ) -> Result<(), ApiError> {
        crate::typed_decode::judge(h.group(), h.version(), h.kind(), body, self.ledger)
    }

    /// The response for `result`, carrying the warnings.
    fn answer(self, result: Result<Response, ApiError>) -> Response {
        self.warnings.attach(result)
    }
}

/// The patch algorithm the request's media type names.
fn media_type(headers: &HeaderMap) -> Option<PatchType> {
    let media = headers.get(CONTENT_TYPE)?.to_str().ok()?;
    PatchType::from_content_type(media.split(';').next()?.trim())
}

/// The request's bytes when they are JSON; `None` for a protobuf body.
fn json_bytes<'r>(headers: &HeaderMap, raw: &'r [u8]) -> Option<&'r [u8]> {
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    (!is_protobuf_content_type(content_type)).then_some(raw)
}

/// Decode a PATCH request body AND resolve the typed patch algorithm from the
/// `Content-Type`. The media type is the load-bearing signal: it tells the
/// store which of the four algorithms (merge / strategic / json-patch / apply)
/// to run. The previous `decode_patch_body` discarded it, funnelling all four
/// content-types into one untyped `Value` so every patch ran as RFC7396 merge
/// — the first erasure point this fixes.
///
/// Three of the four K8s patch content-types are JSON; an apply configuration
/// is YAML.
/// A missing/empty Content-Type defaults to `Strategic` (kube-apiserver's
/// default patch type). `application/apply-patch+yaml` resolves to
/// [`PatchType::Apply`] (typed-deferred server-side apply — the store returns
/// a typed 415, never a silent strategic/merge fallback). A protobuf
/// full-object replace decodes via the codec (typed as `Merge`, the
/// replace-shaped algorithm). An unrecognized media type is a typed 415.
fn decode_patch(
    headers: &HeaderMap,
    raw: &[u8],
    gvk: &Gvk,
) -> Result<(serde_json::Value, PatchType), ApiError> {
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let media = content_type.split(';').next().unwrap_or("").trim();

    // Plain `application/json` is a full-object replace shape — treat it as a
    // merge patch (RFC7396-merge of a full object is an idempotent replace).
    if media.eq_ignore_ascii_case("application/json") {
        let v = serde_json::from_slice(raw)
            .map_err(|e| ApiError::BadRequest(format!("invalid JSON patch body: {e}")))?;
        return Ok((v, PatchType::Merge));
    }

    if is_protobuf_content_type(content_type) {
        // A protobuf full-object replace (rare): decode via the transcoder,
        // typed as a merge (full-object replace). A patch has no warnings
        // channel here, so a loss (a wire field newer than the descriptors)
        // is dropped exactly as an upstream v1.34 apiserver drops it.
        let _ = gvk;
        let v = decode_protobuf_body(raw)?.value;
        return Ok((v, PatchType::Merge));
    }

    // The four K8s patch content-types (+ the empty default) resolve through
    // the typed inverse of `Patch::content_type`. An unknown media type → 415.
    let Some(patch_type) = PatchType::from_content_type(media) else {
        return Err(ApiError::UnsupportedMediaType(format!(
            "the body of the patch request was in an unsupported format; got {media:?}"
        )));
    };
    let v = serde_json::from_slice(raw)
        .map_err(|e| ApiError::BadRequest(format!("invalid patch body: {e}")))?;
    Ok((v, patch_type))
}

/// Render a handler-returned `serde_json::Value` as the negotiated
/// response codec, with the given HTTP status. JSON → `axum::Json`;
/// protobuf → the typed `engenho-kube-proto` encoder (magic +
/// `runtime.Unknown` + per-kind `DynamicMessage`) with
/// `Content-Type: application/vnd.kubernetes.protobuf`.
/// Render a LIST envelope through the negotiated codec.
///
/// Split from [`render_object`] only because a list's Table conversion carries
/// the LIST's metadata (resourceVersion, continue) rather than an object's —
/// a paging client that lost the continue token would silently stop at the
/// first page.
fn render_list(
    codec: ResponseCodec,
    gvk: &Gvk,
    printer: &crate::printer::Printer,
    value: serde_json::Value,
) -> Result<Response, ApiError> {
    // ── ★ A LIST IS ENCODED AS `<Kind>List`, NOT AS `<Kind>` ──────────────
    // The protobuf codec derives its descriptor from this GVK. Passing the
    // ITEM's kind made it deserialize a `SecretList` body against the
    // `Secret` descriptor, and because the codec is deliberately lenient
    // (`deny_unknown_fields(false)`, so a newer apiserver field never breaks
    // an older client) every field of the list — `items` included — was
    // silently DROPPED. The result was a well-formed 200 with the right
    // Content-Type and an essentially empty body.
    //
    // Measured on ryn 2026-09-17, the same LIST two ways: JSON 1196 bytes,
    // protobuf 30. Nothing errored. `helm list` came back empty and
    // `helm upgrade` said "has no deployed releases" for a release it had
    // just written correctly — Helm's Go client negotiates protobuf, so it
    // read zero items and reported that as fact.
    //
    // JSON was unaffected because it renders the value as-is; only the
    // typed codec needs the descriptor, which is why every kubectl check
    // passed while every Go-client tool saw an empty cluster.
    let list_gvk = Gvk {
        api_version: gvk.api_version.clone(),
        kind: {
            let mut k = gvk.kind.clone();
            k.push_str("List");
            k
        },
    };
    render_object(codec, &list_gvk, printer, StatusCode::OK, value)
}

fn render_object(
    codec: ResponseCodec,
    gvk: &Gvk,
    printer: &crate::printer::Printer,
    status: StatusCode,
    value: serde_json::Value,
) -> Result<Response, ApiError> {
    match codec {
        ResponseCodec::Json => Ok((status, Json(value)).into_response()),
        ResponseCodec::Table(include) => {
            let table =
                crate::table::to_table(&value, include, printer, chrono::Utc::now().timestamp());
            Ok((status, Json(table)).into_response())
        }
        ResponseCodec::PartialMetadata => {
            let projected = crate::table::to_partial_object_metadata(&value);
            Ok((status, Json(projected)).into_response())
        }
        // The transcoder derives the kind's message from `gvk` (the
        // handler's GVK), so the response wraps correctly even if the stored
        // object omitted TypeMeta. JSON answers whenever protobuf would not
        // be exact and the client takes JSON: a kind with no vendored
        // message, a stored value with no protobuf form, or a known loss.
        ResponseCodec::Protobuf(fallback) => match (proto_transcode::encode(gvk, &value), fallback)
        {
            (Ok(encoded), JsonFallback::Admitted) if encoded.losses.is_empty() => {
                Ok(protobuf_response(status, encoded.bytes))
            }
            (Ok(encoded), JsonFallback::Admitted) => {
                tracing::debug!(
                    kind = %gvk.kind,
                    losses = ?encoded.losses,
                    "protobuf would not be exact; answering JSON"
                );
                Ok((status, Json(value)).into_response())
            }
            (Err(error), JsonFallback::Admitted) => {
                tracing::debug!(kind = %gvk.kind, %error, "no protobuf form; answering JSON");
                Ok((status, Json(value)).into_response())
            }
            // The client reads nothing else: the closest protobuf there is,
            // with what it lost named in warnings.
            (Ok(encoded), JsonFallback::Refused) => {
                let mut warnings = Warnings::default();
                for loss in encoded.losses.iter() {
                    warnings.add(&loss);
                }
                Ok(warnings.attach(Ok(protobuf_response(status, encoded.bytes))))
            }
            (Err(error), JsonFallback::Refused) => Err(error.into_response_error()),
        },
    }
}

fn protobuf_response(status: StatusCode, bytes: Bytes) -> Response {
    (status, [(CONTENT_TYPE, CONTENT_TYPE_PROTOBUF)], bytes).into_response()
}

// ── shared per-verb bodies (core + grouped wrappers reuse these) ───────
//
// The five helpers below are the ONE implementation of each verb. The
// core routes and the grouped routes are thin wrappers that resolve a
// handler (by core-plural vs full triple) and delegate here — no
// duplicated CRUD/watch logic between the two route families.

/// Both images of a change, in the version `h` serves.
async fn both_shown(h: &Arc<dyn ResourceHandler>, change: &Change) -> Result<Change, ApiError> {
    let mut shown = change.clone();
    shown.value = h.shown(shown.value).await?;
    if let Some(prior) = shown.prior.take() {
        shown.prior = Some(h.shown(prior).await?);
    }
    Ok(shown)
}

async fn do_get(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    p: &ListWatchParams,
    newest: NewestReads,
    codec: ResponseCodec,
) -> Result<Response, ApiError> {
    let age = answer_age::stand(h, p, newest).await?;
    let v = h.get(ns, name).await?;
    let shown = render_object(codec, &handler_gvk(h), &h.printer(), StatusCode::OK, v)?;
    Ok(answer_age::say(age, shown))
}

async fn do_create(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    headers: &HeaderMap,
    raw: &[u8],
    user_info: &UserInfo,
    dry_run: DryRun,
    border: &mut Border<'_>,
) -> Result<Response, ApiError> {
    let codec = ResponseCodec::from_headers(headers)?;
    // An answer to a question is no object of a collection: it has no
    // metadata to show and no row in a table.
    if h.is_question()
        && matches!(
            codec,
            ResponseCodec::Table(_) | ResponseCodec::PartialMetadata
        )
    {
        return Err(ApiError::NotAcceptable(format!(
            "{} is answered as itself only",
            h.kind()
        )));
    }
    let body = decode_object_body(h, headers, raw, border)?;
    let v = h.create(ns, body, user_info, dry_run).await?;
    render_object(codec, &handler_gvk(h), &h.printer(), StatusCode::CREATED, v)
}

#[allow(clippy::too_many_arguments)] // the request, its target, and its border
async fn do_replace(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    headers: &HeaderMap,
    raw: &[u8],
    user_info: &UserInfo,
    dry_run: DryRun,
    border: &mut Border<'_>,
) -> Result<Response, ApiError> {
    let body = decode_object_body(h, headers, raw, border)?;
    let v = h.replace(ns, name, body, user_info, dry_run).await?;
    let codec = ResponseCodec::from_headers(headers)?;
    render_object(codec, &handler_gvk(h), &h.printer(), StatusCode::OK, v)
}

#[allow(clippy::too_many_arguments)] // the request, its target, and its border
async fn do_patch(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    headers: &HeaderMap,
    raw: &[u8],
    apply_params: &crate::params::ApplyParams,
    user_info: &UserInfo,
    border: &mut Border<'_>,
) -> Result<Response, ApiError> {
    let gvk = handler_gvk(h);
    // Resolve the typed patch algorithm from the Content-Type FIRST — the
    // media type is the load-bearing signal the store dispatches on. Erasing
    // it here (the old `decode_patch_body` did) made every patch a merge.
    let from_yaml = border.from_yaml(headers, raw)?;
    let raw = from_yaml.as_deref().unwrap_or(raw);
    let (mut patch, patch_type) = decode_patch(headers, raw, &gvk)?;
    // Server-side apply (Content-Type application/apply-patch+yaml) → validate
    // the `?fieldManager=`/`?force=` query into typed ApplyOptions. A missing
    // fieldManager is a typed 400 here (matching upstream), before the body is
    // judged: upstream validates the options first. For EVERY other
    // patch algorithm `apply_opts` is None — the non-SSA path is UNCHANGED.
    let apply_opts = if patch_type == engenho_types::patch::PatchType::Apply {
        Some(crate::params::ApplyOptions::from_params(apply_params)?)
    } else {
        None
    };
    // FIELD VALIDATION (T4.6). An apply configuration IS an object: judged
    // whole here, its unknown fields dropped before the merge can record an
    // owner for them. Any other patch is not the object: its own bytes are
    // scanned here, and the object it would store is judged in the pipeline.
    let json = json_bytes(headers, raw);
    let mut fields = match (patch_type, json) {
        (PatchType::Apply, _) => {
            border.check_object(h, headers, raw, &mut patch)?;
            border.typed_decode(h, &patch)?;
            PatchFields::unasked()
        }
        (PatchType::Json, Some(raw)) => PatchFields::scan(border.directive, raw, PatchBytes::Json)?,
        (PatchType::Merge | PatchType::Strategic, Some(raw)) => {
            PatchFields::scan(border.directive, raw, PatchBytes::Merge)?
        }
        (_, None) => PatchFields::scan(border.directive, raw, PatchBytes::Opaque)?,
    };
    let v = h
        .patch(
            ns,
            name,
            patch,
            patch_type,
            apply_opts,
            user_info,
            DryRun::parse(apply_params.dry_run.as_deref())?,
            &mut fields,
        )
        .await;
    for warning in fields.warnings().texts() {
        border.warnings.add(warning);
    }
    let v = v?;
    // An apply that CREATES the object returns 201; an apply/patch that
    // updates returns 200. The store reports Created vs Patched; the handler
    // surfaces the status via the response — here we keep 200 for parity with
    // the existing patch path (kubectl apply --server-side accepts both, and
    // the read-back object carries the committed state either way).
    let codec = ResponseCodec::from_headers(headers)?;
    render_object(codec, &gvk, &h.printer(), StatusCode::OK, v)
}

async fn do_delete(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    headers: &HeaderMap,
    how: &crate::removal::Removal,
    user_info: &UserInfo,
    dry_run: DryRun,
) -> Result<Response, ApiError> {
    // The K8s DELETE wire returns a NON-empty typed body (the deleted
    // object, or a `metav1.Status{status:"Success"}` when it cannot be
    // shown). An empty 200 crashes kubectl's `json.Unmarshal([]byte{})`
    // ("unexpected end of JSON input"). This is the SAME content-negotiated
    // emission chokepoint create/get use — zero new serialization code.
    let obj = h
        .delete_with_precondition(ns, name, how, user_info, dry_run)
        .await?;
    let codec = ResponseCodec::from_headers(headers)?;
    // PROTOBUF CAVEAT: the deleted-object branch encodes cleanly (its GVK
    // — Deployment, ConfigMap, … — is in the proto pool). The Status-Success
    // fallback only arises when no object existed; `Status` lives in
    // meta/v1, NOT the core/v1 package the kube-proto map reaches, so
    // encoding it as protobuf would hit `TranscodeError::Uncataloged`.
    // Render that one value as JSON regardless of Accept. This is invisible
    // to conformance: the conformance DELETE always targets an existing
    // object (object path → protobuf works).
    if is_status_value(&obj) {
        return render_object(
            ResponseCodec::Json,
            &handler_gvk(h),
            &h.printer(),
            StatusCode::OK,
            obj,
        );
    }
    render_object(codec, &handler_gvk(h), &h.printer(), StatusCode::OK, obj)
}

/// `true` iff `v` is a `kind: "Status"` envelope — the meta/v1 Status that
/// the DELETE no-object fallback returns. Used by [`do_delete`] to force
/// JSON for that one value (its protobuf descriptor is not reachable
/// through the kube-proto core/v1 package map).
fn is_status_value(v: &serde_json::Value) -> bool {
    v.get("kind").and_then(serde_json::Value::as_str) == Some("Status")
}

/// DELETE on a collection path (no object name) — deletecollection. The K8s
/// wire returns the `<Kind>List` of the objects selected for deletion (their
/// pre-delete images) with HTTP 200. Selectors (`?labelSelector=` /
/// `?fieldSelector=`) narrow the collection just as they do for LIST. The
/// list body is rendered JSON — the same shape [`do_list_or_watch`] emits.
async fn do_delete_collection(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    p: &ListWatchParams,
    how: &crate::removal::Removal,
    user_info: &UserInfo,
    dry_run: DryRun,
) -> Result<Response, ApiError> {
    let sel = p.selectors_with(h.selectable_fields())?;
    let list = h
        .delete_collection(ns, &sel, how, user_info, dry_run)
        .await?;
    Ok(Json(list).into_response())
}

/// The shared LIST/WATCH body for both the core + grouped cases.
///
///   * `watch == false` → the atomic-rv LIST envelope (selectors
///     applied apiserver-side; rv = `current_revision`).
///   * `watch == true`  → the streaming chunked NDJSON WATCH (the K8s
///     list-then-watch contract).
///
/// `watch` is [`crate::coords::RequestInfo::is_watch`] — the verb authz
/// judged — never a second read of the query.
async fn do_list_or_watch(
    h: Arc<dyn ResourceHandler>,
    namespace: Option<String>,
    watch: bool,
    p: ListWatchParams,
    newest: NewestReads,
    codec: ResponseCodec,
) -> Result<Response, ApiError> {
    let sel = p.selectors_with(h.selectable_fields())?;
    if watch {
        if p.asks_for_the_newest() && newest == NewestReads::Majority {
            h.read_the_newest().await?;
        }
        watch_response(h, namespace, p, sel, codec).await
    } else {
        p.validate_list()?;
        // Paged path when `limit` or `continue` is present; otherwise the
        // unbounded atomic-rv LIST envelope (back-compat: no continue /
        // remainingItemCount fields emitted).
        let limit = p.limit()?;
        let continue_token = p.continue_token()?;
        // A continued page reads the snapshot its token carries, which the
        // first page already brought this member to.
        let age = answer_age::stand(&h, &p, newest).await?;
        let shown = if limit > 0 || continue_token.is_some() {
            let (items, rv, cont, remaining) = h
                .list_page(namespace.as_deref(), &sel, limit, continue_token)
                .await?;
            render_list(
                codec,
                &handler_gvk(&h),
                &h.printer(),
                h.list_response(items, rv, cont, remaining),
            )
        } else {
            let (items, rv) = h.list_at(namespace.as_deref(), &sel).await?;
            render_list(
                codec,
                &handler_gvk(&h),
                &h.printer(),
                h.list_response(items, rv, None, None),
            )
        }?;
        Ok(answer_age::say(age, shown))
    }
}

/// Per-stream state for the watch `unfold` — owns everything the
/// streaming closure needs to filter + encode each `ChangeSignal`.
struct WatchStreamState {
    stream: WatchStream,
    handler: Arc<dyn ResourceHandler>,
    namespace: Option<String>,
    selectors: Selectors,
    /// What the client has been sent, whether it asked for bookmarks, and
    /// where the store stream opened: decides whether the watch ends or
    /// resumes when the store stops serving it ([`crate::watch_end`]).
    progress: WatchProgress,
    /// Server-side deadline from `?timeoutSeconds=N`. `None` = stream
    /// until the client goes away.
    ///
    /// K8s closes a watch CLEANLY at this point so the client re-LISTs and
    /// re-WATCHes. Without it the field was parsed and honoured by nobody,
    /// so a long-running client fell back on its own read timeout: measured
    /// against a live engenho on 2026-09-06, pangea-operator logged ~28
    /// `hyper::Error(Body, Kind(TimedOut))` per hour across all 12 of its
    /// controllers, each followed by a re-LIST. Reconciliation still
    /// happened, so the failure was invisible except as log noise.
    deadline: Option<tokio::time::Instant>,
    /// What every line carries.
    shape: WatchShape,
    /// The last line has been sent.
    over: bool,
}

/// Build the streaming chunked-transfer WATCH response.
///
/// The K8s wire shape is newline-delimited JSON `WatchEvent` lines
/// (NOT a JSON array). HTTP status is 200 the moment the response
/// starts; per-event/terminal status (incl. 410) is carried IN-BAND as
/// Status objects, matching kube-apiserver's long-poll watch behavior.
///
/// GVK-agnostic: the `gvk_ns_matches` filter keys on the handler's full
/// `(group, version, kind)` + requested namespace, so non-core kinds get
/// the same WATCH machinery as core ones with zero duplication.
async fn watch_response(
    h: Arc<dyn ResourceHandler>,
    namespace: Option<String>,
    p: ListWatchParams,
    sel: Selectors,
    codec: ResponseCodec,
) -> Result<Response, ApiError> {
    // A metadata-only client sends ONE Accept for its LIST and its WATCH, so
    // a stream that ignores the `as=` parameter hands a full object to a
    // decoder registered only for PartialObjectMetadata. That does not fail
    // as a bad object: client-go reports `no kind "ConfigMap" is registered
    // for version "v1" in scheme`, drops the watch and re-LISTs forever.
    // Measured on rio 2026-09-15 — Flux's controllers logged it every ~25s
    // while their LIST (already projected) succeeded.
    let shown_as = match codec {
        ResponseCodec::PartialMetadata => ShownAs::Metadata,
        ResponseCodec::Table(include) => ShownAs::Table {
            include,
            printer: h.printer(),
        },
        ResponseCodec::Json | ResponseCodec::Protobuf(_) => ShownAs::Whole,
    };
    let mut shape = WatchShape::new(h.api_version(), h.kind(), shown_as);
    let requested: ResumePoint = p.resume_point()?;
    let initial = p.watch_initial_events()?;
    let mut from = requested;
    if let ResumePoint::At(floor) = requested {
        // A client that comes from another member may be a moment ahead of
        // this one. Whether it is still ahead after the wait is judged below.
        let _ = crate::list_floor::await_revision(
            h.as_ref(),
            floor,
            crate::list_floor::WAIT_FOR_REVISION,
        )
        .await;
    }

    // ── initial state as events (streaming lists, K8s 1.27 ──
    // ── `sendInitialEvents`, and the legacy watch it defaults to) ──
    //
    // The client asked for the current state to arrive AS watch events
    // instead of issuing a separate LIST, or sent a legacy watch from ""/"0"
    // that kube-apiserver defaults to the same (params::InitialEvents).
    // Snapshot first, then open the stream AT that snapshot's revision —
    // opening the stream first would leave a window in which a change lands
    // after the stream registers but before the snapshot is taken, and the
    // client would see it twice; the reverse order can only ever REPLAY,
    // never drop.
    let mut prelude: Vec<Bytes> = Vec::new();
    if let InitialEvents::Snapshot { end_bookmark } = initial {
        let (items, rv) = h.list_at(namespace.as_deref(), &sel).await?;
        // The snapshot answers "state not older than resourceVersion". A
        // resourceVersion the snapshot has not reached would get older state
        // than the client demanded, so the watch is refused in-band instead,
        // checked against the snapshot's own revision.
        if let Some(refusal) = WatchRefusal::ahead_of(requested, rv) {
            return refused_watch_response(&refusal);
        }
        prelude.reserve(items.len() + 1);
        for item in &items {
            prelude.push(shape.event(WatchEventKind::Added, item));
        }
        // The terminator, for a client that asked for bookmarks. Without
        // this annotation a kube-rs `watcher` / client-go reflector stays in
        // its initializing state forever even though every object above was
        // delivered. A client that did not ask gets none, as upstream.
        if end_bookmark {
            prelude.push(shape.bookmark(rv, true));
        }
        from = ResumePoint::At(rv);
    }

    // A resume point the store cannot serve (ahead of it, or compacted) is
    // refused in-band: HTTP 200 and one ERROR 410 line, never an HTTP
    // status, which kube-rs would retry at the same revision forever
    // (crate::watch_start). Once there is a stream, every end is in-band
    // too (crate::watch_end).
    let stream = match h
        .watch_stream(namespace.as_deref(), from, p.allow_watch_bookmarks)
        .await?
    {
        WatchStart::Streaming(stream) => stream,
        WatchStart::Refused(refusal) => return refused_watch_response(&refusal),
    };

    // Nothing has been read from the stream yet, so its `last_seen` is the
    // revision it opened at: `from`, or the store's revision for a watch
    // "from now".
    let progress = WatchProgress::new(stream.last_seen(), p.allow_watch_bookmarks);
    let init = WatchStreamState {
        stream,
        handler: h,
        namespace,
        selectors: sel,
        progress,
        deadline: p.timeout()?.map(|d| tokio::time::Instant::now() + d),
        shape,
        over: false,
    };

    let live = futures::stream::unfold(init, |mut st| async move {
        loop {
            if st.over {
                return None;
            }
            // Honour `?timeoutSeconds=N`: at the deadline the server ENDS the
            // stream cleanly (`None`), which is a normal close on the wire, not
            // an error. The client re-LISTs and re-WATCHes — the K8s contract.
            // Racing here rather than wrapping the whole stream keeps the
            // in-band 410 paths below reachable right up to the deadline.
            let next = match st.deadline {
                Some(at) => match tokio::time::timeout_at(at, st.stream.next_change()).await {
                    Ok(item) => item,
                    Err(_) => return None,
                },
                None => st.stream.next_change().await,
            };
            if st.handler.is_retired() {
                return None;
            }
            match next {
                Some(Ok(ChangeSignal::Change(change))) => {
                    // Filter to this handler's GVK + requested namespace,
                    // then by selectors. A change to another kind / ns
                    // advances the shared revision but is dropped here; one
                    // that takes an object out of the selector's view is
                    // told as DELETED, one that brings it in as ADDED.
                    if !gvk_ns_matches(
                        &change.key,
                        st.handler.kept_group(),
                        st.handler.kept_version(),
                        st.handler.kind(),
                        st.namespace.as_deref(),
                    ) {
                        continue;
                    }
                    let change = if st.handler.converts() {
                        match both_shown(&st.handler, &change).await {
                            Ok(shown) => Arc::new(shown),
                            Err(err) => {
                                st.over = true;
                                return Some((Ok(error_line(&err.to_status_object())), st));
                            }
                        }
                    } else {
                        change
                    };
                    let Some(ev) = project(&change, |object| st.selectors.matches(object)) else {
                        continue;
                    };
                    let line = st.shape.event(ev.kind, &ev.object);
                    st.progress.delivered(Revision(ev.resource_version));
                    return Some((Ok::<Bytes, Infallible>(line), st));
                }
                Some(Ok(ChangeSignal::Bookmark(rev))) => {
                    if st.progress.forwards_bookmark(rev) {
                        let line = st.shape.bookmark(rev, false);
                        st.progress.delivered(rev);
                        return Some((Ok(line), st));
                    }
                    // Bookmarks not requested, or one at the watch's start
                    // that moves the client nowhere → drop + keep streaming.
                    continue;
                }
                Some(Err(gone)) => {
                    // The store stopped serving this watch. What happens
                    // depends on why, and on what the client has been sent
                    // (crate::watch_end): a 410 for a compaction, a bookmark
                    // and a clean close for an overflow the client can resume
                    // past, a resume of the store watch for an overflow of
                    // filtered history nothing can tell the client about,
                    // and a 429 for an overflow with nothing to move past.
                    //
                    // The old WatchStream surfaces its terminal Err once and
                    // then None, so a line returned here is the last one, and
                    // with no line the body ends now.
                    let end = match st.progress.after(&gone) {
                        AfterGone::End(end) => end,
                        AfterGone::Resume(resume) => {
                            let reopened = st
                                .handler
                                .watch_stream(
                                    st.namespace.as_deref(),
                                    ResumePoint::At(resume.at()),
                                    st.progress.bookmarks(),
                                )
                                .await;
                            match reopened {
                                Ok(WatchStart::Streaming(stream)) => {
                                    st.stream = stream;
                                    st.progress.resumed(&resume);
                                    // A chain of resumes over filtered
                                    // history sends nothing and may never
                                    // wait on the store; give the worker
                                    // back between links.
                                    tokio::task::yield_now().await;
                                    continue;
                                }
                                // The store compacted past the resume
                                // point: the 410 a re-watch would get.
                                Ok(WatchStart::Refused(refusal)) => {
                                    return Some((Ok(refusal.status_line()), st));
                                }
                                // The store could not open a watch at all.
                                // Said in-band, as the error it is.
                                Err(err) => {
                                    return Some((Ok(error_line(&err.to_status_object())), st));
                                }
                            }
                        }
                    };
                    let line = end.final_line_with(|at| st.shape.bookmark(at, false))?;
                    return Some((Ok(line), st));
                }
                None => return None, // store dropped / clean close → end.
            }
        }
    });

    // The initial-events replay, then the live stream. `prelude` is empty
    // unless the watch sends its initial state (params::InitialEvents).
    let body = Body::from_stream(futures::StreamExt::chain(
        futures::stream::iter(prelude.into_iter().map(Ok::<Bytes, Infallible>)),
        live,
    ));
    watch_ok_response(body)
}

/// The whole response to a watch that cannot start at its resume point: the
/// refusal's single in-band `ERROR` 410 line, then the end of the body.
fn refused_watch_response(refusal: &WatchRefusal) -> Result<Response, ApiError> {
    let line: Result<Bytes, Infallible> = Ok(refusal.status_line());
    watch_ok_response(Body::from_stream(futures::stream::iter([line])))
}

/// Every watch response is HTTP 200 the instant it starts; how it ends is
/// carried in-band.
///
/// The body is a stream with no Content-Length, so hyper frames it as
/// HTTP/1.1 chunked transfer-encoding automatically — we MUST NOT set
/// `Transfer-Encoding: chunked` by hand (a manual header double-frames the
/// body and the client never sees a complete chunk).
fn watch_ok_response(body: Body) -> Result<Response, ApiError> {
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/json")
        .body(body)
        .map_err(|e| ApiError::Internal(format!("failed to build watch response: {e}")))
}

// ── scope-agnostic verb handlers (ONE per verb; both URL families) ─────
//
// Each handler takes the [`ResourceCoords`] extractor (the request-info
// layer's ONE classification, the value authz judged) + does exactly:
// resolve the handler via the SINGLE resolver
// `state.lookup(coords.group_key(), coords.version_key(), &coords.plural)`,
// then delegate to the matching shared `do_*` body. The
// namespaced-vs-cluster scope assertion still lives inside
// `StoreBackedHandler::key()` (typed 400 on mismatch); coords just carries
// `namespace: Option<String>` straight through. No subresource handler
// exists today — a `Some(subresource)` returns a typed `NotFound` (no stub
// Ok), reserved for the status/scale follow-up.

/// A subresource resolved against its kind's catalog, carried TOGETHER with
/// the instance name it addresses. A subresource always targets one object,
/// so the name is part of the resolved value rather than a separate
/// `Option` on [`crate::coords::ResourceCoords`] that every dispatch arm
/// would have to re-check. `name` is a `&str`, not an `Option`, so a target
/// without a name cannot be represented. The type is private to this module
/// and [`resolve_subresource`] is the one place that builds it; that part is
/// convention inside the module, not something the compiler enforces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SubresourceTarget<'a> {
    /// Which catalog-declared subresource the request addresses.
    subresource: Subresource,
    /// The object the subresource belongs to.
    name: &'a str,
}

/// Resolve `coords.subresource` against the resolved handler's catalog-
/// declared subresource set. The router NEVER special-cases a kind by name:
/// the handler's `descriptor.subresources` (sourced from `RESOURCE_CATALOG`)
/// is the single authority for whether a subresource is served.
///
///   * `None`               → `Ok(None)` (the base-object verb path).
///   * `Some("status")` + the kind declares `Subresource::Status`
///                          → `Ok(Some(target))` with `Subresource::Status`.
///   * `Some("scale")`  + the kind declares `Subresource::Scale`
///                          → `Ok(Some(target))` with `Subresource::Scale`.
///   * anything else, or a declared-absent subresource
///                          → a typed K8s `Status` 404 (no stub Ok, no panic).
///
/// `name` is required for a subresource (a subresource always targets an
/// instance) — a collection-path subresource is a typed `BadRequest`. The
/// name is returned inside the [`SubresourceTarget`], so a caller holding a
/// resolved subresource holds its name too.
fn resolve_subresource<'a>(
    coords: &'a crate::coords::ResourceCoords,
    h: &Arc<dyn ResourceHandler>,
) -> Result<Option<SubresourceTarget<'a>>, ApiError> {
    let Some(sub) = coords.subresource.as_deref() else {
        return Ok(None);
    };
    let Some(name) = coords.name.as_deref() else {
        return Err(ApiError::BadRequest(format!(
            "subresource {sub:?} requires a resource name (instance path)"
        )));
    };
    let subresource = match sub {
        "status" if h.subresources().contains(&Subresource::Status) => Subresource::Status,
        "scale" if h.subresources().contains(&Subresource::Scale) => Subresource::Scale,
        "log" if h.subresources().contains(&Subresource::Log) => Subresource::Log,
        "token" if h.subresources().contains(&Subresource::Token) => Subresource::Token,
        "exec" if h.subresources().contains(&Subresource::Exec) => Subresource::Exec,
        "attach" if h.subresources().contains(&Subresource::Attach) => Subresource::Attach,
        "portforward" if h.subresources().contains(&Subresource::PortForward) => {
            Subresource::PortForward
        }
        "ephemeralcontainers" if h.subresources().contains(&Subresource::EphemeralContainers) => {
            Subresource::EphemeralContainers
        }
        "eviction" if h.subresources().contains(&Subresource::Eviction) => Subresource::Eviction,
        "approval" if h.subresources().contains(&Subresource::Approval) => Subresource::Approval,
        "finalize" if h.subresources().contains(&Subresource::Finalize) => Subresource::Finalize,
        "ephemeralcontainers" if h.subresources().contains(&Subresource::EphemeralContainers) => {
            Subresource::EphemeralContainers
        }
        other => {
            return Err(ApiError::NotFound(format!(
                "the server could not find the requested resource: {} does not serve subresource {:?}",
                coords.plural, other
            )));
        }
    };
    Ok(Some(SubresourceTarget { subresource, name }))
}

fn eviction_verb_refusal(verb: &str) -> ApiError {
    ApiError::BadRequest(format!(
        "the eviction subresource supports create (POST) only, not {verb}"
    ))
}

fn stream_verb_refusal(sub: Subresource, verb: &str) -> ApiError {
    let segment = PodStreamKind::of(sub).map_or("stream", PodStreamKind::subresource);
    ApiError::BadRequest(format!(
        "the {segment} subresource supports only a WebSocket upgrade (GET or POST), not {verb}"
    ))
}

/// Default token lifetime when a `TokenRequest` names none — one hour, the
/// same default kube-apiserver applies.
const TOKEN_LIFETIME_DEFAULT_SECS: i64 = 3600;
/// Floor on a requested lifetime. Upstream refuses anything under 10 minutes;
/// a token that expires faster than a kubelet can rotate it is a crashloop
/// dressed as a credential.
const TOKEN_LIFETIME_MIN_SECS: i64 = 600;
/// Ceiling on a requested lifetime. A caller asking for more is CLAMPED, not
/// refused — and `status.expirationTimestamp` echoes the lifetime actually
/// minted, so a clamped caller can SEE it was clamped rather than believing it
/// holds a token good for a year.
const TOKEN_LIFETIME_MAX_SECS: i64 = 86_400;

/// Clamp a requested token lifetime into the servable band.
///
/// CLAMPS rather than refuses, and the caller is told: `status.expirationTimestamp`
/// is rendered from the clamped value, so a client asking for a year can SEE it
/// holds a day. Refusing instead would break `kubectl create token
/// --duration=...` for values upstream itself accepts.
fn clamp_token_lifetime(requested: i64) -> i64 {
    requested.clamp(TOKEN_LIFETIME_MIN_SECS, TOKEN_LIFETIME_MAX_SECS)
}

/// `POST serviceaccounts/<name>/token` — mint a bound ServiceAccount JWT.
///
/// The one create-shaped subresource. Nothing is persisted: the response IS
/// the product, and the token exists only in it.
///
/// ── ★ WHY THIS CLOSES A REAL HOLE, NOT A MISSING FEATURE ───────────────────
/// The verifying half shipped long ago — `sa_token::verify`, `SaVerifier`, and
/// the runtime's `bootstrap_with_sa` over `pki/sa.key` are all live. Only the
/// ISSUING half was absent, and the consequence was not "SA tokens don't
/// work": it was that a pod had no identity of its own, so every workload
/// needing the API had to mount a kubeconfig carrying ADMIN client-key
/// material. Cluster-admin was distributed to ordinary pods because the
/// cheapest correct credential could not be minted.
///
/// It also made RBAC decorative. The authorizer, the Roles and the bindings
/// all worked; nothing could ever present a non-admin identity to be judged.
///
/// `name` is the service account the resolved [`SubresourceTarget`] addresses —
/// taken from the target rather than re-read from the coordinates, so there
/// is no "token request that names no service account" branch to write.
async fn do_token_request(
    state: &RouterState,
    h: &Arc<dyn ResourceHandler>,
    namespace: Option<&str>,
    name: &str,
    headers: &HeaderMap,
    raw: &Bytes,
    user_info: &UserInfo,
    dry_run: DryRun,
) -> Result<Response, ApiError> {
    let Some(namespace) = namespace else {
        return Err(ApiError::BadRequest(
            "the token subresource is namespaced; no namespace in the request path".into(),
        ));
    };
    // Refusing to issue must never degrade into issuing something that does
    // not authenticate, so a keyless server says so instead of minting.
    let Some(issuer) = state.token_issuer.as_ref() else {
        return Err(ApiError::Internal(
            "ServiceAccount token issuance is not configured: this apiserver holds no SA \
             signing key, so `/token` cannot mint. (The cluster's key lives at \
             <data_dir>/pki/sa.key and is installed via RouterState::with_token_issuer.)"
                .into(),
        ));
    };

    // The ServiceAccount must EXIST and its uid goes into the claim — a token
    // naming a deleted SA would verify happily while authorizing an identity
    // nobody can revoke. `get` yields the typed 404 when it is absent.
    let sa = h.get(Some(namespace), name).await?;
    let uid = sa
        .get("metadata")
        .and_then(|m| m.get("uid"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string();

    // An empty body is a legal TokenRequest (every spec field is optional).
    // Decoded through the SHARED write-body decoder, not `serde_json` direct:
    // kubectl negotiates protobuf for core/v1 writes, so a hand-rolled JSON
    // parse here rejects the very client this endpoint exists for — measured,
    // `kubectl create token` failed "expected value at line 1 column 1".
    let req: serde_json::Value = if raw.is_empty() {
        serde_json::json!({})
    } else {
        decode_write_body(headers, raw)?
    };
    let door = Door {
        action: AdmissionAction::Put,
        under: Under {
            subresource: "token",
            sends: Some(gvk("authentication.k8s.io", "v1", "TokenRequest")),
        },
        sent: req,
    };
    let req = h
        .admit_at(Some(namespace), name, door, user_info, dry_run)
        .await?;
    let spec = req.get("spec");

    let audiences: Vec<String> = spec
        .and_then(|s| s.get("audiences"))
        .and_then(serde_json::Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .filter(|v: &Vec<String>| !v.is_empty())
        .unwrap_or_else(|| vec![issuer.default_audience.clone()]);

    let requested = spec
        .and_then(|s| s.get("expirationSeconds"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(TOKEN_LIFETIME_DEFAULT_SECS);
    let lifetime = clamp_token_lifetime(requested);

    let bound = match spec
        .and_then(|s| s.get("boundObjectRef"))
        .filter(|b| !b.is_null())
    {
        Some(asked) => Some(bound_pod(state, namespace, asked).await?),
        None => None,
    };

    // ONE clock read. `exp` and `status.expirationTimestamp` are both derived
    // from it, so the token and the advertised expiry cannot disagree.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| ApiError::Internal(["clock before UNIX epoch: ", &e.to_string()].concat()))?
        .as_secs();
    let now = i64::try_from(now)
        .map_err(|_| ApiError::Internal("clock past the representable range".into()))?;

    let token = crate::sa_token::issue(
        &issuer.signing.now(),
        &issuer.issuer,
        namespace,
        name,
        &uid,
        &audiences,
        bound,
        now,
        lifetime,
    )
    .map_err(|e| ApiError::Internal(["minting the token failed: ", &e.to_string()].concat()))?;

    let expiry = engenho_types::time::epoch_to_rfc3339_utc(now + lifetime).ok_or_else(|| {
        ApiError::Internal("the computed token expiry is not a representable instant".into())
    })?;

    let body = serde_json::json!({
        "kind": "TokenRequest",
        "apiVersion": "authentication.k8s.io/v1",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "creationTimestamp": engenho_types::time::now_rfc3339_utc(),
        },
        "spec": {
            "audiences": audiences,
            "expirationSeconds": lifetime,
        },
        "status": {
            "token": token,
            "expirationTimestamp": expiry,
        },
    });
    Ok((StatusCode::CREATED, Json(body)).into_response())
}

/// The pod a token is asked to be bound to, by the uid it has now.
///
/// Only a pod is taken: a token bound to a kind nobody asks about would be a
/// token that is bound to nothing, so another kind is refused by name.
async fn bound_pod(
    state: &RouterState,
    namespace: &str,
    asked: &serde_json::Value,
) -> Result<crate::sa_token::NamedUid, ApiError> {
    let text = |field: &str| {
        asked
            .get(field)
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
    };
    if text("kind") != "Pod" {
        return Err(ApiError::BadRequest(
            ["a token can be bound to a Pod, and not to a ", text("kind")].concat(),
        ));
    }
    let name = text("name");
    let pod = state
        .lookup("", "v1", "pods")?
        .get(Some(namespace), name)
        .await?;
    let uid = pod
        .pointer("/metadata/uid")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    if !text("uid").is_empty() && text("uid") != uid {
        return Err(ApiError::ResourceVersionConflict(
            [
                "the pod ",
                name,
                " has the uid ",
                uid,
                ", and the token was asked for ",
                text("uid"),
            ]
            .concat(),
        ));
    }
    Ok(crate::sa_token::NamedUid {
        name: name.to_string(),
        uid: uid.to_string(),
    })
}

// ── shared subresource do_* bodies (status/scale; both URL families) ────
//
// Each delegates to the matching `ResourceHandler` scoped-write method (the
// store-side scoping lives there, reusing ResourceCommand::Patch). The verb
// handlers pick the body by the typed `Subresource` resolved from the
// catalog — no kind name is ever matched in the router.

async fn do_get_status(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    codec: ResponseCodec,
) -> Result<Response, ApiError> {
    let v = h.get_status(ns, name).await?;
    render_object(codec, &handler_gvk(h), &h.printer(), StatusCode::OK, v)
}

async fn do_put_status(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    headers: &HeaderMap,
    raw: &[u8],
    user_info: &UserInfo,
    dry_run: DryRun,
) -> Result<Response, ApiError> {
    let body = decode_write_body(headers, raw)?;
    let v = h.put_status(ns, name, body, user_info, dry_run).await?;
    let codec = ResponseCodec::from_headers(headers)?;
    render_object(codec, &handler_gvk(h), &h.printer(), StatusCode::OK, v)
}

async fn do_patch_status(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    headers: &HeaderMap,
    raw: &[u8],
    user_info: &UserInfo,
    dry_run: DryRun,
) -> Result<Response, ApiError> {
    let gvk = handler_gvk(h);
    let (patch, patch_type) = decode_patch(headers, raw, &gvk)?;
    let v = h
        .patch_status(ns, name, patch, patch_type, user_info, dry_run)
        .await?;
    let codec = ResponseCodec::from_headers(headers)?;
    render_object(codec, &gvk, &h.printer(), StatusCode::OK, v)
}

/// The path segment of a part that is written as a whole object.
const fn segment_of(sub: Subresource) -> &'static str {
    match sub {
        Subresource::Approval => "approval",
        Subresource::Finalize => "finalize",
        Subresource::EphemeralContainers => "ephemeralcontainers",
        Subresource::Status
        | Subresource::Scale
        | Subresource::Log
        | Subresource::Token
        | Subresource::Exec
        | Subresource::Attach
        | Subresource::PortForward
        | Subresource::Eviction
        | Subresource::Proxy => "part",
    }
}

#[allow(clippy::too_many_arguments)]
async fn do_put_under(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    sub: Subresource,
    headers: &HeaderMap,
    raw: &[u8],
    user_info: &UserInfo,
    dry_run: DryRun,
) -> Result<Response, ApiError> {
    let sent = Sent::Whole(decode_write_body(headers, raw)?);
    let v = h
        .write_under(ns, name, sub, sent, user_info, dry_run)
        .await?;
    let codec = ResponseCodec::from_headers(headers)?;
    render_object(codec, &handler_gvk(h), &h.printer(), StatusCode::OK, v)
}

#[allow(clippy::too_many_arguments)]
async fn do_patch_under(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    sub: Subresource,
    headers: &HeaderMap,
    raw: &[u8],
    user_info: &UserInfo,
    dry_run: DryRun,
) -> Result<Response, ApiError> {
    let gvk = handler_gvk(h);
    let (patch, patch_type) = decode_patch(headers, raw, &gvk)?;
    let sent = Sent::Patch(patch, patch_type);
    let v = h
        .write_under(ns, name, sub, sent, user_info, dry_run)
        .await?;
    let codec = ResponseCodec::from_headers(headers)?;
    render_object(codec, &gvk, &h.printer(), StatusCode::OK, v)
}

async fn do_get_scale(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
) -> Result<Response, ApiError> {
    // The Scale projection is autoscaling/v1 regardless of the parent's
    // group, so it is rendered as JSON (its GVK is not in the parent's
    // protobuf pool) — the upstream contract. Same as the Status-Success
    // DELETE fallback's JSON-regardless rendering.
    let v = h.get_scale(ns, name).await?;
    Ok((StatusCode::OK, Json(v)).into_response())
}

/// GET `<plural>/<name>/log` — the Pod-logs subresource. Takes the typed
/// [`crate::pod_logs::LogQuery`] (already decoded by the verb handler's
/// `Query` extractor from `?container=` / `?tailLines=` / `?timestamps=`), asks
/// the handler, and renders the log text as `text/plain` (kubectl reads the
/// streamed log body as plain text, NOT a JSON object). A typed
/// `NotFound`/`Internal` from the handler renders as the usual K8s `Status`
/// body via `ApiError::into_response`.
async fn do_get_log(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    query: &crate::pod_logs::LogQuery,
) -> Result<Response, ApiError> {
    query.admit(name)?;
    let mut query = query.clone();
    query.resolve_since(std::time::SystemTime::now());
    let query = &query;
    if query.follow {
        return follow_log(h, ns, name, query).await;
    }
    let text = crate::pod_logs::truncate_to(h.logs(ns, name, query).await?, query.limit_bytes);
    // text/plain — the log stream body. kubectl reads stdout verbatim.
    Ok((
        StatusCode::OK,
        [(CONTENT_TYPE, "text/plain; charset=utf-8")],
        text,
    )
        .into_response())
}

const LOG_FOLLOW_POLL: std::time::Duration = std::time::Duration::from_millis(500);

async fn follow_log(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    query: &crate::pod_logs::LogQuery,
) -> Result<Response, ApiError> {
    let whole = crate::pod_logs::LogQuery {
        tail_lines: None,
        follow: false,
        from_byte: None,
        ..query.clone()
    };
    // The whole log, tailed here: a reader's cursor is only meaningful for
    // the text it was asked for, and an untailed read is the one every
    // reader's cursor agrees on.
    let crate::pod_logs::LogChunk {
        text,
        cursor: offset,
    } = h.log_chunk(ns, name, &whole).await?;
    let first = match query.tail_lines {
        Some(n) => crate::pod_logs::last_lines(&text, n),
        None => text,
    };
    let budget = query.limit_bytes.unwrap_or(u64::MAX);
    let state = (
        Arc::clone(h),
        ns.map(str::to_owned),
        name.to_owned(),
        whole,
        offset,
        Some(first),
    );
    let stream = futures::stream::unfold(state, |(h, ns, name, q, offset, first)| async move {
        if let Some(first) = first {
            let chunk = bytes::Bytes::from(first);
            return Some((
                Ok::<_, std::io::Error>(chunk),
                (h, ns, name, q, offset, None),
            ));
        }
        loop {
            tokio::time::sleep(LOG_FOLLOW_POLL).await;
            let next = crate::pod_logs::LogQuery {
                from_byte: Some(offset),
                ..q.clone()
            };
            match h.log_chunk(ns.as_deref(), &name, &next).await {
                Ok(more) if more.text.is_empty() => {}
                Ok(more) => {
                    return Some((
                        Ok(bytes::Bytes::from(more.text)),
                        (h, ns, name, q, more.cursor, None),
                    ));
                }
                Err(_) => return None,
            }
        }
    });
    let stream = limit_stream(stream, budget);
    Ok((
        StatusCode::OK,
        [(CONTENT_TYPE, "text/plain; charset=utf-8")],
        axum::body::Body::from_stream(stream),
    )
        .into_response())
}

/// End a followed log once `budget` bytes have been sent (`?limitBytes=`):
/// the response closes on the chunk that spends the budget, not on the next.
fn limit_stream<S>(
    inner: S,
    budget: u64,
) -> impl futures::Stream<Item = Result<bytes::Bytes, std::io::Error>>
where
    S: futures::Stream<Item = Result<bytes::Bytes, std::io::Error>> + Send + 'static,
{
    use futures::StreamExt;
    futures::stream::unfold((inner.boxed(), budget), |(mut inner, left)| async move {
        if left == 0 {
            return None;
        }
        match inner.next().await? {
            Ok(mut chunk) => {
                let n = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                if n > left {
                    chunk.truncate(usize::try_from(left).unwrap_or(usize::MAX));
                }
                Some((Ok(chunk), (inner, left.saturating_sub(n))))
            }
            Err(e) => Some((Err(e), (inner, 0))),
        }
    })
}

async fn do_put_scale(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    headers: &HeaderMap,
    raw: &[u8],
    user_info: &UserInfo,
    dry_run: DryRun,
) -> Result<Response, ApiError> {
    let body = decode_write_body(headers, raw)?;
    let v = h.put_scale(ns, name, body, user_info, dry_run).await?;
    Ok((StatusCode::OK, Json(v)).into_response())
}

async fn do_patch_scale(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    headers: &HeaderMap,
    raw: &[u8],
    user_info: &UserInfo,
    dry_run: DryRun,
) -> Result<Response, ApiError> {
    let gvk = handler_gvk(h);
    let (patch, patch_type) = decode_patch(headers, raw, &gvk)?;
    let v = h
        .patch_scale(ns, name, patch, patch_type, user_info, dry_run)
        .await?;
    Ok((StatusCode::OK, Json(v)).into_response())
}

/// POST `pods/<name>/eviction`: decode the policy/v1 `Eviction`, check its
/// name names the pod in the path, and evict through the handler. Answers
/// 201 with a `Status{status: Success}`, as upstream does.
async fn do_eviction(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    headers: &HeaderMap,
    raw: &Bytes,
    user_info: &UserInfo,
    dry_run: DryRun,
) -> Result<Response, ApiError> {
    let body = decode_write_body(headers, raw)?;
    let dry_run = if crate::eviction::Eviction::from_body(&body, name)?.dry_run {
        DryRun::All
    } else {
        dry_run
    };
    let door = Door {
        action: AdmissionAction::Put,
        under: Under {
            subresource: "eviction",
            sends: Some(gvk("policy", "v1", "Eviction")),
        },
        sent: body,
    };
    let body = h.admit_at(ns, name, door, user_info, dry_run).await?;
    let eviction = crate::eviction::Eviction::from_body(&body, name)?;
    h.evict(ns, name, &eviction, user_info, dry_run).await?;
    Ok((
        StatusCode::CREATED,
        Json(crate::eviction::success_status(name)),
    )
        .into_response())
}

/// GET or POST with `Upgrade: websocket` on `pods/<name>/{exec,attach,portforward}`:
/// open the kubelet side, then answer 101 and relay frames both ways.
async fn do_pod_stream(
    h: &Arc<dyn ResourceHandler>,
    ns: Option<&str>,
    name: &str,
    kind: PodStreamKind,
    upgrade: Result<StreamUpgrade, UpgradeRefusal>,
    uri: &axum::http::Uri,
    user_info: &UserInfo,
) -> Result<Response, ApiError> {
    let mut query = std::borrow::Cow::Borrowed(uri.query().unwrap_or_default());
    let Query(mut pairs) = Query::<Vec<(String, String)>>::try_from_uri(uri)
        .map_err(|e| ApiError::BadRequest(format!("malformed query: {e}")))?;
    let asked = kind.options(&pairs);
    let door = Door {
        action: AdmissionAction::Connect,
        under: Under {
            subresource: kind.subresource(),
            sends: Some(gvk("", "v1", kind.options_kind())),
        },
        sent: asked.clone(),
    };
    let admitted = h.admit_at(ns, name, door, user_info, DryRun::Off).await?;
    if admitted != asked {
        pairs = PodStreamKind::asking(&admitted);
        query = crate::pod_stream::query_of(&pairs).into();
    }
    // After the webhooks: kubectl tries SPDY when a WebSocket is refused, and
    // shows what that answers, which is to be why it was refused.
    let upgrade = upgrade.map_err(|r| crate::pod_stream::websocket_only(kind, r))?;
    if upgrade.is_spdy() && kind != PodStreamKind::PortForward {
        return Err(crate::pod_stream::websocket_only(
            kind,
            UpgradeRefusal::SpdyStreamProtocol,
        ));
    }
    let container = pairs
        .iter()
        .find(|(k, _)| k == "container")
        .map(|(_, v)| v.as_str());
    let upstream = h
        .open_pod_stream(ns, name, kind, container, &query, upgrade.protocols())
        .await?;
    Ok(upgrade.relay(upstream))
}

/// GET on a resource path — LIST/WATCH a collection (no `name`) or GET a
/// single instance (with `name`). The `?watch=` flag + `coords.name` pick
/// the branch, exactly as the legacy list-vs-get split did.
async fn resource_get_or_list(
    State(state): State<RouterState>,
    // The whole classification, not just the coords: list-vs-watch is
    // `info.is_watch()`, the verb authz judged.
    info: crate::coords::RequestInfo,
    user_info: ExtractUserInfo,
    headers: HeaderMap,
    uri: axum::http::Uri,
    upgrade: Result<StreamUpgrade, UpgradeRefusal>,
    // The `/log` subresource reads its typed `?container=&tailLines=&timestamps=`
    // knobs from this extractor. axum parses the WHOLE query string into BOTH
    // `LogQuery` and `ListWatchParams` independently — neither denies unknown
    // fields, so each ignores the other's keys.
    Query(log_query): Query<crate::pod_logs::LogQuery>,
    Query(p): Query<ListWatchParams>,
) -> Result<Response, ApiError> {
    let coords = info.resource_coords()?;
    // Resolve the handler FIRST (the subresource is served by the parent
    // kind's handler), then dispatch on the typed subresource resolved from
    // the catalog.
    let h = state.lookup(coords.group_key(), coords.version_key(), &coords.plural)?;
    if let Some(SubresourceTarget { subresource, name }) = resolve_subresource(&coords, &h)? {
        // A subresource always targets an instance — the resolved target
        // carries that instance's name.
        let codec = ResponseCodec::from_headers(&headers)?;
        return match subresource {
            Subresource::Status => {
                do_get_status(&h, coords.namespace.as_deref(), name, codec).await
            }
            Subresource::Scale => do_get_scale(&h, coords.namespace.as_deref(), name).await,
            // `/log` — read-only; the typed LogQuery is already decoded above.
            Subresource::Log => {
                let log = do_get_log(&h, coords.namespace.as_deref(), name, &log_query).await?;
                match upgrade {
                    Ok(upgrade) => upgrade.send_body(log),
                    Err(UpgradeRefusal::NotWebSocket) => Ok(log),
                    Err(refused) => Ok(refused.into_response()),
                }
            }
            Subresource::Exec | Subresource::Attach | Subresource::PortForward => {
                let Some(kind) = PodStreamKind::of(subresource) else {
                    return Err(ApiError::Internal("unclassified stream subresource".into()));
                };
                do_pod_stream(&h, coords.namespace.as_deref(), name, kind, upgrade, &uri, &user_info.0).await
            }
            // `/token` is WRITE-ONLY (POST/create). A GET cannot return the
            // last token because none is stored — the mint is the only copy
            // that ever exists. Typed BadRequest naming the verb, never an
            // empty 200 that reads as "this SA has no token".
            Subresource::EphemeralContainers => {
                do_get_status(&h, coords.namespace.as_deref(), name, codec).await
            }
            Subresource::Eviction => Err(eviction_verb_refusal("GET")),
            Subresource::Approval | Subresource::EphemeralContainers | Subresource::Finalize => {
                do_get_status(&h, coords.namespace.as_deref(), name, codec).await
            }
            Subresource::Proxy => Err(ApiError::NotFound("this server proxies nothing".into())),
            Subresource::Token => Err(ApiError::BadRequest(
                "the token subresource supports create (POST) only; there is no stored token to                  GET — a minted token is returned once, in the POST response, and never                  persisted"
                    .into(),
            )),
        };
    }
    match &coords.name {
        // Collection GET → LIST or WATCH (the shared body branches on the
        // judged verb). `lookup` already returns an owned `Arc` (the
        // ArcSwap-snapshot clone) — exactly what the watch unfold stream
        // needs, no extra `.clone()`.
        None => {
            let codec =
                ResponseCodec::from_headers(&headers)?.including(p.include_object.as_deref());
            do_list_or_watch(
                h,
                coords.namespace,
                info.is_watch(),
                p,
                state.newest_reads,
                codec,
            )
            .await
        }
        // Instance GET → the shared `do_get` body. Bind the owned `Arc`,
        // pass it by reference (`do_get` takes `&Arc`).
        Some(name) => {
            do_get(
                &h,
                coords.namespace.as_deref(),
                name,
                &p,
                state.newest_reads,
                ResponseCodec::from_headers(&headers)?,
            )
            .await
        }
    }
}

/// POST on a resource path — CREATE into a collection. A POST that carries
/// a `name` (instance path) is not a K8s CREATE shape; `do_create` would
/// have no body slot for it under the legacy routes (POST was only wired on
/// the collection routes), so reject it with a typed `BadRequest` mirroring
/// that the legacy instance routes never accepted POST.
/// Query params common to every WRITE verb. Today it carries `?dryRun=`;
/// it is a struct rather than a bare Option so the next write-time option
/// (`fieldValidation`) lands in ONE place instead of a sixth signature.
#[derive(Debug, Default, Clone, serde::Deserialize)]
#[serde(default)]
pub struct WriteParams {
    #[serde(rename = "dryRun")]
    pub dry_run: Option<String>,
    /// `?fieldValidation=Ignore|Warn|Strict` (T4.6), interpreted by
    /// [`Directive::parse`].
    #[serde(rename = "fieldValidation")]
    pub field_validation: Option<String>,
    /// `?propagationPolicy=`, read on DELETE alone.
    #[serde(rename = "propagationPolicy")]
    pub propagation_policy: Option<String>,
    /// `?gracePeriodSeconds=`, read on DELETE alone.
    #[serde(rename = "gracePeriodSeconds")]
    pub grace_seconds: Option<u32>,
}

#[allow(clippy::too_many_arguments)]
async fn resource_create(
    State(state): State<RouterState>,
    user_info: ExtractUserInfo,
    coords: crate::coords::ResourceCoords,
    Query(write): Query<WriteParams>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    upgrade: Result<StreamUpgrade, UpgradeRefusal>,
    raw: Bytes,
) -> Result<Response, ApiError> {
    let dry_run = DryRun::parse(write.dry_run.as_deref())?;
    let raw_directive = write.field_validation.as_deref();
    // POST on a subresource is not a K8s CREATE shape — status/scale/log are
    // get/patch/update shapes. `/token` is the ONE exception: it is defined as
    // a POST that mints rather than persists, so it is dispatched here rather
    // than being refused with the others. The check stays catalog-driven — a
    // kind that does not declare `Subresource::Token` still falls through to
    // the typed BadRequest below.
    if let Some(sub) = &coords.subresource {
        let h = state.lookup(coords.group_key(), coords.version_key(), &coords.plural)?;
        // An undeclared subresource is upstream's 404 whatever the verb: a
        // client probing `pods/eviction` (kubectl drain, k9s drain) must read
        // "not served", not "bad request".
        let target = resolve_subresource(&coords, &h)?;
        if let Some(SubresourceTarget { subresource, name }) = target
            && let Some(kind) = PodStreamKind::of(subresource)
        {
            return do_pod_stream(
                &h,
                coords.namespace.as_deref(),
                name,
                kind,
                upgrade,
                &uri,
                &user_info.0,
            )
            .await;
        }
        if let Some(SubresourceTarget {
            subresource: Subresource::Eviction,
            name,
        }) = target
        {
            let mut warnings = Warnings::default();
            subresource_directive(
                raw_directive,
                WriteOptions::Create,
                "eviction",
                &mut warnings,
            )?;
            let result = do_eviction(
                &h,
                coords.namespace.as_deref(),
                name,
                &headers,
                &raw,
                &user_info.0,
                dry_run,
            )
            .await;
            return Ok(warnings.attach(result));
        }
        if let Some(SubresourceTarget {
            subresource: Subresource::Token,
            name,
        }) = target
        {
            let mut warnings = Warnings::default();
            subresource_directive(raw_directive, WriteOptions::Create, "token", &mut warnings)?;
            let result = do_token_request(
                &state,
                &h,
                coords.namespace.as_deref(),
                name,
                &headers,
                &raw,
                &user_info.0,
                dry_run,
            )
            .await;
            return Ok(warnings.attach(result));
        }
        return Err(ApiError::BadRequest(format!(
            "the {sub:?} subresource does not support create (POST)"
        )));
    }
    if coords.name.is_some() {
        return Err(ApiError::BadRequest(
            "POST is only valid on a collection path (no resource name)".into(),
        ));
    }
    let h = state.lookup(coords.group_key(), coords.version_key(), &coords.plural)?;
    let mut border = Border::new(
        Directive::parse(raw_directive, WriteOptions::Create)?,
        &state,
    );
    let result = do_create(
        &h,
        coords.namespace.as_deref(),
        &headers,
        &raw,
        &user_info.0,
        dry_run,
        &mut border,
    )
    .await;
    Ok(border.answer(result))
}

/// PUT on a resource path. PUT is the kubectl full-object-replace verb for
/// `/status` and `/scale` (kubectl writes both via PUT). On the MAIN object
/// path (no subresource) engenho uses POST-create + PATCH, so a PUT there is
/// a typed `BadRequest` mirroring the upstream contract — never a silent
/// stub.
async fn resource_put(
    State(state): State<RouterState>,
    user_info: ExtractUserInfo,
    coords: crate::coords::ResourceCoords,
    Query(write): Query<WriteParams>,
    headers: HeaderMap,
    raw: Bytes,
) -> Result<Response, ApiError> {
    let name = coords.name.as_deref().ok_or_else(|| {
        ApiError::BadRequest("PUT requires a resource name (instance path)".into())
    })?;
    let h = state.lookup(coords.group_key(), coords.version_key(), &coords.plural)?;
    let raw_directive = write.field_validation.as_deref();
    let mut warnings = Warnings::default();
    // The target's name IS `name` (both read `coords.name`); only the variant
    // is needed here because the main-object arm needs the name as well.
    let dry_run = DryRun::parse(write.dry_run.as_deref())?;
    match resolve_subresource(&coords, &h)?.map(|t| t.subresource) {
        Some(Subresource::Status) => {
            subresource_directive(raw_directive, WriteOptions::Update, "status", &mut warnings)?;
            let result = do_put_status(
                &h,
                coords.namespace.as_deref(),
                name,
                &headers,
                &raw,
                &user_info.0,
                dry_run,
            )
            .await;
            Ok(warnings.attach(result))
        }
        Some(Subresource::Scale) => {
            subresource_directive(raw_directive, WriteOptions::Update, "scale", &mut warnings)?;
            let result = do_put_scale(
                &h,
                coords.namespace.as_deref(),
                name,
                &headers,
                &raw,
                &user_info.0,
                dry_run,
            )
            .await;
            Ok(warnings.attach(result))
        }
        // `/token` is create-only; PUT has no meaning on a thing that is
        // minted rather than stored.
        Some(Subresource::Token) => Err(ApiError::BadRequest(
            "the token subresource supports create (POST) only".into(),
        )),
        // `/log` is READ-ONLY (GET only) — PUT is a typed BadRequest, never a
        // silent accept.
        Some(Subresource::Log) => Err(ApiError::BadRequest(
            "the log subresource is read-only (GET only)".into(),
        )),
        Some(sub @ (Subresource::Exec | Subresource::Attach | Subresource::PortForward)) => {
            Err(stream_verb_refusal(sub, "PUT"))
        }
        Some(Subresource::Eviction) => Err(eviction_verb_refusal("PUT")),
        Some(Subresource::Proxy) => Err(ApiError::NotFound("this server proxies nothing".into())),
        Some(
            sub
            @ (Subresource::Approval | Subresource::Finalize | Subresource::EphemeralContainers),
        ) => {
            subresource_directive(
                raw_directive,
                WriteOptions::Update,
                segment_of(sub),
                &mut warnings,
            )?;
            let result = do_put_under(
                &h,
                coords.namespace.as_deref(),
                name,
                sub,
                &headers,
                &raw,
                &user_info.0,
                dry_run,
            )
            .await;
            Ok(warnings.attach(result))
        }
        // PUT on the main object (no subresource) — the kubectl `replace` /
        // update verb. Store-backed handlers do a real optimistic-concurrency
        // replace; handlers that don't override `replace` keep the typed 400.
        None => {
            let mut border = Border::new(
                Directive::parse(raw_directive, WriteOptions::Update)?,
                &state,
            );
            let result = do_replace(
                &h,
                coords.namespace.as_deref(),
                name,
                &headers,
                &raw,
                &user_info.0,
                dry_run,
                &mut border,
            )
            .await;
            Ok(border.answer(result))
        }
    }
}

/// PATCH on a resource path — PATCH a single instance (requires `name`).
async fn resource_patch(
    State(state): State<RouterState>,
    user_info: ExtractUserInfo,
    coords: crate::coords::ResourceCoords,
    // The `?fieldManager=`/`?force=` server-side-apply query params — decoded
    // for EVERY patch but only consumed when the Content-Type resolves to
    // apply (do_patch validates fieldManager iff patch_type == Apply). axum
    // parses the whole query string; non-apply patches ignore these fields.
    Query(apply_params): Query<crate::params::ApplyParams>,
    headers: HeaderMap,
    raw: Bytes,
) -> Result<Response, ApiError> {
    let name = coords.name.as_deref().ok_or_else(|| {
        ApiError::BadRequest("PATCH requires a resource name (instance path)".into())
    })?;
    let h = state.lookup(coords.group_key(), coords.version_key(), &coords.plural)?;
    let raw_directive = apply_params.field_validation.as_deref();
    let mut warnings = Warnings::default();
    // As in `resource_put`: the target's name is `name`, needed by every arm.
    let dry_run = DryRun::parse(apply_params.dry_run.as_deref())?;
    match resolve_subresource(&coords, &h)?.map(|t| t.subresource) {
        Some(Subresource::Status) => {
            subresource_directive(raw_directive, WriteOptions::Patch, "status", &mut warnings)?;
            let result = do_patch_status(
                &h,
                coords.namespace.as_deref(),
                name,
                &headers,
                &raw,
                &user_info.0,
                dry_run,
            )
            .await;
            Ok(warnings.attach(result))
        }
        Some(Subresource::Scale) => {
            subresource_directive(raw_directive, WriteOptions::Patch, "scale", &mut warnings)?;
            let result = do_patch_scale(
                &h,
                coords.namespace.as_deref(),
                name,
                &headers,
                &raw,
                &user_info.0,
                dry_run,
            )
            .await;
            Ok(warnings.attach(result))
        }
        // `/token` is create-only; PATCH has no meaning on a thing that is
        // minted rather than stored.
        Some(Subresource::Token) => Err(ApiError::BadRequest(
            "the token subresource supports create (POST) only".into(),
        )),
        // `/log` is READ-ONLY (GET only) — PATCH is a typed BadRequest.
        Some(Subresource::Log) => Err(ApiError::BadRequest(
            "the log subresource is read-only (GET only)".into(),
        )),
        Some(sub @ (Subresource::Exec | Subresource::Attach | Subresource::PortForward)) => {
            Err(stream_verb_refusal(sub, "PATCH"))
        }
        Some(Subresource::Eviction) => Err(eviction_verb_refusal("PATCH")),
        Some(Subresource::Proxy) => Err(ApiError::NotFound("this server proxies nothing".into())),
        Some(
            sub
            @ (Subresource::Approval | Subresource::Finalize | Subresource::EphemeralContainers),
        ) => {
            subresource_directive(
                raw_directive,
                WriteOptions::Patch,
                segment_of(sub),
                &mut warnings,
            )?;
            let result = do_patch_under(
                &h,
                coords.namespace.as_deref(),
                name,
                sub,
                &headers,
                &raw,
                &user_info.0,
                dry_run,
            )
            .await;
            Ok(warnings.attach(result))
        }
        None => {
            let mut border = Border::new(
                Directive::parse(raw_directive, WriteOptions::Patch)?,
                &state,
            );
            let result = do_patch(
                &h,
                coords.namespace.as_deref(),
                name,
                &headers,
                &raw,
                &apply_params,
                &user_info.0,
                &mut border,
            )
            .await;
            Ok(border.answer(result))
        }
    }
}

/// DELETE on a resource path — DELETE a single instance (requires `name`).
async fn resource_delete(
    State(state): State<RouterState>,
    user_info: ExtractUserInfo,
    coords: crate::coords::ResourceCoords,
    headers: HeaderMap,
    Query(p): Query<ListWatchParams>,
    Query(write): Query<WriteParams>,
    // DELETE carries its dry-run in a `DeleteOptions` BODY, not the query
    // string — see [`DryRun::for_delete`]. Extracted LAST because a body
    // extractor consumes the request.
    raw: Bytes,
) -> Result<Response, ApiError> {
    let dry_run = DryRun::for_delete(write.dry_run.as_deref(), &raw)?;
    let policy = write.propagation_policy.as_deref();
    // DELETE on a subresource is invalid — no subresource supports delete
    // (status/scale are get/patch/update only). Typed BadRequest, never a
    // stub Ok.
    if let Some(sub) = &coords.subresource {
        return Err(ApiError::BadRequest(format!(
            "the {sub:?} subresource does not support delete"
        )));
    }
    let h = state.lookup(coords.group_key(), coords.version_key(), &coords.plural)?;
    // Collection path (no object name) → deletecollection when the kind
    // serves it; otherwise the name-required BadRequest is preserved (a
    // kind like Namespace has no CollectionDeleter).
    let Some(name) = coords.name.as_deref() else {
        if h.supports_delete_collection() {
            return do_delete_collection(
                &h,
                coords.namespace.as_deref(),
                &p,
                &crate::removal::Removal::asked(None, policy, write.grace_seconds, &raw)?,
                &user_info.0,
                dry_run,
            )
            .await;
        }
        return Err(ApiError::BadRequest(
            "DELETE requires a resource name (instance path)".into(),
        ));
    };
    do_delete(
        &h,
        coords.namespace.as_deref(),
        name,
        &headers,
        &crate::removal::Removal::asked(p.precondition()?, policy, write.grace_seconds, &raw)?,
        &user_info.0,
        dry_run,
    )
    .await
}

#[cfg(test)]
mod tests {

    use super::*;

    /// `lookup_core(p)` IS `lookup("", "v1", p)` — the fold the refactor
    /// asserts. Both resolvers key on the SAME `("", "v1", p)` triple AND
    /// render the SAME `Status` body on a miss, so collapsing the two old
    /// route families onto one resolver is byte-identical for the core
    /// case the `endpointss`-style tests exercise. Proven against an empty
    /// handler set (the miss path) — both calls produce the identical
    /// core-miss message; the grouped call produces the distinct grouped
    /// message.
    #[test]
    fn lookup_core_folds_into_lookup() {
        let state = RouterState::new(Vec::new());

        // The Ok type (`Arc<dyn ResourceHandler>`) is not `Debug`, so
        // extract the miss error by match rather than `unwrap_err()`.
        let msg = |r: Result<Arc<dyn ResourceHandler>, ApiError>| match r {
            Err(e) => e.to_string(),
            Ok(_) => panic!("expected a NotFound miss against the empty handler set"),
        };

        let via_core = msg(state.lookup_core("pods"));
        let via_full = msg(state.lookup("", "v1", "pods"));
        assert_eq!(
            via_core, via_full,
            "lookup_core(p) == lookup(\"\", \"v1\", p): same Status body"
        );
        assert_eq!(
            via_core, "resource not found: unknown core kind plural: pods",
            "core-miss message text is preserved byte-for-byte",
        );

        // The grouped miss keeps its DISTINCT message — the message branch
        // on `group.is_empty()` is what makes the fold behavior-preserving.
        let grouped = msg(state.lookup("apps", "v1", "deployments"));
        assert_eq!(
            grouped,
            "resource not found: unknown kind: apps/v1/deployments",
        );
        assert_ne!(grouped, via_core);
    }

    // ── runtime-mutable dispatch table (ArcSwap register/unregister) ─────
    //
    // A minimal `ResourceHandler` carrying only its GVK + plural. The
    // routing-table assertions exercise ONLY the sync identity methods
    // (`group`/`version`/`plural`/…); the async CRUD/watch methods are
    // never called here, so they return a typed `ApiError` (NOT a panic /
    // `unimplemented!()` — per the no-stub discipline, an unexercised
    // surface returns a typed error, never a silent wrong answer).

    struct FakeHandler {
        group: String,
        version: String,
        kind: String,
        plural: String,
        namespaced: bool,
        short_names: Vec<&'static str>,
        singular: &'static str,
        /// What `watch_stream` serves, for the tests that drive a watch.
        watch: std::sync::Mutex<FakeWatch>,
    }

    /// What a [`FakeHandler`]'s `watch_stream` serves.
    enum FakeWatch {
        /// Nothing: the typed not-exercised error.
        Unused,
        /// One pre-built stream, handed out once.
        Once(Option<WatchStream>),
        /// A store history, opened afresh at every resume point.
        History(FakeHistory),
    }

    /// A store history a watch can open, and re-open, at any revision.
    ///
    /// Each open registers a real store `WatchStream` over the changes past
    /// its resume point, `buffer` slots deep, as the store's own
    /// `register_captured` does. The registry is dropped at once, so a
    /// stream whose replay fits closes cleanly after it: "caught up".
    struct FakeHistory {
        changes: Vec<engenho_store::Change>,
        buffer: usize,
        /// What every open after the first meets.
        reopen: Reopen,
        /// Every resume point the watch was opened at, in order.
        opened: Vec<ResumePoint>,
    }

    /// What a [`FakeHistory`] does with every open after the first.
    #[derive(Clone, Copy)]
    enum Reopen {
        /// Serves it like the first.
        Serve,
        /// History below this revision was compacted after the first open.
        CompactedBelow(Revision),
        /// The store stopped: the handler cannot open a watch at all.
        Fail,
    }

    impl FakeHistory {
        /// More opens than any test's history can need: a watch that
        /// re-opens this often is re-opening in a loop.
        const MAX_OPENS: usize = 32;

        fn open(&mut self, from: ResumePoint) -> Result<WatchStart, ApiError> {
            if self.opened.len() >= Self::MAX_OPENS {
                return Err(ApiError::Internal(
                    "fake store: the watch re-opened in a loop".into(),
                ));
            }
            let first = self.opened.is_empty();
            self.opened.push(from);
            let head = self.changes.last().map_or(Revision(10), |c| c.revision);
            let at = match from {
                ResumePoint::At(rev) => rev,
                ResumePoint::MostRecent => head,
            };
            match self.reopen {
                Reopen::Fail if !first => {
                    return Err(ApiError::StorageError("fake store stopped".into()));
                }
                Reopen::CompactedBelow(floor) if !first && at < floor => {
                    let compacted = crate::watch_end::Compacted::try_from(
                        engenho_store::WatchGone::CompactedTooOld {
                            requested: at,
                            compacted: floor,
                        },
                    )
                    .expect("a compaction converts");
                    return Ok(WatchStart::Refused(WatchRefusal::from(compacted)));
                }
                Reopen::Serve | Reopen::CompactedBelow(_) | Reopen::Fail => {}
            }
            let replay = self
                .changes
                .iter()
                .filter(|c| c.revision > at)
                .cloned()
                .collect();
            let opts = engenho_store::WatchOpts {
                from: at,
                buffer: self.buffer,
                bookmark_every: std::time::Duration::ZERO,
                sees_light: true,
            };
            Ok(WatchStart::Streaming(
                engenho_store::watch_backend::WatcherRegistry::new().register_captured(
                    replay,
                    head.max(at),
                    &opts,
                ),
            ))
        }
    }

    impl FakeHandler {
        fn arc(
            group: &str,
            version: &str,
            kind: &str,
            plural: &str,
            namespaced: bool,
        ) -> Arc<dyn ResourceHandler> {
            Arc::new(Self {
                group: group.into(),
                version: version.into(),
                kind: kind.into(),
                plural: plural.into(),
                namespaced,
                short_names: Vec::new(),
                singular: "",
                watch: std::sync::Mutex::new(FakeWatch::Unused),
            })
        }

        /// A core-group, namespaced handler whose `watch_stream` serves
        /// `watch`.
        fn watching(kind: &str, plural: &str, watch: FakeWatch) -> Arc<Self> {
            Arc::new(Self {
                group: String::new(),
                version: "v1".into(),
                kind: kind.into(),
                plural: plural.into(),
                namespaced: true,
                short_names: Vec::new(),
                singular: "",
                watch: std::sync::Mutex::new(watch),
            })
        }

        /// Every resume point the watch was opened at, in order.
        fn opened(&self) -> Vec<ResumePoint> {
            match &*self.watch.lock().expect("fake watch lock") {
                FakeWatch::History(history) => history.opened.clone(),
                FakeWatch::Unused | FakeWatch::Once(_) => Vec::new(),
            }
        }

        fn arc_with_meta(
            group: &str,
            version: &str,
            kind: &str,
            plural: &str,
            namespaced: bool,
            short_names: Vec<&'static str>,
            singular: &'static str,
        ) -> Arc<dyn ResourceHandler> {
            Arc::new(Self {
                group: group.into(),
                version: version.into(),
                kind: kind.into(),
                plural: plural.into(),
                namespaced,
                short_names,
                singular,
                watch: std::sync::Mutex::new(FakeWatch::Unused),
            })
        }
    }

    #[async_trait::async_trait]
    impl ResourceHandler for FakeHandler {
        fn group(&self) -> &str {
            &self.group
        }
        fn version(&self) -> &str {
            &self.version
        }
        fn kind(&self) -> &str {
            &self.kind
        }
        fn plural(&self) -> &str {
            &self.plural
        }
        fn namespaced(&self) -> bool {
            self.namespaced
        }
        fn short_names(&self) -> &[&str] {
            &self.short_names
        }
        fn singular_name(&self) -> &str {
            self.singular
        }
        async fn get(&self, _ns: Option<&str>, _name: &str) -> Result<serde_json::Value, ApiError> {
            Err(ApiError::Internal("fake handler: get not exercised".into()))
        }
        async fn list(&self, _ns: Option<&str>) -> Result<serde_json::Value, ApiError> {
            Err(ApiError::Internal(
                "fake handler: list not exercised".into(),
            ))
        }
        async fn list_at(
            &self,
            _ns: Option<&str>,
            _sel: &crate::params::Selectors,
        ) -> Result<(Vec<serde_json::Value>, engenho_store::Revision), ApiError> {
            Err(ApiError::Internal(
                "fake handler: list_at not exercised".into(),
            ))
        }
        async fn list_page(
            &self,
            _ns: Option<&str>,
            _sel: &crate::params::Selectors,
            _limit: usize,
            _continue_token: Option<engenho_store::ContinueToken>,
        ) -> Result<
            (
                Vec<serde_json::Value>,
                engenho_store::Revision,
                Option<String>,
                Option<u64>,
            ),
            ApiError,
        > {
            Err(ApiError::Internal(
                "fake handler: list_page not exercised".into(),
            ))
        }
        async fn current_revision(&self) -> engenho_store::Revision {
            // The head of a fake history, or where an unused fake stands.
            match self.watch.lock().as_deref() {
                Ok(FakeWatch::History(history)) => {
                    history.changes.last().map_or(Revision(10), |c| c.revision)
                }
                _ => Revision::ZERO,
            }
        }
        async fn watch_stream(
            &self,
            _ns: Option<&str>,
            from: crate::params::ResumePoint,
            _allow_bookmarks: bool,
        ) -> Result<crate::watch_start::WatchStart, ApiError> {
            let not_exercised =
                || ApiError::Internal("fake handler: watch_stream not exercised".into());
            let mut watch = self.watch.lock().map_err(|_| not_exercised())?;
            match &mut *watch {
                FakeWatch::Unused => Err(not_exercised()),
                FakeWatch::Once(stream) => stream
                    .take()
                    .map(WatchStart::Streaming)
                    .ok_or_else(not_exercised),
                FakeWatch::History(history) => history.open(from),
            }
        }
        async fn create(
            &self,
            _ns: Option<&str>,
            _body: crate::object_body::ObjectBody,
            _user_info: &engenho_types::auth::UserInfo,
            _dry_run: crate::params::DryRun,
        ) -> Result<serde_json::Value, ApiError> {
            Err(ApiError::Internal(
                "fake handler: create not exercised".into(),
            ))
        }
        async fn patch(
            &self,
            _ns: Option<&str>,
            _name: &str,
            _patch: serde_json::Value,
            _patch_type: engenho_types::patch::PatchType,
            _apply_opts: Option<crate::params::ApplyOptions>,
            _user_info: &engenho_types::auth::UserInfo,
            _dry_run: crate::params::DryRun,
            _fields: &mut crate::field_validation::PatchFields,
        ) -> Result<serde_json::Value, ApiError> {
            Err(ApiError::Internal(
                "fake handler: patch not exercised".into(),
            ))
        }
        async fn delete(
            &self,
            _ns: Option<&str>,
            _name: &str,
            _user_info: &engenho_types::auth::UserInfo,
            _dry_run: crate::params::DryRun,
        ) -> Result<serde_json::Value, ApiError> {
            Err(ApiError::Internal(
                "fake handler: delete not exercised".into(),
            ))
        }
        async fn delete_with_precondition(
            &self,
            _ns: Option<&str>,
            _name: &str,
            _how: &crate::removal::Removal,
            _user_info: &engenho_types::auth::UserInfo,
            _dry_run: crate::params::DryRun,
        ) -> Result<serde_json::Value, ApiError> {
            Err(ApiError::Internal(
                "fake handler: delete_with_precondition not exercised".into(),
            ))
        }
    }

    // ── how a streaming watch ends, or resumes (T3.7) ────────────────────
    //
    // Each test drives `watch_response` over a real store `WatchStream`
    // whose replay overflows a tiny buffer, and reads the whole body. The
    // watch opens at revision 10; the replay is revisions 11.. and the
    // buffer holds two, so the store delivers 11 and 12 and then reports
    // `Overflow { last_seen: 12 }`.

    /// A create of `kind` `name` at `rev`, as the store's history holds it.
    fn created(kind: &str, name: &str, rev: u64) -> engenho_store::Change {
        engenho_store::Change {
            revision: Revision(rev),
            key: engenho_store::ResourceKey::namespaced("", "v1", kind, "default", name),
            kind: engenho_store::ChangeKind::Put,
            value: serde_json::json!({
                "metadata": {"name": name, "namespace": "default", "resourceVersion": rev.to_string()}
            }),
            prior: None,
            version_meta: engenho_store::VersionMeta::created_at(Revision(rev)),
        }
    }

    /// A stream opened at revision 10 over `replay`, with room for two
    /// signals: it overflows at the third.
    fn overflowing(replay: Vec<engenho_store::Change>) -> WatchStream {
        let opts = engenho_store::WatchOpts {
            from: Revision(10),
            buffer: 2,
            bookmark_every: std::time::Duration::ZERO,
            sees_light: true,
        };
        let boundary = replay.last().map_or(Revision(10), |c| c.revision);
        engenho_store::watch_backend::WatcherRegistry::new()
            .register_captured(replay, boundary, &opts)
    }

    /// A Pod handler over `changes`, opened afresh with a two-slot buffer at
    /// every resume point.
    fn pod_history(changes: Vec<engenho_store::Change>, reopen: Reopen) -> Arc<FakeHandler> {
        FakeHandler::watching(
            "Pod",
            "pods",
            FakeWatch::History(FakeHistory {
                changes,
                buffer: 2,
                reopen,
                opened: Vec::new(),
            }),
        )
    }

    /// Every line a Pod watch from revision 10 sends before its body ends.
    async fn pod_watch_lines(stream: WatchStream, bookmarks: bool) -> Vec<serde_json::Value> {
        let h = FakeHandler::watching("Pod", "pods", FakeWatch::Once(Some(stream)));
        watch_lines(h, 10, bookmarks).await
    }

    /// Every line a watch from revision `from` over `h` sends before its
    /// body ends.
    async fn watch_lines(
        h: Arc<FakeHandler>,
        from: u64,
        bookmarks: bool,
    ) -> Vec<serde_json::Value> {
        watch_lines_as(h, from, bookmarks, ResponseCodec::Json).await
    }

    async fn watch_lines_as(
        h: Arc<FakeHandler>,
        from: u64,
        bookmarks: bool,
        codec: ResponseCodec,
    ) -> Vec<serde_json::Value> {
        let p = ListWatchParams {
            resource_version: Some(from.to_string()),
            allow_watch_bookmarks: bookmarks,
            ..ListWatchParams::default()
        };
        let resp = watch_response(h, None, p, Selectors::default(), codec)
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "every watch end is in-band");
        let body = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            axum::body::to_bytes(resp.into_body(), usize::MAX),
        )
        .await
        .expect("the watch body ended")
        .unwrap();
        body.split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect()
    }

    const METADATA_ACCEPT: &str = "application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1";
    const METADATA_LIST_ACCEPT: &str =
        "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1";

    fn metadata_codec(accept: &str) -> ResponseCodec {
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, accept.parse().unwrap());
        let codec = ResponseCodec::from_headers(&headers).unwrap();
        assert!(matches!(codec, ResponseCodec::PartialMetadata), "{accept}");
        codec
    }

    fn config_map_change(name: &str, rev: u64) -> engenho_store::Change {
        engenho_store::Change {
            revision: Revision(rev),
            key: engenho_store::ResourceKey::namespaced("", "v1", "ConfigMap", "default", name),
            kind: engenho_store::ChangeKind::Put,
            value: serde_json::json!({
                "kind": "ConfigMap",
                "apiVersion": "v1",
                "metadata": {"name": name, "namespace": "default", "resourceVersion": rev.to_string()},
                "data": {"secret": "body"},
                "spec": {"x": 1}
            }),
            prior: None,
            version_meta: engenho_store::VersionMeta::created_at(Revision(rev)),
        }
    }

    fn assert_metadata_only(object: &serde_json::Value, context: &str) {
        assert_eq!(
            object["kind"], "PartialObjectMetadata",
            "{context}: {object}"
        );
        assert_eq!(
            object["apiVersion"], "meta.k8s.io/v1",
            "{context}: {object}"
        );
        let mut keys: Vec<&str> = object
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["apiVersion", "kind", "metadata"],
            "{context}: {object}"
        );
        assert!(
            object["metadata"]["resourceVersion"].is_string(),
            "{context}: {object}"
        );
    }

    #[tokio::test]
    async fn a_metadata_watch_and_list_carry_only_partial_object_metadata() {
        let list = render_list(
            metadata_codec(METADATA_LIST_ACCEPT),
            &Gvk::new("v1", "ConfigMap"),
            &crate::printer::Printer::for_kind("", "ConfigMap"),
            serde_json::json!({
                "kind": "ConfigMapList",
                "apiVersion": "v1",
                "metadata": {"resourceVersion": "12"},
                "items": [config_map_change("a", 11).value, config_map_change("b", 12).value]
            }),
        )
        .unwrap();
        let list: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(list.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(list["kind"], "PartialObjectMetadataList", "{list}");
        assert_eq!(list["apiVersion"], "meta.k8s.io/v1", "{list}");
        assert_eq!(list["metadata"]["resourceVersion"], "12", "{list}");
        let items = list["items"].as_array().unwrap();
        assert_eq!(items.len(), 2, "{list}");
        for item in items {
            assert_metadata_only(item, "list item");
        }

        let mut registry = engenho_store::watch_backend::WatcherRegistry::new();
        let live = registry.register_captured(
            vec![config_map_change("a", 11), config_map_change("b", 12)],
            Revision(12),
            &engenho_store::WatchOpts {
                from: Revision(10),
                buffer: 16,
                bookmark_every: std::time::Duration::from_nanos(1),
                sees_light: true,
            },
        );
        registry.tick_bookmarks(
            Revision(20),
            tokio::time::Instant::now() + std::time::Duration::from_secs(1),
        );
        drop(registry);
        let overflowed = overflowing(vec![
            config_map_change("a", 11),
            config_map_change("b", 12),
            config_map_change("c", 13),
        ]);

        for (scenario, stream) in [("live bookmark", live), ("overflow end", overflowed)] {
            let h = FakeHandler::watching("ConfigMap", "configmaps", FakeWatch::Once(Some(stream)));
            let lines = watch_lines_as(h, 10, true, metadata_codec(METADATA_ACCEPT)).await;
            assert_eq!(
                line_types(&lines),
                ["ADDED", "ADDED", "BOOKMARK"],
                "{scenario}: {lines:?}"
            );
            for line in &lines {
                assert_metadata_only(&line["object"], scenario);
            }
        }
    }

    fn line_types(lines: &[serde_json::Value]) -> Vec<&str> {
        lines.iter().map(|l| l["type"].as_str().unwrap()).collect()
    }

    fn line_rv(line: &serde_json::Value) -> &str {
        line["object"]["metadata"]["resourceVersion"]
            .as_str()
            .unwrap()
    }

    /// `kubectl get -w` sends one `Accept` for its list and its watch: every
    /// line is a Table, the bookmark that ends an overflow too.
    #[tokio::test]
    async fn a_table_watch_sends_every_line_as_a_one_row_table() {
        let stream = overflowing(vec![
            config_map_change("a", 11),
            config_map_change("b", 12),
            config_map_change("c", 13),
        ]);
        let h = FakeHandler::watching("ConfigMap", "configmaps", FakeWatch::Once(Some(stream)));
        let mut headers = HeaderMap::new();
        headers.insert(
            ACCEPT,
            "application/json;as=Table;v=v1;g=meta.k8s.io,application/json"
                .parse()
                .unwrap(),
        );
        let codec = ResponseCodec::from_headers(&headers).unwrap();
        let lines = watch_lines_as(h, 10, true, codec).await;
        assert_eq!(line_types(&lines), ["ADDED", "ADDED", "BOOKMARK"]);
        for (line, (name, revision)) in lines.iter().zip([("a", "11"), ("b", "12"), ("", "12")]) {
            let table = &line["object"];
            assert_eq!(table["kind"], "Table", "{line}");
            assert_eq!(line_rv(line), revision, "{line}");
            assert_eq!(table["rows"].as_array().unwrap().len(), 1, "{line}");
            if !name.is_empty() {
                assert_eq!(table["rows"][0]["cells"][0], name, "{line}");
            }
        }
        assert!(lines[0]["object"]["columnDefinitions"].is_array());
        assert!(lines[1]["object"]["columnDefinitions"].is_null());
    }

    /// Upstream's cacher ends a watcher that fell behind with a bookmark at
    /// the last revision it dispatched and a clean close; the client resumes
    /// from there. The `ConfigMap` at 12 was filtered out of this Pod watch,
    /// and the bookmark still moves the client past it.
    #[tokio::test]
    async fn an_overflow_after_progress_ends_with_a_bookmark_at_last_seen_and_a_clean_close() {
        let stream = overflowing(vec![
            created("Pod", "p", 11),
            created("ConfigMap", "c", 12),
            created("Pod", "q", 13),
        ]);
        let lines = pod_watch_lines(stream, true).await;
        assert_eq!(line_types(&lines), ["ADDED", "BOOKMARK"], "{lines:?}");
        assert_eq!(line_rv(&lines[0]), "11");
        assert_eq!(
            line_rv(&lines[1]),
            "12",
            "the bookmark is at the store's last_seen"
        );
        assert_eq!(lines[1]["object"]["kind"], "Pod");
        assert_eq!(lines[1]["object"]["apiVersion"], "v1");
    }

    /// A client that did not ask for bookmarks resumes from the last event
    /// it was sent, so the watch just closes after it.
    #[tokio::test]
    async fn an_overflow_after_progress_without_bookmarks_is_a_clean_close() {
        let stream = overflowing(vec![
            created("Pod", "p", 11),
            created("Pod", "q", 12),
            created("Pod", "r", 13),
        ]);
        let lines = pod_watch_lines(stream, false).await;
        assert_eq!(line_types(&lines), ["ADDED", "ADDED"], "{lines:?}");
        assert_eq!(line_rv(&lines[1]), "12");
    }

    /// Every revision the store delivered was filtered out, and the client
    /// asked for no bookmarks, so nothing on the wire can move it past them.
    /// Ending the watch would send it back to 10, into the same replay and
    /// the same overflow. The router resumes the store watch at each
    /// overflow's `last_seen` instead, each time strictly further on, and
    /// the client gets the Pod past all of it without a break.
    #[tokio::test]
    async fn an_overflow_of_filtered_history_resumes_the_store_watch_and_reaches_past_it() {
        let mut changes: Vec<_> = (11..=17)
            .map(|rev| created("ConfigMap", "c", rev))
            .collect();
        changes.push(created("Pod", "p", 18));
        let h = pod_history(changes, Reopen::Serve);
        let lines = watch_lines(h.clone(), 10, false).await;
        assert_eq!(line_types(&lines), ["ADDED"], "{lines:?}");
        assert_eq!(line_rv(&lines[0]), "18");
        assert_eq!(
            h.opened(),
            [10, 12, 14, 16].map(|rev| ResumePoint::At(Revision(rev))),
            "one open, then a resume at every overflow's last_seen"
        );
    }

    /// The client's resume point after a watch: the newest revision a line
    /// carried, or where it started when none did.
    fn resume_after(from: u64, lines: &[serde_json::Value]) -> u64 {
        lines
            .iter()
            .filter(|l| l["type"] != "ERROR")
            .map(|l| line_rv(l).parse::<u64>().unwrap())
            .max()
            .unwrap_or(from)
    }

    /// The loop a no-progress 429 made: the store's replay is decided by
    /// history alone, so a client that retries from where the watch left it
    /// meets the same end. Watch the same history twice, the second time
    /// from where the first left the client: the client has moved, and the
    /// second watch does not end the way the first did.
    #[tokio::test]
    async fn retrying_from_where_a_watch_left_the_client_never_meets_the_same_end() {
        let history = || {
            vec![
                created("ConfigMap", "a", 11),
                created("ConfigMap", "b", 12),
                created("ConfigMap", "c", 13),
                created("Pod", "p", 14),
            ]
        };
        for bookmarks in [false, true] {
            let first = watch_lines(pod_history(history(), Reopen::Serve), 10, bookmarks).await;
            let resume = resume_after(10, &first);
            let second =
                watch_lines(pod_history(history(), Reopen::Serve), resume, bookmarks).await;
            assert_ne!(first, second, "bookmarks={bookmarks}: the same end twice");
            assert!(
                resume > 10,
                "bookmarks={bookmarks}: the client is left where it started: {first:?}"
            );
            assert!(
                resume_after(resume, &second) >= resume,
                "bookmarks={bookmarks}: {second:?}"
            );
        }
    }

    /// A resume point the store compacted away while the watch was
    /// filtering its way forward ends the watch with the 410 a re-watch
    /// from there would get.
    #[tokio::test]
    async fn a_resume_below_the_compaction_floor_ends_with_the_410_a_rewatch_would_get() {
        let h = pod_history(
            vec![
                created("ConfigMap", "a", 11),
                created("ConfigMap", "b", 12),
                created("ConfigMap", "c", 13),
                created("Pod", "p", 14),
            ],
            Reopen::CompactedBelow(Revision(13)),
        );
        let lines = watch_lines(h.clone(), 10, false).await;
        assert_eq!(line_types(&lines), ["ERROR"], "{lines:?}");
        let status = &lines[0]["object"];
        assert_eq!(status["code"], 410, "{status}");
        assert_eq!(status["reason"], "Expired");
        assert_eq!(status["message"], "too old resource version: 12 (13)");
        assert_eq!(
            h.opened(),
            [10, 12].map(|rev| ResumePoint::At(Revision(rev)))
        );
    }

    /// A store that cannot open the resumed watch at all: the watch says so
    /// in-band, with the Status the same error carries over HTTP.
    #[tokio::test]
    async fn a_resume_the_store_cannot_open_ends_with_its_error_in_band() {
        let h = pod_history(
            vec![
                created("ConfigMap", "a", 11),
                created("ConfigMap", "b", 12),
                created("ConfigMap", "c", 13),
            ],
            Reopen::Fail,
        );
        let lines = watch_lines(h, 10, false).await;
        assert_eq!(line_types(&lines), ["ERROR"], "{lines:?}");
        let status = &lines[0]["object"];
        assert_eq!(status["kind"], "Status");
        assert_eq!(status["code"], 500, "{status}");
        assert_eq!(status["reason"], "ServiceUnavailable");
        assert_eq!(status["message"], "storage error: fake store stopped");
    }

    /// The one overflow a retry can change: the buffer filled with nothing
    /// newer than the stream's opening revision, so timing decided it, not
    /// history. A one-slot buffer holding the bookmark at 10 does that when
    /// the change at 11 arrives. The watch drops that bookmark (it is at the
    /// watch's start, so it moves the client nowhere) and ends with the 429.
    #[tokio::test]
    async fn an_overflow_with_nothing_past_the_opening_revision_ends_with_an_in_band_429() {
        let mut registry = engenho_store::watch_backend::WatcherRegistry::new();
        let opts = engenho_store::WatchOpts {
            from: Revision(10),
            buffer: 1,
            bookmark_every: std::time::Duration::from_millis(1),
            sees_light: true,
        };
        let stream = registry.register_captured(Vec::new(), Revision(10), &opts);
        registry.tick_bookmarks(
            Revision(10),
            tokio::time::Instant::now() + std::time::Duration::from_secs(1),
        );
        registry.fan_change(&created("Pod", "p", 11));
        drop(registry);

        let lines = pod_watch_lines(stream, true).await;
        assert_eq!(line_types(&lines), ["ERROR"], "{lines:?}");
        let status = &lines[0]["object"];
        assert_eq!(status["kind"], "Status");
        assert_eq!(status["code"], 429, "{status}");
        assert_eq!(status["reason"], "TooManyRequests");
        assert_eq!(
            status["details"]["retryAfterSeconds"],
            crate::watch_end::NO_PROGRESS_RETRY_AFTER_SECONDS
        );
    }

    /// The same filtered history with bookmarks requested is progress: the
    /// bookmark at the store's `last_seen` carries the client past it.
    #[tokio::test]
    async fn with_bookmarks_filtered_history_ends_with_a_bookmark_not_a_429() {
        let stream = overflowing(vec![
            created("ConfigMap", "a", 11),
            created("ConfigMap", "b", 12),
            created("ConfigMap", "c", 13),
        ]);
        let lines = pod_watch_lines(stream, true).await;
        assert_eq!(line_types(&lines), ["BOOKMARK"], "{lines:?}");
        assert_eq!(line_rv(&lines[0]), "12");
    }

    #[test]
    fn register_then_lookup_resolves_the_handler() {
        let state = RouterState::new(Vec::new());
        // Empty table → a NotFound miss.
        assert!(state.lookup("example.com", "v1", "widgets").is_err());

        state.register(FakeHandler::arc(
            "example.com",
            "v1",
            "Widget",
            "widgets",
            true,
        ));

        let h = state
            .lookup("example.com", "v1", "widgets")
            .expect("registered Widget handler resolves");
        assert_eq!(h.kind(), "Widget");
        assert_eq!(h.plural(), "widgets");
        assert!(h.namespaced());
    }

    #[test]
    fn unregister_then_lookup_is_notfound() {
        let state = RouterState::new(Vec::new());
        state.register(FakeHandler::arc(
            "example.com",
            "v1",
            "Widget",
            "widgets",
            true,
        ));
        assert!(state.lookup("example.com", "v1", "widgets").is_ok());

        let removed = state.unregister("example.com", "v1", "widgets");
        assert!(removed, "unregister reports the handler was present");

        // Subsequent lookup → typed NotFound with the grouped message. The
        // Ok type (`Arc<dyn ResourceHandler>`) isn't `Debug`, so match
        // rather than `expect_err`.
        match state.lookup("example.com", "v1", "widgets") {
            Err(e) => assert_eq!(
                e.to_string(),
                "resource not found: unknown kind: example.com/v1/widgets"
            ),
            Ok(_) => panic!("unregistered Widget must no longer resolve"),
        }

        // Unregistering again reports false (nothing present).
        assert!(!state.unregister("example.com", "v1", "widgets"));
    }

    #[test]
    fn handler_set_reflects_post_register_snapshot() {
        let state = RouterState::new(Vec::new());
        assert!(state.handler_set().is_empty());
        state.register(FakeHandler::arc(
            "example.com",
            "v1",
            "Widget",
            "widgets",
            true,
        ));
        let set = state.handler_set();
        assert_eq!(set.len(), 1);
        assert_eq!(set[0].group(), "example.com");
        assert_eq!(set[0].plural(), "widgets");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_register_from_two_tasks_both_land() {
        // rcu (read-copy-update) is lost-write-safe: two tasks each
        // registering a DISTINCT handler must BOTH be present afterward
        // even if their clone-insert-swaps race (the loser of a swap retries
        // against the winner's map). A naive `load → clone → store` would
        // drop one.
        let state = RouterState::new(Vec::new());
        let s1 = state.clone();
        let s2 = state.clone();
        let t1 = tokio::spawn(async move {
            for i in 0..50 {
                let plural = format!("widgets{i}");
                s1.register(FakeHandler::arc(
                    "a.example.com",
                    "v1",
                    "Widget",
                    Box::leak(plural.into_boxed_str()),
                    true,
                ));
            }
        });
        let t2 = tokio::spawn(async move {
            for i in 0..50 {
                let plural = format!("gadgets{i}");
                s2.register(FakeHandler::arc(
                    "b.example.com",
                    "v1",
                    "Gadget",
                    Box::leak(plural.into_boxed_str()),
                    false,
                ));
            }
        });
        t1.await.unwrap();
        t2.await.unwrap();

        // All 100 distinct registrations survived (no lost write).
        assert_eq!(
            state.handler_set().len(),
            100,
            "no lost write under racing rcu"
        );
        assert!(state.lookup("a.example.com", "v1", "widgets0").is_ok());
        assert!(state.lookup("b.example.com", "v1", "gadgets49").is_ok());
    }

    #[test]
    fn registered_handler_carries_metadata_into_handler_set() {
        // The metadata (shortNames / singular) a registered handler carries
        // flows through `handler_set()` for discovery to fold — this is the
        // load-bearing wiring for `kubectl get wd` short-name resolution.
        let state = RouterState::new(Vec::new());
        state.register(FakeHandler::arc_with_meta(
            "example.com",
            "v1",
            "Widget",
            "widgets",
            true,
            vec!["wd"],
            "widget",
        ));
        let set = state.handler_set();
        assert_eq!(set.len(), 1);
        assert_eq!(set[0].short_names(), &["wd"]);
        assert_eq!(set[0].singular_name(), "widget");
    }

    #[test]
    fn discovery_group_resources_folds_registered_widget() {
        // build_group_resources folds the live ArcSwap snapshot → a
        // dynamically-registered Widget handler appears as a `widgets` row
        // with its shortNames + singular. This is exactly what drives
        // `kubectl api-resources --api-group=example.com`.
        let state = RouterState::new(Vec::new());
        state.register(FakeHandler::arc_with_meta(
            "example.com",
            "v1",
            "Widget",
            "widgets",
            true,
            vec!["wd"],
            "widget",
        ));
        let list = crate::discovery::build_group_resources(&state, "example.com", "v1")
            .expect("example.com/v1 resource list present after register");
        assert_eq!(list.group_version, "example.com/v1");
        assert_eq!(list.resources.len(), 1);
        let r = &list.resources[0];
        assert_eq!(r.name, "widgets");
        assert_eq!(r.singular_name, "widget");
        assert!(r.namespaced);
        assert_eq!(r.short_names, vec!["wd".to_string()]);
        assert!(r.verbs.iter().any(|v| v == "watch"));

        // And the group shows up in /apis (build_api_groups).
        let groups = crate::discovery::build_api_groups(&state);
        assert!(groups.groups.iter().any(|g| g.name == "example.com"));
    }
}

#[cfg(test)]
mod token_subresource {
    use super::{
        TOKEN_LIFETIME_DEFAULT_SECS, TOKEN_LIFETIME_MAX_SECS, TOKEN_LIFETIME_MIN_SECS,
        clamp_token_lifetime,
    };
    use engenho_types::generated_v1_34::{RESOURCE_CATALOG, Subresource};

    #[test]
    fn a_default_request_is_inside_the_band_untouched() {
        // If the default ever drifted outside the band the clamp would
        // silently rewrite EVERY token's lifetime, which no caller would see.
        assert_eq!(
            clamp_token_lifetime(TOKEN_LIFETIME_DEFAULT_SECS),
            TOKEN_LIFETIME_DEFAULT_SECS
        );
    }

    #[test]
    fn an_absurd_request_is_clamped_not_honoured() {
        // A year. Honouring it would mint a credential that outlives the
        // cluster; the caller reads the real expiry off status.
        assert_eq!(clamp_token_lifetime(31_536_000), TOKEN_LIFETIME_MAX_SECS);
    }

    #[test]
    fn a_too_short_request_is_raised_to_the_floor() {
        // A token that expires faster than a kubelet can rotate it is a
        // crashloop dressed as a credential.
        assert_eq!(clamp_token_lifetime(1), TOKEN_LIFETIME_MIN_SECS);
        assert_eq!(clamp_token_lifetime(0), TOKEN_LIFETIME_MIN_SECS);
    }

    #[test]
    fn a_negative_request_cannot_mint_an_already_expired_token() {
        // `exp = now + lifetime`, so a negative lifetime would mint a token
        // that is expired at issue — refused by the verifier the instant it is
        // used, presenting as an auth bug rather than a bad request.
        assert!(clamp_token_lifetime(-3600) >= TOKEN_LIFETIME_MIN_SECS);
    }

    /// ★ NEGATIVE CONTROL for the band itself. Without this, both bounds could
    /// be set to the same number and every clamp test above would still pass
    /// while the endpoint served exactly one lifetime.
    #[test]
    fn the_band_is_actually_a_band() {
        assert!(
            TOKEN_LIFETIME_MIN_SECS < TOKEN_LIFETIME_MAX_SECS,
            "a collapsed band serves one lifetime and silently ignores every request"
        );
        assert!(TOKEN_LIFETIME_DEFAULT_SECS >= TOKEN_LIFETIME_MIN_SECS);
        assert!(TOKEN_LIFETIME_DEFAULT_SECS <= TOKEN_LIFETIME_MAX_SECS);
    }

    /// The catalog is the single authority for whether a kind serves `/token`;
    /// the router never matches a kind by name. If this row is lost, the mint
    /// endpoint 404s with no other symptom.
    #[test]
    fn serviceaccount_declares_the_token_subresource() {
        let sa = RESOURCE_CATALOG
            .iter()
            .find(|d| d.kind == "ServiceAccount" && d.group.is_empty())
            .expect("ServiceAccount is cataloged");
        assert!(
            sa.subresources.contains(&Subresource::Token),
            "without this row `kubectl create token` is a 404 and every pod is identity-less"
        );
    }

    /// ★ NEGATIVE CONTROL for the row above: `/token` must NOT be blanket-added
    /// to every kind. A Pod serving `/token` would advertise a mint endpoint
    /// the router cannot satisfy.
    #[test]
    fn pods_do_not_serve_the_token_subresource() {
        let pod = RESOURCE_CATALOG
            .iter()
            .find(|d| d.kind == "Pod" && d.group.is_empty())
            .expect("Pod is cataloged");
        assert!(!pod.subresources.contains(&Subresource::Token));
    }
}

/// T4.1 — every route is classified ONCE, before authz, and authz judges that
/// classification.
#[cfg(test)]
mod request_info_coverage {
    use super::*;

    // ── T4.1: the ONE request classification reaches every route ────────
    //
    // Every test below drives the REAL `build` router (all three layers) with
    // an authorizer that records what it was asked and refuses everything, so
    // no handler body runs and no store is needed. A route reached without a
    // classification answers 500 (authz reads the stored RequestInfo first),
    // so a 403 carrying the expected Attributes proves the route was
    // classified by the request-info layer before authz judged it.

    /// Records every `Attributes` it is handed and returns `NoOpinion`
    /// (RBAC's default-deny), so the request stops at authz with a 403.
    #[derive(Default)]
    struct RecordingDeny {
        seen: std::sync::Mutex<Vec<crate::authz::Attributes>>,
    }

    impl RecordingDeny {
        fn last(&self) -> Option<crate::authz::Attributes> {
            self.seen.lock().expect("recorder mutex").last().cloned()
        }
        fn count(&self) -> usize {
            self.seen.lock().expect("recorder mutex").len()
        }
    }

    #[async_trait::async_trait]
    impl crate::authz::Authorizer for RecordingDeny {
        async fn authorize(&self, attrs: &crate::authz::Attributes) -> crate::authz::Decision {
            self.seen
                .lock()
                .expect("recorder mutex")
                .push(attrs.clone());
            crate::authz::Decision::NoOpinion
        }
    }

    /// The full router over an empty handler set, judged by a [`RecordingDeny`].
    fn recorded_router() -> (Router, Arc<RecordingDeny>) {
        let recorder = Arc::new(RecordingDeny::default());
        let state = green_state().with_authorizer(recorder.clone());
        (build(state), recorder)
    }

    /// A router whose health endpoints answer 200, so a status other than
    /// 200 on them comes from the layer under test, not from the health
    /// check itself (an unwired router is red on every health endpoint).
    fn green_state() -> RouterState {
        RouterState::new(Vec::new()).with_liveness_source(Arc::new(
            crate::health::FixedLiveness::all_alive(&["test-child"]),
        ))
    }

    /// A concrete request path for a route pattern: every `:param` and the
    /// `*rest` tail filled with a plausible resource-shaped value.
    fn concrete_path(pattern: &str) -> String {
        pattern
            .replace(":group", "apps")
            .replace(":version", "v1")
            .replace("*rest", "namespaces/default/pods")
    }

    async fn send(
        app: &Router,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
    ) -> axum::http::StatusCode {
        use tower::ServiceExt as _;
        let mut req = axum::http::Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            req = req.header(*name, *value);
        }
        let req = req.body(Body::empty()).expect("test request");
        app.clone()
            .oneshot(req)
            .await
            .expect("the router is infallible")
            .status()
    }

    /// What authz must have been handed for `method uri`: the pure
    /// classification of the (already-decoded) path, as the anonymous user.
    fn expected_attrs(method: &str, path: &str, is_watch: bool) -> crate::authz::Attributes {
        crate::authz::Attributes::for_request(
            UserInfo::anonymous(),
            &crate::coords::RequestInfo::from_method_path(method, path, is_watch),
        )
    }

    #[tokio::test]
    async fn every_route_in_the_table_is_classified_before_authz() {
        let (app, recorder) = recorded_router();
        let table = route_table();
        // Positive control: the walk covers the resource catch-alls, not just
        // the static routes around them.
        let patterns: Vec<&str> = table.iter().map(|(p, _)| *p).collect();
        for must in ["/api/v1/*rest", "/apis/:group/:version/*rest", "/healthz"] {
            assert!(patterns.contains(&must), "{must} is in the route table");
        }

        let (mut judged, mut pre_authz) = (0usize, 0usize);
        for pattern in patterns {
            let path = concrete_path(pattern);
            let before = recorder.count();
            let status = send(&app, "GET", &path, &[]).await;
            let info = crate::coords::RequestInfo::from_method_path("GET", &path, false);
            if info.non_resource_url().is_some_and(is_always_allowed) {
                // Pre-authz health/version: authz still READ the stored
                // classification (a missing one is a 500) and let it through.
                assert_eq!(
                    status,
                    StatusCode::OK,
                    "{pattern} ({path}) reached its handler"
                );
                assert_eq!(recorder.count(), before, "{pattern} skips the authorizer");
                pre_authz += 1;
            } else {
                assert_eq!(
                    status,
                    StatusCode::FORBIDDEN,
                    "{pattern} ({path}) was judged"
                );
                assert_eq!(
                    recorder.last(),
                    Some(expected_attrs("GET", &path, false)),
                    "{pattern} was judged on the one classification of {path}"
                );
                judged += 1;
            }
        }
        assert_eq!(
            pre_authz, 4,
            "healthz, livez, readyz and version skip authz"
        );
        assert_eq!(judged + pre_authz, table.len(), "every route was walked");
    }

    #[tokio::test]
    async fn watch_requests_are_classified_as_watches_on_both_catch_alls() {
        let (app, recorder) = recorded_router();
        for (uri, path) in [
            (
                "/api/v1/namespaces/default/pods?watch=true",
                "/api/v1/namespaces/default/pods",
            ),
            (
                "/apis/apps/v1/namespaces/default/deployments?watch=1&timeoutSeconds=5",
                "/apis/apps/v1/namespaces/default/deployments",
            ),
            ("/api/v1/nodes?watch=yes", "/api/v1/nodes"),
        ] {
            assert_eq!(send(&app, "GET", uri, &[]).await, StatusCode::FORBIDDEN);
            let judged = recorder.last().expect("authz ran");
            assert_eq!(judged.verb, "watch", "{uri}");
            assert_eq!(judged, expected_attrs("GET", path, true), "{uri}");
        }
    }

    #[tokio::test]
    async fn websocket_upgrades_are_classified_before_authz() {
        // An upgrade request is classified and judged like any other: the
        // layers wrap the upgrade handshake too. A WebSocket GET on
        // pods/exec is judged as `create`, as upstream does since 1.31.
        let (app, recorder) = recorded_router();
        let upgrade = [
            ("connection", "Upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ];

        let status = send(
            &app,
            "GET",
            "/api/v1/namespaces/default/pods/p1/exec?command=sh&stdin=true",
            &upgrade,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let judged = recorder.last().expect("authz ran");
        assert_eq!(judged.resource, "pods");
        assert_eq!(judged.subresource.as_deref(), Some("exec"));
        assert_eq!(judged.name.as_deref(), Some("p1"));
        assert_eq!(judged.verb, "create");

        // A watch negotiated over a WebSocket (client-go can) is a watch.
        let status = send(
            &app,
            "GET",
            "/api/v1/namespaces/default/pods?watch=true",
            &upgrade,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(recorder.last().map(|a| a.verb).as_deref(), Some("watch"));
    }

    #[tokio::test]
    async fn an_unrouted_path_is_classified_and_judged_too() {
        // The fallback is wrapped by the same layers, so a path no route
        // serves is judged as a non-resource URL rather than slipping past.
        let (app, recorder) = recorded_router();
        assert_eq!(
            send(&app, "GET", "/no/such/route", &[]).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            recorder.last(),
            Some(expected_attrs("GET", "/no/such/route", false))
        );
    }

    #[tokio::test]
    async fn an_encoded_separator_moves_authz_and_routing_together() {
        // `/apis/apps%2Fv1/...` is matched by the router as group `apps/v1`,
        // version `namespaces`. Authz and dispatch both read the DECODED
        // classification instead: deployments in `default`.
        let (app, recorder) = recorded_router();
        let status = send(
            &app,
            "GET",
            "/apis/apps%2Fv1/namespaces/default/deployments",
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let judged = recorder.last().expect("authz ran");
        assert_eq!(judged.group, "apps");
        assert_eq!(judged.version, "v1");
        assert_eq!(judged.resource, "deployments");
        assert_eq!(judged.namespace.as_deref(), Some("default"));
        assert_eq!(judged.verb, "list");
    }

    #[tokio::test]
    async fn a_path_that_is_not_utf8_once_decoded_is_a_typed_400_before_authz() {
        let (app, recorder) = recorded_router();
        assert_eq!(
            send(&app, "GET", "/api/v1/namespaces/default/pods/%FF", &[]).await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(recorder.count(), 0, "nothing unclassifiable reaches authz");
    }

    #[tokio::test]
    async fn without_the_request_info_layer_authz_and_dispatch_fail_closed() {
        // Authz alone, no request-info layer: a typed 500, never a re-parse
        // of the path (and never an allow).
        let recorder = Arc::new(RecordingDeny::default());
        let authorizer: Arc<dyn crate::authz::Authorizer> = recorder.clone();
        let authz_only = build_routes(green_state()).layer(axum::middleware::from_fn(
            move |req: axum::http::Request<Body>, next: axum::middleware::Next| {
                let authorizer = authorizer.clone();
                async move { authz_middleware(authorizer, req, next).await }
            },
        ));
        for uri in ["/healthz", "/api/v1/namespaces/default/pods", "/api"] {
            assert_eq!(
                send(&authz_only, "GET", uri, &[]).await,
                StatusCode::INTERNAL_SERVER_ERROR,
                "{uri}"
            );
        }
        assert_eq!(
            recorder.count(),
            0,
            "an unclassified request is never judged"
        );

        // Dispatch alone: the ResourceCoords / RequestInfo extractors refuse
        // with the same typed 500 rather than reading the route params.
        let bare = build_routes(RouterState::new(Vec::new()));
        for (method, uri) in [
            ("GET", "/api/v1/namespaces/default/pods"),
            (
                "POST",
                "/api/v1/namespaces/default/serviceaccounts/foo/token",
            ),
            ("DELETE", "/apis/apps/v1/namespaces/default/deployments/web"),
        ] {
            assert_eq!(
                send(&bare, method, uri, &[]).await,
                StatusCode::INTERNAL_SERVER_ERROR,
                "{method} {uri}"
            );
        }
    }
}

/// T4.8 — a resolved subresource carries the instance name it targets, so no
/// dispatch arm re-reads `coords.name` and asserts it is present.
#[cfg(test)]
mod audit_trail {
    use super::*;
    use crate::audit::{AuditLimits, AuditLog};
    use axum::http::StatusCode;
    use serde_json::Value;
    use std::path::{Path, PathBuf};

    struct Deny;

    #[async_trait::async_trait]
    impl crate::authz::Authorizer for Deny {
        async fn authorize(&self, _: &crate::authz::Attributes) -> crate::authz::Decision {
            crate::authz::Decision::NoOpinion
        }
    }

    fn base() -> RouterState {
        RouterState::new(Vec::new()).with_liveness_source(Arc::new(
            crate::health::FixedLiveness::all_alive(&["test-child"]),
        ))
    }

    fn logged(state: RouterState, dir: &Path) -> (Router, Arc<AuditLog>, PathBuf) {
        let audit = dir.join("audit");
        let log = Arc::new(AuditLog::open(audit.clone(), AuditLimits::default()));
        (build(state.with_audit_log(log.clone())), log, audit)
    }

    async fn send(
        app: &Router,
        method: &str,
        uri: &str,
        bearer: Option<&str>,
        body: &str,
    ) -> StatusCode {
        use tower::ServiceExt as _;
        let mut req = axum::http::Request::builder().method(method).uri(uri);
        if let Some(token) = bearer {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        let req = req
            .header("content-type", "application/json")
            .body(Body::from(body.to_owned()))
            .expect("test request");
        app.clone()
            .oneshot(req)
            .await
            .expect("the router is infallible")
            .status()
    }

    fn text_of(log: &AuditLog, audit: &Path) -> String {
        log.flush();
        std::fs::read_to_string(audit.join("audit.log")).unwrap_or_default()
    }

    fn events_of(log: &AuditLog, audit: &Path) -> Vec<Value> {
        text_of(log, audit)
            .lines()
            .map(|l| serde_json::from_str(l).expect("one JSON object per line"))
            .collect()
    }

    #[tokio::test]
    async fn a_denied_request_is_recorded_with_who_and_what() {
        let dir = tempfile::tempdir().unwrap();
        let (app, log, audit) = logged(base().with_authorizer(Arc::new(Deny)), dir.path());
        let status = send(
            &app,
            "DELETE",
            "/api/v1/namespaces/prod/secrets/db",
            None,
            "",
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let events = events_of(&log, &audit);
        assert_eq!(events.len(), 1, "{events:?}");
        let ev = &events[0];
        assert_eq!(ev["kind"], "Event");
        assert_eq!(ev["apiVersion"], "audit.k8s.io/v1");
        assert_eq!(ev["verb"], "delete");
        assert_eq!(ev["user"]["username"], "system:anonymous");
        assert_eq!(ev["objectRef"]["resource"], "secrets");
        assert_eq!(ev["objectRef"]["namespace"], "prod");
        assert_eq!(ev["objectRef"]["name"], "db");
        assert_eq!(ev["responseStatus"]["code"], 403);
        assert_eq!(ev["annotations"]["authorization.k8s.io/decision"], "forbid");
    }

    #[tokio::test]
    async fn a_denied_read_of_an_ordinary_resource_is_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let (app, log, audit) = logged(base().with_authorizer(Arc::new(Deny)), dir.path());
        send(&app, "GET", "/api/v1/namespaces/prod/pods", None, "").await;
        let events = events_of(&log, &audit);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["verb"], "list");
    }

    #[tokio::test]
    async fn an_allowed_write_is_recorded_and_an_allowed_read_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let (app, log, audit) = logged(base(), dir.path());
        send(&app, "GET", "/api/v1/namespaces/prod/pods/a", None, "").await;
        send(&app, "GET", "/healthz", None, "").await;
        assert_eq!(events_of(&log, &audit).len(), 0);
        send(&app, "POST", "/api/v1/namespaces/prod/pods", None, "{}").await;
        let events = events_of(&log, &audit);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["verb"], "create");
        assert_eq!(
            events[0]["annotations"]["authorization.k8s.io/decision"],
            "allow"
        );
    }

    #[tokio::test]
    async fn an_allowed_read_of_a_secret_and_a_session_opened_by_get_are_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let (app, log, audit) = logged(base(), dir.path());
        send(&app, "GET", "/api/v1/namespaces/prod/secrets/db", None, "").await;
        send(&app, "GET", "/api/v1/namespaces/prod/pods/a/exec", None, "").await;
        let events = events_of(&log, &audit);
        assert_eq!(events.len(), 2, "{events:?}");
        assert_eq!(events[0]["objectRef"]["resource"], "secrets");
        assert_eq!(events[1]["objectRef"]["subresource"], "exec");
    }

    #[tokio::test]
    async fn no_body_token_or_query_string_reaches_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let (app, log, audit) = logged(base(), dir.path());
        send(
            &app,
            "POST",
            "/api/v1/namespaces/prod/secrets?token=query-credential",
            Some("opaque-bearer-credential"),
            r#"{"kind":"Secret","stringData":{"password":"hunter2"}}"#,
        )
        .await;
        let text = text_of(&log, &audit);
        assert!(text.contains("\"resource\":\"secrets\""), "{text}");
        for leak in ["hunter2", "opaque-bearer-credential", "query-credential"] {
            assert!(!text.contains(leak), "{leak} reached the log: {text}");
        }
    }

    #[tokio::test]
    async fn a_request_authentication_refused_is_recorded_without_its_token() {
        use base64::Engine as _;
        let b64 = |s: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(s.as_bytes());
        let token = [
            b64(r#"{"alg":"RS256","typ":"JWT"}"#),
            b64(r#"{"iss":"https://kubernetes.default.svc","sub":"system:serviceaccount:default:b"}"#),
            b64("not-a-real-signature"),
        ]
        .join(".");
        let dir = tempfile::tempdir().unwrap();
        let (app, log, audit) = logged(base(), dir.path());
        let status = send(
            &app,
            "GET",
            "/api/v1/namespaces/prod/pods",
            Some(&token),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let text = text_of(&log, &audit);
        assert!(!text.contains(&token), "{text}");
        let events = events_of(&log, &audit);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["responseStatus"]["code"], 401);
        assert_eq!(events[0]["user"], serde_json::json!({}));
        assert!(events[0].get("annotations").is_none());
    }

    #[tokio::test]
    async fn an_unclassifiable_request_is_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let (app, log, audit) = logged(base(), dir.path());
        let status = send(&app, "GET", "/api/v1/namespaces/default/pods/%FF", None, "").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let events = events_of(&log, &audit);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["verb"], "get");
        assert_eq!(events[0]["responseStatus"]["code"], 400);
        assert!(events[0].get("objectRef").is_none());
    }

    #[tokio::test]
    async fn a_log_that_cannot_write_does_not_fail_the_request() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("audit"), "a file where the directory goes").unwrap();
        let (app, log, _audit) = logged(base(), dir.path());
        let status = send(&app, "GET", "/api/v1/namespaces/prod/secrets/db", None, "").await;
        assert_ne!(status, StatusCode::INTERNAL_SERVER_ERROR);
        let healthz = send(&app, "GET", "/healthz", None, "").await;
        assert_eq!(healthz, StatusCode::OK);
        log.flush();
        assert_eq!(log.counts().write_failures, 1);
    }

    #[tokio::test]
    async fn metrics_counts_what_became_of_the_events() {
        use http_body_util::BodyExt as _;
        use tower::ServiceExt as _;
        let dir = tempfile::tempdir().unwrap();
        let (app, log, _audit) = logged(base(), dir.path());
        send(&app, "POST", "/api/v1/namespaces/prod/pods", None, "{}").await;
        log.flush();
        let req = axum::http::Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(req).await.unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(
            text.contains("engenho_audit_events_total{result=\"written\"} 1"),
            "{text}"
        );
    }
}

#[cfg(test)]
mod subresource_target {
    use super::*;
    use crate::coords::ResourceCoords;

    /// The cataloged Pod handler (declares `status` + `log`, not `token`).
    /// `resolve_subresource` reads only the descriptor, so the store is never
    /// touched — it exists because a handler cannot be built without one.
    async fn pod_handler() -> Arc<dyn ResourceHandler> {
        let cfg = engenho_store::default_config("router-subresource-target").expect("store config");
        let store = engenho_store::StoreMesh::start(
            1,
            "in-process://1".into(),
            engenho_store::InProcessRouter::new(),
            cfg,
        )
        .await
        .expect("store starts");
        Arc::new(
            crate::handler::StoreBackedHandler::for_kind(Arc::new(store), "Pod")
                .expect("Pod is cataloged"),
        )
    }

    fn pod_coords(name: Option<&str>, subresource: Option<&str>) -> ResourceCoords {
        ResourceCoords {
            group: None,
            version: Some("v1".into()),
            namespace: Some("default".into()),
            plural: "pods".into(),
            name: name.map(Into::into),
            subresource: subresource.map(Into::into),
        }
    }

    #[tokio::test]
    async fn a_declared_subresource_resolves_together_with_its_instance_name() {
        let h = pod_handler().await;
        let coords = pod_coords(Some("web-0"), Some("status"));
        match resolve_subresource(&coords, &h) {
            Ok(Some(target)) => assert_eq!(
                target,
                SubresourceTarget {
                    subresource: Subresource::Status,
                    name: "web-0",
                }
            ),
            Ok(None) => panic!("pods/web-0/status resolved to the base object"),
            Err(e) => panic!("pods/web-0/status is served: {e:?}"),
        }
        let coords = pod_coords(Some("web-1"), Some("log"));
        assert!(matches!(
            resolve_subresource(&coords, &h),
            Ok(Some(SubresourceTarget {
                subresource: Subresource::Log,
                name: "web-1",
            }))
        ));
    }

    #[tokio::test]
    async fn no_subresource_is_the_base_object_path() {
        let h = pod_handler().await;
        assert!(matches!(
            resolve_subresource(&pod_coords(Some("web-0"), None), &h),
            Ok(None)
        ));
        assert!(matches!(
            resolve_subresource(&pod_coords(None, None), &h),
            Ok(None)
        ));
    }

    /// A subresource with no instance name never becomes a target — this is
    /// the state the GET dispatch's old `expect` assumed away.
    #[tokio::test]
    async fn a_subresource_without_an_instance_name_is_a_bad_request() {
        let h = pod_handler().await;
        let coords = pod_coords(None, Some("status"));
        let resolved = resolve_subresource(&coords, &h);
        assert!(
            matches!(resolved, Err(ApiError::BadRequest(_))),
            "a collection-path subresource is a typed 400: {resolved:?}"
        );
    }

    #[tokio::test]
    async fn a_subresource_the_kind_does_not_declare_is_not_found() {
        let h = pod_handler().await;
        let coords = pod_coords(Some("web-0"), Some("token"));
        let resolved = resolve_subresource(&coords, &h);
        assert!(
            matches!(resolved, Err(ApiError::NotFound(_))),
            "Pod does not serve /token: {resolved:?}"
        );
    }
}
