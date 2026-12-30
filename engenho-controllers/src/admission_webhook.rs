//! Dynamic admission webhooks — the apiserver-side call-out to
//! `MutatingWebhookConfiguration` (and the `ValidatingWebhookConfiguration`
//! call path) registered under `admissionregistration.k8s.io/v1`.
//!
//! This is THE brick that lets a service mesh (tatara-mesh) run on engenho:
//! the mesh's sidecar injector (`lareira-enxerto`) is a
//! `MutatingWebhookConfiguration` that intercepts Pod creation and injects the
//! `aresta` proxy sidecar + a SPIRE-agent init container as a base64
//! RFC6902 `JSONPatch`. This module dispatches that call-out and applies the
//! returned patch to the object BEFORE it is persisted — and the kubelet's
//! init-container driver (commit a7810a6) then runs the injected init
//! container. The loop closes.
//!
//! ## Shape (★★ TYPED-SPEC + INTERPRETER TRIPLET — Environment trait)
//!
//! The interpreter is [`MutatingWebhookPlugin`] (an [`AdmissionWebhook`]). Its
//! two side effects are abstracted behind traits so the whole plugin is
//! unit-testable with ZERO network + ZERO store:
//!
//!   1. [`WebhookConfigSource`] — "list the live
//!      `MutatingWebhookConfiguration` objects" (production: read the store;
//!      test: an in-memory list).
//!   2. [`WebhookCaller`] — "POST this `AdmissionReview` JSON to a webhook
//!      endpoint and return its response JSON" (production: HTTPS via reqwest,
//!      lives in the apiserver crate; test: a canned-patch mock).
//!
//! The wire `AdmissionReview` request/response objects are built + read as
//! typed `serde_json::Value` trees (NO `format!()` of JSON — ★★ TYPED
//! EMISSION). The returned base64 `JSONPatch` is decoded + applied through
//! [`engenho_store::patch_apply`]'s RFC6902 engine — the SAME engine the
//! apiserver's `kubectl patch --type=json` path uses (solve-once: no second
//! patch implementation).
//!
//! ## What a webhook is asked
//!
//! Every create, update and delete of an object, whoever makes it: a client
//! through the apiserver, or one of engenho's own controllers making a pod.
//! The mutating ones run first, in the order of their names, each seeing what
//! the ones before it changed; the validating ones then see the object that
//! will be stored. The webhook configurations themselves are never put to a
//! webhook, or a broken one could not be removed.
//!
//! What is written or opened under an object is put to the webhooks whose
//! rules name that part: `pods/status`, `deployments/scale`, `pods/exec`.
//!
//! `matchConditions` are expressions ([`crate::expression`]) over the object
//! as the webhook would be shown it. One that is false means it is not asked;
//! one that has no answer refuses the request, or is passed over where the
//! `failurePolicy` is `Ignore`.
//!
//! A webhook whose rules name one version of a custom kind is asked about an
//! object written in any: it is shown the object in the version it knows, and
//! what it changes is converted back. `matchPolicy: Exact` turns that off.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use async_trait::async_trait;
use base64::Engine as _;
use serde_json::{Value, json};
use thiserror::Error;
use tokio::sync::Mutex;

use engenho_store::patch_apply::{
    Gvk, MockPatchEnv, PatchBody, PatchError, PatchSchemaEnv, apply as apply_patch,
};
use engenho_types::patch::PatchType;

use crate::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Half,
};
use crate::crd_conversion::{Converter, CustomKind, api_version};
use crate::expression::{Condition, ExpressionError, Scope};
pub use crate::label_selector::LabelSelector;
use crate::label_selector::labels_of;
pub use crate::outbound::{
    Destination, MockServiceResolver, ServiceRef, ServiceResolver, StoreServiceResolver,
};

// ═══════════════════════════════════════════════════════════════════════════
//  Typed border — the webhook-configuration shapes we read off the wire.
// ═══════════════════════════════════════════════════════════════════════════

/// A single `MutatingWebhook` entry within a `MutatingWebhookConfiguration`.
///
/// Parsed from the opaque-JSON config object the apiserver stores (the
/// admissionregistration kinds are served as opaque JSON today). A field the
/// config omits takes the K8s default.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MutatingWebhook {
    /// `webhooks[].name` — telemetry + ordering identity.
    pub name: String,
    /// Where to call (`clientConfig`).
    pub client_config: WebhookClientConfig,
    /// `webhooks[].rules` — which (group, version, resource, operation)
    /// requests this webhook intercepts. Empty ⇒ matches nothing.
    pub rules: Vec<RuleWithOperations>,
    /// `webhooks[].failurePolicy` — `Fail` (default) ⇒ a call/parse error
    /// rejects the request; `Ignore` ⇒ the request proceeds unmutated.
    pub failure_policy: FailurePolicy,
    /// `webhooks[].timeoutSeconds` — per-call deadline (default 10, max 30).
    pub timeout_seconds: u32,
    /// `webhooks[].reinvocationPolicy` — `Never` (default) ⇒ called once;
    /// `IfNeeded` ⇒ may be reinvoked if a later webhook mutated the object.
    pub reinvocation_policy: ReinvocationPolicy,
    /// `webhooks[].namespaceSelector` — matched against the labels of the
    /// object's namespace, or of the object when it is a `Namespace`. Any
    /// other cluster-scoped object matches. `None` ⇒ matches all namespaces.
    pub namespace_selector: Option<LabelSelector>,
    /// `webhooks[].objectSelector` — matched against the object and against
    /// what it replaces: either is enough. `None` ⇒ matches all objects.
    pub object_selector: Option<LabelSelector>,
    /// `webhooks[].sideEffects` — whether a dry run may ask it.
    pub quiet_on_dry_run: bool,
    /// `webhooks[].matchPolicy` is `Exact`: only the versions its rules name.
    /// By default a kind they name in one version is asked about in all.
    pub exact: bool,
    /// `webhooks[].matchConditions` — all of them must hold, or the request
    /// goes on without this webhook.
    pub conditions: Vec<Condition>,
}

/// `clientConfig` — how to reach the webhook server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebhookClientConfig {
    /// `clientConfig.url` — a fully-qualified `https://…/path` endpoint.
    pub url: Option<String>,
    /// `clientConfig.service` — a Service of this cluster, dialled at one of
    /// its ready endpoints. A `url`, when also set, takes precedence.
    pub service: Option<ServiceRef>,
    /// `clientConfig.caBundle` — base64 PEM: the only authorities the
    /// webhook's certificate may come from.
    pub ca_bundle: Option<String>,
}

/// One `rules[]` entry — the (apiGroups, apiVersions, resources, operations)
/// match set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuleWithOperations {
    /// `operations` — `CREATE` / `UPDATE` / `DELETE` / `*`.
    pub operations: Vec<String>,
    /// `apiGroups` — `""` (core) / a group / `*`.
    pub api_groups: Vec<String>,
    /// `apiVersions` — `v1` / `*`.
    pub api_versions: Vec<String>,
    /// `resources` — plural resource name (`pods`) / `*` / `pods/*` / `*/*`.
    pub resources: Vec<String>,
    /// `scope` — `Cluster` / `Namespaced` / `*`.
    pub scope: String,
    /// `resourceNames` — of a policy's rule: only these, or any when empty.
    pub names: Vec<String>,
}

impl RuleWithOperations {
    fn takes(
        &self,
        group: &str,
        version: &str,
        resource: &str,
        operation: &str,
        namespaced: bool,
    ) -> bool {
        rule_field_matches(&self.operations, operation)
            && rule_field_matches(&self.api_groups, group)
            && rule_field_matches(&self.api_versions, version)
            && resource_matches(&self.resources, resource)
            && match self.scope.as_str() {
                "Cluster" => !namespaced,
                "Namespaced" => namespaced,
                _ => true,
            }
    }
}

/// The requests somebody wants to hear about.
#[derive(Clone, Copy)]
pub(crate) struct Reach<'a> {
    /// `None` is every request.
    pub(crate) rules: Option<&'a [RuleWithOperations]>,
    pub(crate) excluded: &'a [RuleWithOperations],
    pub(crate) exact: bool,
    pub(crate) namespaces: Option<&'a LabelSelector>,
    pub(crate) objects: Option<&'a LabelSelector>,
}

impl MutatingWebhook {
    fn reach(&self) -> Reach<'_> {
        Reach {
            rules: Some(&self.rules),
            excluded: &[],
            exact: self.exact,
            namespaces: self.namespace_selector.as_ref(),
            objects: self.object_selector.as_ref(),
        }
    }
}

/// `failurePolicy` discriminant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailurePolicy {
    /// Reject the request when the webhook errors (K8s default).
    Fail,
    /// Proceed (unmutated by this webhook) when the webhook errors.
    Ignore,
}

/// `reinvocationPolicy` discriminant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReinvocationPolicy {
    /// Call once (K8s default).
    Never,
    /// May reinvoke if a later webhook mutated the object.
    IfNeeded,
}

// ═══════════════════════════════════════════════════════════════════════════
//  Errors.
// ═══════════════════════════════════════════════════════════════════════════

/// A typed failure from the webhook plugin. NO silent wrong answers — every
/// surface that can't honor a webhook returns one of these; the caller's
/// `failurePolicy` then decides Fail vs Ignore.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum WebhookError {
    /// The [`WebhookCaller`] failed to reach / get a response from the
    /// endpoint (network, TLS, timeout, non-2xx).
    #[error("call to webhook {webhook:?} failed: {message}")]
    CallFailed {
        /// The webhook's `name`.
        webhook: String,
        /// Backend message.
        message: String,
    },
    /// The webhook's `AdmissionReview` response was malformed (missing
    /// `response`, bad `uid`, …).
    #[error("webhook {webhook:?} returned a malformed AdmissionReview: {reason}")]
    BadResponse {
        /// The webhook's `name`.
        webhook: String,
        /// What was wrong.
        reason: String,
    },
    /// The webhook returned a `patchType` other than `JSONPatch`.
    #[error("webhook {webhook:?} returned unsupported patchType {got:?} (only JSONPatch)")]
    UnsupportedPatchType {
        /// The webhook's `name`.
        webhook: String,
        /// The unsupported value.
        got: String,
    },
    /// The base64 `patch` payload failed to decode, or the decoded body was
    /// not a valid RFC6902 op array, or applying it failed.
    #[error("webhook {webhook:?} patch could not be applied: {reason}")]
    PatchApply {
        /// The webhook's `name`.
        webhook: String,
        /// What failed.
        reason: String,
    },
    /// Nothing ready serves the Service the webhook names.
    #[error(
        "webhook {webhook:?} clientConfig.service ({namespace}/{name}) is \
         unresolvable: {reason}"
    )]
    ServiceUnresolvable {
        /// The webhook's `name`.
        webhook: String,
        /// Service namespace.
        namespace: String,
        /// Service name.
        name: String,
        /// Why resolution failed.
        reason: String,
    },
    /// The object cannot be shown in the version the webhook's rules name.
    /// It ends the request whatever the `failurePolicy`: that is about the
    /// webhook, and this is about the kind.
    #[error("webhook {webhook:?} cannot be shown the object: {reason}")]
    Unconvertible {
        /// The webhook's `name`.
        webhook: String,
        /// Why.
        reason: String,
    },
    /// Whether its `matchConditions` hold could not be found out.
    #[error("webhook {webhook:?} matchConditions: {reason}")]
    Condition {
        /// The webhook's `name`.
        webhook: String,
        /// Why.
        reason: ExpressionError,
    },
    /// The `clientConfig` declared neither `url` nor `service` — invalid.
    #[error("webhook {webhook:?} clientConfig declares neither url nor service")]
    NoEndpoint {
        /// The webhook's `name`.
        webhook: String,
    },
}

// ═══════════════════════════════════════════════════════════════════════════
//  The two Environment traits (the testability contract).
// ═══════════════════════════════════════════════════════════════════════════

/// Source of the live `MutatingWebhookConfiguration` objects. Production reads
/// the store; tests pass a static list. Returns the raw opaque-JSON config
/// objects (the plugin parses them into [`MutatingWebhook`]s) — so the source
/// stays a thin "give me the configs" seam with no parsing logic to drift.
#[async_trait]
pub trait WebhookConfigSource: Send + Sync {
    /// Every live `MutatingWebhookConfiguration` object, as stored JSON.
    async fn mutating_configs(&self) -> Vec<Value>;

    /// Every live `ValidatingWebhookConfiguration` object, as stored JSON.
    ///
    /// ★ WHY A SEPARATE ARM AND NOT A REUSE OF THE MUTATING ONE. The two
    /// kinds are stored separately, called at different points in the
    /// pipeline, and mean different things: a mutating webhook may REWRITE
    /// the object, a validating one may only accept or reject it. Serving
    /// validating configs from the mutating list would let a policy webhook
    /// silently rewrite objects, which is precisely the privilege the split
    /// exists to withhold.
    ///
    /// Defaulted to empty so every existing implementor keeps compiling and
    /// behaves exactly as before — an implementor that has not yet been
    /// taught about validating webhooks reports none, rather than
    /// accidentally reporting the mutating ones.
    async fn validating_configs(&self) -> Vec<Value> {
        Vec::new()
    }

    /// The labels of a namespace; `None` when it is not there.
    async fn namespace_labels(&self, _namespace: &str) -> Option<BTreeMap<String, String>> {
        None
    }

    /// What a custom kind is served as.
    async fn custom_kind(&self, _group: &str, _kind: &str) -> Option<CustomKind> {
        None
    }

    /// Every policy of `kind`, and every binding of one.
    async fn policies(&self, _kind: &str) -> (Vec<Value>, Vec<Value>) {
        (Vec::new(), Vec::new())
    }

    /// The schema of a custom kind in one version.
    async fn schema(&self, _group: &str, _version: &str, _kind: &str) -> Option<Value> {
        None
    }

    /// A namespace as it is stored.
    async fn namespace(&self, _namespace: &str) -> Option<Value> {
        None
    }

    /// Every object of a kind, as it is stored, and whether the kind is
    /// namespaced. `None` when nothing serves the kind in that version.
    async fn every_object(
        &self,
        _group: &str,
        _version: &str,
        _kind: &str,
    ) -> Option<(bool, Vec<Value>)> {
        None
    }
}

/// The HTTP(S) call-out seam. Production POSTs the `AdmissionReview` request
/// JSON over HTTPS (reqwest impl in the apiserver crate, honoring
/// `ca_bundle` + `timeout`); tests return a canned response.
#[async_trait]
pub trait WebhookCaller: Send + Sync {
    /// POST `review_request` (a v1 `AdmissionReview`) and return the reply.
    /// With a `ca_bundle` (base64 PEM) the server's certificate must come from
    /// one of its authorities and from no other.
    ///
    /// # Errors
    /// What went wrong, whole: a refused connection, a certificate that does
    /// not verify, a timeout, a reply that is not a 2xx.
    async fn call(
        &self,
        to: &Destination,
        ca_bundle: Option<&str>,
        timeout_seconds: u32,
        review_request: &Value,
    ) -> Result<Value, String>;
}

// ═══════════════════════════════════════════════════════════════════════════
//  Parsing — opaque config JSON → typed MutatingWebhook list.
// ═══════════════════════════════════════════════════════════════════════════

/// Parse a stored `MutatingWebhookConfiguration` object's `webhooks[]` into the
/// typed list. Unparseable/absent fields take the K8s default; a webhook with
/// no name is skipped (it can never be referenced/ordered).
#[must_use]
pub fn parse_mutating_config(config: &Value) -> Vec<MutatingWebhook> {
    let Some(hooks) = config.get("webhooks").and_then(Value::as_array) else {
        return Vec::new();
    };
    hooks.iter().filter_map(parse_one_webhook).collect()
}

fn parse_one_webhook(hook: &Value) -> Option<MutatingWebhook> {
    let name = hook.get("name").and_then(Value::as_str)?.to_string();
    let cc = hook.get("clientConfig").unwrap_or(&Value::Null);
    let client_config = WebhookClientConfig {
        url: cc.get("url").and_then(Value::as_str).map(str::to_string),
        service: cc.get("service").and_then(ServiceRef::read),
        ca_bundle: cc
            .get("caBundle")
            .and_then(Value::as_str)
            .map(str::to_string),
    };
    let rules = parse_rules(hook, "rules");
    let failure_policy = match hook.get("failurePolicy").and_then(Value::as_str) {
        Some("Ignore") => FailurePolicy::Ignore,
        // default + explicit "Fail"
        _ => FailurePolicy::Fail,
    };
    let timeout_seconds = hook
        .get("timeoutSeconds")
        .and_then(Value::as_u64)
        .map_or(10, |t| t.min(30) as u32);
    let reinvocation_policy = match hook.get("reinvocationPolicy").and_then(Value::as_str) {
        Some("IfNeeded") => ReinvocationPolicy::IfNeeded,
        _ => ReinvocationPolicy::Never,
    };
    let namespace_selector = hook.get("namespaceSelector").map(LabelSelector::read);
    let object_selector = hook.get("objectSelector").map(LabelSelector::read);
    Some(MutatingWebhook {
        name,
        client_config,
        rules,
        failure_policy,
        timeout_seconds,
        reinvocation_policy,
        namespace_selector,
        object_selector,
        quiet_on_dry_run: matches!(
            hook.get("sideEffects").and_then(Value::as_str),
            Some("None" | "NoneOnDryRun")
        ),
        exact: hook.get("matchPolicy").and_then(Value::as_str) == Some("Exact"),
        conditions: Condition::listed(hook, "matchConditions"),
    })
}

/// The rules listed under `field`.
pub(crate) fn parse_rules(of: &Value, field: &str) -> Vec<RuleWithOperations> {
    of.get(field)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(parse_rule)
        .collect()
}

fn parse_rule(rule: &Value) -> RuleWithOperations {
    let strs = |key: &str| -> Vec<String> {
        rule.get(key)
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    RuleWithOperations {
        operations: strs("operations"),
        api_groups: strs("apiGroups"),
        api_versions: strs("apiVersions"),
        resources: strs("resources"),
        scope: rule
            .get("scope")
            .and_then(Value::as_str)
            .unwrap_or("*")
            .to_string(),
        names: strs("resourceNames"),
    }
}

// ═══════════════════════════════════════════════════════════════════════════
//  Rule matching.
// ═══════════════════════════════════════════════════════════════════════════

/// Map an [`AdmissionAction`] to its wire `operation` verb.
#[must_use]
pub fn operation_for(action: AdmissionAction) -> &'static str {
    match action {
        AdmissionAction::Put => "CREATE",
        AdmissionAction::Patch => "UPDATE",
        AdmissionAction::Delete => "DELETE",
        AdmissionAction::Connect => "CONNECT",
    }
}

/// A `*` wildcard matches anything; otherwise an exact membership check.
fn rule_field_matches(patterns: &[String], value: &str) -> bool {
    patterns.iter().any(|p| p == "*" || p == value)
}

/// `*` is every resource and none of their subresources; `pods/*` and `*/*`
/// take the object and everything under it.
fn resource_matches(patterns: &[String], resource: &str) -> bool {
    let (resource, part) = resource.split_once('/').unwrap_or((resource, ""));
    patterns.iter().any(|p| {
        let (of, under) = p.split_once('/').unwrap_or((p, ""));
        (of == "*" || of == resource) && (under == part || under == "*")
    })
}

/// Does `webhook`'s `rules` match `(group, version, resource, operation)`?
/// A part of a resource is `pods/exec`.
/// A webhook matches if ANY of its rules matches on every axis.
#[must_use]
pub fn rules_match(
    webhook: &MutatingWebhook,
    group: &str,
    version: &str,
    resource: &str,
    operation: &str,
    namespaced: bool,
) -> bool {
    webhook
        .rules
        .iter()
        .any(|r| r.takes(group, version, resource, operation, namespaced))
}

// ═══════════════════════════════════════════════════════════════════════════
//  AdmissionReview request build + response read (typed serde_json — no format!)
// ═══════════════════════════════════════════════════════════════════════════

fn options(kind: &str) -> Value {
    json!({ "apiVersion": "meta.k8s.io/v1", "kind": kind })
}

/// Build a v1 `AdmissionReview` request object for `request` targeting
/// `resource` (the plural). `uid` is the per-call correlation id. `asked_in`
/// is the version the client wrote, where the object is shown in another.
#[must_use]
pub fn build_admission_review(
    request: &AdmissionRequest,
    resource: &str,
    asked_in: &str,
    uid: &str,
) -> Value {
    let key = &request.key;
    let user = &request.user_info;
    let sent = request.under.as_ref().and_then(|u| u.sends);
    let key = &match sent {
        Some(sent) => engenho_store::resource::ResourceKey {
            group: sent.group.into(),
            version: sent.version.into(),
            kind: sent.kind.into(),
            ..key.clone()
        },
        None => key.clone(),
    };
    let kind = json!({ "group": key.group, "version": key.version, "kind": key.kind });
    let of = &request.key;
    let request_kind = match sent {
        Some(_) => kind.clone(),
        None => json!({ "group": of.group, "version": asked_in, "kind": of.kind }),
    };
    let request_resource = json!({ "group": of.group, "version": asked_in, "resource": resource });
    let resource = json!({ "group": of.group, "version": of.version, "resource": resource });
    let mut asked = json!({
        "uid": uid,
        "kind": kind,
        "resource": resource,
        "requestKind": request_kind,
        "requestResource": request_resource,
        "name": key.name,
        "operation": operation_for(request.action),
        "userInfo": {
            "username": user.username,
            "uid": user.uid,
            "groups": user.groups,
            "extra": user.extra,
        },
        "object": typed(request.value.as_ref(), key),
        "oldObject": typed(request.current.as_ref(), key),
        "dryRun": request.dry_run,
        "options": match request.action {
            AdmissionAction::Put => options("CreateOptions"),
            AdmissionAction::Patch => options("UpdateOptions"),
            AdmissionAction::Delete => options("DeleteOptions"),
            AdmissionAction::Connect => Value::Null,
        },
    });
    if let Some(under) = &request.under {
        asked["subResource"] = json!(under.subresource);
        asked["requestSubResource"] = json!(under.subresource);
    }
    if let Some(namespace) = &key.namespace {
        asked["namespace"] = json!(namespace);
    }
    json!({
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "request": asked,
    })
}

/// `object` as the wire carries it: a webhook decodes by `kind` and
/// `apiVersion`, which a stored object need not hold.
fn typed(object: Option<&Value>, key: &engenho_store::resource::ResourceKey) -> Value {
    let Some(mut object) = object.cloned() else {
        return Value::Null;
    };
    if let Some(fields) = object.as_object_mut() {
        let version = api_version(&key.group, &key.version);
        fields.entry("apiVersion").or_insert_with(|| json!(version));
        fields.entry("kind").or_insert_with(|| json!(key.kind));
    }
    object
}

/// The parsed `response` half of a webhook's `AdmissionReview`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebhookResponse {
    /// `response.uid` (should echo the request uid).
    pub uid: String,
    /// `response.allowed`.
    pub allowed: bool,
    /// `response.status.message` when denied, else its `reason`.
    pub message: Option<String>,
    /// `response.warnings`, for whoever sent the request.
    pub warnings: Vec<String>,
    /// `response.patch` decoded + base64-decoded → RFC6902 op array, IF the
    /// webhook returned a `JSONPatch`. `None` if no patch.
    pub patch: Option<Value>,
}

/// Read the `response` half of a webhook's `AdmissionReview`, decoding +
/// base64-decoding any `JSONPatch`.
///
/// # Errors
/// [`WebhookError::BadResponse`] for a missing/malformed response;
/// [`WebhookError::UnsupportedPatchType`] for a non-JSONPatch patchType;
/// [`WebhookError::PatchApply`] for a base64/JSON decode failure on the patch.
pub fn read_admission_review(
    webhook_name: &str,
    review: &Value,
) -> Result<WebhookResponse, WebhookError> {
    let resp = review
        .get("response")
        .ok_or_else(|| WebhookError::BadResponse {
            webhook: webhook_name.to_string(),
            reason: "missing `response`".into(),
        })?;
    let uid = resp
        .get("uid")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let allowed = resp
        .get("allowed")
        .and_then(Value::as_bool)
        .ok_or_else(|| WebhookError::BadResponse {
            webhook: webhook_name.to_string(),
            reason: "missing/non-bool `response.allowed`".into(),
        })?;
    // Upstream says the reason of a denial that has no message.
    let message = ["message", "reason"].into_iter().find_map(|said| {
        resp.get("status")?
            .get(said)?
            .as_str()
            .filter(|said| !said.is_empty())
            .map(String::from)
    });

    // A patch is present only when `patch` is set; its type MUST be JSONPatch.
    let patch = match resp.get("patch").and_then(Value::as_str) {
        None | Some("") => None,
        Some(b64) => {
            let patch_type = resp
                .get("patchType")
                .and_then(Value::as_str)
                .unwrap_or("JSONPatch");
            if patch_type != "JSONPatch" {
                return Err(WebhookError::UnsupportedPatchType {
                    webhook: webhook_name.to_string(),
                    got: patch_type.to_string(),
                });
            }
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(b64)
                .map_err(|e| WebhookError::PatchApply {
                    webhook: webhook_name.to_string(),
                    reason: format!("base64 decode: {e}"),
                })?;
            let ops: Value =
                serde_json::from_slice(&decoded).map_err(|e| WebhookError::PatchApply {
                    webhook: webhook_name.to_string(),
                    reason: format!("patch JSON parse: {e}"),
                })?;
            Some(ops)
        }
    };

    Ok(WebhookResponse {
        uid,
        allowed,
        message,
        warnings: resp
            .get("warnings")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|one| one.as_str().map(str::to_string))
            .collect(),
        patch,
    })
}

/// Apply a webhook's RFC6902 op array (already decoded) to `object`, returning
/// the mutated object. Reuses the apiserver's canonical json-patch engine.
///
/// # Errors
/// [`WebhookError::PatchApply`] when the ops don't form a valid RFC6902 array
/// or applying them fails.
pub fn apply_webhook_patch(
    webhook_name: &str,
    object: &Value,
    ops: &Value,
    gvk: &Gvk,
) -> Result<Value, WebhookError> {
    json_patched(object, ops, gvk).map_err(|e| WebhookError::PatchApply {
        webhook: webhook_name.to_string(),
        reason: e.to_string(),
    })
}

/// `object` with the operations of a JSON patch done to it.
pub(crate) fn json_patched(object: &Value, ops: &Value, gvk: &Gvk) -> Result<Value, PatchError> {
    let body = PatchBody::from_raw(PatchType::Json, ops.clone())?;
    // json-patch is pure (touches no schema env) — the mock env is never
    // consulted; pass one to satisfy the signature.
    let env: &dyn PatchSchemaEnv = &MockPatchEnv::new();
    apply_patch(PatchType::Json, object, &body, env, gvk)
}

// ═══════════════════════════════════════════════════════════════════════════
//  The plugin — an AdmissionWebhook composing the two seams.
// ═══════════════════════════════════════════════════════════════════════════

/// A `(group, version, kind) -> plural` resolver. Boxed so the plugin stays
/// object-safe; production wires the generated-catalog pluralizer, tests pass a
/// closure.
pub type Pluralizer = Box<dyn Fn(&str, &str, &str) -> Option<String> + Send + Sync>;

/// What is done with what the webhooks answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Asks {
    /// It holds, as upstream's does.
    #[default]
    Enforce,
    /// Each is asked as a dry run while the write goes on, and what it would
    /// have refused or changed is logged, once for each case.
    Audit,
    /// None is asked.
    Off,
}

/// Puts an object to the webhooks installed in the cluster.
///
/// It must come last in its chain: the validating webhooks judge the object
/// as it will be stored, so nothing may change it after them.
pub struct MutatingWebhookPlugin {
    source: Arc<dyn WebhookConfigSource>,
    caller: Arc<dyn WebhookCaller>,
    /// Finds the server behind a `clientConfig.service`.
    resolver: Arc<dyn ServiceResolver>,
    /// The plural of a built-in kind, for the rules and for
    /// `AdmissionReview.request.resource`. A custom kind's comes from the
    /// source.
    pluralize: Pluralizer,
    asks: Asks,
    half: Option<Half>,
    asked: AtomicU64,
    said: Arc<StdMutex<BTreeSet<String>>>,
}

/// Finds no Service.
struct Nowhere;

#[async_trait]
impl ServiceResolver for Nowhere {
    async fn address(&self, _: &ServiceRef) -> Result<std::net::SocketAddr, String> {
        Err("no service resolver wired (supply clientConfig.url instead)".to_string())
    }
}

/// What every webhook is told about one request.
pub(crate) struct Occasion {
    /// The version the object was written in. A controller's key names the
    /// one the kind is kept under, which says nothing about the object.
    pub(crate) version: String,
    custom: Option<CustomKind>,
    pub(crate) resource: String,
    /// The resource as a rule names it: `pods`, `pods/exec`.
    pub(crate) named: String,
    pub(crate) operation: &'static str,
    /// `None` for a cluster-scoped object that is not a `Namespace`: a
    /// namespace selector does not apply to it.
    namespace: Option<BTreeMap<String, String>>,
}

impl Occasion {
    /// The version somebody is asked in, when they are asked at all: the
    /// object's own if their rules name it, else another the kind has.
    pub(crate) fn asked_in(
        &self,
        reach: &Reach<'_>,
        request: &AdmissionRequest,
        object: Option<&Value>,
    ) -> Option<String> {
        let key = &request.key;
        let taken = |rules: &[RuleWithOperations], version: &str| {
            rules.iter().any(|rule| {
                rule.takes(
                    &key.group,
                    version,
                    &self.named,
                    self.operation,
                    key.namespace.is_some(),
                ) && (rule.names.is_empty() || rule.names.contains(&key.name))
            })
        };
        let others = self
            .custom
            .iter()
            .filter(|_| !reach.exact)
            .flat_map(|custom| &custom.versions);
        let versions = || std::iter::once(&self.version).chain(others.clone());
        if versions().any(|version| taken(reach.excluded, version)) {
            return None;
        }
        let version = match reach.rules {
            Some(rules) => versions().find(|version| taken(rules, version))?,
            None => &self.version,
        };
        let holds = |selector: &LabelSelector, labels: &BTreeMap<String, String>| {
            selector.unreadable() || selector.matches(labels)
        };
        let selected = reach.objects.is_none_or(|selector| {
            [object, request.current.as_ref()]
                .into_iter()
                .flatten()
                .any(|o| holds(selector, &labels_of(o)))
        }) && match (reach.namespaces, &self.namespace) {
            (Some(selector), Some(labels)) => holds(selector, labels),
            _ => true,
        };
        selected.then(|| version.clone())
    }
}

/// A call ready to be made.
struct Call {
    webhook: MutatingWebhook,
    /// The object as it is shown to this one.
    object: Option<Value>,
    to: Destination,
    uid: String,
    review: Value,
}

impl Call {
    async fn make(&self, caller: &dyn WebhookCaller) -> Result<WebhookResponse, WebhookError> {
        let reply = caller
            .call(
                &self.to,
                self.webhook.client_config.ca_bundle.as_deref(),
                self.webhook.timeout_seconds,
                &self.review,
            )
            .await
            .map_err(|message| WebhookError::CallFailed {
                webhook: self.webhook.name.clone(),
                message,
            })?;
        let response = read_admission_review(&self.webhook.name, &reply)?;
        if response.uid != self.uid {
            return Err(WebhookError::BadResponse {
                webhook: self.webhook.name.clone(),
                reason: "`response.uid` is not the uid it was asked with".into(),
            });
        }
        Ok(response)
    }
}

/// What a webhook made of the request.
enum Answer {
    Fine,
    Changed(Value),
    Refused(String),
}

/// Whether a webhook may change the object.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Part {
    Mutating,
    Validating,
}

/// The object on its way through, and whether a webhook changed it.
struct Passage {
    object: Option<Value>,
    changed: bool,
}

impl MutatingWebhookPlugin {
    /// New plugin from the two seams + a pluralizer
    /// `(group, version, kind) -> plural`. Without a [`ServiceResolver`]
    /// ([`Self::with_resolver`]) a webhook that names a Service is
    /// [`WebhookError::ServiceUnresolvable`].
    #[must_use]
    pub fn new(
        source: Arc<dyn WebhookConfigSource>,
        caller: Arc<dyn WebhookCaller>,
        pluralize: Pluralizer,
    ) -> Self {
        Self {
            source,
            caller,
            resolver: Arc::new(Nowhere),
            pluralize,
            asks: Asks::Enforce,
            half: None,
            asked: AtomicU64::new(0),
            said: Arc::default(),
        }
    }

    /// Builder: reach a `clientConfig.service` through `resolver`.
    #[must_use]
    pub fn with_resolver(mut self, resolver: Arc<dyn ServiceResolver>) -> Self {
        self.resolver = resolver;
        self
    }

    /// Builder: what is done with the answers.
    #[must_use]
    pub fn with_asks(mut self, asks: Asks) -> Self {
        self.asks = asks;
        self
    }

    /// Ask one half of them: those that may change an object, or those that
    /// only refuse it. Without it one hook asks both.
    #[must_use]
    pub fn with_half(mut self, half: Half) -> Self {
        self.half = Some(half);
        self
    }

    async fn installed(&self) -> [(Part, Vec<MutatingWebhook>); 2] {
        let read = |configs: Vec<Value>| configs.iter().flat_map(parse_mutating_config).collect();
        let mutating = match self.half {
            Some(Half::Judge) => Vec::new(),
            _ => read(self.source.mutating_configs().await),
        };
        let validating = match self.half {
            Some(Half::Fill) => Vec::new(),
            _ => read(self.source.validating_configs().await),
        };
        [(Part::Mutating, mutating), (Part::Validating, validating)]
    }

    pub(crate) async fn occasion(&self, request: &AdmissionRequest) -> Option<Occasion> {
        let key = &request.key;
        let (resource, custom) = match (self.pluralize)(&key.group, &key.version, &key.kind) {
            Some(plural) => (plural, None),
            None => {
                let custom = self.source.custom_kind(&key.group, &key.kind).await?;
                (custom.plural.clone(), Some(custom))
            }
        };
        let written_in = custom
            .as_ref()
            .filter(|_| request.under.as_ref().is_none_or(|u| u.sends.is_none()))
            .and(request.value.as_ref().or(request.current.as_ref()))
            .and_then(|object| object.get("apiVersion")?.as_str()?.rsplit('/').next());
        let version = written_in.unwrap_or(&key.version).to_string();
        let namespace = match &key.namespace {
            Some(namespace) => Some(
                self.source
                    .namespace_labels(namespace)
                    .await
                    .unwrap_or_default(),
            ),
            None if key.group.is_empty() && key.kind == "Namespace" => request
                .value
                .as_ref()
                .or(request.current.as_ref())
                .map(labels_of),
            None => None,
        };
        let named = match &request.under {
            Some(under) => [resource.as_str(), "/", under.subresource].concat(),
            None => resource.clone(),
        };
        Some(Occasion {
            version,
            custom,
            named,
            resource,
            operation: operation_for(request.action),
            namespace,
        })
    }

    /// The policies of `kind` and their bindings.
    pub(crate) async fn policies(&self, kind: &str) -> (Vec<Value>, Vec<Value>) {
        self.source.policies(kind).await
    }

    pub(crate) async fn schema(&self, of: &Gvk) -> Option<Value> {
        self.source.schema(&of.group, &of.version, &of.kind).await
    }

    /// A namespace, or null when it is not there.
    pub(crate) async fn namespace(&self, namespace: &str) -> Value {
        self.source.namespace(namespace).await.unwrap_or_default()
    }

    /// Every object of a kind in the version asked for, and whether the kind
    /// is namespaced; `None` when nothing serves it.
    pub(crate) async fn every(
        &self,
        wanted: &str,
        kind: &str,
    ) -> Result<Option<(bool, Vec<Value>)>, String> {
        let (group, version) = wanted.split_once('/').unwrap_or(("", wanted));
        let Some((namespaced, mut all)) = self.source.every_object(group, version, kind).await
        else {
            return Ok(None);
        };
        if let Some(custom) = self.source.custom_kind(group, kind).await {
            all = Converter::new(Arc::clone(&self.caller), Arc::clone(&self.resolver))
                .convert(&custom.strategy, wanted, all)
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(Some((namespaced, all)))
    }

    /// `object` in `version`. Only an object of a custom kind has others.
    /// `who` is shown it.
    pub(crate) async fn shown(
        &self,
        who: &str,
        request: &AdmissionRequest,
        on: &Occasion,
        object: Option<&Value>,
        version: &str,
    ) -> Result<Option<Value>, WebhookError> {
        let (Some(custom), Some(object)) = (&on.custom, object) else {
            return Ok(object.cloned());
        };
        if request.under.as_ref().is_some_and(|u| u.sends.is_some()) {
            return Ok(Some(object.clone()));
        }
        let mut key = request.key.clone();
        key.version.clone_from(&on.version);
        Converter::new(Arc::clone(&self.caller), Arc::clone(&self.resolver))
            .convert(
                &custom.strategy,
                &api_version(&key.group, version),
                vec![typed(Some(object), &key)],
            )
            .await
            .map(|mut converted| converted.pop())
            .map_err(|e| WebhookError::Unconvertible {
                webhook: who.to_string(),
                reason: e.to_string(),
            })
    }

    async fn call(
        &self,
        webhook: &MutatingWebhook,
        request: &AdmissionRequest,
        object: Option<&Value>,
        on: &Occasion,
        version: &str,
    ) -> Result<Option<Call>, WebhookError> {
        let mut asked = request.clone();
        asked.value = self
            .shown(&webhook.name, request, on, object, version)
            .await?;
        asked.current = self
            .shown(
                &webhook.name,
                request,
                on,
                request.current.as_ref(),
                version,
            )
            .await?;
        asked.key.version = version.to_string();
        let uid = self.uid(webhook, request);
        let review = build_admission_review(&asked, &on.resource, &on.version, &uid);
        if !conditions_hold(webhook, &review["request"])? {
            return Ok(None);
        }
        // Bound by name with no `..`: a `clientConfig` field added to
        // WebhookClientConfig does not compile here (E0027) until the call
        // path consumes it, so a parsed security control cannot be dropped
        // on the way to the caller. `Call::make` passes the bundle.
        let WebhookClientConfig {
            url,
            service,
            ca_bundle: _,
        } = &webhook.client_config;
        let to = match (url, service) {
            (Some(url), _) => Destination::url(url),
            (None, Some(service)) => self.find(&webhook.name, service).await?,
            (None, None) => {
                return Err(WebhookError::NoEndpoint {
                    webhook: webhook.name.clone(),
                });
            }
        };
        Ok(Some(Call {
            webhook: webhook.clone(),
            to,
            review,
            object: asked.value,
            uid,
        }))
    }

    fn uid(&self, webhook: &MutatingWebhook, request: &AdmissionRequest) -> String {
        let turn = self.asked.fetch_add(1, Ordering::Relaxed);
        engenho_store::mint_uid(
            &[
                &request.key.label(),
                &webhook.name,
                &engenho_types::time::now_rfc3339_utc(),
            ]
            .map(String::as_str)
            .join("\0"),
            engenho_store::Revision(turn),
        )
    }

    async fn find(&self, webhook: &str, service: &ServiceRef) -> Result<Destination, WebhookError> {
        self.resolver
            .address(service)
            .await
            .map(|address| Destination::service(service, address))
            .map_err(|reason| WebhookError::ServiceUnresolvable {
                webhook: webhook.to_string(),
                namespace: service.namespace.clone(),
                name: service.name.clone(),
                reason,
            })
    }

    /// Ask one webhook about the object as it stands. `Err` ends the request.
    async fn put_to(
        &self,
        webhook: &MutatingWebhook,
        part: Part,
        request: &AdmissionRequest,
        on: &Occasion,
        version: &str,
        passage: &mut Passage,
    ) -> Result<(), AdmissionDecision> {
        match self
            .answered(webhook, part, request, on, version, passage.object.as_ref())
            .await
        {
            Ok(Answer::Fine) => Ok(()),
            Ok(Answer::Changed(new)) => {
                passage.changed |= passage.object.as_ref() != Some(&new);
                passage.object = Some(new);
                Ok(())
            }
            Ok(Answer::Refused(why)) => Err(AdmissionDecision::Deny(why)),
            Err(e @ WebhookError::Unconvertible { .. }) => {
                Err(AdmissionDecision::Unanswered(e.to_string()))
            }
            Err(e @ WebhookError::Condition { .. })
                if webhook.failure_policy == FailurePolicy::Fail =>
            {
                Err(AdmissionDecision::Deny(e.to_string()))
            }
            Err(e) => match webhook.failure_policy {
                FailurePolicy::Fail => Err(AdmissionDecision::Unanswered(
                    [
                        "failed calling webhook \"",
                        &webhook.name,
                        "\": ",
                        &e.to_string(),
                        " (failurePolicy=Fail)",
                    ]
                    .concat(),
                )),
                FailurePolicy::Ignore => {
                    tracing::warn!(webhook = %webhook.name, error = %e, "failurePolicy=Ignore: the request went on without this webhook");
                    Ok(())
                }
            },
        }
    }

    async fn answered(
        &self,
        webhook: &MutatingWebhook,
        part: Part,
        request: &AdmissionRequest,
        on: &Occasion,
        version: &str,
        object: Option<&Value>,
    ) -> Result<Answer, WebhookError> {
        let Some(call) = self.call(webhook, request, object, on, version).await? else {
            return Ok(Answer::Fine);
        };
        if request.dry_run && !webhook.quiet_on_dry_run {
            return Ok(Answer::Refused(
                [
                    "admission webhook \"",
                    &webhook.name,
                    "\" does not support dry run",
                ]
                .concat(),
            ));
        }
        let response = call.make(self.caller.as_ref()).await?;
        for warning in &response.warnings {
            crate::warned::warn(warning.as_str());
        }
        if !response.allowed {
            return Ok(Answer::Refused(denied(webhook, &response)));
        }
        let (Part::Mutating, Some(ops)) = (part, response.patch) else {
            return Ok(Answer::Fine);
        };
        let Some(shown) = &call.object else {
            return Err(WebhookError::PatchApply {
                webhook: webhook.name.clone(),
                reason: "it changes the object, and a delete has none".into(),
            });
        };
        let mut gvk = Gvk::from(&request.key);
        gvk.version = version.to_string();
        let new = apply_webhook_patch(&webhook.name, shown, &ops, &gvk)?;
        let back = self
            .shown(&webhook.name, request, on, Some(&new), &on.version)
            .await?;
        Ok(back.map_or(Answer::Fine, Answer::Changed))
    }

    async fn enforce(
        &self,
        request: &AdmissionRequest,
        installed: &[(Part, Vec<MutatingWebhook>); 2],
        on: &Occasion,
    ) -> Result<Passage, AdmissionDecision> {
        let mut passage = Passage {
            object: request.value.clone(),
            changed: false,
        };
        for (part, webhooks) in installed {
            let mut asked: Vec<(&MutatingWebhook, Option<Value>)> = Vec::new();
            for webhook in webhooks {
                let Some(version) = on.asked_in(&webhook.reach(), request, passage.object.as_ref())
                else {
                    continue;
                };
                self.put_to(webhook, *part, request, on, &version, &mut passage)
                    .await?;
                if webhook.reinvocation_policy == ReinvocationPolicy::IfNeeded {
                    asked.push((webhook, passage.object.clone()));
                }
            }
            if *part == Part::Mutating {
                for (webhook, left) in asked {
                    if left != passage.object
                        && let Some(version) =
                            on.asked_in(&webhook.reach(), request, passage.object.as_ref())
                    {
                        self.put_to(webhook, *part, request, on, &version, &mut passage)
                            .await?;
                    }
                }
            }
        }
        Ok(passage)
    }

    /// Ask beside the write. The calls are resolved here and made in a task
    /// that holds nothing of the store.
    async fn audit(
        &self,
        request: &AdmissionRequest,
        installed: &[(Part, Vec<MutatingWebhook>); 2],
        on: &Occasion,
    ) {
        let mut request = request.clone();
        request.dry_run = true;
        for (_, webhooks) in installed {
            for webhook in webhooks {
                let what = [on.operation, " ", &on.named].concat();
                let asked_in = on.asked_in(&webhook.reach(), &request, request.value.as_ref());
                let Some(version) = asked_in.filter(|_| webhook.quiet_on_dry_run) else {
                    continue;
                };
                let call = self
                    .call(webhook, &request, request.value.as_ref(), on, &version)
                    .await;
                let caller = Arc::clone(&self.caller);
                let said = Arc::clone(&self.said);
                let object = request.key.label();
                tokio::spawn(async move {
                    let (name, answered) = match call {
                        Ok(None) => return,
                        Ok(Some(call)) => (call.webhook.name.clone(), {
                            let answered = call.make(caller.as_ref()).await;
                            answered.map(|r| {
                                (!r.allowed)
                                    .then(|| denied(&call.webhook, &r))
                                    .or_else(|| r.patch.map(|_| "it changes the object".into()))
                            })
                        }),
                        Err(e) => (String::new(), Err(e)),
                    };
                    let would = match answered {
                        Ok(None) => return,
                        Ok(Some(said)) => said,
                        Err(e) => e.to_string(),
                    };
                    if first(&said, &[&name, &what, &would]) {
                        tracing::warn!(webhook = %name, request = %what, %object, %would, "under runtime.admission_webhooks: enforce");
                    }
                });
            }
        }
    }
}

/// Whether a webhook's conditions hold over the request it would be sent.
fn conditions_hold(webhook: &MutatingWebhook, asked: &Value) -> Result<bool, WebhookError> {
    if webhook.conditions.is_empty() {
        return Ok(true);
    }
    let mut request = asked.clone();
    let mut taken = |field: &str| {
        request
            .as_object_mut()
            .and_then(|fields| fields.remove(field))
            .unwrap_or(Value::Null)
    };
    let (object, old) = (taken("object"), taken("oldObject"));
    Scope::of(&[
        ("object", &object),
        ("oldObject", &old),
        ("request", &request),
    ])
    .and_then(|scope| Condition::all_hold(&webhook.conditions, &scope))
    .map_err(|reason| WebhookError::Condition {
        webhook: webhook.name.clone(),
        reason,
    })
}

/// How many different cases are remembered as said.
const SAID: usize = 1024;

pub(crate) fn first(said: &StdMutex<BTreeSet<String>>, of: &[&str]) -> bool {
    let mut said = said
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    said.len() < SAID && said.insert(of.join("\0"))
}

fn denied(webhook: &MutatingWebhook, response: &WebhookResponse) -> String {
    match response.message.as_deref() {
        Some(why) if !why.is_empty() => [
            "admission webhook \"",
            &webhook.name,
            "\" denied the request: ",
            why,
        ]
        .concat(),
        _ => [
            "admission webhook \"",
            &webhook.name,
            "\" denied the request without explanation",
        ]
        .concat(),
    }
}

/// The configurations are never put to a webhook: one that refuses
/// everything would refuse its own removal.
pub(crate) fn exempt(key: &engenho_store::resource::ResourceKey) -> bool {
    key.group == "admissionregistration.k8s.io"
}

#[async_trait]
impl AdmissionWebhook for MutatingWebhookPlugin {
    fn name(&self) -> &'static str {
        "admission-webhooks"
    }

    fn half(&self) -> Half {
        self.half.unwrap_or(Half::Fill)
    }

    fn judges_parts(&self) -> bool {
        true
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        if self.asks == Asks::Off || exempt(&request.key) {
            return Ok(AdmissionDecision::Allow);
        }
        let installed = self.installed().await;
        if installed.iter().all(|(_, webhooks)| webhooks.is_empty()) {
            return Ok(AdmissionDecision::Allow);
        }
        let Some(on) = self.occasion(request).await else {
            return Ok(AdmissionDecision::Allow);
        };
        if self.asks == Asks::Audit {
            self.audit(request, &installed, &on).await;
            return Ok(AdmissionDecision::Allow);
        }
        Ok(match self.enforce(request, &installed, &on).await {
            Err(refusal) => refusal,
            Ok(Passage {
                object: Some(object),
                changed: true,
            }) => AdmissionDecision::Mutate(object),
            Ok(_) => AdmissionDecision::Allow,
        })
    }
}

// ═══════════════════════════════════════════════════════════════════════════
//  Mock seams for tests.
// ═══════════════════════════════════════════════════════════════════════════

/// A [`WebhookConfigSource`] holding static lists of config objects.
#[derive(Clone, Default)]
pub struct StaticConfigSource {
    configs: Arc<Vec<Value>>,
    validating: Arc<Vec<Value>>,
    namespaces: BTreeMap<String, BTreeMap<String, String>>,
    customs: BTreeMap<(String, String), CustomKind>,
}

impl StaticConfigSource {
    /// New source from a list of `MutatingWebhookConfiguration` objects.
    #[must_use]
    pub fn new(configs: Vec<Value>) -> Self {
        Self {
            configs: Arc::new(configs),
            ..Self::default()
        }
    }

    /// New source carrying `ValidatingWebhookConfiguration` objects too.
    ///
    /// Separate constructor rather than a second argument on `new` so every
    /// existing caller keeps its meaning: a test that registered mutating
    /// configs must not silently acquire validating ones.
    #[must_use]
    pub fn with_validating(mutating: Vec<Value>, validating: Vec<Value>) -> Self {
        Self {
            configs: Arc::new(mutating),
            validating: Arc::new(validating),
            ..Self::default()
        }
    }

    /// A namespace and its labels.
    #[must_use]
    pub fn namespace(mut self, name: &str, labels: &[(&str, &str)]) -> Self {
        let labels = labels
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        self.namespaces.insert(name.to_string(), labels);
        self
    }

    /// A custom kind and what it is served as.
    #[must_use]
    pub fn custom(mut self, group: &str, kind: &str, served: CustomKind) -> Self {
        self.customs
            .insert((group.to_string(), kind.to_string()), served);
        self
    }
}

#[async_trait]
impl WebhookConfigSource for StaticConfigSource {
    async fn mutating_configs(&self) -> Vec<Value> {
        (*self.configs).clone()
    }

    async fn validating_configs(&self) -> Vec<Value> {
        (*self.validating).clone()
    }

    async fn namespace_labels(&self, namespace: &str) -> Option<BTreeMap<String, String>> {
        self.namespaces.get(namespace).cloned()
    }

    async fn custom_kind(&self, group: &str, kind: &str) -> Option<CustomKind> {
        self.customs
            .get(&(group.to_string(), kind.to_string()))
            .cloned()
    }
}

/// A [`WebhookCaller`] that returns a canned `AdmissionReview` keyed by
/// endpoint, and records every call. Lets a test inject a `JSONPatch` (or a
/// deny, or a backend error) WITHOUT a real webhook server.
#[derive(Clone, Default)]
pub struct MockWebhookCaller {
    inner: Arc<Mutex<MockCallerState>>,
}

#[derive(Default)]
struct MockCallerState {
    /// endpoint → canned response review.
    responses: std::collections::BTreeMap<String, Value>,
    /// endpoint → backend error message (takes precedence over a response).
    errors: std::collections::BTreeMap<String, String>,
    /// (endpoint, timeout, request) call log.
    calls: Vec<(String, u32, Value)>,
    /// The `caBundle` each call carried, in call order.
    ca_bundles: Vec<Option<String>>,
    /// The address each answered call was dialled at.
    dialled: Vec<Option<std::net::SocketAddr>>,
}

impl MockWebhookCaller {
    /// A canned reply carrying this uid answers with the uid it was asked.
    pub const ECHO: &'static str = "echo";

    /// The address each answered call was dialled at.
    pub async fn dialled(&self) -> Vec<Option<std::net::SocketAddr>> {
        self.inner.lock().await.dialled.clone()
    }

    /// New empty caller — every endpoint errors with "no canned response".
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Pin a canned response review for `endpoint`.
    pub async fn set_response(&self, endpoint: &str, review: Value) {
        self.inner
            .lock()
            .await
            .responses
            .insert(endpoint.to_string(), review);
    }

    /// Pin a backend error for `endpoint`.
    pub async fn set_error(&self, endpoint: &str, message: impl Into<String>) {
        self.inner
            .lock()
            .await
            .errors
            .insert(endpoint.to_string(), message.into());
    }

    /// The recorded calls `(endpoint, timeout_seconds, request)`.
    pub async fn calls(&self) -> Vec<(String, u32, Value)> {
        self.inner.lock().await.calls.clone()
    }

    /// The `caBundle` each recorded call carried, in call order.
    pub async fn ca_bundles(&self) -> Vec<Option<String>> {
        self.inner.lock().await.ca_bundles.clone()
    }

    /// Convenience: a `JSONPatch` `AdmissionReview` response from RFC6902 ops.
    #[must_use]
    pub fn json_patch_review(uid: &str, ops: &Value) -> Value {
        let b64 = base64::engine::general_purpose::STANDARD
            .encode(serde_json::to_vec(ops).expect("ops serialize"));
        json!({
            "apiVersion": "admission.k8s.io/v1",
            "kind": "AdmissionReview",
            "response": {
                "uid": uid,
                "allowed": true,
                "patchType": "JSONPatch",
                "patch": b64,
            }
        })
    }

    /// Convenience: an allow-with-no-patch response.
    #[must_use]
    pub fn allow_review(uid: &str) -> Value {
        json!({
            "apiVersion": "admission.k8s.io/v1",
            "kind": "AdmissionReview",
            "response": { "uid": uid, "allowed": true }
        })
    }

    /// Convenience: a deny response carrying `message`.
    #[must_use]
    pub fn deny_review(uid: &str, message: &str) -> Value {
        json!({
            "apiVersion": "admission.k8s.io/v1",
            "kind": "AdmissionReview",
            "response": {
                "uid": uid,
                "allowed": false,
                "status": { "code": 403, "message": message }
            }
        })
    }
}

#[async_trait]
impl WebhookCaller for MockWebhookCaller {
    async fn call(
        &self,
        to: &Destination,
        ca_bundle: Option<&str>,
        timeout_seconds: u32,
        review_request: &Value,
    ) -> Result<Value, String> {
        let endpoint = to.url.as_str();
        let mut state = self.inner.lock().await;
        state.calls.push((
            endpoint.to_string(),
            timeout_seconds,
            review_request.clone(),
        ));
        state.ca_bundles.push(ca_bundle.map(str::to_string));
        if let Some(msg) = state.errors.get(endpoint) {
            return Err(msg.clone());
        }
        state.dialled.push(to.dial);
        let mut reply = state
            .responses
            .get(endpoint)
            .cloned()
            .ok_or_else(|| format!("no canned response for endpoint {endpoint:?}"))?;
        if reply.pointer("/response/uid").and_then(Value::as_str) == Some(Self::ECHO) {
            reply["response"]["uid"] = review_request["request"]["uid"].clone();
        }
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engenho_store::resource::ResourceKey;
    use serde_json::json;

    fn pluralizer() -> Pluralizer {
        Box::new(|_g, _v, kind| {
            Some(
                match kind {
                    "Pod" => "pods",
                    "Deployment" => "deployments",
                    other => return Some(format!("{}s", other.to_lowercase())),
                }
                .to_string(),
            )
        })
    }

    fn pod_request() -> AdmissionRequest {
        AdmissionRequest {
            under: None,
            dry_run: false,
            action: AdmissionAction::Put,
            key: ResourceKey::namespaced("", "v1", "Pod", "default", "podinfo"),
            value: Some(json!({
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": { "name": "podinfo" },
                "spec": { "containers": [{"name": "app", "image": "podinfo:6"}] }
            })),
            current: None,
            user_info: engenho_types::auth::UserInfo::default(),
        }
    }

    /// A config whose webhook injects a sidecar container via a `JSONPatch` and
    /// matches Pod CREATE.
    /// A `ValidatingWebhookConfiguration` over the same rule shape.
    ///
    /// Same webhook body as the mutating one on purpose: the tests below
    /// must show that the DIFFERENCE in behaviour comes from WHICH LIST the
    /// config was read from, not from anything in the object.
    fn validating_config(endpoint: &str, name: &str) -> Value {
        json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingWebhookConfiguration",
            "metadata": { "name": name },
            "webhooks": [{
                "name": "policy.tatara-mesh.io",
                "clientConfig": { "url": endpoint },
                "rules": [{
                    "operations": ["CREATE"],
                    "apiGroups": [""],
                    "apiVersions": ["v1"],
                    "resources": ["pods"]
                }],
                "failurePolicy": "Fail",
                "timeoutSeconds": 5
            }]
        })
    }

    fn sidecar_inject_config(endpoint: &str) -> Value {
        json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "MutatingWebhookConfiguration",
            "metadata": { "name": "lareira-enxerto" },
            "webhooks": [{
                "name": "inject.tatara-mesh.io",
                "clientConfig": { "url": endpoint },
                "rules": [{
                    "operations": ["CREATE"],
                    "apiGroups": [""],
                    "apiVersions": ["v1"],
                    "resources": ["pods"]
                }],
                "failurePolicy": "Fail",
                "timeoutSeconds": 5
            }]
        })
    }

    /// The RFC6902 ops the sidecar injector returns: append the aresta proxy
    /// container + a SPIRE-agent init container.
    fn sidecar_ops() -> Value {
        json!([
            {"op": "add", "path": "/spec/containers/-",
             "value": {"name": "aresta-proxy", "image": "aresta:1.0"}},
            {"op": "add", "path": "/spec/initContainers",
             "value": [{"name": "spire-agent-init", "image": "spire-agent:1.0"}]}
        ])
    }

    #[tokio::test]
    async fn sidecar_is_injected_into_the_object() {
        let endpoint = "https://inject.tatara-mesh.svc/mutate";
        let source = Arc::new(StaticConfigSource::new(vec![sidecar_inject_config(
            endpoint,
        )]));
        let caller = Arc::new(MockWebhookCaller::new());
        caller
            .set_response(
                endpoint,
                MockWebhookCaller::json_patch_review(MockWebhookCaller::ECHO, &sidecar_ops()),
            )
            .await;
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer());

        let decision = plugin.review(&pod_request()).await.unwrap();
        let mutated = match decision {
            AdmissionDecision::Mutate(v) => v,
            other => panic!("expected Mutate, got {other:?}"),
        };
        // The proxy sidecar landed.
        let containers = mutated["spec"]["containers"].as_array().unwrap();
        assert_eq!(containers.len(), 2, "aresta proxy appended");
        assert!(containers.iter().any(|c| c["name"] == "aresta-proxy"));
        // The SPIRE init container landed (closes the loop with the kubelet
        // init-container driver).
        let inits = mutated["spec"]["initContainers"].as_array().unwrap();
        assert_eq!(inits.len(), 1);
        assert_eq!(inits[0]["name"], "spire-agent-init");
        // The webhook was actually called with a CREATE AdmissionReview.
        let calls = caller.calls().await;
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, endpoint);
        assert_eq!(calls[0].2["request"]["operation"], "CREATE");
        assert_eq!(calls[0].2["request"]["resource"]["resource"], "pods");
    }

    #[tokio::test]
    async fn non_matching_rule_is_not_called() {
        // A webhook matching Deployments only must NOT be called for a Pod.
        let endpoint = "https://deploy-only.svc/mutate";
        let config = json!({
            "kind": "MutatingWebhookConfiguration",
            "webhooks": [{
                "name": "deploy.only.io",
                "clientConfig": { "url": endpoint },
                "rules": [{
                    "operations": ["CREATE"],
                    "apiGroups": ["apps"],
                    "apiVersions": ["v1"],
                    "resources": ["deployments"]
                }]
            }]
        });
        let source = Arc::new(StaticConfigSource::new(vec![config]));
        let caller = Arc::new(MockWebhookCaller::new());
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer());

        let decision = plugin.review(&pod_request()).await.unwrap();
        assert!(
            matches!(decision, AdmissionDecision::Allow),
            "no rule match → admit unchanged"
        );
        assert_eq!(caller.calls().await.len(), 0, "webhook NOT called");
    }

    #[tokio::test]
    async fn failure_policy_fail_rejects_on_call_error() {
        let endpoint = "https://flaky.svc/mutate";
        let source = Arc::new(StaticConfigSource::new(vec![sidecar_inject_config(
            endpoint,
        )]));
        let caller = Arc::new(MockWebhookCaller::new());
        caller.set_error(endpoint, "connection refused").await;
        let plugin = MutatingWebhookPlugin::new(source, caller, pluralizer());

        let decision = plugin.review(&pod_request()).await.unwrap();
        match decision {
            AdmissionDecision::Unanswered(reason) => {
                assert!(reason.contains("inject.tatara-mesh.io"));
                assert!(reason.contains("failurePolicy=Fail"));
                assert!(reason.contains("connection refused"));
            }
            other => panic!("expected Deny, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn failure_policy_ignore_proceeds_on_call_error() {
        let endpoint = "https://flaky.svc/mutate";
        let mut config = sidecar_inject_config(endpoint);
        config["webhooks"][0]["failurePolicy"] = json!("Ignore");
        let source = Arc::new(StaticConfigSource::new(vec![config]));
        let caller = Arc::new(MockWebhookCaller::new());
        caller.set_error(endpoint, "connection refused").await;
        let plugin = MutatingWebhookPlugin::new(source, caller, pluralizer());

        let decision = plugin.review(&pod_request()).await.unwrap();
        // The webhook errored but failurePolicy=Ignore → request proceeds
        // unmutated by this webhook → Allow (no mutation happened).
        assert!(
            matches!(decision, AdmissionDecision::Allow),
            "failurePolicy=Ignore on error → admit unchanged"
        );
    }

    #[tokio::test]
    async fn webhook_deny_short_circuits() {
        let endpoint = "https://policy.svc/mutate";
        let source = Arc::new(StaticConfigSource::new(vec![sidecar_inject_config(
            endpoint,
        )]));
        let caller = Arc::new(MockWebhookCaller::new());
        caller
            .set_response(
                endpoint,
                MockWebhookCaller::deny_review(
                    MockWebhookCaller::ECHO,
                    "pods must carry a mesh label",
                ),
            )
            .await;
        let plugin = MutatingWebhookPlugin::new(source, caller, pluralizer());

        let decision = plugin.review(&pod_request()).await.unwrap();
        match decision {
            AdmissionDecision::Deny(reason) => {
                assert!(reason.contains("inject.tatara-mesh.io"));
                assert!(reason.contains("mesh label"));
            }
            other => panic!("expected Deny, got {other:?}"),
        }
    }

    /// A service-ref config matching Pod CREATE with the given
    /// `{namespace, name, port, path}`.
    fn service_ref_config(namespace: &str, name: &str, port: u64, path: &str) -> Value {
        json!({
            "kind": "MutatingWebhookConfiguration",
            "webhooks": [{
                "name": "svc.mesh.io",
                "clientConfig": { "service": {
                    "namespace": namespace, "name": name, "port": port, "path": path
                } },
                "rules": [{
                    "operations": ["CREATE"], "apiGroups": [""],
                    "apiVersions": ["v1"], "resources": ["pods"]
                }],
                "failurePolicy": "Fail"
            }]
        })
    }

    #[tokio::test]
    async fn service_ref_without_resolver_is_typed_deferral() {
        // No ServiceResolver wired → a service ref is a typed deferral,
        // governed by failurePolicy=Fail → Deny (NOT a silent skip).
        let config = json!({
            "kind": "MutatingWebhookConfiguration",
            "webhooks": [{
                "name": "svc.only.io",
                "clientConfig": { "service": { "namespace": "mesh", "name": "injector" } },
                "rules": [{
                    "operations": ["CREATE"], "apiGroups": [""],
                    "apiVersions": ["v1"], "resources": ["pods"]
                }],
                "failurePolicy": "Fail"
            }]
        });
        let source = Arc::new(StaticConfigSource::new(vec![config]));
        let caller = Arc::new(MockWebhookCaller::new());
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer());

        match plugin.review(&pod_request()).await.unwrap() {
            AdmissionDecision::Unanswered(reason) => {
                assert!(reason.contains("unresolvable"));
                assert!(reason.contains("mesh/injector"));
            }
            other => panic!("expected Deny, got {other:?}"),
        }
        assert_eq!(
            caller.calls().await.len(),
            0,
            "no HTTP call for an unresolved service ref"
        );
    }

    // ── validating webhooks (Phase 5.9) ───────────────────────────────

    #[tokio::test]
    async fn a_validating_webhook_can_deny() {
        // ValidatingWebhookConfiguration has always been in the catalog and
        // therefore storable. Nothing read it, so a cluster could hold a
        // policy configuration that was never consulted and reported no
        // error — a policy engine that silently does nothing.
        let ep = "https://policy.example/validate";
        let source = Arc::new(StaticConfigSource::with_validating(
            vec![],
            vec![validating_config(ep, "policy")],
        ));
        let caller = Arc::new(MockWebhookCaller::new());
        caller
            .set_response(
                ep,
                MockWebhookCaller::deny_review(MockWebhookCaller::ECHO, "no privileged pods"),
            )
            .await;
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer());

        match plugin.review(&pod_request()).await.unwrap() {
            AdmissionDecision::Deny(reason) => {
                assert!(reason.contains("no privileged pods"), "got: {reason}");
            }
            other => panic!("expected Deny, got {other:?}"),
        }
        assert_eq!(caller.calls().await.len(), 1, "the webhook must be called");
    }

    #[tokio::test]
    async fn a_validating_webhook_may_not_mutate() {
        // The identical config body that MUTATES when registered as a
        // MutatingWebhookConfiguration must NOT mutate when registered as a
        // validating one. Honouring its patch would hand a policy webhook a
        // privilege the kind it registered under explicitly withholds.
        let ep = "https://policy.example/validate";
        let source = Arc::new(StaticConfigSource::with_validating(
            vec![],
            vec![validating_config(ep, "policy")],
        ));
        let caller = Arc::new(MockWebhookCaller::new());
        caller
            .set_response(
                ep,
                MockWebhookCaller::json_patch_review(MockWebhookCaller::ECHO, &sidecar_ops()),
            )
            .await;
        let plugin = MutatingWebhookPlugin::new(source, caller, pluralizer());

        match plugin.review(&pod_request()).await.unwrap() {
            AdmissionDecision::Allow => {}
            other => panic!("a validating webhook's patch must be ignored, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn validation_runs_after_mutation_so_it_judges_what_will_be_stored() {
        // THE ordering property. Running validation first would let a later
        // mutating webhook rewrite the object into something the policy
        // would have rejected — exactly the hole a policy engine closes.
        let mutate_ep = "https://inject.example/mutate";
        let validate_ep = "https://policy.example/validate";
        let source = Arc::new(StaticConfigSource::with_validating(
            vec![sidecar_inject_config(mutate_ep)],
            vec![validating_config(validate_ep, "policy")],
        ));
        let caller = Arc::new(MockWebhookCaller::new());
        caller
            .set_response(
                mutate_ep,
                MockWebhookCaller::json_patch_review(MockWebhookCaller::ECHO, &sidecar_ops()),
            )
            .await;
        caller
            .set_response(
                validate_ep,
                MockWebhookCaller::allow_review(MockWebhookCaller::ECHO),
            )
            .await;
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer());

        // The mutation still lands.
        match plugin.review(&pod_request()).await.unwrap() {
            AdmissionDecision::Mutate(_) => {}
            other => panic!("expected Mutate, got {other:?}"),
        }
        // And the validating webhook was called SECOND.
        let calls = caller.calls().await;
        assert_eq!(calls.len(), 2, "both webhooks must run");
        assert!(
            calls[0].0.contains("inject") && calls[1].0.contains("policy"),
            "validation must run after mutation, got {:?}",
            calls.iter().map(|c| c.0.clone()).collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn a_source_that_reports_no_validating_configs_behaves_exactly_as_before() {
        // The defaulted trait method must not accidentally serve the
        // MUTATING list — that would let a policy webhook rewrite objects.
        let ep = "https://inject.example/mutate";
        let source = Arc::new(StaticConfigSource::new(vec![sidecar_inject_config(ep)]));
        assert!(
            source.validating_configs().await.is_empty(),
            "mutating configs must never surface as validating ones"
        );
    }

    #[tokio::test]
    async fn a_service_ref_is_dialled_at_its_endpoint_under_its_own_name() {
        let cfg = service_ref_config("mesh", "injector", 8443, "/mutate");
        let source = Arc::new(StaticConfigSource::new(vec![cfg]));
        let caller = Arc::new(MockWebhookCaller::new());
        let resolved_endpoint = "https://injector.mesh.svc/mutate";
        caller
            .set_response(
                resolved_endpoint,
                MockWebhookCaller::json_patch_review(MockWebhookCaller::ECHO, &sidecar_ops()),
            )
            .await;
        let resolver = Arc::new(MockServiceResolver::new().with("mesh", "injector", "10.96.0.5"));
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer())
            .with_resolver(resolver);

        let decision = plugin.review(&pod_request()).await.unwrap();
        // The injection landed (the service ref resolved + the webhook ran).
        let mutated = match decision {
            AdmissionDecision::Mutate(v) => v,
            other => panic!("expected Mutate, got {other:?}"),
        };
        assert!(
            mutated["spec"]["containers"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["name"] == "aresta-proxy")
        );
        // Dialled at the endpoint, under the name its certificate carries.
        let calls = caller.calls().await;
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, resolved_endpoint);
    }

    #[tokio::test]
    async fn service_ref_defaults_port_443_and_path_root() {
        // No port/path on the ref → defaults: :443 and /.
        let cfg = json!({
            "kind": "MutatingWebhookConfiguration",
            "webhooks": [{
                "name": "svc.mesh.io",
                "clientConfig": { "service": { "namespace": "mesh", "name": "injector" } },
                "rules": [{
                    "operations": ["CREATE"], "apiGroups": [""],
                    "apiVersions": ["v1"], "resources": ["pods"]
                }]
            }]
        });
        let source = Arc::new(StaticConfigSource::new(vec![cfg]));
        let caller = Arc::new(MockWebhookCaller::new());
        let resolved_endpoint = "https://injector.mesh.svc/";
        caller
            .set_response(
                resolved_endpoint,
                MockWebhookCaller::allow_review(MockWebhookCaller::ECHO),
            )
            .await;
        let resolver = Arc::new(MockServiceResolver::new().with("mesh", "injector", "10.96.0.9"));
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer())
            .with_resolver(resolver);

        let _ = plugin.review(&pod_request()).await.unwrap();
        assert_eq!(caller.calls().await[0].0, resolved_endpoint);
    }

    #[tokio::test]
    async fn a_service_ref_nothing_serves_is_said() {
        // Nothing ready serves the Service →
        // typed ServiceUnresolvable → governed by failurePolicy=Fail → Deny.
        let cfg = service_ref_config("mesh", "injector", 8443, "/mutate");
        let source = Arc::new(StaticConfigSource::new(vec![cfg]));
        let caller = Arc::new(MockWebhookCaller::new());
        let resolver = Arc::new(MockServiceResolver::new()); // empty
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer())
            .with_resolver(resolver);

        match plugin.review(&pod_request()).await.unwrap() {
            AdmissionDecision::Unanswered(reason) => {
                assert!(reason.contains("unresolvable"));
                assert!(reason.contains("no ready endpoint"));
            }
            other => panic!("expected Deny, got {other:?}"),
        }
        assert_eq!(caller.calls().await.len(), 0);
    }

    // ── The `clientConfig` doc claims, bound (I20) ──────────────────────
    //
    // WebhookClientConfig's docs say a `url` wins over a `service` ref and
    // that the `caBundle` is "threaded to the caller, surfaced never
    // dropped". Nothing checked either: the mock caller discarded the
    // bundle, so a call path that passed `None` stayed green.

    /// A `clientConfig` carrying both a `url` and a `service` ref.
    fn url_and_service_config(url: &str, ca_bundle: Option<&str>) -> Value {
        let mut client = json!({
            "url": url,
            "service": { "namespace": "mesh", "name": "injector", "port": 8443 }
        });
        if let Some(bundle) = ca_bundle {
            client["caBundle"] = json!(bundle);
        }
        json!({
            "kind": "MutatingWebhookConfiguration",
            "webhooks": [{
                "name": "both.mesh.io",
                "clientConfig": client,
                "rules": [{
                    "operations": ["CREATE"], "apiGroups": [""],
                    "apiVersions": ["v1"], "resources": ["pods"]
                }],
                "failurePolicy": "Fail"
            }]
        })
    }

    #[tokio::test]
    async fn a_url_wins_over_a_service_ref() {
        let url = "https://inject.example/mutate";
        let source = Arc::new(StaticConfigSource::new(vec![url_and_service_config(
            url, None,
        )]));
        let caller = Arc::new(MockWebhookCaller::new());
        caller
            .set_response(
                url,
                MockWebhookCaller::allow_review(MockWebhookCaller::ECHO),
            )
            .await;
        // The service ref WOULD resolve, so only precedence keeps it unused.
        let resolver = Arc::new(MockServiceResolver::new().with("mesh", "injector", "10.96.0.5"));
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer())
            .with_resolver(resolver);

        let decision = plugin.review(&pod_request()).await.unwrap();

        assert!(
            matches!(decision, AdmissionDecision::Allow),
            "expected Allow, got {decision:?}"
        );
        let endpoints: Vec<String> = caller.calls().await.into_iter().map(|c| c.0).collect();
        assert_eq!(
            endpoints,
            vec![url.to_string()],
            "the url must win over the service ref"
        );
    }

    #[tokio::test]
    async fn the_ca_bundle_reaches_the_caller_on_both_endpoint_paths() {
        let bundle = "LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0t";
        // Path 1: a url.
        let url = "https://inject.example/mutate";
        let source = Arc::new(StaticConfigSource::new(vec![url_and_service_config(
            url,
            Some(bundle),
        )]));
        let caller = Arc::new(MockWebhookCaller::new());
        caller
            .set_response(
                url,
                MockWebhookCaller::allow_review(MockWebhookCaller::ECHO),
            )
            .await;
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer());
        let _ = plugin.review(&pod_request()).await.unwrap();
        assert_eq!(
            caller.ca_bundles().await,
            vec![Some(bundle.to_string())],
            "the caBundle was dropped on the url path"
        );

        // Path 2: a service ref reached at its endpoint.
        let mut cfg = service_ref_config("mesh", "injector", 8443, "/mutate");
        cfg["webhooks"][0]["clientConfig"]["caBundle"] = json!(bundle);
        let source = Arc::new(StaticConfigSource::new(vec![cfg]));
        let caller = Arc::new(MockWebhookCaller::new());
        caller
            .set_response(
                "https://injector.mesh.svc/mutate",
                MockWebhookCaller::allow_review(MockWebhookCaller::ECHO),
            )
            .await;
        let resolver = Arc::new(MockServiceResolver::new().with("mesh", "injector", "10.96.0.5"));
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer())
            .with_resolver(resolver);
        let _ = plugin.review(&pod_request()).await.unwrap();
        assert_eq!(
            caller.ca_bundles().await,
            vec![Some(bundle.to_string())],
            "the caBundle was dropped on the service-ref path"
        );
    }

    #[tokio::test]
    async fn two_webhooks_chain_mutations_forward() {
        // Webhook A appends a label; webhook B (a later config) sees it and
        // appends a container — proving the object flows forward.
        let ep_a = "https://a.svc/mutate";
        let ep_b = "https://b.svc/mutate";
        let cfg_a = json!({
            "kind": "MutatingWebhookConfiguration",
            "webhooks": [{
                "name": "a.io", "clientConfig": { "url": ep_a },
                "rules": [{"operations": ["CREATE"], "apiGroups": [""],
                           "apiVersions": ["v1"], "resources": ["pods"]}]
            }]
        });
        let cfg_b = json!({
            "kind": "MutatingWebhookConfiguration",
            "webhooks": [{
                "name": "b.io", "clientConfig": { "url": ep_b },
                "rules": [{"operations": ["CREATE"], "apiGroups": [""],
                           "apiVersions": ["v1"], "resources": ["pods"]}]
            }]
        });
        let source = Arc::new(StaticConfigSource::new(vec![cfg_a, cfg_b]));
        let caller = Arc::new(MockWebhookCaller::new());
        caller
            .set_response(
                ep_a,
                MockWebhookCaller::json_patch_review(
                    MockWebhookCaller::ECHO,
                    &json!([{"op": "add", "path": "/metadata/labels",
                             "value": {"mutated-by-a": "yes"}}]),
                ),
            )
            .await;
        caller
            .set_response(
                ep_b,
                MockWebhookCaller::json_patch_review(
                    MockWebhookCaller::ECHO,
                    &json!([{"op": "add", "path": "/spec/containers/-",
                             "value": {"name": "from-b", "image": "b:1"}}]),
                ),
            )
            .await;
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer());

        let mutated = match plugin.review(&pod_request()).await.unwrap() {
            AdmissionDecision::Mutate(v) => v,
            other => panic!("expected Mutate, got {other:?}"),
        };
        assert_eq!(mutated["metadata"]["labels"]["mutated-by-a"], "yes");
        let containers = mutated["spec"]["containers"].as_array().unwrap();
        assert!(containers.iter().any(|c| c["name"] == "from-b"));
        // B was called with the object A already mutated.
        let calls = caller.calls().await;
        let b_call = calls.iter().find(|(e, _, _)| e == ep_b).unwrap();
        assert_eq!(
            b_call.2["request"]["object"]["metadata"]["labels"]["mutated-by-a"],
            "yes"
        );
    }

    #[tokio::test]
    async fn object_selector_filters() {
        // A webhook with objectSelector matchLabels{mesh=on} must skip a Pod
        // lacking that label.
        let endpoint = "https://sel.svc/mutate";
        let mut config = sidecar_inject_config(endpoint);
        config["webhooks"][0]["objectSelector"] = json!({"matchLabels": {"mesh": "on"}});
        let source = Arc::new(StaticConfigSource::new(vec![config]));
        let caller = Arc::new(MockWebhookCaller::new());
        caller
            .set_response(
                endpoint,
                MockWebhookCaller::json_patch_review(MockWebhookCaller::ECHO, &sidecar_ops()),
            )
            .await;
        let plugin = MutatingWebhookPlugin::new(source, caller.clone(), pluralizer());

        // Pod without the label → not selected → not called → admit unchanged.
        let decision = plugin.review(&pod_request()).await.unwrap();
        assert!(matches!(decision, AdmissionDecision::Allow));
        assert_eq!(caller.calls().await.len(), 0);

        // Pod WITH the label → selected → injected.
        let mut req = pod_request();
        req.value.as_mut().unwrap()["metadata"]["labels"] = json!({"mesh": "on"});
        let decision = plugin.review(&req).await.unwrap();
        assert!(matches!(decision, AdmissionDecision::Mutate(_)));
        assert_eq!(caller.calls().await.len(), 1);
    }

    #[tokio::test]
    async fn unsupported_patch_type_is_governed_by_failure_policy() {
        let endpoint = "https://badtype.svc/mutate";
        let source = Arc::new(StaticConfigSource::new(vec![sidecar_inject_config(
            endpoint,
        )]));
        let caller = Arc::new(MockWebhookCaller::new());
        // Response declares a patchType engenho doesn't support.
        caller
            .set_response(
                endpoint,
                json!({
                    "response": { "uid": MockWebhookCaller::ECHO, "allowed": true,
                                  "patchType": "SomeFuturePatch", "patch": "e30=" }
                }),
            )
            .await;
        let plugin = MutatingWebhookPlugin::new(source, caller, pluralizer());

        // failurePolicy=Fail → the unsupported patchType denies (not silent).
        match plugin.review(&pod_request()).await.unwrap() {
            AdmissionDecision::Unanswered(reason) => {
                assert!(reason.contains("SomeFuturePatch") || reason.contains("unsupported"));
            }
            other => panic!("expected Deny, got {other:?}"),
        }
    }

    fn deleting() -> AdmissionRequest {
        let mut request = pod_request();
        request.action = AdmissionAction::Delete;
        request.current = request.value.take();
        request
    }

    fn with(mut config: Value, fields: Value) -> Value {
        for (key, value) in fields.as_object().unwrap() {
            config["webhooks"][0][key] = value.clone();
        }
        config
    }

    const HOOK: &str = "https://hook.example/";

    async fn answering(reply: Value) -> Arc<MockWebhookCaller> {
        let caller = Arc::new(MockWebhookCaller::new());
        caller.set_response(HOOK, reply).await;
        caller
    }

    fn every(operation: &str) -> Value {
        json!({ "rules": [{ "operations": [operation], "apiGroups": ["*"],
                            "apiVersions": ["*"], "resources": ["*"] }] })
    }

    #[tokio::test]
    async fn a_delete_is_put_to_the_webhooks_that_ask_for_it() {
        let guard = with(validating_config(HOOK, "guard"), every("DELETE"));
        let caller = answering(MockWebhookCaller::deny_review(
            MockWebhookCaller::ECHO,
            "it is kept",
        ))
        .await;
        let plugin = MutatingWebhookPlugin::new(
            Arc::new(StaticConfigSource::with_validating(vec![], vec![guard])),
            caller.clone(),
            pluralizer(),
        );
        assert!(matches!(
            plugin.review(&deleting()).await.unwrap(),
            AdmissionDecision::Deny(why) if why.contains("it is kept")
        ));
        let asked = &caller.calls().await[0].2["request"];
        assert_eq!(asked["operation"], "DELETE");
        assert_eq!(asked["object"], Value::Null);
        assert_eq!(asked["oldObject"]["metadata"]["name"], "podinfo");
        assert_eq!(asked["options"]["kind"], "DeleteOptions");
        assert!(matches!(
            plugin.review(&pod_request()).await.unwrap(),
            AdmissionDecision::Allow
        ));
    }

    #[tokio::test]
    async fn a_namespace_selector_reads_the_namespaces_own_labels() {
        let guard = with(
            validating_config(HOOK, "guard"),
            json!({ "namespaceSelector": { "matchExpressions": [
                { "key": "guarded", "operator": "In", "values": ["yes"] }
            ] } }),
        );
        for (label, calls) in [("yes", 1), ("no", 0)] {
            let caller = answering(MockWebhookCaller::allow_review(MockWebhookCaller::ECHO)).await;
            let source = StaticConfigSource::with_validating(vec![], vec![guard.clone()])
                .namespace("default", &[("guarded", label)]);
            let plugin = MutatingWebhookPlugin::new(Arc::new(source), caller.clone(), pluralizer());
            plugin.review(&pod_request()).await.unwrap();
            assert_eq!(caller.calls().await.len(), calls, "guarded={label}");
        }
    }

    fn widgets(versions: &[&str]) -> CustomKind {
        CustomKind {
            plural: "widgets".into(),
            versions: versions.iter().map(ToString::to_string).collect(),
            strategy: crate::crd_conversion::Strategy::Relabel,
        }
    }

    /// A rule names `v1`; what is asked for each way an object is written.
    #[tokio::test]
    async fn an_object_is_shown_in_the_version_a_rule_names() {
        let rules = json!([{ "operations": ["*"], "apiGroups": ["demo.io"],
                             "apiVersions": ["v1"], "resources": ["widgets"] }]);
        for (policy, written, asked) in [
            ("Equivalent", "v1", Some("v1")),
            ("Equivalent", "v1beta1", Some("v1")),
            ("Exact", "v1", Some("v1")),
            ("Exact", "v1beta1", None),
        ] {
            let guard = with(
                validating_config(HOOK, "guard"),
                json!({ "matchPolicy": policy, "rules": rules }),
            );
            let caller = answering(MockWebhookCaller::allow_review(MockWebhookCaller::ECHO)).await;
            let source = StaticConfigSource::with_validating(vec![], vec![guard]).custom(
                "demo.io",
                "Widget",
                widgets(&["v1beta1", "v1"]),
            );
            let plugin = MutatingWebhookPlugin::new(
                Arc::new(source),
                caller.clone(),
                Box::new(|_, _, _| None),
            );
            let mut request = pod_request();
            // A controller's key names the version the kind is kept under.
            request.key = ResourceKey::namespaced("demo.io", "v1alpha1", "Widget", "default", "w");
            let api_version = api_version("demo.io", written);
            request.value = Some(json!({
                "apiVersion": api_version, "kind": "Widget",
                "metadata": { "name": "w" }
            }));
            plugin.review(&request).await.unwrap();
            let calls = caller.calls().await;
            let Some(asked) = asked else {
                assert!(calls.is_empty(), "{policy} {written}");
                continue;
            };
            let said = &calls[0].2["request"];
            assert_eq!(said["kind"]["version"], asked, "{policy} {written}");
            assert_eq!(said["resource"]["version"], asked);
            assert_eq!(
                said["object"]["apiVersion"],
                ["demo.io", asked].join("/").as_str()
            );
            assert_eq!(said["requestKind"]["version"], written);
            assert_eq!(said["requestResource"]["version"], written);
        }
    }

    #[tokio::test]
    async fn a_custom_kind_is_put_to_a_webhook_under_its_plural() {
        let guard = with(
            validating_config(HOOK, "guard"),
            json!({ "rules": [{ "operations": ["CREATE"], "apiGroups": ["demo.io"],
                                "apiVersions": ["v1"], "resources": ["widgets"] }] }),
        );
        let caller = answering(MockWebhookCaller::allow_review(MockWebhookCaller::ECHO)).await;
        let source = StaticConfigSource::with_validating(vec![], vec![guard]).custom(
            "demo.io",
            "Widget",
            widgets(&["v1"]),
        );
        let plugin =
            MutatingWebhookPlugin::new(Arc::new(source), caller.clone(), Box::new(|_, _, _| None));
        let mut request = pod_request();
        request.key = ResourceKey::namespaced("demo.io", "v1", "Widget", "default", "w");
        plugin.review(&request).await.unwrap();
        assert_eq!(
            caller.calls().await[0].2["request"]["resource"]["resource"],
            "widgets"
        );
    }

    #[tokio::test]
    async fn a_webhook_is_asked_only_when_its_conditions_hold() {
        for (policy, conditions, calls, refused) in [
            (
                "Fail",
                json!(["object.metadata.name == 'podinfo'"]),
                1,
                false,
            ),
            (
                "Fail",
                json!(["true", "request.operation == 'DELETE'"]),
                0,
                false,
            ),
            (
                "Fail",
                json!(["request.userInfo.username != 'nobody'"]),
                1,
                false,
            ),
            ("Fail", json!(["oldObject == null"]), 1, false),
            ("Fail", json!(["object.spec.nothing > 1"]), 0, true),
            ("Ignore", json!(["object.spec.nothing > 1"]), 0, false),
        ] {
            let listed: Vec<Value> = conditions
                .as_array()
                .unwrap()
                .iter()
                .map(|e| json!({ "name": "one", "expression": e }))
                .collect();
            let caller = answering(MockWebhookCaller::allow_review(MockWebhookCaller::ECHO)).await;
            let plugin = MutatingWebhookPlugin::new(
                Arc::new(StaticConfigSource::new(vec![with(
                    sidecar_inject_config(HOOK),
                    json!({ "matchConditions": listed, "failurePolicy": policy }),
                )])),
                caller.clone(),
                pluralizer(),
            );
            let decision = plugin.review(&pod_request()).await.unwrap();
            assert_eq!(caller.calls().await.len(), calls, "{policy} {conditions}");
            assert_eq!(
                matches!(decision, AdmissionDecision::Deny(_)),
                refused,
                "{policy} {conditions}: {decision:?}"
            );
        }
    }

    #[tokio::test]
    async fn an_answer_to_another_question_is_no_answer() {
        let plugin = MutatingWebhookPlugin::new(
            Arc::new(StaticConfigSource::new(vec![sidecar_inject_config(HOOK)])),
            answering(MockWebhookCaller::allow_review("another")).await,
            pluralizer(),
        );
        assert!(matches!(
            plugin.review(&pod_request()).await.unwrap(),
            AdmissionDecision::Unanswered(why) if why.contains("uid")
        ));
    }

    #[tokio::test]
    async fn a_dry_run_is_said_to_be_one_and_kept_from_a_webhook_with_side_effects() {
        let mut request = pod_request();
        request.dry_run = true;
        for (effects, asked) in [("None", 1), ("NoneOnDryRun", 1), ("Some", 0)] {
            let caller = answering(MockWebhookCaller::allow_review(MockWebhookCaller::ECHO)).await;
            let config = with(
                sidecar_inject_config(HOOK),
                json!({ "sideEffects": effects }),
            );
            let plugin = MutatingWebhookPlugin::new(
                Arc::new(StaticConfigSource::new(vec![config])),
                caller.clone(),
                pluralizer(),
            );
            let refused = matches!(
                plugin.review(&request).await.unwrap(),
                AdmissionDecision::Deny(why) if why.contains("dry run")
            );
            let calls = caller.calls().await;
            assert_eq!((calls.len(), refused), (asked, asked == 0), "{effects}");
            assert!(calls.iter().all(|c| c.2["request"]["dryRun"] == true));
        }
    }

    #[tokio::test]
    async fn a_webhook_that_asks_to_be_asked_again_sees_what_came_after_it() {
        let later = "https://later.example/";
        let caller = answering(MockWebhookCaller::allow_review(MockWebhookCaller::ECHO)).await;
        caller
            .set_response(
                later,
                MockWebhookCaller::json_patch_review(MockWebhookCaller::ECHO, &sidecar_ops()),
            )
            .await;
        for (policy, calls) in [("IfNeeded", 3), ("Never", 2)] {
            let first = with(
                sidecar_inject_config(HOOK),
                json!({ "reinvocationPolicy": policy }),
            );
            let plugin = MutatingWebhookPlugin::new(
                Arc::new(StaticConfigSource::new(vec![
                    first,
                    sidecar_inject_config(later),
                ])),
                caller.clone(),
                pluralizer(),
            );
            let before = caller.calls().await.len();
            plugin.review(&pod_request()).await.unwrap();
            let made = caller.calls().await.split_off(before);
            assert_eq!(made.len(), calls, "{policy}");
            if policy == "IfNeeded" {
                let seen = made[2].2["request"]["object"]["spec"]["containers"].clone();
                assert_eq!(seen.as_array().unwrap().len(), 2);
            }
        }
    }

    #[tokio::test]
    async fn a_webhook_cannot_guard_its_own_configuration() {
        let caller = answering(MockWebhookCaller::deny_review(
            MockWebhookCaller::ECHO,
            "nothing passes",
        ))
        .await;
        let guard = with(validating_config(HOOK, "guard"), every("*"));
        let plugin = MutatingWebhookPlugin::new(
            Arc::new(StaticConfigSource::with_validating(vec![], vec![guard])),
            caller.clone(),
            pluralizer(),
        );
        let mut request = deleting();
        request.key = ResourceKey::cluster_scoped(
            "admissionregistration.k8s.io",
            "v1",
            "ValidatingWebhookConfiguration",
            "guard",
        );
        assert!(matches!(
            plugin.review(&request).await.unwrap(),
            AdmissionDecision::Allow
        ));
        assert!(caller.calls().await.is_empty());
    }

    #[tokio::test]
    async fn an_audit_asks_as_a_dry_run_and_holds_nothing_back() {
        let caller = answering(MockWebhookCaller::deny_review(
            MockWebhookCaller::ECHO,
            "no",
        ))
        .await;
        let guard = with(
            validating_config(HOOK, "guard"),
            json!({ "sideEffects": "None" }),
        );
        let source = Arc::new(StaticConfigSource::with_validating(vec![], vec![guard]));
        for (asks, calls) in [(Asks::Audit, 1), (Asks::Off, 1)] {
            let plugin = MutatingWebhookPlugin::new(source.clone(), caller.clone(), pluralizer())
                .with_asks(asks);
            assert!(matches!(
                plugin.review(&pod_request()).await.unwrap(),
                AdmissionDecision::Allow
            ));
            for _ in 0..100 {
                if !caller.calls().await.is_empty() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            let made = caller.calls().await;
            assert_eq!(made.len(), calls, "{asks:?}");
            assert_eq!(made[0].2["request"]["dryRun"], true);
        }
    }

    #[test]
    fn a_rule_is_held_to_its_scope_and_its_subresources() {
        for (rule, pods, nodes) in [
            (
                json!({ "resources": ["*"], "scope": "Namespaced" }),
                true,
                false,
            ),
            (
                json!({ "resources": ["*"], "scope": "Cluster" }),
                false,
                true,
            ),
            (json!({ "resources": ["pods", "nodes/*"] }), true, true),
            (
                json!({ "resources": ["pods/status", "*/scale"] }),
                false,
                false,
            ),
        ] {
            let mut rule = rule;
            for key in ["operations", "apiGroups", "apiVersions"] {
                rule[key] = json!(["*"]);
            }
            let config = with(sidecar_inject_config(HOOK), json!({ "rules": [rule] }));
            let webhook = &parse_mutating_config(&config)[0];
            let asked =
                |plural, namespaced| rules_match(webhook, "", "v1", plural, "CREATE", namespaced);
            assert_eq!(asked("pods", true), pods, "{config}");
            assert_eq!(asked("nodes", false), nodes, "{config}");
        }
    }

    #[test]
    fn rules_match_wildcards() {
        let wh = MutatingWebhook {
            name: "w".into(),
            client_config: WebhookClientConfig {
                url: Some("u".into()),
                service: None,
                ca_bundle: None,
            },
            rules: vec![RuleWithOperations {
                operations: vec!["*".into()],
                api_groups: vec!["*".into()],
                api_versions: vec!["*".into()],
                resources: vec!["*".into()],
                scope: "*".into(),
                names: Vec::new(),
            }],
            failure_policy: FailurePolicy::Fail,
            timeout_seconds: 10,
            reinvocation_policy: ReinvocationPolicy::Never,
            namespace_selector: None,
            object_selector: None,
            quiet_on_dry_run: true,
            exact: false,
            conditions: Vec::new(),
        };
        assert!(rules_match(
            &wh,
            "apps",
            "v1",
            "deployments",
            "CREATE",
            true
        ));
        assert!(rules_match(&wh, "", "v1", "pods", "DELETE", true));
    }

    #[test]
    fn parse_defaults_are_k8s_defaults() {
        let cfg = json!({
            "webhooks": [{ "name": "w", "clientConfig": { "url": "u" } }]
        });
        let hooks = parse_mutating_config(&cfg);
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0].failure_policy, FailurePolicy::Fail);
        assert_eq!(hooks[0].timeout_seconds, 10);
        assert_eq!(hooks[0].reinvocation_policy, ReinvocationPolicy::Never);
    }
}
