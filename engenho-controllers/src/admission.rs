//! R20 — Admission webhook trait.
//!
//! Lets the apiserver call out to a pluggable validator before
//! committing any `ResourceCommand`. Backends can:
//!   * Inspect the proposed value (validation)
//!   * Mutate the proposed value (mutating webhook)
//!   * Reject the request with a typed reason
//!
//! ## Use-cases
//!
//! * Defaulting (mutating) — set missing `replicas`, inject sidecars
//! * Validation — reject Pods without resource requests, enforce
//!   network-policy labels, gate compliance overlays
//! * Policy — enforce admission rules from a Cilium/OPA/Kyverno
//!   compatibility layer
//! * Tameshi attestation — verify image signatures before admission
//!
//! ## Decision shape
//!
//! Each webhook returns an [`AdmissionDecision`]:
//!   * `Allow` — accept the request as-is
//!   * `Mutate(new_value)` — accept with a transformed value
//!   * `Deny(reason)` — reject; reason surfaces to the operator
//!
//! Multiple webhooks compose: the apiserver feeds the (possibly
//! mutated) value through every registered webhook in order. First
//! `Deny` short-circuits.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use engenho_store::resource::ResourceKey;
use engenho_types::kind::GroupVersionKind;
use serde_json::Value;
use thiserror::Error;
use tokio::sync::Mutex;

/// What an admission webhook says about a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdmissionDecision {
    /// Accept the request, optionally with a mutated value.
    Allow,
    /// Accept the request with the value replaced by `new`.
    Mutate(Value),
    /// Reject the request with a human-readable reason.
    Deny(String),
    /// Reject it for a reason the client is told by its code, in words that
    /// already say who refused.
    Refused(Refusal, String),
    /// Reject it because a hook that had to answer did not. Nothing was
    /// judged, so the same request may pass later.
    Unanswered(String),
}

/// The reason a refusal gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(missing_docs)]
pub enum Refusal {
    Unauthorized,
    Forbidden,
    Invalid,
    TooLarge,
}

/// What action the request is performing (mirrors `ResourceCommand`'s
/// variants but as a flat enum the webhook can pattern-match on).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionAction {
    /// `Put` of a new or existing resource.
    Put,
    /// `Patch` — partial update.
    Patch,
    /// `Delete` of an existing resource.
    Delete,
    /// A connection to it is opened: exec, attach, port-forward.
    Connect,
}

/// The part of an object a request is for, when it is not the object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Under {
    /// `status`, `scale`, `exec`, …
    pub subresource: &'static str,
    /// The kind that is sent there, when that is not the object's own.
    pub sends: Option<GroupVersionKind>,
}

/// The complete admission request handed to a webhook.
#[derive(Clone, Debug)]
pub struct AdmissionRequest {
    /// Nothing will be written: a hook must leave no trace either.
    pub dry_run: bool,
    /// The part of the object it is for; `None` for the object.
    pub under: Option<Under>,
    /// What's being done.
    pub action: AdmissionAction,
    /// The target resource.
    pub key: ResourceKey,
    /// The proposed value (for Put / Patch). None for Delete.
    pub value: Option<Value>,
    /// The current stored value, if the resource already exists.
    pub current: Option<Value>,
    /// The AUTHENTICATED identity behind the request — populated by the
    /// apiserver from the request's `Extension<UserInfo>` (the authenticator
    /// chain's output). `UserInfo: Default` so existing test constructors that
    /// build the brace-literal directly can use `UserInfo::default()` (the
    /// empty identity) without a behavior change; the production `admit()` path
    /// threads the real authenticated identity in. Mirrors upstream
    /// `AdmissionReview.request.userInfo`.
    pub user_info: engenho_types::auth::UserInfo,
}

/// Admission errors.
#[derive(Debug, Clone, Error)]
pub enum AdmissionError {
    /// Webhook backend (HTTP / OPA / Kyverno) failed.
    #[error("backend: {0}")]
    Backend(String),
}

engenho_substrate::impl_error_kind! {
    AdmissionError {
        (Backend(_)) => "backend",
    }
}

/// Which half of the work a hook does. An object is mended first, then
/// checked against its schema, and only then judged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Half {
    /// It may change the object, which may still lack what it needs.
    Fill,
    /// It refuses the object or lets it pass, and changes nothing.
    Judge,
}

/// Pluggable admission webhook trait.
#[async_trait]
pub trait AdmissionWebhook: Send + Sync {
    /// Webhook identifier for telemetry.
    fn name(&self) -> &'static str;

    /// When it is asked.
    fn half(&self) -> Half {
        Half::Fill
    }

    /// Whether it judges what is sent to a part of an object too. One that
    /// does not is never shown such a request, whose value may be of another
    /// kind than the object.
    fn judges_parts(&self) -> bool {
        false
    }

    /// Inspect / mutate / reject `request`.
    ///
    /// # Errors
    /// [`AdmissionError::Backend`] on backend failure (caller
    /// decides whether to fail-open or fail-closed via the
    /// [`AdmissionChain`] mode).
    async fn review(&self, request: &AdmissionRequest)
    -> Result<AdmissionDecision, AdmissionError>;
}

// =================================================================
// AdmissionChain — runs N webhooks in order, fan-out + short-circuit
// =================================================================

/// Composition policy when a webhook returns an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionMode {
    /// Treat backend errors as `Allow` (fail-open). Production
    /// default for non-critical webhooks (e.g. metrics injectors).
    FailOpen,
    /// Treat backend errors as `Deny` (fail-closed). Production
    /// default for compliance/security webhooks.
    FailClosed,
}

/// Chain of webhooks evaluated in order. Each webhook's mutation is
/// fed forward to the next; first Deny short-circuits.
pub struct AdmissionChain {
    hooks: Vec<Arc<dyn AdmissionWebhook>>,
    mode: AdmissionMode,
}

impl AdmissionChain {
    /// New chain with the given mode.
    #[must_use]
    pub fn new(hooks: Vec<Arc<dyn AdmissionWebhook>>, mode: AdmissionMode) -> Self {
        Self { hooks, mode }
    }

    /// Evaluate the chain, those that mend before those that judge. Returns
    /// the final value (possibly mutated) on Allow; the Deny reason on
    /// rejection.
    pub async fn review(&self, mut request: AdmissionRequest) -> AdmissionDecision {
        match self.review_half(Half::Fill, request.clone()).await {
            AdmissionDecision::Allow => {}
            AdmissionDecision::Mutate(new) => request.value = Some(new),
            refused => return refused,
        }
        self.review_half(Half::Judge, request).await
    }

    /// Evaluate the hooks of one half.
    pub async fn review_half(
        &self,
        half: Half,
        mut request: AdmissionRequest,
    ) -> AdmissionDecision {
        for hook in self.hooks.iter().filter(|hook| hook.half() == half) {
            if request.under.is_some() && !hook.judges_parts() {
                continue;
            }
            let decision = match hook.review(&request).await {
                Ok(d) => d,
                Err(_) => match self.mode {
                    AdmissionMode::FailOpen => AdmissionDecision::Allow,
                    AdmissionMode::FailClosed => {
                        return AdmissionDecision::Deny(format!(
                            "{}: backend failure (fail-closed)",
                            hook.name()
                        ));
                    }
                },
            };
            match decision {
                AdmissionDecision::Allow => continue,
                AdmissionDecision::Mutate(new) => {
                    request.value = Some(new);
                }
                AdmissionDecision::Deny(reason) => {
                    return AdmissionDecision::Deny(format!("{}: {reason}", hook.name()));
                }
                refused @ (AdmissionDecision::Refused(..) | AdmissionDecision::Unanswered(_)) => {
                    return refused;
                }
            }
        }
        // Either the value is unchanged (Allow) or it was mutated
        // through the chain — both surface as Allow/Mutate.
        match request.value {
            Some(v) => AdmissionDecision::Mutate(v),
            None => AdmissionDecision::Allow,
        }
    }

    /// Count of hooks in the chain.
    #[must_use]
    pub fn len(&self) -> usize {
        self.hooks.len()
    }

    /// True if no hooks are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.hooks.is_empty()
    }
}

// =================================================================
// FakeAdmissionWebhook — deterministic for tests
// =================================================================

/// Test webhook with explicit decisions per-key. Records review calls.
#[derive(Clone, Default)]
pub struct FakeAdmissionWebhook {
    inner: Arc<Mutex<FakeAdmissionState>>,
    backend_name: &'static str,
}

#[derive(Default)]
struct FakeAdmissionState {
    decisions: BTreeMap<String, AdmissionDecision>,
    fail_with: Option<String>,
    call_log: Vec<(AdmissionAction, String)>,
    /// The `user_info` observed on the MOST RECENT review — lets a test prove
    /// the apiserver threaded the authenticated identity into
    /// `AdmissionRequest.user_info` (not the empty default).
    last_user_info: Option<engenho_types::auth::UserInfo>,
}

impl FakeAdmissionWebhook {
    /// New webhook with the given telemetry name.
    #[must_use]
    pub fn new(name: &'static str) -> Self {
        Self {
            inner: Arc::new(Mutex::new(FakeAdmissionState::default())),
            backend_name: name,
        }
    }

    /// Pin a decision for a specific resource (by `key.label()`).
    pub async fn set_decision(&self, key: &str, d: AdmissionDecision) {
        self.inner.lock().await.decisions.insert(key.to_string(), d);
    }

    /// Make `review` return `AdmissionError::Backend` for the next call.
    pub async fn fail_next(&self, msg: impl Into<String>) {
        self.inner.lock().await.fail_with = Some(msg.into());
    }

    /// Snapshot of the call log.
    pub async fn calls(&self) -> Vec<(AdmissionAction, String)> {
        self.inner.lock().await.call_log.clone()
    }

    /// The `user_info` the webhook observed on the most recent review. `None`
    /// until at least one review has run. Lets an integration test assert the
    /// apiserver threaded the AUTHENTICATED identity into the admission request.
    pub async fn last_user_info(&self) -> Option<engenho_types::auth::UserInfo> {
        self.inner.lock().await.last_user_info.clone()
    }
}

#[async_trait]
impl AdmissionWebhook for FakeAdmissionWebhook {
    fn name(&self) -> &'static str {
        self.backend_name
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        let mut state = self.inner.lock().await;
        state.call_log.push((request.action, request.key.label()));
        state.last_user_info = Some(request.user_info.clone());
        if let Some(msg) = state.fail_with.take() {
            return Err(AdmissionError::Backend(msg));
        }
        Ok(state
            .decisions
            .get(&request.key.label())
            .cloned()
            .unwrap_or(AdmissionDecision::Allow))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn req(action: AdmissionAction, name: &str, value: Value) -> AdmissionRequest {
        AdmissionRequest {
            under: None,
            dry_run: false,
            action,
            key: ResourceKey::namespaced("", "v1", "Pod", "default", name),
            value: Some(value),
            current: None,
            user_info: engenho_types::auth::UserInfo::default(),
        }
    }

    fn label_for(name: &str) -> String {
        ResourceKey::namespaced("", "v1", "Pod", "default", name).label()
    }

    #[tokio::test]
    async fn allow_passes_through_unchanged() {
        let hook = Arc::new(FakeAdmissionWebhook::new("test"));
        let chain = AdmissionChain::new(vec![hook], AdmissionMode::FailClosed);
        let r = chain
            .review(req(AdmissionAction::Put, "x", json!({"spec": {}})))
            .await;
        // value was set → returns Mutate of unchanged value
        assert!(matches!(r, AdmissionDecision::Mutate(_)));
    }

    #[tokio::test]
    async fn deny_short_circuits_chain() {
        let h1 = Arc::new(FakeAdmissionWebhook::new("h1"));
        let h2 = Arc::new(FakeAdmissionWebhook::new("h2"));
        h1.set_decision(&label_for("x"), AdmissionDecision::Deny("no".into()))
            .await;
        let chain = AdmissionChain::new(vec![h1.clone(), h2.clone()], AdmissionMode::FailClosed);
        let r = chain
            .review(req(AdmissionAction::Put, "x", json!({})))
            .await;
        assert!(
            matches!(r, AdmissionDecision::Deny(reason) if reason.contains("h1") && reason.contains("no"))
        );
        // h2 should NOT have been called.
        assert_eq!(h2.calls().await.len(), 0);
    }

    #[tokio::test]
    async fn mutate_feeds_forward() {
        let h1 = Arc::new(FakeAdmissionWebhook::new("defaulter"));
        let h2 = Arc::new(FakeAdmissionWebhook::new("validator"));
        h1.set_decision(
            &label_for("x"),
            AdmissionDecision::Mutate(json!({"spec": {"replicas": 3}})),
        )
        .await;
        // h2 sees the mutated value: read the call log
        let chain = AdmissionChain::new(vec![h1.clone(), h2.clone()], AdmissionMode::FailClosed);
        let r = chain
            .review(req(AdmissionAction::Put, "x", json!({"spec": {}})))
            .await;
        match r {
            AdmissionDecision::Mutate(v) => {
                assert_eq!(v.get("spec").unwrap().get("replicas").unwrap(), 3);
            }
            other => panic!("expected Mutate, got {other:?}"),
        }
        assert_eq!(h2.calls().await.len(), 1);
    }

    #[tokio::test]
    async fn fail_open_treats_error_as_allow() {
        let h1 = Arc::new(FakeAdmissionWebhook::new("h1"));
        h1.fail_next("oops").await;
        let chain = AdmissionChain::new(vec![h1], AdmissionMode::FailOpen);
        let r = chain
            .review(req(AdmissionAction::Put, "x", json!({})))
            .await;
        // Failure swallowed; value still flows through as Mutate(unchanged).
        assert!(matches!(r, AdmissionDecision::Mutate(_)));
    }

    #[tokio::test]
    async fn fail_closed_treats_error_as_deny() {
        let h1 = Arc::new(FakeAdmissionWebhook::new("compliance"));
        h1.fail_next("oops").await;
        let chain = AdmissionChain::new(vec![h1], AdmissionMode::FailClosed);
        let r = chain
            .review(req(AdmissionAction::Put, "x", json!({})))
            .await;
        match r {
            AdmissionDecision::Deny(reason) => {
                assert!(reason.contains("compliance"));
                assert!(reason.contains("fail-closed"));
            }
            other => panic!("expected Deny, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn empty_chain_allows_anything() {
        let chain = AdmissionChain::new(vec![], AdmissionMode::FailClosed);
        let r = chain
            .review(req(AdmissionAction::Put, "x", json!({})))
            .await;
        assert!(matches!(r, AdmissionDecision::Mutate(_)));
    }

    #[tokio::test]
    async fn chain_metadata_helpers() {
        let h1 = Arc::new(FakeAdmissionWebhook::new("a"));
        let h2 = Arc::new(FakeAdmissionWebhook::new("b"));
        let chain = AdmissionChain::new(vec![h1, h2], AdmissionMode::FailOpen);
        assert_eq!(chain.len(), 2);
        assert!(!chain.is_empty());
        let empty = AdmissionChain::new(vec![], AdmissionMode::FailOpen);
        assert!(empty.is_empty());
    }

    #[test]
    fn admission_error_kind_is_stable() {
        assert_eq!(AdmissionError::Backend("x".into()).kind(), "backend");
    }

    #[tokio::test]
    async fn webhook_observes_threaded_user_info() {
        // A webhook records the `user_info` on the AdmissionRequest it reviews —
        // the apiserver-side threading is proven end-to-end in the
        // m0_authn.rs integration test; here we prove the webhook surface sees a
        // non-default identity (the brace-literal default would be empty).
        let hook = Arc::new(FakeAdmissionWebhook::new("observer"));
        let chain = AdmissionChain::new(vec![hook.clone()], AdmissionMode::FailClosed);
        let mut request = req(AdmissionAction::Put, "x", json!({}));
        request.user_info = engenho_types::auth::UserInfo::admin();
        let _ = chain.review(request).await;
        let observed = hook.last_user_info().await.expect("a review ran");
        assert_eq!(observed.username, "engenho-admin");
        assert!(observed.groups.iter().any(|g| g == "system:masters"));
    }

    #[tokio::test]
    async fn default_request_carries_empty_user_info() {
        // The legacy brace-literal path (user_info: UserInfo::default()) is the
        // empty identity — the existing test constructors are unchanged.
        let hook = Arc::new(FakeAdmissionWebhook::new("observer"));
        let chain = AdmissionChain::new(vec![hook.clone()], AdmissionMode::FailClosed);
        let _ = chain
            .review(req(AdmissionAction::Put, "x", json!({})))
            .await;
        let observed = hook.last_user_info().await.expect("a review ran");
        assert_eq!(observed, engenho_types::auth::UserInfo::default());
    }
}
