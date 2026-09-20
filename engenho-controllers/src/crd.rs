//! R21 — CRD (CustomResourceDefinition) serving.
//!
//! Lets operators register new typed kinds at runtime without recompiling.
//! A CRD declares:
//!   * `spec.group`
//!   * `spec.versions[]` — each `{name, served, storage, schema.openAPIV3Schema}`
//!   * `spec.scope` (`Namespaced` | `Cluster`)
//!   * `spec.names` — `{plural, singular, kind, listKind, shortNames[]}`
//!
//! ## How it gets served (REUSE, not fork)
//!
//! A CRD object is stored opaquely via the SAME `StoreBackedHandler` as any
//! other kind (the `apiextensions.k8s.io/v1.CustomResourceDefinition`
//! catalog row builds it automatically). The [`CrdController`] then reacts
//! to CRD writes by registering a `StoreBackedHandler` PER SERVED VERSION
//! into the apiserver's live `RouterState` (via the [`DynamicHandlerSink`]
//! trait the apiserver implements) — so every CR instance verb (CRUD / list
//! / watch) flows through the existing catch-all + `do_*` bodies, and the
//! group + resource auto-appear in discovery (both fold the same live
//! handler snapshot). There is NO parallel CR codepath.
//!
//! ## Reconcile rule (CrdController)
//!
//! For each CustomResourceDefinition in the store:
//!   1. Parse `spec` through the typed [`CrdSpec`] serde border.
//!   2. For EACH served version, `sink.register_crd(...)` under
//!      `(group, version, plural)` + scope + names + shortNames.
//!   3. Patch CRD `status` to `Established=True` / `NamesAccepted=True`.
//!   4. Stamp [`CRD_CLEANUP_FINALIZER`] on it, so a later DELETE is
//!      OBSERVABLE rather than instantaneous (see below).
//!
//! Removal of a CRD object → `sink.unregister_crd(...)` for every version
//! the controller had registered (precise GC via the private
//! [`CrdEntry`]-keyed bookkeeping set).
//!
//! ## Deleting a CRD cascades to its custom resources
//!
//! A CRD's custom resources live in the SAME store as every other object
//! and are reachable only through the handler this controller registers.
//! Removing the CRD row outright would therefore leave them in the store
//! with nothing that can list, read or delete them — invisible, not gone.
//!
//! So a CRD is gated: while it carries [`CRD_CLEANUP_FINALIZER`] the
//! store's delete gate stamps a `deletionTimestamp` instead of removing
//! it, and the CRD goes Terminating. This controller then drives the
//! teardown, as upstream's `apiextensions-apiserver` finalizer controller
//! does:
//!
//!   1. record `status.conditions[type=Terminating]` = `True`
//!      (`InstanceDeletionInProgress`);
//!   2. delete every stored object of `spec.names.kind` at EVERY version
//!      in `spec.versions` — the store keys a custom resource by the
//!      version it was written at, so a CR written at `v2` is not reached
//!      by listing `v1` — across every namespace;
//!   3. once a list across all versions comes back empty, release the
//!      finalizer with a revision-pinned patch, which is what actually
//!      removes the CRD. The existing unregister path then runs on the
//!      next tick, once the CRD is absent from the list.
//!
//! A custom resource carrying finalizers of its own is not exempt: its
//! delete carries a frozen timestamp, so IT goes Terminating and still
//! counts as remaining until its own finalizers clear. The CRD waits.
//!
//! The teardown is driven by the CRD's own watch (its Terminating stamp
//! and each release wake the controller) plus the `WatchDriver` fallback
//! tick; a CR kind is registered at runtime, so it cannot be named in
//! [`DeclaresReads`] the way `namespace.rs` names the static catalog.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use engenho_store::{
    StoreMesh,
    command::{Reason, ResourceCommand},
    resource::ResourceKey,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tracing::{debug, warn};

use crate::condition::{ConditionStatus, DesiredCondition};
use crate::controller::{Controller, ReconcileOutcome, ReconcileReport};
use crate::effect::Effect;
use crate::error::ControllerError;
use crate::meta::ObjectMeta;
use crate::reads::{DeclaresReads, Reads, gvk};
use crate::status::{StoreCasEnv, resource_version_of, upsert_condition_cas};

/// Resource scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub enum CrdScope {
    /// Namespaced — must specify `metadata.namespace`.
    Namespaced,
    /// Cluster-scoped — no namespace allowed.
    Cluster,
}

impl CrdScope {
    /// `true` for `Namespaced`. The router/handler scope flag is
    /// `namespaced: bool`, so this is the bridge.
    #[must_use]
    pub fn is_namespaced(self) -> bool {
        matches!(self, CrdScope::Namespaced)
    }
}

// ── typed serde border for the CRD spec (TYPED EMISSION) ────────────────
//
// The CRD OBJECT is stored opaquely (StoreBackedHandler is opaque-JSON);
// this typed border is purely how the controller PARSES the few `spec.*`
// paths it acts on — through types, not ad-hoc `.get()` chains. Unknown
// fields are tolerated (CRDs carry far more than we read) so we never
// reject a valid upstream CRD.

/// `spec.names` — how kubectl names the custom resource.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrdNames {
    /// Plural URL segment (`widgets`).
    pub plural: String,
    /// Singular name (`widget`) — discovery `singularName`. Defaults to the
    /// lowercased kind when absent.
    #[serde(default)]
    pub singular: String,
    /// Kind (`Widget`).
    pub kind: String,
    /// List kind (`WidgetList`) — defaults to `{kind}List` when absent.
    #[serde(rename = "listKind", default)]
    pub list_kind: String,
    /// kubectl short-name aliases (`["wd"]`) — discovery `shortNames`.
    #[serde(rename = "shortNames", default)]
    pub short_names: Vec<String>,
    /// kubectl categories (`["all"]`).
    #[serde(default)]
    pub categories: Vec<String>,
}

/// `spec.versions[].subresources` — which subresources a CRD version serves.
///
/// kube declares an enabled subresource as an EMPTY OBJECT
/// (`subresources: {status: {}}`), so presence is the signal and there is no
/// boolean to read. `Option<serde_json::Value>` therefore models it exactly:
/// `Some` ⇒ served, `None` ⇒ not.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrdSubresources {
    /// Present ⇒ this version serves `/status`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<serde_json::Value>,
    /// Present ⇒ this version serves `/scale`. Captured so it round-trips;
    /// engenho does not serve it for CRDs yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scale: Option<serde_json::Value>,
}

/// One entry in `spec.versions[]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrdVersion {
    /// Version name (`v1`, `v1beta1`).
    pub name: String,
    /// Whether this version is served at the API surface. Only served
    /// versions get a registered handler.
    #[serde(default)]
    pub served: bool,
    /// Whether this version is the storage version. Recorded but not
    /// load-bearing until conversion lands (each served version reads/writes
    /// the same stored object at its own GVK).
    #[serde(default)]
    pub storage: bool,
    /// `subresources` as the CRD declares them.
    ///
    /// Only the PRESENCE of `status` is read: kube's schema models it as
    /// `subresources.status: {}` — an empty object whose existence is the
    /// whole signal. Captured opaque so `scale` (unsupported here) round-trips
    /// without being silently dropped.
    #[serde(default)]
    pub subresources: Option<CrdSubresources>,
    /// The OpenAPI v3 schema (`schema.openAPIV3Schema`) — captured opaque;
    /// structural validation against it is DEFERRED (CR creates are accepted
    /// as-is via `--validate=false`).
    #[serde(default)]
    pub schema: Value,
}

/// The typed `spec` of a CustomResourceDefinition — the parse border the
/// controller drives. Unknown fields tolerated (no `deny_unknown_fields`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrdSpec {
    /// API group (`example.com`).
    #[serde(default)]
    pub group: String,
    /// Resource scope. Defaults to Namespaced (kube-apiserver default).
    #[serde(default = "default_scope")]
    pub scope: CrdScope,
    /// Names block.
    pub names: CrdNames,
    /// All declared versions. The controller registers a handler PER served
    /// version (widened beyond the old `versions.first()`).
    #[serde(default)]
    pub versions: Vec<CrdVersion>,
}

fn default_scope() -> CrdScope {
    CrdScope::Namespaced
}

/// One registered CRD-version handler descriptor — the controller's PRIVATE
/// bookkeeping of "what I registered" (keyed by `(group, version, plural)`)
/// so unregister-on-delete is precise. This REPLACES the old `CrdRegistry`
/// routing surface; routing now lives in the apiserver's `RouterState` via
/// the [`DynamicHandlerSink`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrdEntry {
    /// `example.com` (empty for core, never for a real CRD).
    pub group: String,
    /// The served version (`v1`).
    pub version: String,
    /// `Widget`.
    pub kind: String,
    /// Plural list-kind (`WidgetList`).
    pub list_kind: String,
    /// Plural URL segment (`widgets`).
    pub plural: String,
    /// Singular (`widget`).
    pub singular: String,
    /// kubectl short-name aliases (`["wd"]`).
    pub short_names: Vec<String>,
    /// kubectl categories (`["all"]`).
    pub categories: Vec<String>,
    /// Namespace scope.
    pub scope: CrdScope,
    /// Does THIS version serve `/status`? Read from the CRD's own
    /// `subresources.status`, never assumed — a CRD that declares no
    /// status subresource must keep 404-ing, exactly as kube does.
    pub serves_status: bool,
    /// The opaque openAPIV3Schema for this version (validation DEFERRED).
    pub schema: Value,
}

impl CrdEntry {
    /// Canonical routing key `(group, version, plural)` — the SAME triple
    /// the `RouterState` handler map is keyed on.
    #[must_use]
    pub fn route_key(&self) -> (String, String, String) {
        (
            self.group.clone(),
            self.version.clone(),
            self.plural.clone(),
        )
    }
}

/// Registry errors.
#[derive(Debug, Clone, Error)]
pub enum CrdError {
    /// Conflict — a different CRD already exists under this key.
    #[error("conflict on {0}")]
    Conflict(String),
    /// Schema invalid (apiserver couldn't compile / validate).
    #[error("invalid schema for {key}: {reason}")]
    InvalidSchema {
        /// CRD key.
        key: String,
        /// Reason from the schema compiler.
        reason: String,
    },
}

engenho_substrate::impl_error_kind! {
    CrdError {
        (Conflict(_)) => "conflict",
        { InvalidSchema { .. } } => "invalid_schema",
    }
}

// =================================================================
// DynamicHandlerSink — the apiserver-provided registration surface
// =================================================================

/// Typed sink the apiserver implements so the controller (which must NOT
/// depend on engenho-apiserver — that would be a dependency cycle, since
/// apiserver already depends on controllers for admission) can mutate the
/// live `RouterState` handler table.
///
/// The apiserver impl builds a `StoreBackedHandler::new(store, g, v, kind,
/// plural, namespaced).with_registration_metadata(short_names, singular,
/// categories).with_admission(chain)` and calls `RouterState::register` /
/// `::unregister`. Threading `short_names` + `singular` from `spec.names`
/// into `with_registration_metadata` is the ONE load-bearing wiring detail
/// that makes `kubectl get wd` + `kubectl api-resources` resolve the CR.
pub trait DynamicHandlerSink: Send + Sync {
    /// Register a CR-instance handler under `(group, version, plural)` with
    /// the given scope + discovery metadata. Idempotent (a re-register is a
    /// harmless overwrite of the same GVK).
    fn register_crd(&self, spec: CrdHandlerSpec);

    /// Unregister the CR-instance handler keyed by `(group, version,
    /// plural)`. Returns `true` iff one was present + removed.
    fn unregister_crd(&self, group: &str, version: &str, plural: &str) -> bool;
}

/// The typed argument bundle for [`DynamicHandlerSink::register_crd`] — one
/// served CRD version's full handler shape, carried as owned `String`s
/// (the controller derives them from the typed `CrdSpec`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CrdHandlerSpec {
    /// API group (`example.com`).
    pub group: String,
    /// Served version (`v1`).
    pub version: String,
    /// Kind (`Widget`).
    pub kind: String,
    /// Plural (`widgets`).
    pub plural: String,
    /// Singular (`widget`).
    pub singular: String,
    /// Short-name aliases (`["wd"]`).
    pub short_names: Vec<String>,
    /// Categories (`["all"]`).
    pub categories: Vec<String>,
    /// `true` ⇒ namespaced.
    pub namespaced: bool,
    /// `true` ⇒ register the `/status` subresource for this version.
    pub serves_status: bool,
    /// This version's `openAPIV3Schema` — the INNER schema, already unwrapped
    /// from [`CrdEntry::schema`]'s `{ "openAPIV3Schema": … }` envelope, so the
    /// consumer validates against a real schema rather than against a
    /// one-key wrapper that declares no `type` and silently matches
    /// everything. That exact off-by-one-level made the first cut of this
    /// enforcement a no-op.
    pub schema: Value,
}

impl From<&CrdEntry> for CrdHandlerSpec {
    fn from(e: &CrdEntry) -> Self {
        Self {
            group: e.group.clone(),
            version: e.version.clone(),
            kind: e.kind.clone(),
            plural: e.plural.clone(),
            singular: e.singular.clone(),
            short_names: e.short_names.clone(),
            categories: e.categories.clone(),
            namespaced: e.scope.is_namespaced(),
            serves_status: e.serves_status,
            // Unwrap the envelope HERE, where the shape is known, rather than
            // making every consumer remember to.
            schema: e
                .schema
                .get("openAPIV3Schema")
                .cloned()
                .unwrap_or(Value::Null),
        }
    }
}

// =================================================================
// Teardown — the cleanup finalizer and the state it gates
// =================================================================

/// Upstream's CRD cleanup finalizer, spelled exactly as
/// `apiextensions-apiserver/pkg/controller/finalizer` spells it.
///
/// While a CustomResourceDefinition carries it, the store's delete gate
/// stamps a `deletionTimestamp` instead of removing the object, which is
/// what gives [`CrdController`] a chance to delete the CRD's custom
/// resources before the handler that reaches them disappears.
pub const CRD_CLEANUP_FINALIZER: &str = "customresourcecleanup.apiextensions.k8s.io";

/// Where one CustomResourceDefinition stands in its teardown.
///
/// DERIVED from two independent observations — whether the object is
/// Terminating, and whether it carries [`CRD_CLEANUP_FINALIZER`] — so
/// there are four states and every one is named. There is no catch-all
/// arm: a CRD whose teardown this controller does not own is
/// [`Self::Foreign`], never "nothing to do" standing in for "not mine".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrdTeardown {
    /// Live, and not gated: a DELETE would remove the CRD outright and put
    /// its custom resources out of reach. The finalizer is stamped.
    Ungated,
    /// Live and gated: the teardown is armed. Nothing to do.
    Gated,
    /// Terminating and gated: drain the custom resources, then release.
    Draining,
    /// Terminating WITHOUT this controller's finalizer — an operator
    /// cleared it, or the CRD was deleted before it was ever gated.
    /// Whatever still holds the object owns what happens next; this
    /// controller does not drain what it did not gate.
    Foreign,
}

impl CrdTeardown {
    /// Read the teardown state off a stored CustomResourceDefinition.
    #[must_use]
    pub fn of(crd: &Value) -> Self {
        match (
            crd.is_terminating(),
            crd.has_finalizer(CRD_CLEANUP_FINALIZER),
        ) {
            (false, false) => Self::Ungated,
            (false, true) => Self::Gated,
            (true, true) => Self::Draining,
            (true, false) => Self::Foreign,
        }
    }
}

// =================================================================
// CrdController — reconciles CRDs from the store into the router table
// =================================================================

/// Controller that syncs `apiextensions.k8s.io/v1.CustomResourceDefinition`
/// objects from the store into the apiserver's live handler table via a
/// [`DynamicHandlerSink`]. Driven by a `WatchDriver` filtered to
/// `["CustomResourceDefinition"]`.
pub struct CrdController {
    store: Arc<StoreMesh>,
    sink: Arc<dyn DynamicHandlerSink>,
    /// What this controller has registered, keyed by `(group, version,
    /// plural)` → entry. PRIVATE bookkeeping (the old `CrdRegistry` collapses
    /// into this), so unregister-on-delete is precise. Behind a `Mutex`
    /// because `tick()` takes `&self` (the `Controller` trait), but the set
    /// is mutated across ticks.
    registered: std::sync::Mutex<BTreeMap<(String, String, String), CrdEntry>>,
}

impl CrdController {
    /// New controller. `sink` is the apiserver-provided handle that mutates
    /// the live `RouterState`.
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, sink: Arc<dyn DynamicHandlerSink>) -> Self {
        Self {
            store,
            sink,
            registered: std::sync::Mutex::new(BTreeMap::new()),
        }
    }

    /// Parse a CRD manifest into the typed [`CrdSpec`]. `None` if `spec` is
    /// missing or unparseable (a malformed CRD is skipped, never panics).
    #[must_use]
    pub fn parse_spec(crd: &Value) -> Option<CrdSpec> {
        let spec = crd.get("spec")?;
        serde_json::from_value::<CrdSpec>(spec.clone()).ok()
    }

    /// Extract one [`CrdEntry`] PER SERVED version from a CRD manifest. This
    /// WIDENS the old `extract_entry` (which only read `versions.first()`):
    /// a multi-served-version CRD now yields one entry per served version,
    /// each registered under its own GVK. Returns an empty vec for a CRD
    /// with no served versions (or an unparseable spec).
    ///
    /// `plural` / `singular` / `kind` / `shortNames` / `scope` / `listKind`
    /// all flow from the typed `spec.names` + `spec.scope`.
    #[must_use]
    pub fn extract_entries(crd: &Value) -> Vec<CrdEntry> {
        let Some(spec) = Self::parse_spec(crd) else {
            return Vec::new();
        };
        let kind = &spec.names.kind;
        let singular = if spec.names.singular.is_empty() {
            kind.to_lowercase()
        } else {
            spec.names.singular.clone()
        };
        let list_kind = if spec.names.list_kind.is_empty() {
            let mut lk = kind.clone();
            lk.push_str("List");
            lk
        } else {
            spec.names.list_kind.clone()
        };
        spec.versions
            .iter()
            .filter(|v| v.served)
            .map(|v| CrdEntry {
                group: spec.group.clone(),
                version: v.name.clone(),
                kind: kind.clone(),
                list_kind: list_kind.clone(),
                plural: spec.names.plural.clone(),
                singular: singular.clone(),
                short_names: spec.names.short_names.clone(),
                categories: spec.names.categories.clone(),
                scope: spec.scope,
                serves_status: v
                    .subresources
                    .as_ref()
                    .is_some_and(|sr| sr.status.is_some()),
                schema: v.schema.clone(),
            })
            .collect()
    }

    /// Stamp [`CRD_CLEANUP_FINALIZER`] on a CRD that does not carry it, so
    /// a later DELETE leaves the object Terminating instead of removing it
    /// out from under its custom resources.
    ///
    /// Only a CRD whose `spec` parses is gated. The gate is a promise to
    /// drain the CRD later, and a spec this controller cannot read is one
    /// whose custom resources it could not enumerate — gating it would
    /// trade an orphaned CR for a CRD that can never finish deleting.
    ///
    /// Reads the object again rather than trusting the tick's listing: the
    /// status patch above moved the CRD this same tick, so the listed
    /// revision is already stale and a patch pinned to it would be refused
    /// every time a CRD is first established. The patch is pinned to the
    /// revision it is computed from.
    async fn gate(&self, key: &ResourceKey) -> Result<Effect, ControllerError> {
        let Some(live) = self.store.get(key).await else {
            return Ok(Effect::Unchanged);
        };
        if CrdTeardown::of(&live) != CrdTeardown::Ungated || Self::parse_spec(&live).is_none() {
            return Ok(Effect::Unchanged);
        }
        let Some(pinned) = resource_version_of(&live) else {
            return Ok(Effect::Unchanged);
        };
        // An RFC 7396 merge replaces a list whole, so the patch carries the
        // finalizers the CRD already has plus ours.
        let mut finalizers = live.finalizers();
        finalizers.push(CRD_CLEANUP_FINALIZER.to_owned());
        let out = self
            .store
            .propose(ResourceCommand::patch_cas(
                key.clone(),
                json!({ "metadata": { "finalizers": finalizers } }),
                Some(pinned),
                Reason::Controller,
            ))
            .await?;
        Ok(Effect::of(out.op))
    }

    /// Drain one Terminating CRD, then release it.
    ///
    /// Records the `Terminating` condition, deletes every stored custom
    /// resource of `spec.names.kind` at EVERY version in `spec.versions`
    /// (the store keys a CR by the version it was written at) in every
    /// namespace, and — only once a list across all versions comes back
    /// empty — releases [`CRD_CLEANUP_FINALIZER`], which is what removes
    /// the CRD.
    ///
    /// A CRD whose `spec` no longer parses keeps the finalizer: the
    /// controller cannot enumerate its custom resources, and a question
    /// that could not be put is not an empty answer. It stays visibly
    /// Terminating rather than releasing on an assumption.
    async fn drain(
        &self,
        key: &ResourceKey,
        crd: &Value,
        report: &mut ReconcileReport,
    ) -> Result<(), ControllerError> {
        let env = StoreCasEnv::new(&self.store, Reason::Controller);
        let terminating = DesiredCondition {
            condition_type: "Terminating",
            status: ConditionStatus::True,
            reason: "InstanceDeletionInProgress",
            message: "CustomResource deletion is in progress".to_owned(),
        };
        let now = engenho_types::time::now_rfc3339_utc();
        report.record(
            upsert_condition_cas(&env, key, &terminating, &now)
                .await?
                .effect(),
        );

        let Some(spec) = Self::parse_spec(crd) else {
            warn!(
                crd = %key.label(),
                "terminating CRD has no parseable spec: its custom resources cannot be \
                 enumerated, so the cleanup finalizer is held rather than released blind"
            );
            return Ok(());
        };

        // ONE boundary clock read for the whole sweep, frozen into every
        // delete, so a custom resource carrying its own finalizers gets a
        // replicated deletionTimestamp and goes Terminating (the gate's
        // "finalizer + no timestamp ⇒ NoOp" branch would never drain).
        let deletion_ts = engenho_types::time::now_rfc3339_utc();
        let mut remaining = 0usize;
        for version in &spec.versions {
            let crs = self
                .store
                .list(&spec.group, &version.name, &spec.names.kind, None)
                .await;
            for (cr_key, cr) in crs {
                remaining += 1;
                // Already Terminating: its own finalizers hold it. Deleting
                // it again is the store's NoOp, one Raft entry per tick for
                // as long as the finalizer holds, so it is left alone — and
                // it still counts as remaining.
                if cr.is_terminating() {
                    continue;
                }
                let out = self
                    .store
                    .propose(ResourceCommand::delete_at(
                        cr_key,
                        None,
                        Reason::GarbageCollector,
                        Some(deletion_ts.clone()),
                    ))
                    .await?;
                report.record(Effect::of(out.op));
            }
        }

        if remaining > 0 {
            debug!(
                crd = %key.label(),
                remaining, "CRD still has custom resources; will re-tick"
            );
            return Ok(());
        }

        // Empty. Re-read before releasing: the condition write above moved
        // the object, and the release patch is pinned to the revision it is
        // computed from.
        let Some(live) = self.store.get(key).await else {
            return Ok(());
        };
        if CrdTeardown::of(&live) != CrdTeardown::Draining {
            return Ok(());
        }
        let Some(pinned) = resource_version_of(&live) else {
            return Ok(());
        };
        let next: Vec<String> = live
            .finalizers()
            .into_iter()
            .filter(|f| f != CRD_CLEANUP_FINALIZER)
            .collect();
        let out = self
            .store
            .propose(ResourceCommand::patch_cas(
                key.clone(),
                json!({ "metadata": { "finalizers": next } }),
                Some(pinned),
                Reason::Controller,
            ))
            .await?;
        report.record(Effect::of(out.op));
        Ok(())
    }

    /// Snapshot of the controller's currently-registered entries (test +
    /// introspection). Order is by `(group, version, plural)`.
    #[must_use]
    pub fn registered_entries(&self) -> Vec<CrdEntry> {
        self.registered
            .lock()
            .expect("registered mutex not poisoned")
            .values()
            .cloned()
            .collect()
    }
}

/// The CRDs whose served versions it registers handlers for.
impl DeclaresReads for CrdController {
    fn reads(&self) -> Reads {
        Reads::of(&[gvk(
            "apiextensions.k8s.io",
            "v1",
            "CustomResourceDefinition",
        )])
    }
}

#[async_trait]
impl Controller for CrdController {
    fn name(&self) -> &'static str {
        "crd"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let crds = self
            .store
            .list(
                "apiextensions.k8s.io",
                "v1",
                "CustomResourceDefinition",
                None,
            )
            .await;
        let mut report = ReconcileReport::default();
        report.objects_examined = crds.len();

        // Build the desired set: for every CRD, one entry per served
        // version keyed by (group, version, plural).
        let mut desired: BTreeMap<(String, String, String), CrdEntry> = BTreeMap::new();
        // Track which CRD object (by store ResourceKey) owns each route key,
        // so we patch status on the right object exactly once per CRD when
        // first established.
        let mut crd_for_key: BTreeMap<(String, String, String), engenho_store::ResourceKey> =
            BTreeMap::new();

        for (crd_key, crd_value) in &crds {
            let entries = Self::extract_entries(crd_value);
            if entries.is_empty() {
                report.skip();
                continue;
            }
            for entry in entries {
                let key = entry.route_key();
                crd_for_key
                    .entry(key.clone())
                    .or_insert_with(|| crd_key.clone());
                desired.insert(key, entry);
            }
        }

        // Register any newly-desired (or changed) route key. Idempotent
        // re-registration is a harmless overwrite of the same GVK.
        let mut crds_to_establish: std::collections::BTreeSet<engenho_store::ResourceKey> =
            std::collections::BTreeSet::new();
        {
            let mut reg = self
                .registered
                .lock()
                .expect("registered mutex not poisoned");
            for (key, entry) in &desired {
                let needs_register = reg.get(key) != Some(entry);
                if needs_register {
                    // An in-process handler-table insert that cannot fail
                    // and returns nothing to read. Not a store write: the
                    // controller's own record of what it registered answers
                    // whether the table changed.
                    self.sink.register_crd(CrdHandlerSpec::from(entry));
                    let previous = reg.insert(key.clone(), entry.clone());
                    report.record(Effect::answered(previous.as_ref() != Some(entry)));
                    if let Some(crd_key) = crd_for_key.get(key) {
                        crds_to_establish.insert(crd_key.clone());
                    }
                }
            }

            // GC: any previously-registered route key not in the desired set
            // (its CRD object was deleted, or that version stopped being
            // served) → unregister the handler so subsequent CR access is a
            // typed NotFound.
            let stale: Vec<(String, String, String)> = reg
                .keys()
                .filter(|k| !desired.contains_key(*k))
                .cloned()
                .collect();
            // The sink says whether a handler was actually there to remove;
            // that answer is the change, not the attempt.
            for key in stale {
                let removed = self.sink.unregister_crd(&key.0, &key.1, &key.2);
                reg.remove(&key);
                report.record(Effect::answered(removed));
            }
        }

        // Patch status Established=True / NamesAccepted=True on each CRD
        // that gained a fresh registration this tick. Done OUTSIDE the
        // registered-set lock (no .await while holding a std Mutex).
        for crd_key in crds_to_establish {
            self.store
                .propose(ResourceCommand::patch(
                    crd_key,
                    json!({
                        "status": {
                            "conditions": [
                                {
                                    "type": "Established",
                                    "status": "True",
                                    "reason": "InitialNamesAccepted",
                                    "message": "the initial names have been accepted"
                                },
                                {
                                    "type": "NamesAccepted",
                                    "status": "True",
                                    "reason": "NoConflicts",
                                    "message": "no conflicts found"
                                }
                            ]
                        }
                    }),
                    Reason::Controller,
                ))
                .await?;
        }

        // Teardown: arm every live CRD with the cleanup finalizer, and
        // drain the ones a DELETE has already left Terminating. Done from
        // the SAME listing, after the handler table is current, so a
        // draining CRD's handler is still registered while its custom
        // resources are being deleted — it is unregistered on the tick
        // AFTER the CRD leaves the store, by the GC above.
        for (crd_key, crd_value) in &crds {
            match CrdTeardown::of(crd_value) {
                CrdTeardown::Ungated => {
                    let effect = self.gate(crd_key).await?;
                    report.record(effect);
                }
                CrdTeardown::Draining => self.drain(crd_key, crd_value, &mut report).await?,
                CrdTeardown::Gated | CrdTeardown::Foreign => {}
            }
        }

        Ok(report.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    // ── recording mock sink ──────────────────────────────────────

    #[derive(Default)]
    struct RecordingSink {
        registered: Mutex<Vec<CrdHandlerSpec>>,
        unregistered: Mutex<Vec<(String, String, String)>>,
        /// The handler table lost the entry on its own (a restart, a
        /// sibling's unregister): `unregister_crd` finds nothing to remove.
        already_gone: bool,
    }

    impl DynamicHandlerSink for RecordingSink {
        fn register_crd(&self, spec: CrdHandlerSpec) {
            self.registered.lock().unwrap().push(spec);
        }
        fn unregister_crd(&self, group: &str, version: &str, plural: &str) -> bool {
            self.unregistered.lock().unwrap().push((
                group.to_string(),
                version.to_string(),
                plural.to_string(),
            ));
            !self.already_gone
        }
    }

    fn single_version_crd() -> Value {
        json!({
            "spec": {
                "group": "example.com",
                "scope": "Namespaced",
                "names": {
                    "plural": "widgets",
                    "singular": "widget",
                    "kind": "Widget",
                    "listKind": "WidgetList",
                    "shortNames": ["wd"]
                },
                "versions": [{
                    "name": "v1",
                    "served": true,
                    "storage": true,
                    "schema": {"openAPIV3Schema": {"type": "object"}}
                }]
            }
        })
    }

    fn multi_version_crd() -> Value {
        json!({
            "spec": {
                "group": "example.com",
                "scope": "Cluster",
                "names": {
                    "plural": "gizmos",
                    "kind": "Gizmo",
                    "shortNames": ["gz"]
                },
                "versions": [
                    {"name": "v1", "served": true, "storage": true},
                    {"name": "v2", "served": true, "storage": false},
                    {"name": "v1alpha1", "served": false, "storage": false}
                ]
            }
        })
    }

    // ── parse_spec / extract_entries ─────────────────────────────

    #[test]
    fn extract_entries_single_served_version() {
        let entries = CrdController::extract_entries(&single_version_crd());
        assert_eq!(entries.len(), 1);
        let e = &entries[0];
        assert_eq!(e.group, "example.com");
        assert_eq!(e.version, "v1");
        assert_eq!(e.kind, "Widget");
        assert_eq!(e.plural, "widgets");
        assert_eq!(e.singular, "widget");
        assert_eq!(e.short_names, vec!["wd".to_string()]);
        assert_eq!(e.scope, CrdScope::Namespaced);
        assert_eq!(
            e.schema
                .get("openAPIV3Schema")
                .unwrap()
                .get("type")
                .unwrap(),
            "object"
        );
    }

    #[test]
    fn extract_entries_iterates_all_served_versions_only() {
        // The widened behavior: a 3-version CRD with 2 served versions
        // yields exactly 2 entries (the served=false one is skipped); the
        // old `versions.first()` would have yielded 1.
        let entries = CrdController::extract_entries(&multi_version_crd());
        assert_eq!(entries.len(), 2, "one entry per SERVED version");
        let versions: Vec<&str> = entries.iter().map(|e| e.version.as_str()).collect();
        assert!(versions.contains(&"v1"));
        assert!(versions.contains(&"v2"));
        assert!(!versions.contains(&"v1alpha1"), "unserved version skipped");
        // Names/scope flow from spec.names + spec.scope onto every entry.
        for e in &entries {
            assert_eq!(e.kind, "Gizmo");
            assert_eq!(e.plural, "gizmos");
            assert_eq!(e.singular, "gizmo", "singular defaults to lowercased kind");
            assert_eq!(
                e.list_kind, "GizmoList",
                "listKind defaults to {{kind}}List"
            );
            assert_eq!(e.short_names, vec!["gz".to_string()]);
            assert_eq!(e.scope, CrdScope::Cluster);
        }
    }

    #[test]
    fn extract_entries_empty_for_missing_names() {
        // No spec.names → unparseable → empty (skipped, never panics).
        let crd = json!({"spec": {"group": "x", "versions": [{"name": "v1", "served": true}]}});
        assert!(CrdController::extract_entries(&crd).is_empty());
    }

    #[test]
    fn extract_entries_empty_for_no_served_versions() {
        let crd = json!({
            "spec": {
                "group": "x.io",
                "names": {"plural": "xs", "kind": "X"},
                "versions": [{"name": "v1", "served": false}]
            }
        });
        assert!(CrdController::extract_entries(&crd).is_empty());
    }

    #[test]
    fn crd_handler_spec_from_entry_threads_metadata() {
        let entries = CrdController::extract_entries(&single_version_crd());
        let spec = CrdHandlerSpec::from(&entries[0]);
        assert_eq!(spec.plural, "widgets");
        assert_eq!(spec.singular, "widget");
        assert_eq!(spec.short_names, vec!["wd".to_string()]);
        assert!(spec.namespaced, "Namespaced scope → namespaced=true");
    }

    #[test]
    fn scope_serializes_pascal_case() {
        assert_eq!(
            serde_json::to_string(&CrdScope::Cluster).unwrap(),
            "\"Cluster\""
        );
    }

    #[test]
    fn error_kinds_are_stable() {
        assert_eq!(CrdError::Conflict("x".into()).kind(), "conflict");
        assert_eq!(
            CrdError::InvalidSchema {
                key: "x".into(),
                reason: "y".into()
            }
            .kind(),
            "invalid_schema"
        );
    }

    #[test]
    fn controller_name_is_stable() {
        struct F;
        #[async_trait]
        impl Controller for F {
            fn name(&self) -> &'static str {
                "crd"
            }
            async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
                Ok(ReconcileReport::default().into())
            }
        }
        assert_eq!(F.name(), "crd");
    }

    // ── tick() with a recording sink + ephemeral store ───────────

    async fn ephemeral_store() -> Arc<StoreMesh> {
        use engenho_store::{InProcessRouter, default_config};
        use std::time::Duration;
        let router = InProcessRouter::new();
        let cfg = default_config("crd-ctrl-test").unwrap();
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
    async fn tick_registers_one_handler_per_served_version() {
        use engenho_store::{ResourceKey, command::ResourceCommand};
        let store = ephemeral_store().await;
        let sink = Arc::new(RecordingSink::default());
        let ctrl = CrdController::new(store.clone(), sink.clone());

        // Install a multi-served-version CRD object.
        store
            .propose(ResourceCommand::Put {
                key: ResourceKey::cluster_scoped(
                    "apiextensions.k8s.io",
                    "v1",
                    "CustomResourceDefinition",
                    "gizmos.example.com",
                ),
                value: multi_version_crd(),
                expected: None,
                reason: Reason::Operator,
            })
            .await
            .unwrap();

        ctrl.tick().await.unwrap();

        // Two register_crd calls (v1 + v2), neither for the unserved
        // v1alpha1; both cluster-scoped with the gz short name.
        let regs = sink.registered.lock().unwrap();
        assert_eq!(regs.len(), 2);
        for r in regs.iter() {
            assert_eq!(r.plural, "gizmos");
            assert_eq!(r.short_names, vec!["gz".to_string()]);
            assert!(!r.namespaced, "Cluster scope → namespaced=false");
        }
        let versions: Vec<&str> = regs.iter().map(|r| r.version.as_str()).collect();
        assert!(versions.contains(&"v1") && versions.contains(&"v2"));

        // The controller's bookkeeping mirrors the two registrations.
        assert_eq!(ctrl.registered_entries().len(), 2);
    }

    #[tokio::test]
    async fn tick_is_idempotent_no_duplicate_registers() {
        use engenho_store::{ResourceKey, command::ResourceCommand};
        let store = ephemeral_store().await;
        let sink = Arc::new(RecordingSink::default());
        let ctrl = CrdController::new(store.clone(), sink.clone());
        store
            .propose(ResourceCommand::Put {
                key: ResourceKey::cluster_scoped(
                    "apiextensions.k8s.io",
                    "v1",
                    "CustomResourceDefinition",
                    "widgets.example.com",
                ),
                value: single_version_crd(),
                expected: None,
                reason: Reason::Operator,
            })
            .await
            .unwrap();

        let first = ctrl.tick().await.unwrap();
        let second = ctrl.tick().await.unwrap(); // nothing new.
        assert_eq!(
            sink.registered.lock().unwrap().len(),
            1,
            "re-tick does not re-register the unchanged CRD"
        );
        assert_eq!(
            first.objects_changed(),
            2,
            "the new handler and the cleanup finalizer stamped on the CRD"
        );
        assert_eq!(second.objects_changed(), 0, "a re-tick changes nothing");
    }

    /// Tick until the CRD object has actually left the store (the drain
    /// releases the cleanup finalizer, which is what removes it). Panics
    /// rather than looping forever if it never settles.
    async fn tick_until_removed(ctrl: &CrdController, store: &StoreMesh, key: &ResourceKey) {
        for _ in 0..8 {
            if store.get(key).await.is_none() {
                return;
            }
            ctrl.tick().await.unwrap();
        }
        panic!("CRD {} never finished terminating", key.label());
    }

    /// The count after deleting a registered CRD, against a sink that
    /// either still holds the handler or has already lost it.
    async fn changed_by_unregister(sink: Arc<RecordingSink>) -> usize {
        use engenho_store::command::ResourceCommand;
        let store = ephemeral_store().await;
        let ctrl = CrdController::new(store.clone(), sink.clone());
        let crd_key = ResourceKey::cluster_scoped(
            "apiextensions.k8s.io",
            "v1",
            "CustomResourceDefinition",
            "widgets.example.com",
        );
        store
            .propose(ResourceCommand::Put {
                key: crd_key.clone(),
                value: single_version_crd(),
                expected: None,
                reason: Reason::Operator,
            })
            .await
            .unwrap();
        ctrl.tick().await.unwrap();
        store
            .propose(ResourceCommand::delete(crd_key.clone(), Reason::Operator))
            .await
            .unwrap();
        // The delete leaves the CRD Terminating; the drain removes it. The
        // handler is unregistered on the tick that first lists it absent.
        tick_until_removed(&ctrl, &store, &crd_key).await;
        let outcome = ctrl.tick().await.unwrap();
        assert_eq!(
            sink.unregistered.lock().unwrap().len(),
            1,
            "unregister was called"
        );
        assert!(ctrl.registered_entries().is_empty(), "bookkeeping cleared");
        outcome.objects_changed()
    }

    /// An unregister is counted by the sink's answer, not by the call: a
    /// handler that was already gone is not a change.
    #[tokio::test]
    async fn an_unregister_that_found_nothing_is_not_a_change() {
        let present = Arc::new(RecordingSink::default());
        assert_eq!(
            changed_by_unregister(present).await,
            1,
            "positive control: removing a live handler is a change"
        );
        let gone = Arc::new(RecordingSink {
            already_gone: true,
            ..RecordingSink::default()
        });
        assert_eq!(
            changed_by_unregister(gone).await,
            0,
            "the sink removed nothing, so nothing changed"
        );
    }

    #[tokio::test]
    async fn tick_unregisters_on_crd_delete() {
        use engenho_store::command::ResourceCommand;
        let store = ephemeral_store().await;
        let sink = Arc::new(RecordingSink::default());
        let ctrl = CrdController::new(store.clone(), sink.clone());
        let crd_key = ResourceKey::cluster_scoped(
            "apiextensions.k8s.io",
            "v1",
            "CustomResourceDefinition",
            "widgets.example.com",
        );
        store
            .propose(ResourceCommand::Put {
                key: crd_key.clone(),
                value: single_version_crd(),
                expected: None,
                reason: Reason::Operator,
            })
            .await
            .unwrap();
        ctrl.tick().await.unwrap();
        assert_eq!(ctrl.registered_entries().len(), 1);

        // Delete the CRD object, drain it, then tick → handler unregistered.
        store
            .propose(ResourceCommand::delete(crd_key.clone(), Reason::Operator))
            .await
            .unwrap();
        tick_until_removed(&ctrl, &store, &crd_key).await;
        ctrl.tick().await.unwrap();

        let unregs = sink.unregistered.lock().unwrap();
        assert_eq!(unregs.len(), 1);
        assert_eq!(
            unregs[0],
            (
                "example.com".to_string(),
                "v1".to_string(),
                "widgets".to_string()
            )
        );
        assert!(
            ctrl.registered_entries().is_empty(),
            "bookkeeping cleared on GC"
        );
    }

    // ── teardown: a CRD delete cascades to its custom resources ──

    /// A namespaced CRD serving TWO versions. A custom resource is keyed in
    /// the store by the version it was WRITTEN at, so a CR created at `v2`
    /// is not reached by listing `v1` — which is why the drain walks every
    /// version in `spec.versions`.
    fn two_version_namespaced_crd() -> Value {
        json!({
            "spec": {
                "group": "example.com",
                "scope": "Namespaced",
                "names": {"plural": "widgets", "kind": "Widget"},
                "versions": [
                    {"name": "v1", "served": true, "storage": true},
                    {"name": "v2", "served": true, "storage": false}
                ]
            }
        })
    }

    fn crd_key(name: &str) -> ResourceKey {
        ResourceKey::cluster_scoped(
            "apiextensions.k8s.io",
            "v1",
            "CustomResourceDefinition",
            name,
        )
    }

    async fn put(store: &StoreMesh, key: ResourceKey, value: Value) {
        store
            .propose(ResourceCommand::put(key, value, Reason::Operator))
            .await
            .expect("put");
    }

    /// Every stored Widget across both served versions.
    async fn widgets(store: &StoreMesh) -> Vec<ResourceKey> {
        let mut found = Vec::new();
        for version in ["v1", "v2"] {
            for (key, _) in store.list("example.com", version, "Widget", None).await {
                found.push(key);
            }
        }
        found
    }

    /// **Deleting a CRD deletes its custom resources, at every version and
    /// in every namespace, and only then the CRD itself.**
    ///
    /// Before the cleanup finalizer, the CRD row was removed outright and
    /// its CRs stayed in the store with no handler able to reach them:
    /// invisible, not gone. Re-registering the same CRD brought them back.
    #[tokio::test]
    async fn deleting_a_crd_deletes_its_custom_resources_at_every_version() {
        let store = ephemeral_store().await;
        let sink = Arc::new(RecordingSink::default());
        let ctrl = CrdController::new(store.clone(), sink.clone());
        let key = crd_key("widgets.example.com");

        put(&store, key.clone(), two_version_namespaced_crd()).await;
        ctrl.tick().await.unwrap();

        // The live CRD is gated, so its delete will be observable.
        let gated = store.get(&key).await.expect("CRD stored");
        assert_eq!(
            CrdTeardown::of(&gated),
            CrdTeardown::Gated,
            "a registered CRD carries the cleanup finalizer"
        );

        // One CR at each served version, in different namespaces.
        put(
            &store,
            ResourceKey::namespaced("example.com", "v1", "Widget", "team-a", "w1"),
            json!({"apiVersion": "example.com/v1", "kind": "Widget", "spec": {"size": 1}}),
        )
        .await;
        put(
            &store,
            ResourceKey::namespaced("example.com", "v2", "Widget", "team-b", "w2"),
            json!({"apiVersion": "example.com/v2", "kind": "Widget", "spec": {"size": 2}}),
        )
        .await;
        assert_eq!(widgets(&store).await.len(), 2, "both CRs stored");

        // Delete the CRD: it goes Terminating rather than vanishing.
        store
            .propose(ResourceCommand::delete(key.clone(), Reason::Operator))
            .await
            .unwrap();
        let terminating = store.get(&key).await.expect("CRD still present");
        assert_eq!(CrdTeardown::of(&terminating), CrdTeardown::Draining);

        tick_until_removed(&ctrl, &store, &key).await;

        assert!(
            widgets(&store).await.is_empty(),
            "both custom resources are deleted, at v1 AND v2"
        );
        assert!(
            store.get(&key).await.is_none(),
            "the CRD goes only after its custom resources"
        );

        // Re-register the same CRD: nothing comes back, because nothing
        // was left behind.
        put(&store, key.clone(), two_version_namespaced_crd()).await;
        ctrl.tick().await.unwrap();
        assert!(
            widgets(&store).await.is_empty(),
            "re-registering the CRD resurrects no orphaned custom resource"
        );
    }

    /// **A CRD waits for a custom resource its own finalizer holds.**
    ///
    /// The cascade is finalizer-aware all the way down: the CR's delete
    /// carries a timestamp, so IT goes Terminating and still counts as
    /// remaining. The CRD stays, reporting `Terminating=True`, until the
    /// CR is really gone.
    #[tokio::test]
    async fn a_crd_waits_for_a_custom_resource_its_own_finalizer_holds() {
        let store = ephemeral_store().await;
        let sink = Arc::new(RecordingSink::default());
        let ctrl = CrdController::new(store.clone(), sink.clone());
        let key = crd_key("widgets.example.com");
        let held = ResourceKey::namespaced("example.com", "v1", "Widget", "team-a", "w1");

        put(&store, key.clone(), two_version_namespaced_crd()).await;
        ctrl.tick().await.unwrap();
        put(
            &store,
            held.clone(),
            json!({
                "apiVersion": "example.com/v1",
                "kind": "Widget",
                "metadata": {"finalizers": ["example.com/hold"]}
            }),
        )
        .await;

        store
            .propose(ResourceCommand::delete(key.clone(), Reason::Operator))
            .await
            .unwrap();
        ctrl.tick().await.unwrap();
        ctrl.tick().await.unwrap();

        let cr = store.get(&held).await.expect("the held CR is still there");
        assert!(
            cr.is_terminating(),
            "the cascade delete reached it: it is Terminating, not untouched"
        );
        let crd = store.get(&key).await.expect("the CRD is still there");
        assert_eq!(
            CrdTeardown::of(&crd),
            CrdTeardown::Draining,
            "the CRD does not release while a custom resource remains"
        );
        let conditions = crd
            .pointer("/status/conditions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let terminating = conditions
            .iter()
            .find(|c| c.get("type").and_then(Value::as_str) == Some("Terminating"))
            .expect("a Terminating condition is recorded");
        assert_eq!(
            terminating.get("status").and_then(Value::as_str),
            Some("True")
        );
        assert_eq!(
            terminating.get("reason").and_then(Value::as_str),
            Some("InstanceDeletionInProgress")
        );
        assert!(
            conditions
                .iter()
                .any(|c| c.get("type").and_then(Value::as_str) == Some("Established")),
            "the Terminating condition is set BY TYPE, not by replacing the list"
        );

        // Release the CR's own finalizer; the store removes it, and the
        // next tick finds the CRD empty and releases it too.
        store
            .propose(ResourceCommand::patch(
                held.clone(),
                json!({"metadata": {"finalizers": []}}),
                Reason::Operator,
            ))
            .await
            .unwrap();
        assert!(store.get(&held).await.is_none(), "the CR is gone");
        tick_until_removed(&ctrl, &store, &key).await;
        assert!(store.get(&key).await.is_none(), "and then the CRD");
    }

    /// A CRD Terminating WITHOUT the cleanup finalizer is not this
    /// controller's to drain: whatever still holds it owns what happens
    /// next, and `Foreign` says so rather than a catch-all arm reading as
    /// "nothing to do".
    #[test]
    fn teardown_state_names_all_four_combinations() {
        let live = json!({"metadata": {}});
        assert_eq!(CrdTeardown::of(&live), CrdTeardown::Ungated);
        let gated = json!({"metadata": {"finalizers": [CRD_CLEANUP_FINALIZER]}});
        assert_eq!(CrdTeardown::of(&gated), CrdTeardown::Gated);
        let draining = json!({"metadata": {
            "deletionTimestamp": "2026-09-20T00:00:00Z",
            "finalizers": [CRD_CLEANUP_FINALIZER]
        }});
        assert_eq!(CrdTeardown::of(&draining), CrdTeardown::Draining);
        let foreign = json!({"metadata": {
            "deletionTimestamp": "2026-09-20T00:00:00Z",
            "finalizers": ["someone/else"]
        }});
        assert_eq!(CrdTeardown::of(&foreign), CrdTeardown::Foreign);
    }

    /// A CRD whose `spec` does not parse is never gated: gating is a
    /// promise to drain it later, and its custom resources could not be
    /// enumerated. It is deletable as it always was.
    #[tokio::test]
    async fn an_unparseable_crd_is_not_gated() {
        let store = ephemeral_store().await;
        let sink = Arc::new(RecordingSink::default());
        let ctrl = CrdController::new(store.clone(), sink.clone());
        let key = crd_key("broken.example.com");
        put(
            &store,
            key.clone(),
            json!({"spec": {"group": "example.com"}}),
        )
        .await;
        ctrl.tick().await.unwrap();

        let stored = store.get(&key).await.expect("CRD stored");
        assert_eq!(
            CrdTeardown::of(&stored),
            CrdTeardown::Ungated,
            "no finalizer is promised for a spec the controller cannot read"
        );
        store
            .propose(ResourceCommand::delete(key.clone(), Reason::Operator))
            .await
            .unwrap();
        assert!(
            store.get(&key).await.is_none(),
            "it is removed outright, not wedged Terminating forever"
        );
    }
}
