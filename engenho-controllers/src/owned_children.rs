//! `OwnedChildrenReconciler` — the blanket-impl collapse of the
//! owned-children controller family.
//!
//! ## The duplication this primitive removes
//!
//! Four status-writing workload controllers (ReplicaSet / Deployment /
//! StatefulSet / Job) carried a byte-identical `tick` skeleton: list
//! parents → skip parents with no `metadata.uid` → build the parent's
//! owner-ref → gather owned children → reconcile the child delta →
//! re-list the children → write `.status` via CAS. The ONLY thing that
//! differed between them was (a) which parent kind they sweep and (b)
//! the per-parent reconcile body (`reconcile_one`) + status math
//! (`compute_status`).
//!
//! Per the Prime Directive (extend a primitive; collapse duplication to
//! a trait + blanket impl, the way [`crate::status::write_status_cas`]
//! collapsed the status half) this module hoists the shared S1–S6
//! skeleton into ONE place. Each concrete controller now reduces to:
//!
//!   * [`OwnedChildrenReconciler::parent_gvk`] — the parent it sweeps,
//!   * [`OwnedChildrenReconciler::child_kinds`] — the child kind(s) it
//!     gathers as owned children,
//!   * [`OwnedChildrenReconciler::also_reads`] — any kind its per-parent
//!     logic reads beyond those two,
//!   * [`OwnedChildrenReconciler::reconcile_one`] — the per-parent child
//!     delta (typed [`ResourceCommand`]s, never `format!()` of JSON),
//!   * [`OwnedChildrenReconciler::compute_status`] — the `.status` JSON
//!     computed from the LIVE children AFTER the delta committed.
//!
//! The blanket `impl<T: OwnedChildrenReconciler> Controller for T` runs
//! the shared skeleton exactly once per parent, in the same order the
//! hand-written ticks did. Its report counts parents (changed, unchanged,
//! skipped, failed), not the writes made for them; see
//! [`crate::sweep::SweepReport`].
//!
//! A second blanket, `impl<T: OwnedChildrenReconciler> DeclaresReads for
//! T`, declares what the controller reads from the same three answers: the
//! parent kind and child kinds the skeleton lists, plus
//! [`OwnedChildrenReconciler::also_reads`]. The runtime derives the
//! driver's wake filter from that (T1.7), so the kinds the skeleton reads
//! and the kinds that wake it cannot disagree.
//!
//! ## Out of family (left as raw `impl Controller`)
//!
//! `endpoints` (selector-based, not owner-based; idempotency via a
//! custom subset diff, NOT `write_status_cas`) and `gc` (an orphan
//! sweep with NO single parent kind) are SIBLING shapes — they stay raw.
//! Per the Prime Directive's "stop at diminishing returns," the blanket
//! is NOT over-fit to those two outliers; if a third selector-shaped
//! controller ripens, a sibling `SelectorReconciler` trait is the move.
//!
//! ## One parent's failure is that parent's (T4.3)
//!
//! The blanket runs each parent through the controller's
//! [`Sweep`](crate::sweep::Sweep): an Item-scoped error from one parent —
//! a template of the wrong JSON type, reported as
//! [`ControllerError::Shape`] — becomes a Warning Event on that parent and
//! the sweep moves to the next one. Only a store error still ends the tick.
//! Before this, the templated-child writers panicked on a wrong-shaped
//! template (`expect("ownerReferences must be array")`), and the panic took
//! the controller task and every parent after it in the list.
//!
//! [`pod_from_template`] is the one place a Pod is cloned from a parent's
//! `spec.template`, and every write into the clone goes through the total
//! accessors in [`crate::meta`], so a wrong shape is an error naming the
//! field in the PARENT (`spec.template.metadata.ownerReferences`), never a
//! panic and never a silent skip.
//!
//! ## A Terminating child is left alone (I3)
//!
//! Since a delete carries its clock (store T3.6), a child with finalizers
//! goes Terminating instead of vanishing, and stays in the store until its
//! finalizers clear. Every writer in the family names its children
//! deterministically (`{rs}-{n}`, `{sts}-{ordinal}`, `{ds}-{node}`,
//! `{job}-{n}`, `{deployment}-{hash}`), so the name a writer wants can be
//! held by a Terminating object: this parent's own child on its way out, or
//! a previous incarnation's (a parent deleted and recreated under the same
//! name while its children waited on finalizers).
//!
//! The blanket proposes no `Put` and no `Delete` to a key whose object is
//! Terminating ([`ChildWrite::of`]), whichever writer asked:
//!
//!   * a `Put` would REPLACE it: the new body carries no
//!     `deletionTimestamp`, so the store would store a live object where a
//!     Terminating one stood, clearing a stamp upstream never lets anything
//!     clear, and reusing a name its finalizers still hold;
//!   * a `Delete` is the store's `NoOp`, proposed again on every tick for as
//!     long as the finalizer holds: one Raft entry per child per tick for
//!     nothing.
//!
//! A `Patch` still goes through: a patch is how a Terminating object's
//! finalizers are released, and a writer that scales a Terminating child
//! converges after one write.
//!
//! Tier: enforced at this one propose site for every
//! [`OwnedChildrenReconciler`], present and future, so a writer cannot opt
//! out of it; a raw [`Controller`] that proposes on its own (gc, namespace,
//! cronjob) applies [`ObjectMeta::is_terminating`] itself. Which children a
//! writer COUNTS is still its own decision: a `ReplicaSet` counts only its
//! live pods (see [`live_children`]).
//!
//! ## A Terminating parent writes status only
//!
//! The section above is about a Terminating CHILD. The PARENT has the same
//! state, and it reverses the skeleton: a parent carrying a
//! `deletionTimestamp` manages no children at all. S5 is skipped whole and
//! the tick goes straight to the S6 status write.
//!
//! Without that, a foreground delete never finishes. A parent deleted in
//! the foreground is held in the store by its `foregroundDeletion`
//! finalizer, and the garbage collector reads exactly that as an owner
//! WAITING on its dependents: no reference to it is solid, so it deletes
//! the children first (see [`crate::gc`]). Meanwhile the owning controller
//! — still able to list the parent, because it is Terminating, not gone —
//! computes the same desired set it always did and recreates every child
//! gc just removed. The two loops fight and the parent never clears.
//!
//! Upstream reaches the same answer once per controller: a Deployment with
//! a `DeletionTimestamp` runs `syncStatusOnly`, a ReplicaSet skips
//! `manageReplicas`, a DaemonSet returns early. Here it is ONE guard in the
//! shared skeleton, so all five parents (ReplicaSet, Deployment,
//! StatefulSet, DaemonSet, Job) have it and a sixth cannot be written
//! without it.
//!
//! The status write stays: a dying parent's `.status` stays honest about
//! the children it still has while gc works through them, which is what an
//! operator watching the delete is reading.
//!
//! Tier: a guard at one call site, not a type. `reconcile_one` is still a
//! callable method on every implementer, and a raw [`Controller`] outside
//! this family (gc, namespace, cronjob) reads
//! [`ObjectMeta::is_terminating`] itself.

use async_trait::async_trait;
use engenho_store::{StoreMesh, command::ResourceCommand, resource::ResourceKey};
use engenho_types::kind::GroupVersionKind;
use serde_json::Value;

use crate::controller::{Controller, ReconcileOutcome};
use crate::create_stamp::{CreateClock, stamp_create_timestamp, wall_clock};
use crate::effect::Effect;
use crate::error::ControllerError;
use crate::meta::{ObjectMeta, ShapeError, object_mut};
use crate::owner::{OwnerReference, is_owned_by, set_owner_reference};
use crate::reads::{DeclaresReads, Reads, gvk};
use crate::status::{generation_of, write_status_cas};
use crate::sweep::{ObjectOutcome, Sweep};

/// The parent field a templated child is cloned from.
pub const TEMPLATE: &[&str] = &["spec", "template"];

/// The owned children that are not Terminating: the ones a writer counts
/// toward its desired set, and the only ones it chooses among to evict.
///
/// A Terminating child still holds its NAME: a writer allocating a name
/// for a new child reads every owned child, not just these.
pub fn live_children(
    owned: &[(ResourceKey, Value)],
) -> impl Iterator<Item = &(ResourceKey, Value)> {
    owned.iter().filter(|(_, child)| !child.is_terminating())
}

/// The namespace a templated child is born into: its PARENT's.
///
/// The parent's namespace is where [`gather_owned`] re-lists the child on
/// the next tick, so it is the only namespace a child can be created in
/// and still be found. The controller's own `scope` is the fallback for a
/// parent carrying no namespace, and `default` the fallback for an
/// all-namespaces controller (`scope` = `None`), which has no scope to
/// fall back to.
///
/// Reading `scope` FIRST is how a writer loses its children: an
/// all-namespaces controller would put every child in `default`, the
/// gather would look in the parent's namespace and find none, and the
/// writer would create the same child again on every tick — a `Put` with
/// `expected: None` over whatever the scheduler and kubelet had written
/// on it.
#[must_use]
pub fn child_namespace<'a>(parent: &'a Value, scope: Option<&'a str>) -> &'a str {
    parent.namespace().or(scope).unwrap_or("default")
}

/// What the blanket does with one child command, decided from the object
/// the store holds at the command's key when it is about to propose it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildWrite {
    /// A `Put` to an empty key: a create. The blanket freezes the child's
    /// `metadata.creationTimestamp` into it before proposing.
    Create,
    /// Proposed as written.
    Propose,
    /// The key holds a Terminating object and the command is a `Put` or a
    /// `Delete`: not proposed (see the module docs). The object is left to
    /// its finalizers; the writer asks again on a later tick, once it is
    /// gone.
    LeaveTerminating,
}

impl ChildWrite {
    /// The decision for `command` given `live`, the object the store holds
    /// at [`child_write_target`]`(command)` (`None`: the key is empty, or the
    /// command has no single target).
    #[must_use]
    pub fn of(command: &ResourceCommand, live: Option<&Value>) -> Self {
        let terminating = live.is_some_and(ObjectMeta::is_terminating);
        match command {
            ResourceCommand::Put { .. } | ResourceCommand::Delete { .. } if terminating => {
                Self::LeaveTerminating
            }
            ResourceCommand::Put { .. } if live.is_none() => Self::Create,
            ResourceCommand::Put { .. }
            | ResourceCommand::Delete { .. }
            | ResourceCommand::Patch { .. }
            | ResourceCommand::Txn { .. } => Self::Propose,
        }
    }
}

/// The key the blanket reads before proposing `command`: the target of a
/// `Put` or a `Delete`, the two commands [`ChildWrite::of`] can leave
/// unproposed. `None` for a `Patch` (always proposed) and a `Txn` (no
/// single target). Exhaustive with no wildcard, so a new command variant
/// does not compile until it is placed.
#[must_use]
pub const fn child_write_target(command: &ResourceCommand) -> Option<&ResourceKey> {
    match command {
        ResourceCommand::Put { key, .. } | ResourceCommand::Delete { key, .. } => Some(key),
        ResourceCommand::Patch { .. } | ResourceCommand::Txn { .. } => None,
    }
}

/// A Pod cloned from `parent`'s `spec.template`: `kind`/`apiVersion`
/// stamped, `metadata.name` set to `name`, `metadata.namespace` to
/// `namespace` when given, and owned by `owner`.
///
/// `Ok(None)` when the parent declares no template (absent or `null`) —
/// nothing to clone, the caller creates nothing.
///
/// # Errors
///
/// [`ShapeError`] when the template, its `metadata`, or its
/// `metadata.ownerReferences` holds the wrong JSON type. The path is
/// re-anchored under [`TEMPLATE`], so it names the field the operator
/// declared on the parent.
pub fn pod_from_template(
    parent: &Value,
    name: &str,
    namespace: Option<&str>,
    owner: OwnerReference,
) -> Result<Option<Value>, ShapeError> {
    let Some(template) = parent
        .get("spec")
        .and_then(|s| s.get("template"))
        .filter(|t| !t.is_null())
    else {
        return Ok(None);
    };
    let mut pod = template.clone();
    stamp_pod(&mut pod, name, namespace, owner).map_err(|e| e.under(TEMPLATE))?;
    Ok(Some(pod))
}

/// The writes [`pod_from_template`] makes into its clone, with paths
/// relative to the clone.
fn stamp_pod(
    pod: &mut Value,
    name: &str,
    namespace: Option<&str>,
    owner: OwnerReference,
) -> Result<(), ShapeError> {
    let root = object_mut(pod, &[])?;
    root.insert("kind".into(), Value::from("Pod"));
    root.insert("apiVersion".into(), Value::from("v1"));
    let metadata = object_mut(pod, &["metadata"])?;
    metadata.insert("name".into(), Value::from(name));
    if let Some(ns) = namespace {
        metadata.insert("namespace".into(), Value::from(ns));
    }
    set_owner_reference(pod, owner)?;
    Ok(())
}

/// The object at `path` inside a Pod built by [`pod_from_template`], for a
/// controller's own additions (a `DaemonSet`'s `spec.nodeName`, a Job's
/// `spec.restartPolicy`); a wrong shape is reported under [`TEMPLATE`].
///
/// # Errors
///
/// [`ShapeError`] when a step of `path` in the template holds the wrong
/// JSON type.
pub fn template_object_mut<'v>(
    pod: &'v mut Value,
    path: &'static [&'static str],
) -> Result<&'v mut serde_json::Map<String, Value>, ShapeError> {
    object_mut(pod, path).map_err(|e| e.under(TEMPLATE))
}

/// The `(group, version, kind)` of the parent an owned-children
/// controller sweeps, plus the `apiVersion` literal its owner-refs
/// stamp. A typed struct (not a bare tuple) so the four fields can't be
/// transposed at a call site.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParentGvk {
    pub group: &'static str,
    pub version: &'static str,
    pub kind: &'static str,
    /// The `apiVersion` literal owner-refs use (e.g. `"apps/v1"`,
    /// `"batch/v1"`). Distinct from `group`/`version` because a child's
    /// owner-ref carries the combined `apiVersion` string.
    pub api_version: &'static str,
}

impl ParentGvk {
    #[must_use]
    pub const fn new(
        group: &'static str,
        version: &'static str,
        kind: &'static str,
        api_version: &'static str,
    ) -> Self {
        Self {
            group,
            version,
            kind,
            api_version,
        }
    }

    /// The parent's `(group, version, kind)`, without the owner-ref
    /// `apiVersion`.
    #[must_use]
    pub const fn gvk(self) -> GroupVersionKind {
        gvk(self.group, self.version, self.kind)
    }
}

/// The typed delta one owned-children parent produces in a tick: the
/// child commands to propose (creates / evictions / scales) authored as
/// typed [`ResourceCommand`]s — never `format!()` of JSON.
#[derive(Debug, Default)]
pub struct ReconcileDelta {
    /// Commands to propose, in order. A parent any of whose commands (or
    /// whose status write) committed is one changed object in the report.
    pub commands: Vec<ResourceCommand>,
}

impl ReconcileDelta {
    /// Empty delta — the parent is already at its fixpoint.
    #[must_use]
    pub fn none() -> Self {
        Self::default()
    }

    /// Build a delta from a command vec.
    #[must_use]
    pub fn from_commands(commands: Vec<ResourceCommand>) -> Self {
        Self { commands }
    }
}

/// The shared owned-children reconcile shape. Implement this for a
/// controller and it gets `Controller` for free via the blanket impl
/// below — `parent_gvk` + `child_kinds` + `reconcile_one` +
/// `compute_status` is the WHOLE per-controller surface.
#[async_trait]
pub trait OwnedChildrenReconciler: Send + Sync {
    /// Stable controller name (telemetry + registration).
    fn name(&self) -> &'static str;

    /// The parent kind this controller sweeps + the `apiVersion` its
    /// owner-refs stamp.
    fn parent_gvk(&self) -> ParentGvk;

    /// The child kind(s) the blanket gathers as owned children (filtered
    /// by `is_owned_by(child, parent_uid)`). Usually a single kind
    /// (ReplicaSet→Pod, Deployment→ReplicaSet); the slice supports
    /// controllers that own more than one child kind.
    fn child_kinds(&self) -> &'static [GroupVersionKind];

    /// Every kind [`Self::reconcile_one`] reads from the store beyond the
    /// parent and child kinds (the Nodes a `DaemonSet` places a pod on, the
    /// claims a `StatefulSet` creates if absent). `&[]` when it reads none.
    ///
    /// No default: an implementer states it, so a read in `reconcile_one`
    /// is not left out of the wake filter by forgetting to override one.
    fn also_reads(&self) -> &'static [GroupVersionKind];

    /// The store handle the blanket lists + proposes through.
    fn store(&self) -> &StoreMesh;

    /// Optional namespace scope (`None` = all namespaces).
    fn namespace(&self) -> Option<&str>;

    /// The per-parent isolation runner the blanket sweeps through. Built
    /// with the controller's upstream component name and the reason a
    /// failed parent is announced under; its event sink is wired by the
    /// controller's `with_event_sink` builder.
    fn sweep(&self) -> &Sweep;

    /// The boundary clock the blanket reads ONCE per created child to
    /// freeze `metadata.creationTimestamp` into the replicated `Put`
    /// (see [`crate::create_stamp`]). Defaults to the production
    /// wall-clock; unit tests override it to pin a fixed instant so the
    /// reconcile stays deterministic + the stamped bytes are assertable.
    fn create_clock(&self) -> CreateClock {
        wall_clock
    }

    /// The ONLY per-controller child-reconcile logic: given one live
    /// parent + the owned children gathered BEFORE this delta, return
    /// the typed child delta (creates / evictions / scales). The blanket
    /// proposes each command in order.
    ///
    /// # Errors
    ///
    /// A store failure while computing the delta ends the sweep; an
    /// Item-scoped error ([`ControllerError::Shape`] for a template of the
    /// wrong JSON type) fails this parent only, with an Event on it.
    async fn reconcile_one(
        &self,
        parent: &Value,
        owned: &[(ResourceKey, Value)],
    ) -> Result<ReconcileDelta, ControllerError>;

    /// Compute the parent's desired `.status` from the LIVE owned
    /// children re-listed AFTER the delta committed. `None` means no
    /// status is written this pass: a controller that has no status, or
    /// one whose inputs it cannot read (a child whose status count is
    /// malformed) — it says so with a warning rather than aggregating a
    /// guess.
    ///
    /// `owned_after` is the post-delta owned-children set; the status
    /// math is the per-controller logic (replica counting, phase
    /// aggregation, …). `observed_generation` is the parent's
    /// `metadata.generation`, read once by the blanket before anything
    /// was written for the parent; a parent whose generation is malformed
    /// never reaches here.
    fn compute_status(
        &self,
        parent: &Value,
        owned_after: &[(ResourceKey, Value)],
        observed_generation: i64,
    ) -> Option<Value>;
}

/// Gather the owned children of `parent_uid` across every kind in
/// `child_kinds`, namespaced to `ns`. The single place
/// `is_owned_by(child, uid)` is applied for the family.
async fn gather_owned(
    store: &StoreMesh,
    child_kinds: &'static [GroupVersionKind],
    parent_uid: &str,
    ns: Option<&str>,
) -> Vec<(ResourceKey, Value)> {
    let mut owned = Vec::new();
    for ck in child_kinds {
        let all = store.list(ck.group, ck.version, ck.kind, ns).await;
        for (k, v) in all {
            if is_owned_by(&v, parent_uid) {
                owned.push((k, v));
            }
        }
    }
    owned
}

#[async_trait]
impl<T: OwnedChildrenReconciler> Controller for T {
    fn name(&self) -> &'static str {
        OwnedChildrenReconciler::name(self)
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let gvk = self.parent_gvk();

        // S1 — list parents. The sweep counts them (examined is the sum of
        // the per-parent outcomes).
        let parents = self
            .store()
            .list(gvk.group, gvk.version, gvk.kind, self.namespace())
            .await;

        // S2–S6 per parent, isolated: an Item-scoped failure is recorded
        // against its parent (Event, once per resourceVersion) and the
        // sweep continues; a store failure ends the tick, as before.
        let report = self
            .sweep()
            .run(&parents, |parent_key, parent_value| async move {
                ObjectOutcome::settle(reconcile_parent(self, parent_key, parent_value).await)
            })
            .await?;
        Ok(ReconcileOutcome::from(report))
    }
}

/// What an owned-children controller reads: the parent kind and the child
/// kinds its skeleton lists, and whatever its per-parent logic reads
/// besides. The same three answers drive the reads, so the wake filter
/// derived from this cannot miss a kind the skeleton lists.
impl<T: OwnedChildrenReconciler> DeclaresReads for T {
    fn reads(&self) -> Reads {
        Reads::of(&[self.parent_gvk().gvk()])
            .and(self.child_kinds().iter().copied())
            .and(self.also_reads().iter().copied())
    }
}

/// One parent's S2–S6, written with ordinary `?`; the sweep decides by the
/// error's scope whether it ends this parent or the tick.
async fn reconcile_parent<T: OwnedChildrenReconciler + ?Sized>(
    this: &T,
    parent_key: &ResourceKey,
    parent_value: &Value,
) -> Result<ObjectOutcome, ControllerError> {
    let store = this.store();
    let child_kinds = this.child_kinds();

    // S2 — skip parents the apiserver hasn't stamped a uid on yet.
    let Some(uid) = parent_value.uid() else {
        tracing::debug!(
            parent = %parent_key.label(),
            "skipping parent with no metadata.uid"
        );
        return Ok(ObjectOutcome::SKIPPED);
    };
    let ns = parent_key.namespace.as_deref();
    // The generation its status will claim to have observed, read before
    // anything is written for it: a malformed one fails this parent (a
    // Declarative Shape error — an Event on it) with nothing written.
    let generation = generation_of(parent_value)?;

    // S3/S4/S5 — the per-parent child delta, skipped WHOLE while the
    // parent itself is Terminating (see the module docs): its children are
    // gc's to remove now, and a delta computed here would put back what gc
    // had already taken, so the foreground delete would never finish.
    let mut effect = if parent_value.is_terminating() {
        tracing::debug!(
            parent = %parent_key.label(),
            "parent is Terminating; writing status only"
        );
        Effect::Unchanged
    } else {
        // S3/S4 — gather the owned children (pre-delta) the per-parent
        // logic reconciles against. Owner-ref construction itself is the
        // per-controller logic's concern (it calls owner::owner_ref_for
        // with its own apiVersion literal); the blanket only orchestrates
        // the gather/propose/status order.
        let owned = gather_owned(store, child_kinds, uid, ns).await;
        apply_child_delta(this, parent_key, parent_value, &owned).await?
    };

    // S6 — re-list owned children AFTER the delta committed (the store
    // applies proposals synchronously) so the status math reflects this
    // tick's own creates/deletes. Then write the CAS status (the same
    // `write_status_cas` primitive the hand-written ticks used).
    let owned_after = gather_owned(store, child_kinds, uid, ns).await;
    if let Some(desired_status) = this.compute_status(parent_value, &owned_after, generation) {
        let status = write_status_cas(store, parent_key, parent_value, &desired_status).await?;
        effect = effect.and(status.effect());
    }

    Ok(ObjectOutcome::from(effect))
}

/// S5 — the ONLY per-controller child reconcile, plus the proposal of the
/// delta it returns. It is its own function so that the one place that
/// skips it, a Terminating parent, reads as a straight line in
/// [`reconcile_parent`] rather than as an indent around forty lines.
///
/// The whole delta is computed before anything is proposed, so a parent
/// that fails here has had nothing written for it.
///
/// creationTimestamp boundary stamp (★★ determinism): a `Put` of a key NOT
/// yet in the store is a CREATE — freeze `metadata.creationTimestamp` from
/// ONE clock read HERE (the leader boundary, before propose) so every Raft
/// replica replays identical bytes. An update-shaped `Put` (key exists) is
/// left untouched: the field is create-time, never bumped.
async fn apply_child_delta<T: OwnedChildrenReconciler + ?Sized>(
    this: &T,
    parent_key: &ResourceKey,
    parent_value: &Value,
    owned: &[(ResourceKey, Value)],
) -> Result<Effect, ControllerError> {
    let store = this.store();
    let delta = this.reconcile_one(parent_value, owned).await?;
    // What this parent's writes did, read off each op the store returned:
    // a child delete the store answered NoOp (already gone) is no change.
    let mut effect = Effect::Unchanged;
    for mut command in delta.commands {
        let live = match child_write_target(&command) {
            Some(key) => store.get(key).await,
            None => None,
        };
        match ChildWrite::of(&command, live.as_ref()) {
            ChildWrite::LeaveTerminating => {
                tracing::debug!(
                    parent = %parent_key.label(),
                    child = %child_write_target(&command).map(ResourceKey::label).unwrap_or_default(),
                    "child is Terminating; left to its finalizers"
                );
                continue;
            }
            ChildWrite::Create => {
                if let ResourceCommand::Put { value, .. } = &mut command {
                    stamp_create_timestamp(value, this.create_clock());
                }
            }
            ChildWrite::Propose => {}
        }
        effect = effect.and(Effect::of(store.propose(command).await?.op));
    }
    Ok(effect)
}

#[cfg(test)]
mod tests {
    use super::*;
    use engenho_store::command::{Reason, ResourceCommand};
    use engenho_store::{InProcessRouter, default_config};
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;

    const FIXED_TS: &str = "2026-06-14T12:00:00Z";
    fn fixed_clock() -> String {
        FIXED_TS.to_string()
    }

    async fn test_store() -> Arc<StoreMesh> {
        let router = InProcessRouter::new();
        let cfg = default_config("controllers-owned-children").unwrap();
        let store = Arc::new(
            StoreMesh::start(1, "in-process://1".into(), router, cfg)
                .await
                .unwrap(),
        );
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        store
    }

    /// A minimal owned-children controller: a "Widget" parent owns one
    /// "Gadget" child it creates (a single child per parent, never
    /// updated). The fixed clock proves the blanket stamps
    /// creationTimestamp on the CREATE Put, frozen at the boundary.
    struct WidgetReconciler {
        store: Arc<StoreMesh>,
        sweep: Sweep,
    }

    impl WidgetReconciler {
        fn new(store: Arc<StoreMesh>) -> Self {
            Self {
                store,
                sweep: Sweep::new(
                    "widget-controller",
                    crate::event_recorder::Reason::FailedCreate,
                ),
            }
        }
    }

    #[async_trait]
    impl OwnedChildrenReconciler for WidgetReconciler {
        fn name(&self) -> &'static str {
            "widget"
        }
        fn parent_gvk(&self) -> ParentGvk {
            ParentGvk::new("demo", "v1", "Widget", "demo/v1")
        }
        fn child_kinds(&self) -> &'static [GroupVersionKind] {
            const CK: &[GroupVersionKind] = &[gvk("demo", "v1", "Gadget")];
            CK
        }
        fn also_reads(&self) -> &'static [GroupVersionKind] {
            const ALSO: &[GroupVersionKind] = &[gvk("demo", "v1", "Sprocket")];
            ALSO
        }
        fn store(&self) -> &StoreMesh {
            &self.store
        }
        fn namespace(&self) -> Option<&str> {
            None
        }
        fn sweep(&self) -> &Sweep {
            &self.sweep
        }
        fn create_clock(&self) -> CreateClock {
            fixed_clock
        }
        async fn reconcile_one(
            &self,
            parent: &Value,
            owned: &[(ResourceKey, Value)],
        ) -> Result<ReconcileDelta, ControllerError> {
            if !owned.is_empty() {
                return Ok(ReconcileDelta::none());
            }
            let ns = parent.namespace().unwrap_or("default").to_string();
            let owner = crate::owner::owner_ref_for(parent, "demo/v1", "Widget").unwrap();
            let mut child = json!({
                "kind": "Gadget", "apiVersion": "demo/v1",
                "metadata": {"name": "g", "namespace": ns}
            });
            crate::owner::set_owner_reference(&mut child, owner)?;
            let key = ResourceKey::namespaced("demo", "v1", "Gadget", &ns, "g");
            Ok(ReconcileDelta::from_commands(vec![ResourceCommand::Put {
                key,
                value: child,
                expected: None,
                reason: Reason::Controller,
            }]))
        }
        fn compute_status(
            &self,
            _parent: &Value,
            _owned_after: &[(ResourceKey, Value)],
            _observed_generation: i64,
        ) -> Option<Value> {
            None
        }
    }

    #[tokio::test]
    async fn blanket_stamps_creation_timestamp_on_created_child() {
        let store = test_store().await;
        // Seed a parent Widget (the apiserver path would stamp its uid; here
        // we propose it as Operator so the store mints uid deterministically).
        let parent_key = ResourceKey::namespaced("demo", "v1", "Widget", "team-x", "w");
        store
            .propose(ResourceCommand::put(
                parent_key,
                json!({"kind": "Widget", "apiVersion": "demo/v1",
                       "metadata": {"name": "w", "namespace": "team-x"}}),
                Reason::Operator,
            ))
            .await
            .unwrap();

        let c = WidgetReconciler::new(store.clone());
        let out = c.tick().await.unwrap();
        assert!(out.objects_changed() >= 1, "the child was created");

        // The created child carries the FROZEN creationTimestamp.
        let child = store
            .get(&ResourceKey::namespaced(
                "demo", "v1", "Gadget", "team-x", "g",
            ))
            .await
            .expect("child Gadget exists");
        assert_eq!(
            child
                .get("metadata")
                .unwrap()
                .get("creationTimestamp")
                .unwrap(),
            FIXED_TS,
            "controller-created child must carry the boundary-frozen creationTimestamp"
        );
    }

    #[tokio::test]
    async fn blanket_does_not_bump_creation_timestamp_on_subsequent_ticks() {
        let store = test_store().await;
        let parent_key = ResourceKey::namespaced("demo", "v1", "Widget", "team-y", "w");
        store
            .propose(ResourceCommand::put(
                parent_key,
                json!({"kind": "Widget", "apiVersion": "demo/v1",
                       "metadata": {"name": "w", "namespace": "team-y"}}),
                Reason::Operator,
            ))
            .await
            .unwrap();

        let c = WidgetReconciler::new(store.clone());
        // First tick creates the child + stamps the timestamp.
        c.tick().await.unwrap();
        let key = ResourceKey::namespaced("demo", "v1", "Gadget", "team-y", "g");
        let ts1 = store
            .get(&key)
            .await
            .unwrap()
            .get("metadata")
            .unwrap()
            .get("creationTimestamp")
            .unwrap()
            .clone();
        assert_eq!(ts1, FIXED_TS);

        // Several more ticks: the child already exists (reconcile_one returns
        // none), and even if a Put were re-issued the store-get-is-none guard
        // prevents a re-stamp. The timestamp is STABLE — never bumped.
        for _ in 0..3 {
            c.tick().await.unwrap();
        }
        let ts2 = store
            .get(&key)
            .await
            .unwrap()
            .get("metadata")
            .unwrap()
            .get("creationTimestamp")
            .unwrap()
            .clone();
        assert_eq!(
            ts1, ts2,
            "creationTimestamp must be stable across reconciles"
        );
    }

    #[test]
    fn parent_gvk_carries_four_fields() {
        let g = ParentGvk::new("apps", "v1", "ReplicaSet", "apps/v1");
        assert_eq!(g.group, "apps");
        assert_eq!(g.version, "v1");
        assert_eq!(g.kind, "ReplicaSet");
        assert_eq!(g.api_version, "apps/v1");
    }

    #[test]
    fn parent_gvk_drops_only_the_api_version() {
        let g = ParentGvk::new("apps", "v1", "ReplicaSet", "apps/v1").gvk();
        assert_eq!(g, gvk("apps", "v1", "ReplicaSet"));
    }

    /// The wake filter is derived from these reads (T1.7): the parent the
    /// skeleton lists, the children it gathers, and what the per-parent
    /// logic reads besides — and nothing it does not read.
    #[tokio::test]
    async fn an_owned_children_controller_reads_its_parent_children_and_extras() {
        let c = WidgetReconciler::new(test_store().await);
        let reads = c.reads();
        assert_eq!(
            reads.kinds(),
            Some(
                &[
                    gvk("demo", "v1", "Widget"),
                    gvk("demo", "v1", "Gadget"),
                    gvk("demo", "v1", "Sprocket"),
                ][..]
            )
        );
        let wakes = reads.filter();
        for kind in ["Widget", "Gadget", "Sprocket"] {
            assert!(wakes.wakes_on(kind), "{kind} does not wake it");
        }
        assert!(!wakes.wakes_on("Pod"));
    }

    #[test]
    fn reconcile_delta_none_is_empty() {
        let d = ReconcileDelta::none();
        assert!(d.commands.is_empty());
    }

    // ── a Terminating child is left alone (I3) ───────────────────────────

    fn child_key() -> ResourceKey {
        ResourceKey::namespaced("", "v1", "Pod", "ns", "rs-0")
    }

    fn live_child() -> Value {
        json!({"metadata": {"name": "rs-0", "finalizers": ["example.com/hold"]}})
    }

    fn terminating_child() -> Value {
        json!({"metadata": {
            "name": "rs-0",
            "finalizers": ["example.com/hold"],
            "deletionTimestamp": "2026-09-19T00:00:00Z"
        }})
    }

    /// One command of each kind at the child's key.
    fn every_command() -> [ResourceCommand; 4] {
        [
            ResourceCommand::put(child_key(), live_child(), Reason::Controller),
            ResourceCommand::delete(child_key(), Reason::Controller),
            ResourceCommand::patch(
                child_key(),
                json!({"metadata": {"finalizers": []}}),
                Reason::Controller,
            ),
            ResourceCommand::Txn {
                compares: Vec::new(),
                success: Vec::new(),
                failure: Vec::new(),
                reason: Reason::Controller,
            },
        ]
    }

    #[test]
    fn a_put_or_delete_to_a_terminating_child_is_not_proposed() {
        let [put, delete, patch, txn] = every_command();
        let terminating = terminating_child();
        assert_eq!(
            ChildWrite::of(&put, Some(&terminating)),
            ChildWrite::LeaveTerminating,
            "a Put would replace a Terminating object with a live one"
        );
        assert_eq!(
            ChildWrite::of(&delete, Some(&terminating)),
            ChildWrite::LeaveTerminating,
            "a second delete of a Terminating object is the store's NoOp"
        );
        assert_eq!(
            ChildWrite::of(&patch, Some(&terminating)),
            ChildWrite::Propose,
            "a patch is how a Terminating object's finalizers are released"
        );
        assert_eq!(ChildWrite::of(&txn, None), ChildWrite::Propose);
    }

    #[test]
    fn a_live_or_absent_child_is_written_as_asked() {
        let [put, delete, patch, _] = every_command();
        let live = live_child();
        assert_eq!(ChildWrite::of(&put, None), ChildWrite::Create);
        assert_eq!(ChildWrite::of(&put, Some(&live)), ChildWrite::Propose);
        assert_eq!(ChildWrite::of(&delete, Some(&live)), ChildWrite::Propose);
        assert_eq!(ChildWrite::of(&delete, None), ChildWrite::Propose);
        assert_eq!(ChildWrite::of(&patch, Some(&live)), ChildWrite::Propose);
    }

    #[test]
    fn only_a_put_or_a_delete_names_a_key_to_read() {
        let [put, delete, patch, txn] = every_command();
        assert_eq!(child_write_target(&put), Some(&child_key()));
        assert_eq!(child_write_target(&delete), Some(&child_key()));
        assert_eq!(child_write_target(&patch), None);
        assert_eq!(child_write_target(&txn), None);
    }

    #[test]
    fn live_children_leaves_out_the_terminating_ones() {
        let owned = vec![
            (child_key(), terminating_child()),
            (
                ResourceKey::namespaced("", "v1", "Pod", "ns", "rs-1"),
                json!({"metadata": {"name": "rs-1"}}),
            ),
        ];
        let live: Vec<&str> = live_children(&owned)
            .map(|(k, _)| k.name.as_str())
            .collect();
        assert_eq!(live, ["rs-1"]);
    }
}
