//! `NamespaceController` — namespace-cascade (Background) deletion.
//!
//! The Viggy/controllers-not-runbooks realization of Kubernetes'
//! namespace teardown: deleting a Namespace does NOT synchronously remove
//! its contents in-request. Instead the namespace goes `Terminating` (the
//! finalizer gate in `engenho-store::state::apply_delete` stamps a
//! `deletionTimestamp` because the namespace carries the `kubernetes`
//! finalizer) and THIS controller drives the background sweep:
//!
//!   1. list every namespaced object in the Terminating namespace
//!      (across the typed served namespaced kinds — [`RESOURCE_CATALOG`]
//!      rows with `namespaced == true`) and DELETE each;
//!   2. set `status.phase = "Terminating"` so kubectl shows the phase;
//!   3. once the namespace is EMPTY of namespaced objects, clear the
//!      `kubernetes` finalizer via a typed `Patch` — which (per the
//!      store's finalizer-release rule) empties `metadata.finalizers` on a
//!      deletionTimestamp-bearing object and so the namespace itself is
//!      GC-removed.
//!
//! ## Why a raw [`Controller`] (not [`OwnedChildrenReconciler`](crate::owned_children::OwnedChildrenReconciler))
//!
//! Like [`crate::gc::GcController`], the cascade has NO single parent kind
//! and does a CROSS-KIND sweep — it is "out of family" for the
//! single-parent owned-children reconciler. It implements the raw
//! `Controller` trait directly, modeled on `GcController`.
//!
//! ## Finalizer-awareness all the way down
//!
//! Each child delete is a normal `ResourceCommand::Delete`. If a CHILD
//! object itself bears finalizers, the store's gate gives IT the
//! Terminating treatment (deletionTimestamp set, kept until its
//! finalizers clear) — so the cascade is finalizer-aware end to end. A
//! child already Terminating is not deleted again (I3): it waits on its
//! finalizers, and a second delete is the store's `NoOp`. The controller
//! re-ticks (`WatchDriver` fallback) until the namespace is actually empty.
//!
//! ## Scope
//!
//! Cascade covers every namespaced kind served right now: the built-in
//! [`RESOURCE_CATALOG`] rows plus every served version of every stored
//! `CustomResourceDefinition` ([`ServedKinds`], the garbage collector's
//! `RESTMapper`), rebuilt each tick.
//!
//! ## Where the `kubernetes` finalizer lives
//!
//! The apiserver births a Namespace with `kubernetes` in `spec.finalizers`,
//! as upstream does, and the store holds a deleted Namespace Terminating on
//! that list ([`engenho_store::ApplySemantics::V2`]). A Namespace stored
//! before then may carry it in `metadata.finalizers`; both are honoured and
//! both are cleared.

use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use engenho_config::NamespaceEnds;
use engenho_store::{
    StoreMesh,
    command::{Reason, ResourceCommand},
    resource::ResourceKey,
};
use engenho_types::generated_v1_34::{RESOURCE_CATALOG, ResourceDescriptor};
use engenho_types::kind::Scope;
use serde_json::Value;
use tracing::{debug, info};

use crate::controller::{Controller, ReconcileOutcome, ReconcileReport};
use crate::effect::Effect;
use crate::error::ControllerError;
use crate::gc::{ServedKind, ServedKinds};
use crate::meta::ObjectMeta;
use crate::reads::{DeclaresReads, Reads};
use crate::status::{resource_version_of, write_status_cas};

/// The Kubernetes namespace finalizer — gates a Namespace's removal until
/// its contents are gone. Stamped at create (apiserver) + cleared here.
const KUBERNETES_FINALIZER: &str = "kubernetes";

/// When a namespace ends, as a time. One whose time can not be read has none.
pub const ENDS: &str = "engenho.io/ends";

fn is_over(ns: &Value, now: SystemTime) -> bool {
    ns["metadata"]["annotations"][ENDS]
        .as_str()
        .and_then(engenho_types::time::parse_rfc3339_system_time)
        .is_some_and(|ends| ends <= now)
}

/// The account a pod runs under when it names none.
const DEFAULT_ACCOUNT: &str = "default";

/// Where a pod finds the certificate the API server's own is signed with.
const ROOT_CA: &str = "kube-root-ca.crt";
const ROOT_CA_SAYS: &str = "Contains a CA bundle that can be used to verify the kube-apiserver when using internal endpoints such as the internal service IP or kubernetes.default.svc. No other usage is guaranteed across distributions of Kubernetes clusters.";

/// The typed catalog-reflection surface: every served NAMESPACED kind,
/// from [`RESOURCE_CATALOG`] where `namespaced == true`. The cascade
/// iterates this mechanically — adding a namespaced kind to the catalog
/// extends the cascade with no controller edit.
#[must_use]
pub fn namespaced_kinds() -> impl Iterator<Item = &'static ResourceDescriptor> {
    RESOURCE_CATALOG.iter().filter(|d| d.namespaced)
}

pub struct NamespaceController {
    store: Arc<StoreMesh>,
    /// Namespace scope filter (empty/None = all). Mirrors the other
    /// controllers' `namespace` knob; the cascade itself is per-namespace
    /// (it sweeps the Terminating namespace's own contents).
    #[allow(dead_code)]
    namespace: Option<String>,
    ends: NamespaceEnds,
    root_ca: Option<String>,
}

impl NamespaceController {
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, namespace: Option<String>) -> Self {
        Self {
            store,
            namespace,
            ends: NamespaceEnds::Kept,
            root_ca: None,
        }
    }

    /// The certificate every namespace is given; `None` gives none.
    #[must_use]
    pub fn with_root_ca(mut self, pem: Option<String>) -> Self {
        self.root_ca = pem;
        self
    }

    /// What follows when the time on a namespace has passed.
    #[must_use]
    pub const fn with_ends(mut self, ends: NamespaceEnds) -> Self {
        self.ends = ends;
        self
    }

    /// Delete a namespace whose time is up, as it was when it was read: one
    /// that was given more time since is looked at again.
    async fn end(
        &self,
        key: ResourceKey,
        ns: &Value,
        report: &mut ReconcileReport,
    ) -> Result<(), ControllerError> {
        info!(namespace = %key.name, "its time is up; deleting it");
        let out = self
            .store
            .propose(ResourceCommand::delete_at(
                key,
                resource_version_of(ns),
                Reason::Controller,
                Some(engenho_types::time::now_rfc3339_utc()),
            ))
            .await?;
        report.record(Effect::of(out.op));
        Ok(())
    }

    /// The finalizer list at `section.finalizers` (`spec` or `metadata`)
    /// of a Namespace object.
    fn finalizers_at(ns: &Value, section: &str) -> Vec<String> {
        ns.get(section)
            .and_then(|m| m.get("finalizers"))
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Whether the namespace still holds the `kubernetes` finalizer, in
    /// `spec.finalizers` or `metadata.finalizers`.
    fn holds_kubernetes_finalizer(ns: &Value) -> bool {
        ["spec", "metadata"].iter().any(|section| {
            Self::finalizers_at(ns, section)
                .iter()
                .any(|f| f == KUBERNETES_FINALIZER)
        })
    }

    /// Every namespaced kind served right now, each group/version/kind
    /// once: the catalog plus every stored CRD's served versions.
    async fn served_namespaced(&self) -> Vec<ServedKind> {
        let crds = self
            .store
            .list(
                "apiextensions.k8s.io",
                "v1",
                "CustomResourceDefinition",
                None,
            )
            .await;
        let served = ServedKinds::builtin().with_crds(crds.iter().map(|(_, crd)| crd));
        let mut kinds: Vec<ServedKind> = Vec::new();
        for k in served.iter().filter(|k| k.scope == Scope::Namespaced) {
            if !kinds
                .iter()
                .any(|s| s.group == k.group && s.version == k.version && s.kind == k.kind)
            {
                kinds.push(k.clone());
            }
        }
        kinds
    }

    /// Give a living namespace its `default` account, and give it back when
    /// somebody deletes it, as upstream's controller manager does.
    async fn keep_default_account(
        &self,
        ns_name: &str,
        report: &mut ReconcileReport,
    ) -> Result<(), ControllerError> {
        let key = ResourceKey::namespaced("", "v1", "ServiceAccount", ns_name, DEFAULT_ACCOUNT);
        if self.store.get(&key).await.is_some() {
            return Ok(());
        }
        let account = serde_json::json!({
            "apiVersion": "v1",
            "kind": "ServiceAccount",
            "metadata": { "name": DEFAULT_ACCOUNT, "namespace": ns_name },
        });
        let out = self
            .store
            .propose(ResourceCommand::put(key, account, Reason::Controller))
            .await?;
        report.record(Effect::of(out.op));
        Ok(())
    }

    /// Give a living namespace the certificate its pods check the API server
    /// with, and put it right when somebody changes or deletes it.
    async fn keep_root_ca(
        &self,
        ns_name: &str,
        report: &mut ReconcileReport,
    ) -> Result<(), ControllerError> {
        let Some(pem) = &self.root_ca else {
            return Ok(());
        };
        let key = ResourceKey::namespaced("", "v1", "ConfigMap", ns_name, ROOT_CA);
        let data = serde_json::json!({ "ca.crt": pem });
        let mut kept = match self.store.get(&key).await {
            Some(held) if held["data"] == data => return Ok(()),
            Some(held) => held,
            None => serde_json::json!({
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {
                    "name": ROOT_CA,
                    "namespace": ns_name,
                    "annotations": { "kubernetes.io/description": ROOT_CA_SAYS },
                },
            }),
        };
        kept["data"] = data;
        let out = self
            .store
            .propose(ResourceCommand::put(key, kept, Reason::Controller))
            .await?;
        report.record(Effect::of(out.op));
        Ok(())
    }

    /// Sweep one Terminating namespace: delete every namespaced object in
    /// it, set `status.phase = Terminating`, and — when empty — clear the
    /// `kubernetes` finalizer (which removes the namespace via the store's
    /// finalizer-release rule). Every write is recorded on `report` by what
    /// the store did with it.
    async fn sweep(
        &self,
        ns_name: &str,
        ns_obj: &Value,
        report: &mut ReconcileReport,
    ) -> Result<(), ControllerError> {
        // Freeze ONE boundary clock read for THIS sweep — threaded into
        // every child delete so a finalizer-bearing child gets a Terminating
        // deletionTimestamp (the store's finalizer gate stamps it from this
        // REPLICATED scalar, never its own clock). A controller is the right
        // place to read the clock (it's the boundary, not the deterministic
        // store-apply path). Without this, a child with its OWN finalizer
        // would hit the gate's "finalizer + no timestamp ⇒ NoOp" branch and
        // the cascade would never drain it.
        let deletion_ts = engenho_types::time::now_rfc3339_utc();

        // 1. What is left in it, across every served namespaced kind,
        //    CRD-served kinds included.
        let mut left: Vec<(ServedKind, Vec<(ResourceKey, Value)>)> = Vec::new();
        for kind in self.served_namespaced().await {
            let objects = self
                .store
                .list(&kind.group, &kind.version, &kind.kind, Some(ns_name))
                .await;
            if !objects.is_empty() {
                left.push((kind, objects));
            }
        }
        let remaining: usize = left.iter().map(|(_, objects)| objects.len()).sum();

        // 2. The phase, and what it waits for.
        let ns_key = ResourceKey::cluster_scoped("", "v1", "Namespace", ns_name);
        let mut desired_status = serde_json::json!({ "phase": "Terminating" });
        if remaining > 0 {
            desired_status["conditions"] = conditions(ns_obj, &left, &deletion_ts);
        }
        let status = write_status_cas(&self.store, &ns_key, ns_obj, &desired_status).await?;
        report.record(status.effect());

        // 3. The pods go first, so that none of them runs on without the
        //    policies and the settings it was given; the rest follows when no
        //    pod is left (upstream's OrderedNamespaceDeletion).
        let of_pods = |kind: &ServedKind| kind.group.is_empty() && kind.kind == "Pod";
        let pods_left = left.iter().any(|(kind, _)| of_pods(kind));
        for (_, objects) in left
            .into_iter()
            .filter(|(kind, _)| !pods_left || of_pods(kind))
        {
            for (key, value) in objects {
                // Already Terminating: its delete was accepted and its own
                // finalizers hold it. Deleting it again is the store's
                // NoOp, one Raft entry per tick for as long as the finalizer
                // holds, so it is left alone. It still counts as remaining:
                // the namespace waits for it to go.
                if value.is_terminating() {
                    continue;
                }
                debug!(
                    namespace = ns_name,
                    child = %key.label(),
                    "cascade-deleting namespaced object"
                );
                // GC-reason delete carrying the frozen sweep timestamp. If
                // the child bears its OWN finalizers, the store gate stamps
                // its deletionTimestamp (Terminating) from this replicated
                // scalar and keeps it until its finalizers clear; the next
                // tick re-counts it as still-remaining (cascade is
                // finalizer-aware all the way down). A no-finalizer child is
                // removed immediately.
                let out = self
                    .store
                    .propose(ResourceCommand::delete_at(
                        key,
                        None,
                        Reason::GarbageCollector,
                        Some(deletion_ts.clone()),
                    ))
                    .await?;
                // Only a real removal / Terminating stamp counts as a change.
                report.record(Effect::of(out.op));
            }
        }

        // 4. If the namespace is now EMPTY of namespaced objects, clear the
        //    kubernetes finalizer so the namespace itself is removed. We use
        //    the LIVE listed-this-tick `remaining` count; a non-zero count
        //    means we re-tick (WatchDriver fallback) until drained.
        if remaining == 0 {
            if Self::holds_kubernetes_finalizer(ns_obj) {
                let mut patch = serde_json::Map::new();
                for section in ["spec", "metadata"] {
                    let current = Self::finalizers_at(ns_obj, section);
                    if current.iter().any(|f| f == KUBERNETES_FINALIZER) {
                        let next: Vec<String> = current
                            .into_iter()
                            .filter(|f| f != KUBERNETES_FINALIZER)
                            .collect();
                        patch.insert(
                            section.to_string(),
                            serde_json::json!({ "finalizers": next }),
                        );
                    }
                }
                let patch = Value::Object(patch);
                info!(
                    namespace = ns_name,
                    "namespace empty; clearing kubernetes finalizer (removal follows)"
                );
                let out = self
                    .store
                    .propose(ResourceCommand::patch(
                        ns_key,
                        patch,
                        Reason::GarbageCollector,
                    ))
                    .await?;
                report.record(Effect::of(out.op));
            }
        } else {
            debug!(
                namespace = ns_name,
                remaining, "namespace still has objects; will re-tick"
            );
        }

        Ok(())
    }
}

/// What upstream says of a namespace that ends: that everything in it could
/// be found and deleted, and what it still waits for.
fn conditions(ns: &Value, left: &[(ServedKind, Vec<(ResourceKey, Value)>)], now: &str) -> Value {
    let named = |kind: &ServedKind| match kind.group.as_str() {
        "" => kind.kind.to_lowercase(),
        group => format!("{}.{group}", kind.kind.to_lowercase()),
    };
    let mut resources: Vec<String> = left
        .iter()
        .map(|(kind, objects)| format!("{} has {} resource instances", named(kind), objects.len()))
        .collect();
    resources.sort();
    let mut holds: std::collections::BTreeMap<&str, usize> = std::collections::BTreeMap::new();
    for (_, object) in left.iter().flat_map(|(_, objects)| objects) {
        for finalizer in object["metadata"]["finalizers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            *holds.entry(finalizer).or_default() += 1;
        }
    }
    let holds: Vec<String> = holds
        .into_iter()
        .map(|(finalizer, n)| format!("{finalizer} in {n} resource instances"))
        .collect();
    let mut told = vec![
        (
            "NamespaceDeletionDiscoveryFailure",
            "False",
            "ResourcesDiscovered",
            "All resources successfully discovered".to_string(),
        ),
        (
            "NamespaceDeletionGroupVersionParsingFailure",
            "False",
            "ParsedGroupVersions",
            "All legacy kube types successfully parsed".to_string(),
        ),
        (
            "NamespaceDeletionContentFailure",
            "False",
            "ContentDeleted",
            "All content successfully deleted, may be waiting on finalization".to_string(),
        ),
        (
            "NamespaceContentRemaining",
            "True",
            "SomeResourcesRemain",
            format!("Some resources are remaining: {}", resources.join(", ")),
        ),
    ];
    if holds.is_empty() {
        told.push((
            "NamespaceFinalizersRemaining",
            "False",
            "ContentHasNoFinalizers",
            "All content-preserving finalizers finished".to_string(),
        ));
    } else {
        told.push((
            "NamespaceFinalizersRemaining",
            "True",
            "SomeFinalizersRemain",
            format!(
                "Some content in the namespace has finalizers remaining: {}",
                holds.join(", ")
            ),
        ));
    }
    let held = ns["status"]["conditions"].as_array();
    told.into_iter()
        .map(|(kind, status, reason, message)| {
            let since = held
                .into_iter()
                .flatten()
                .find(|c| c["type"] == kind && c["status"] == status)
                .and_then(|c| c["lastTransitionTime"].as_str())
                .unwrap_or(now);
            serde_json::json!({ "type": kind, "status": status, "reason": reason,
                "message": message, "lastTransitionTime": since })
        })
        .collect()
}

/// The cascade lists every served namespaced kind, CRD-served kinds it
/// cannot name ahead of time included, so every event wakes it (as
/// [`crate::gc::GcController`]). A child's deletion then wakes it, so a
/// namespace finishes draining when its last object goes rather than a
/// fallback interval later.
impl DeclaresReads for NamespaceController {
    fn reads(&self) -> Reads {
        Reads::every()
    }
}

#[async_trait]
impl Controller for NamespaceController {
    fn name(&self) -> &'static str {
        "namespace"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let mut report = ReconcileReport::default();

        // Enumerate Namespaces (cluster-scoped).
        let namespaces = self.store.list("", "v1", "Namespace", None).await;
        report.objects_examined = namespaces.len();

        for (key, ns_obj) in namespaces {
            if !ns_obj.is_terminating() {
                if self.ends == NamespaceEnds::Kept && is_over(&ns_obj, SystemTime::now()) {
                    self.end(key, &ns_obj, &mut report).await?;
                    continue;
                }
                self.keep_default_account(&key.name, &mut report).await?;
                self.keep_root_ca(&key.name, &mut report).await?;
                continue;
            }
            // Only act on Terminating namespaces that still hold the
            // kubernetes finalizer (the ones we own the teardown of).
            if !Self::holds_kubernetes_finalizer(&ns_obj) {
                continue;
            }
            let ns_name = &key.name;
            self.sweep(ns_name, &ns_obj, &mut report).await?;
        }

        // Done — the WatchDriver fallback tick re-runs until each
        // Terminating namespace drains (mirrors gc.rs).
        Ok(report.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use engenho_store::{InProcessRouter, default_config};
    use serde_json::json;
    use std::time::Duration;

    /// Build a single-node in-memory `StoreMesh` (the controller-test rig the
    /// other reconciler tests use — see `tests/r9_replicaset_controller.rs`).
    async fn test_store() -> Arc<StoreMesh> {
        let router = InProcessRouter::new();
        let cfg = default_config("controllers-namespace").unwrap();
        let store = Arc::new(
            StoreMesh::start(1, "in-process://1".into(), router, cfg)
                .await
                .unwrap(),
        );
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        store
    }

    async fn put(store: &StoreMesh, key: ResourceKey, value: Value) {
        store
            .propose(ResourceCommand::put(key, value, Reason::Operator))
            .await
            .expect("put");
    }

    #[tokio::test]
    async fn a_namespace_ends_at_the_time_written_on_it_and_no_other_does() {
        let store = test_store().await;
        for (name, ends) in [
            ("past", Some("2026-01-01T00:00:00Z")),
            ("later", Some("2999-01-01T00:00:00Z")),
            ("unread", Some("soon")),
            ("open", None),
        ] {
            let mut ns = json!({
                "kind": "Namespace", "apiVersion": "v1",
                "metadata": { "name": name },
                "spec": { "finalizers": [KUBERNETES_FINALIZER] }
            });
            if let Some(ends) = ends {
                ns["metadata"]["annotations"] = json!({ ENDS: ends });
            }
            let key = ResourceKey::cluster_scoped("", "v1", "Namespace", name);
            put(&store, key, ns).await;
        }
        let left = || async {
            let all = store.list("", "v1", "Namespace", None).await;
            let mut names: Vec<String> = all.into_iter().map(|(key, _)| key.name).collect();
            names.sort_unstable();
            names
        };

        let ignores =
            NamespaceController::new(store.clone(), None).with_ends(NamespaceEnds::Ignored);
        ignores.tick().await.unwrap();
        ignores.tick().await.unwrap();
        assert_eq!(left().await, ["later", "open", "past", "unread"]);

        let keeps = NamespaceController::new(store.clone(), None);
        for _ in 0..4 {
            keeps.tick().await.unwrap();
        }
        assert_eq!(left().await, ["later", "open", "unread"]);
    }

    #[tokio::test]
    async fn every_namespace_holds_the_certificate_its_pods_check_the_api_server_with() {
        let store = test_store().await;
        let ns = json!({ "kind": "Namespace", "apiVersion": "v1", "metadata": { "name": "live" } });
        put(
            &store,
            ResourceKey::cluster_scoped("", "v1", "Namespace", "live"),
            ns,
        )
        .await;
        let key = ResourceKey::namespaced("", "v1", "ConfigMap", "live", ROOT_CA);
        let controller =
            NamespaceController::new(store.clone(), None).with_root_ca(Some("PEM".into()));
        controller.tick().await.unwrap();
        assert_eq!(store.get(&key).await.unwrap()["data"]["ca.crt"], "PEM");

        let changed = json!({ "kind": "ConfigMap", "apiVersion": "v1",
            "metadata": { "name": ROOT_CA, "namespace": "live" }, "data": { "ca.crt": "other" } });
        put(&store, key.clone(), changed).await;
        controller.tick().await.unwrap();
        assert_eq!(
            store.get(&key).await.unwrap()["data"],
            json!({ "ca.crt": "PEM" })
        );

        store
            .propose(ResourceCommand::delete(key.clone(), Reason::Operator))
            .await
            .unwrap();
        controller.tick().await.unwrap();
        assert!(store.get(&key).await.is_some());
    }

    #[test]
    fn namespaced_kinds_filters_to_namespaced_only() {
        // The catalog-reflection surface enumerates ONLY namespaced rows.
        let kinds: Vec<&str> = namespaced_kinds().map(|d| d.kind).collect();
        assert!(kinds.contains(&"ConfigMap"));
        assert!(kinds.contains(&"Deployment"));
        assert!(kinds.contains(&"Pod"));
        // Cluster-scoped kinds are excluded.
        assert!(!kinds.contains(&"Namespace"));
        assert!(!kinds.contains(&"Node"));
        assert!(!kinds.contains(&"ClusterRole"));
        // Every enumerated descriptor is genuinely namespaced.
        assert!(namespaced_kinds().all(|d| d.namespaced));
    }

    #[tokio::test]
    async fn cascade_deletes_children_then_clears_finalizer() {
        let store = test_store().await;
        let c = NamespaceController::new(store.clone(), None);

        // Seed a Terminating namespace WITH the kubernetes finalizer.
        let ns_key = ResourceKey::cluster_scoped("", "v1", "Namespace", "demo");
        put(
            &store,
            ns_key.clone(),
            json!({
                "kind": "Namespace",
                "apiVersion": "v1",
                "metadata": {
                    "name": "demo",
                    "finalizers": [KUBERNETES_FINALIZER],
                    "deletionTimestamp": "2026-06-08T00:00:00Z"
                },
                "status": { "phase": "Active" }
            }),
        )
        .await;
        // + 1 ConfigMap and 1 Deployment in it.
        put(
            &store,
            ResourceKey::namespaced("", "v1", "ConfigMap", "demo", "a"),
            json!({"kind": "ConfigMap", "metadata": {"name": "a", "namespace": "demo"}, "data": {"x": "y"}}),
        )
        .await;
        put(
            &store,
            ResourceKey::namespaced("apps", "v1", "Deployment", "demo", "d"),
            json!({"kind": "Deployment", "metadata": {"name": "d", "namespace": "demo"}, "spec": {"replicas": 1}}),
        )
        .await;

        // First tick: status.phase=Terminating (1) + 2 child deletes = 3
        // changes; the namespace is NOT yet empty THIS tick (children were
        // listed as present), so the finalizer is not cleared.
        let out = c.tick().await.unwrap();
        assert!(out.objects_changed >= 2, "both children deleted");
        // Children are gone.
        assert!(
            store
                .get(&ResourceKey::namespaced("", "v1", "ConfigMap", "demo", "a"))
                .await
                .is_none(),
            "configmap cascade-deleted"
        );
        assert!(
            store
                .get(&ResourceKey::namespaced(
                    "apps",
                    "v1",
                    "Deployment",
                    "demo",
                    "d"
                ))
                .await
                .is_none(),
            "deployment cascade-deleted"
        );

        // Second tick: namespace now empty → clear the kubernetes
        // finalizer, which removes the namespace itself.
        let out2 = c.tick().await.unwrap();
        assert!(out2.objects_changed >= 1, "finalizer cleared");
        assert!(
            store.get(&ns_key).await.is_none(),
            "namespace removed once finalizer cleared"
        );
    }

    #[tokio::test]
    async fn cascade_is_finalizer_aware_for_children() {
        // A child bearing its OWN finalizer gets the Terminating treatment
        // (deletionTimestamp stamped, kept) on the first sweep — the cascade
        // threads a frozen timestamp so the store gate stamps it. The
        // namespace is NOT removed while the child is still present. Once the
        // child's finalizer clears, the next sweep drains it + removes the ns.
        let store = test_store().await;
        let c = NamespaceController::new(store.clone(), None);
        let ns_key = ResourceKey::cluster_scoped("", "v1", "Namespace", "fin");
        put(
            &store,
            ns_key.clone(),
            json!({
                "kind": "Namespace",
                "metadata": {
                    "name": "fin",
                    "finalizers": [KUBERNETES_FINALIZER],
                    "deletionTimestamp": "2026-06-08T00:00:00Z"
                }
            }),
        )
        .await;
        let child_key = ResourceKey::namespaced("", "v1", "ConfigMap", "fin", "held");
        put(
            &store,
            child_key.clone(),
            json!({
                "kind": "ConfigMap",
                "metadata": {"name": "held", "namespace": "fin", "finalizers": ["example.com/hold"]},
                "data": {"x": "y"}
            }),
        )
        .await;

        // First sweep: the child is given a deletionTimestamp (Terminating),
        // NOT removed; the namespace stays (child still present).
        c.tick().await.unwrap();
        let child = store
            .get(&child_key)
            .await
            .expect("child still present (Terminating)");
        assert!(
            child
                .get("metadata")
                .and_then(|m| m.get("deletionTimestamp"))
                .and_then(|d| d.as_str())
                .is_some(),
            "finalizer-bearing child got a deletionTimestamp (Terminating)"
        );
        assert!(
            store.get(&ns_key).await.is_some(),
            "ns held while child present"
        );

        // Clear the child's finalizer → it is removed by the store rule.
        store
            .propose(ResourceCommand::patch(
                child_key.clone(),
                json!({"metadata": {"finalizers": []}}),
                Reason::Operator,
            ))
            .await
            .unwrap();
        assert!(
            store.get(&child_key).await.is_none(),
            "child removed after finalizer clear"
        );

        // Next sweep: namespace now empty → finalizer cleared → removed.
        c.tick().await.unwrap();
        assert!(store.get(&ns_key).await.is_none(), "ns removed once empty");
    }

    #[tokio::test]
    async fn a_living_namespace_keeps_its_default_account_and_a_dying_one_loses_it() {
        let store = test_store().await;
        let c = NamespaceController::new(store.clone(), None);
        let ns_key = ResourceKey::cluster_scoped("", "v1", "Namespace", "live");
        put(
            &store,
            ns_key.clone(),
            json!({
                "kind": "Namespace",
                "metadata": { "name": "live", "finalizers": [KUBERNETES_FINALIZER] },
                "status": { "phase": "Active" }
            }),
        )
        .await;
        let account = ResourceKey::namespaced("", "v1", "ServiceAccount", "live", "default");
        c.tick().await.unwrap();
        let first = store.get(&account).await.expect("the account is made");
        let uid = first.pointer("/metadata/uid").cloned();
        assert!(uid.is_some());

        let out = c.tick().await.unwrap();
        assert_eq!(
            out.objects_changed, 0,
            "an account that is there is left alone"
        );
        assert_eq!(
            store.get(&account).await.unwrap().pointer("/metadata/uid"),
            uid.as_ref()
        );

        store
            .propose(ResourceCommand::delete(account.clone(), Reason::Operator))
            .await
            .unwrap();
        c.tick().await.unwrap();
        assert!(store.get(&account).await.is_some(), "it is given back");

        store
            .propose(ResourceCommand::delete(ns_key.clone(), Reason::Operator))
            .await
            .unwrap();
        for _ in 0..3 {
            c.tick().await.unwrap();
        }
        assert!(
            store.get(&account).await.is_none(),
            "it goes with its namespace"
        );
        assert!(
            store.get(&ns_key).await.is_none(),
            "and nothing holds the namespace"
        );
    }
}
