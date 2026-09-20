//! The census over an in-memory [`Source`]: each predicate's behaviour,
//! pinned on objects built to sit on each side of its rule.

use std::collections::BTreeMap;

use async_trait::async_trait;
use engenho_controllers::node_lease::lease_value;
use engenho_scheduler::filter::{FilterPlugin, Rejection};
use engenho_store::ImageTripwire;
use serde_json::{Value, json};

use super::*;

const NOW: &str = "2026-09-19T12:00:00Z";

/// The mockable seam: a map of kind to objects, kinds whose LIST fails,
/// and no store image.
#[derive(Default)]
struct Fixture {
    objects: BTreeMap<Gvk, Vec<Value>>,
    failing: BTreeMap<Gvk, Failure>,
}

/// How a fixture kind's LIST fails.
#[derive(Clone, Copy)]
enum Failure {
    /// The source says the kind is not a collection.
    NotListable,
    /// The source could not answer at all.
    Blind,
}

impl Fixture {
    fn with(mut self, gvk: Gvk, objects: Vec<Value>) -> Self {
        self.objects.entry(gvk).or_default().extend(objects);
        self
    }

    fn failing(mut self, gvk: Gvk, failure: Failure) -> Self {
        self.failing.insert(gvk, failure);
        self
    }
}

#[async_trait]
impl Source for Fixture {
    async fn list(&self, gvk: &Gvk) -> Result<Vec<Value>, CensusError> {
        match self.failing.get(gvk) {
            Some(Failure::NotListable) => Err(CensusError::NotListable {
                gvk: gvk.clone(),
                url: "fixture://list".into(),
            }),
            Some(Failure::Blind) => Err(CensusError::Status {
                url: "fixture://list".into(),
                code: 503,
            }),
            None => Ok(self.objects.get(gvk).cloned().unwrap_or_default()),
        }
    }

    async fn kinds(&self) -> Result<Vec<Gvk>, CensusError> {
        Ok(self
            .objects
            .keys()
            .chain(self.failing.keys())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect())
    }

    async fn image(&self) -> Option<ImageTripwire> {
        None
    }

    fn label(&self) -> String {
        "fixture".to_owned()
    }
}

async fn census(predicate: Predicate, source: &Fixture) -> Report {
    run_at(predicate, source, NOW)
        .await
        .expect("an in-memory census answers")
}

fn names(report: &Report) -> Vec<String> {
    report
        .matches()
        .iter()
        .map(|m| m.subject.to_string())
        .collect()
}

fn node(name: &str, cpu: &str, memory: &str) -> Value {
    json!({
        "metadata": {"name": name},
        "status": {"allocatable": {"cpu": cpu, "memory": memory}}
    })
}

fn fresh_lease(node: &str) -> Value {
    lease_value(node, &engenho_types::time::now_rfc3339_utc(), 0)
}

fn pod(name: &str, node: &str, cpu: &str, memory: &str) -> Value {
    json!({
        "metadata": {"name": name, "namespace": "default"},
        "spec": {
            "nodeName": node,
            "containers": [{
                "name": "c",
                "image": "i",
                "resources": {"requests": {"cpu": cpu, "memory": memory}}
            }]
        },
        "status": {"phase": "Running"}
    })
}

// ── the catalog ──────────────────────────────────────────────────────────

/// `--predicate` takes exactly the catalog's names: each finds its own row,
/// and no other string finds any.
#[test]
fn every_predicate_is_found_by_its_own_name_and_nothing_else_is() {
    for p in Predicate::ALL {
        assert_eq!(Predicate::from_name(p.name()), Some(*p));
    }
    for not_a_name in [
        "",
        "node",
        "NODE-OVERCOMMITTED",
        "node-overcommitted ",
        "true",
    ] {
        assert_eq!(Predicate::from_name(not_a_name), None, "{not_a_name:?}");
    }
    let unique: BTreeSet<&str> = Predicate::ALL.iter().map(|p| p.name()).collect();
    assert_eq!(
        unique.len(),
        Predicate::ALL.len(),
        "two predicates share a name"
    );
}

/// The printed catalog names every predicate and the plan row it gates.
#[test]
fn the_catalog_lists_every_predicate_with_its_plan_row() {
    let printed = Catalog.to_string();
    for p in Predicate::ALL {
        let line = printed
            .lines()
            .find(|l| l.starts_with(p.name()))
            .unwrap_or_else(|| panic!("the catalog omits {p}"));
        assert!(
            line.contains(p.plan_row()),
            "{p}'s line omits its row: {line}"
        );
    }
}

// ── node-overcommitted (T1.5) ────────────────────────────────────────────

/// A node charged past its allocatable matches, with its signed headroom;
/// one within it does not.
#[tokio::test]
async fn an_overcommitted_node_matches_with_its_signed_headroom() {
    let source = Fixture::default()
        .with(
            Builtin::Node.gvk(),
            vec![node("full", "1", "1Gi"), node("roomy", "4", "8Gi")],
        )
        .with(
            Builtin::Pod.gvk(),
            vec![
                pod("a", "full", "750m", "128Mi"),
                pod("b", "full", "500m", "128Mi"),
                pod("c", "roomy", "1", "1Gi"),
            ],
        );
    let report = census(Predicate::NodeOvercommitted, &source).await;
    assert_eq!(names(&report), ["v1/Node full"]);
    assert_eq!(
        report.matches()[0].finding,
        Finding::Overcommitted {
            cpu_milli: -250,
            mem_milli: (1024 - 256) * 1024 * 1024 * 1000,
        }
    );
}

/// Only an OBSERVED finish releases a pod's charge, and the census reports
/// the difference. A `Succeeded` or `Failed` pod has returned its requests,
/// so the node it sat on is within its allocatable; a pod whose phase was
/// never observed — `Unknown`, or absent entirely — still holds them, so its
/// node is reported overcommitted. Releasing an unobserved pod would report a
/// full node as having room; charging a finished one would report a node with
/// room as full.
#[tokio::test]
async fn only_an_observed_finish_releases_a_pods_charge() {
    // One node with room for half the single pod bound to it, whose
    // `status.phase` is `phase` — or absent, when `phase` is `None`.
    async fn overcommitted_nodes(phase: Option<&str>) -> Vec<String> {
        let mut lone = pod("lone", "n", "2", "2Gi");
        if let Some(phase) = phase {
            lone["status"]["phase"] = json!(phase);
        } else {
            lone["status"] = json!({});
        }
        let source = Fixture::default()
            .with(Builtin::Node.gvk(), vec![node("n", "1", "1Gi")])
            .with(Builtin::Pod.gvk(), vec![lone]);
        names(&census(Predicate::NodeOvercommitted, &source).await)
    }

    for released in ["Succeeded", "Failed"] {
        assert!(
            overcommitted_nodes(Some(released)).await.is_empty(),
            "a {released} pod is still charged to the node it finished on"
        );
    }
    for held in [Some("Running"), Some("Pending"), Some("Unknown"), None] {
        assert_eq!(
            overcommitted_nodes(held).await,
            ["v1/Node n"],
            "a pod whose phase is {held:?} did not hold its node's capacity"
        );
    }
}

// ── bound-pod-rejected (T5.7) ────────────────────────────────────────────

/// Every plugin judges the pod, not only the first to refuse it: a pod that
/// wants `gpu=true` on a `gpu=false` node with a `NoSchedule` taint is counted
/// under both plugins.
#[tokio::test]
async fn every_refusing_plugin_is_counted_not_only_the_first() {
    let mut gpu_node = node("n1", "4", "8Gi");
    gpu_node["metadata"]["labels"] = json!({"gpu": "false"});
    gpu_node["spec"] = json!({"taints": [{"key": "dedicated", "effect": "NoSchedule"}]});
    let mut p = pod("wants-gpu", "n1", "100m", "64Mi");
    p["spec"]["nodeSelector"] = json!({"gpu": "true"});
    let source = Fixture::default()
        .with(Builtin::Node.gvk(), vec![gpu_node])
        .with(Builtin::Pod.gvk(), vec![p])
        .with(Builtin::Lease.gvk(), vec![fresh_lease("n1")]);
    let report = census(Predicate::BoundPodRejected, &source).await;
    let findings: Vec<&Finding> = report.matches().iter().map(|m| &m.finding).collect();
    assert_eq!(
        findings,
        [
            &Finding::Rejected(Rejection::NodeSelectorMismatch),
            &Finding::Rejected(Rejection::UntoleratedTaint {
                key: "dedicated".into()
            }),
        ]
    );
    assert_eq!(report.subjects_matched(), 1, "one pod, two findings");
    let counts = report.counts();
    assert_eq!(
        counts.get(&("v1/Pod".into(), FilterPlugin::NodeSelector.name().into())),
        Some(&1)
    );
}

/// A pod that fills its node exactly fits there: the ledger charges every
/// OTHER pod, never the pod being judged, which is already on the node.
#[tokio::test]
async fn a_pod_is_not_charged_against_itself() {
    let source = Fixture::default()
        .with(Builtin::Node.gvk(), vec![node("n1", "1", "1Gi")])
        .with(Builtin::Pod.gvk(), vec![pod("exact", "n1", "1", "1Gi")])
        .with(Builtin::Lease.gvk(), vec![fresh_lease("n1")]);
    let report = census(Predicate::BoundPodRejected, &source).await;
    assert!(
        report.matches().is_empty(),
        "a pod that fits its node exactly was refused: {report}"
    );
}

/// Two pods that together overcommit their node: each is judged with the
/// other charged, so both are refused for resources.
#[tokio::test]
async fn each_pod_is_charged_every_other_pod_on_its_node() {
    let source = Fixture::default()
        .with(Builtin::Node.gvk(), vec![node("n1", "1", "1Gi")])
        .with(
            Builtin::Pod.gvk(),
            vec![
                pod("a", "n1", "600m", "64Mi"),
                pod("b", "n1", "600m", "64Mi"),
            ],
        )
        .with(Builtin::Lease.gvk(), vec![fresh_lease("n1")]);
    let report = census(Predicate::BoundPodRejected, &source).await;
    assert_eq!(names(&report), ["v1/Pod default/a", "v1/Pod default/b"]);
    assert!(
        report
            .matches()
            .iter()
            .all(|m| m.finding == Finding::Rejected(Rejection::InsufficientResources))
    );
}

/// A node with no Lease reads `NotReady`, by the same projection the
/// scheduler uses; a pod on a node the list lacks is reported, not judged;
/// a pod observed Succeeded is never placed again, so it is not judged.
#[tokio::test]
async fn readiness_absence_and_terminal_phase_are_each_their_own_answer() {
    let mut done = pod("done", "n1", "100m", "64Mi");
    done["status"]["phase"] = json!("Succeeded");
    let source = Fixture::default()
        .with(Builtin::Node.gvk(), vec![node("n1", "4", "8Gi")])
        .with(
            Builtin::Pod.gvk(),
            vec![
                pod("on-silent-node", "n1", "100m", "64Mi"),
                pod("orphan", "gone", "100m", "64Mi"),
                done,
            ],
        );
    let report = census(Predicate::BoundPodRejected, &source).await;
    let got: Vec<(String, Finding)> = report
        .matches()
        .iter()
        .map(|m| (m.subject.to_string(), m.finding.clone()))
        .collect();
    assert_eq!(
        got,
        [
            (
                "v1/Pod default/on-silent-node".into(),
                Finding::Rejected(Rejection::NotReady)
            ),
            (
                "v1/Pod default/orphan".into(),
                Finding::NodeNotObserved {
                    node: "gone".into()
                }
            ),
        ]
    );
}

// ── deployment-would-roll (T4.10) ────────────────────────────────────────

fn template(image: &str) -> Value {
    json!({
        "metadata": {"labels": {"app": "web"}},
        "spec": {"containers": [{"name": "c", "image": image}]}
    })
}

fn deployment(name: &str, uid: &str, image: &str) -> Value {
    json!({
        "metadata": {"name": name, "namespace": "default", "uid": uid},
        "spec": {"replicas": 1, "template": template(image)}
    })
}

fn replicaset(name: &str, owner_uid: &str, image: &str, hash: &str) -> Value {
    let mut t = template(image);
    t["metadata"]["labels"]["pod-template-hash"] = json!(hash);
    json!({
        "metadata": {
            "name": name,
            "namespace": "default",
            "labels": {"pod-template-hash": hash},
            "ownerReferences": [{
                "apiVersion": "apps/v1", "kind": "Deployment", "name": "x",
                "uid": owner_uid, "controller": true
            }]
        },
        "spec": {"replicas": 1, "template": t}
    })
}

/// Matched: a Deployment whose owned RS runs another template, and one whose
/// matching RS is owned by someone else. Not matched: one whose owned RS runs
/// its template under any hash label, and one with no uid (the controller
/// skips it).
#[tokio::test]
async fn a_deployment_matches_only_when_no_owned_replicaset_runs_its_template() {
    let mut no_uid = deployment("unstamped", "", "web:1");
    no_uid["metadata"]
        .as_object_mut()
        .expect("metadata is an object")
        .remove("uid");
    let source = Fixture::default()
        .with(
            Builtin::Deployment.gvk(),
            vec![
                deployment("steady", "u-steady", "web:1"),
                deployment("edited", "u-edited", "web:2"),
                deployment("adopted-elsewhere", "u-adopt", "web:1"),
                no_uid,
            ],
        )
        .with(
            Builtin::ReplicaSet.gvk(),
            vec![
                replicaset("steady-old-hash", "u-steady", "web:1", "0123456789"),
                replicaset("edited-1", "u-edited", "web:1", "aaaaaaaaaa"),
                replicaset("stranger", "u-someone-else", "web:1", "bbbbbbbbbb"),
            ],
        );
    let report = census(Predicate::DeploymentWouldRoll, &source).await;
    assert_eq!(
        names(&report),
        [
            "apps/v1/Deployment default/edited",
            "apps/v1/Deployment default/adopted-elsewhere",
        ]
    );
}

// ── stored-would-reject (T4.4 / T4.5) ────────────────────────────────────

/// Validation judges the DEFAULTED object, as the create path does: a pod
/// that omits `restartPolicy` is filled, not refused; one that says
/// `Sometimes` is refused, counted under its field.
#[tokio::test]
async fn stored_objects_are_judged_after_defaulting() {
    let mut sometimes = pod("sometimes", "n1", "100m", "64Mi");
    sometimes["spec"]["restartPolicy"] = json!("Sometimes");
    let omitted = pod("omitted", "n1", "100m", "64Mi");
    let source = Fixture::default().with(Builtin::Pod.gvk(), vec![sometimes, omitted]);
    let report = census(Predicate::StoredWouldReject, &source).await;
    assert_eq!(names(&report), ["v1/Pod default/sometimes"]);
    assert_eq!(
        report.counts(),
        BTreeMap::from([(("v1/Pod".into(), "spec.restartPolicy".into()), 1)])
    );
}

fn widget_crd() -> Value {
    json!({
        "metadata": {"name": "widgets.example.com"},
        "spec": {
            "group": "example.com",
            "scope": "Namespaced",
            "names": {"plural": "widgets", "singular": "widget", "kind": "Widget", "listKind": "WidgetList"},
            "versions": [{
                "name": "v1", "served": true, "storage": true,
                "schema": {"openAPIV3Schema": {
                    "type": "object",
                    "properties": {"spec": {
                        "type": "object",
                        "properties": {
                            "size": {"type": "integer"},
                            "mode": {"type": "string", "default": "fast"}
                        },
                        "required": ["mode"]
                    }}
                }}
            }]
        }
    })
}

/// A CR is judged against its CRD's schema after the schema's defaults: a
/// string where the schema says integer is refused; a required field the
/// schema defaults is not.
#[tokio::test]
async fn custom_resources_are_judged_by_their_crd_schema_after_its_defaults() {
    let widget = Gvk::new("example.com", "v1", "Widget");
    let source = Fixture::default()
        .with(Builtin::CustomResourceDefinition.gvk(), vec![widget_crd()])
        .with(
            widget.clone(),
            vec![
                json!({"metadata": {"name": "bad", "namespace": "default"},
                       "spec": {"size": "NOT-AN-INT"}}),
                json!({"metadata": {"name": "good", "namespace": "default"},
                       "spec": {"size": 3}}),
            ],
        );
    let report = census(Predicate::StoredWouldReject, &source).await;
    assert_eq!(names(&report), ["example.com/v1/Widget default/bad"]);
    assert!(matches!(
        &report.matches()[0].finding,
        Finding::SchemaInvalid(v) if v.path == "spec.size"
    ));
    assert_eq!(
        report.examined().get(&widget),
        Some(&2),
        "every CR of the kind was read"
    );
}

/// A kind the source will not LIST is named in the report and judged by no
/// one; a kind the source cannot answer for fails the whole census. Neither
/// is ever a zero.
#[tokio::test]
async fn a_kind_the_source_refuses_is_named_and_a_blind_one_fails_the_census() {
    let review = Gvk::new("authorization.k8s.io", "v1", "SelfSubjectAccessReview");
    let mut sometimes = pod("sometimes", "n1", "100m", "64Mi");
    sometimes["spec"]["restartPolicy"] = json!("Sometimes");
    let refusing = Fixture::default()
        .with(Builtin::Pod.gvk(), vec![sometimes])
        .failing(review.clone(), Failure::NotListable);
    let report = census(Predicate::StoredWouldReject, &refusing).await;
    assert_eq!(names(&report), ["v1/Pod default/sometimes"]);
    assert_eq!(
        report.unlisted().keys().collect::<Vec<_>>(),
        [&review],
        "the refused kind is named"
    );
    assert!(!report.examined().contains_key(&review), "and not counted");
    assert!(
        report.to_string().contains(
            "unlisted authorization.k8s.io/v1/SelfSubjectAccessReview: discovery lists it, but GET fixture://list answers 405; not judged\n"
        ),
        "{report}"
    );

    let blind = Fixture::default().failing(Builtin::Pod.gvk(), Failure::Blind);
    let err = run_at(Predicate::StoredWouldReject, &blind, NOW)
        .await
        .expect_err("a kind the source cannot answer for is not a zero");
    assert!(
        matches!(err, CensusError::Status { code: 503, .. }),
        "{err}"
    );
}

// ── stored-would-normalize (T4.4) ────────────────────────────────────────

fn config_map(name: &str, meta: Value) -> Value {
    let mut meta = meta;
    meta["name"] = json!(name);
    meta["namespace"] = json!("default");
    json!({"metadata": meta})
}

/// The border gives two different answers and the census keeps them apart,
/// because they cost different things: a `labels` of the wrong JSON kind is
/// REFUSED (a POST or PUT of the object as it stands is a 400), a `null`
/// label ENTRY the border fills is REWRITTEN (the write succeeds and stores
/// something else), and an object the border stores back unchanged is
/// neither. Each is counted under the field it is about.
#[tokio::test]
async fn the_borders_refusals_and_its_silent_rewrites_are_counted_apart() {
    let cm = Gvk::new("", "v1", "ConfigMap");
    let source = Fixture::default().with(
        cm,
        vec![
            config_map("filled", json!({"labels": {"a": null}})),
            config_map("mis-shaped", json!({"labels": "x"})),
            config_map("clean", json!({"labels": {"a": "b"}})),
        ],
    );
    let report = census(Predicate::StoredWouldNormalize, &source).await;
    assert_eq!(
        names(&report),
        [
            "v1/ConfigMap default/filled",
            "v1/ConfigMap default/mis-shaped"
        ]
    );
    assert_eq!(report.matches()[0].finding, Finding::NormalizeRewrote);
    assert!(
        matches!(
            &report.matches()[1].finding,
            Finding::NormalizeRefused(e) if e.path.to_string() == "metadata.labels"
        ),
        "{:?}",
        report.matches()[1].finding
    );
    assert_eq!(
        report.counts(),
        BTreeMap::from([
            (("v1/ConfigMap".into(), "metadata.labels".into()), 1),
            (("v1/ConfigMap".into(), "rewritten".into()), 1),
        ])
    );
}

/// A rewrite reaching a Deployment's pod template is counted a second time —
/// writing the object back through the border would leave no `ReplicaSet`
/// running its template. The question is put to the controller's own
/// matcher, so a rewrite that matcher already ignores is a rewrite and NOT a
/// roll: `spec.template.metadata.labels: {"team": null}` becomes `""`, which
/// the matcher keeps verbatim and so notices, while
/// `spec.template.metadata.annotations: null` is dropped by the border and
/// by the matcher alike.
#[tokio::test]
async fn only_a_rewrite_the_template_matcher_notices_is_counted_as_a_roll() {
    let mut rolls = deployment("rolls", "u-rolls", "web:1");
    rolls["spec"]["template"]["metadata"]["labels"]["team"] = json!(null);
    let mut quiet = deployment("quiet", "u-quiet", "web:1");
    quiet["spec"]["template"]["metadata"]["annotations"] = json!(null);
    let source = Fixture::default().with(Builtin::Deployment.gvk(), vec![rolls, quiet]);
    let report = census(Predicate::StoredWouldNormalize, &source).await;
    let got: Vec<(String, Finding)> = report
        .matches()
        .iter()
        .map(|m| (m.subject.to_string(), m.finding.clone()))
        .collect();
    assert_eq!(
        got,
        [
            (
                "apps/v1/Deployment default/rolls".to_owned(),
                Finding::NormalizeRewrote
            ),
            (
                "apps/v1/Deployment default/rolls".to_owned(),
                Finding::NormalizeRollsTemplate
            ),
            (
                "apps/v1/Deployment default/quiet".to_owned(),
                Finding::NormalizeRewrote
            ),
        ]
    );
    assert_eq!(
        report.subjects_matched(),
        2,
        "two Deployments, three findings"
    );
}

/// This census walks every listable kind too, so a kind the source refuses
/// to LIST is NAMED and never counted as a kind holding nothing the border
/// would touch.
#[tokio::test]
async fn a_kind_the_source_refuses_is_named_by_the_normalize_census_too() {
    let review = Gvk::new("authorization.k8s.io", "v1", "SelfSubjectAccessReview");
    let source = Fixture::default()
        .with(
            Gvk::new("", "v1", "ConfigMap"),
            vec![config_map("clean", json!({}))],
        )
        .failing(review.clone(), Failure::NotListable);
    let report = census(Predicate::StoredWouldNormalize, &source).await;
    assert!(report.matches().is_empty(), "{report}");
    assert_eq!(
        report.unlisted().keys().collect::<Vec<_>>(),
        [&review],
        "the refused kind is named"
    );
    assert!(!report.examined().contains_key(&review), "and not counted");
}

// ── store-image-inconsistent (T3.4) ──────────────────────────────────────

/// A source with no store image refuses the image census: it could not
/// see an image, which is not the same answer as an image with no fault.
#[tokio::test]
async fn a_source_without_an_image_refuses_the_image_census() {
    let err = run_at(Predicate::StoreImageInconsistent, &Fixture::default(), NOW)
        .await
        .expect_err("an apiserver-shaped source cannot answer for the image");
    assert!(
        matches!(
            err,
            CensusError::NeedsDataDir {
                predicate: Predicate::StoreImageInconsistent
            }
        ),
        "{err}"
    );
}

// ── rbac-bare-parent-only (T4.2) ─────────────────────────────────────────

fn cluster_role(name: &str, rules: &Value) -> Value {
    json!({"metadata": {"name": name}, "rules": rules})
}

fn crb(name: &str, role: &str, subjects: &Value) -> Value {
    json!({
        "metadata": {"name": name},
        "roleRef": {"apiGroup": RBAC_GROUP, "kind": "ClusterRole", "name": role},
        "subjects": subjects
    })
}

fn rbac_fixture(cluster_roles: Vec<Value>, bindings: Vec<Value>) -> Fixture {
    Fixture::default()
        .with(Builtin::ClusterRole.gvk(), cluster_roles)
        .with(Builtin::ClusterRoleBinding.gvk(), bindings)
}

fn lost(report: &Report) -> Vec<String> {
    report
        .matches()
        .iter()
        .map(|m| match &m.finding {
            Finding::SubresourceLost(g) => [
                m.subject.to_string(),
                " ".into(),
                g.verb.to_string(),
                " ".into(),
                g.resource().to_string(),
            ]
            .concat(),
            other => panic!("not an RBAC finding: {other}"),
        })
        .collect()
}

/// The live escalation T4.2 closed: `create serviceaccounts` also granted
/// `create serviceaccounts/token`. The census reports it, and only it: a
/// subresource nothing serves is not probed, however a rule names it.
#[tokio::test]
async fn a_bare_parent_grant_of_a_served_subresource_is_reported() {
    let source = rbac_fixture(
        vec![cluster_role(
            "sa-creator",
            &json!([
                {"apiGroups": [""], "resources": ["serviceaccounts"], "verbs": ["create"]},
                {"apiGroups": [""], "resources": ["configmaps"], "verbs": ["get"]}
            ]),
        )],
        vec![crb(
            "alice-sa",
            "sa-creator",
            &json!([{"kind": "User", "name": "alice"}]),
        )],
    );
    let report = census(Predicate::RbacBareParentOnly, &source).await;
    assert_eq!(
        lost(&report),
        ["User alice create serviceaccounts/token"],
        "configmaps has no subresource to lose"
    );
}

/// A subject whose rules grant the subresource explicitly lost nothing
/// there; `system:masters` is allowed everything and never reported. What
/// the explicit rules do not cover is still reported.
#[tokio::test]
async fn an_explicit_grant_and_system_masters_are_not_reported() {
    let source = rbac_fixture(
        vec![cluster_role(
            "full",
            &json!([
                {"apiGroups": [""], "resources": ["pods"], "verbs": ["get"]},
                {"apiGroups": ["", "apps"], "resources": ["pods/log", "*/status"], "verbs": ["get"]},
                {"apiGroups": ["apps"], "resources": ["deployments"], "verbs": ["get"]}
            ]),
        )],
        vec![crb(
            "b",
            "full",
            &json!([
                {"kind": "User", "name": "bob"},
                {"kind": "Group", "name": "system:masters"}
            ]),
        )],
    );
    let report = census(Predicate::RbacBareParentOnly, &source).await;
    assert_eq!(
        lost(&report),
        ["User bob get deployments/scale"],
        "pods/log, pods/status and deployments/status are granted explicitly; masters is skipped"
    );
}

/// A grant through a `RoleBinding` is reported in its namespace, for the
/// `ServiceAccount` the binding names (defaulting to the binding's
/// namespace).
#[tokio::test]
async fn a_role_binding_loss_is_reported_in_its_namespace() {
    let source = Fixture::default()
        .with(
            Builtin::Role.gvk(),
            vec![json!({
                "metadata": {"name": "reader", "namespace": "team"},
                "rules": [{"apiGroups": ["apps"], "resources": ["deployments"], "verbs": ["get"]}]
            })],
        )
        .with(
            Builtin::RoleBinding.gvk(),
            vec![json!({
                "metadata": {"name": "rb", "namespace": "team"},
                "roleRef": {"apiGroup": RBAC_GROUP, "kind": "Role", "name": "reader"},
                "subjects": [{"kind": "ServiceAccount", "name": "bot"}]
            })],
        );
    let report = census(Predicate::RbacBareParentOnly, &source).await;
    assert_eq!(
        lost(&report),
        [
            "ServiceAccount team/bot get deployments/scale",
            "ServiceAccount team/bot get deployments/status",
        ]
    );
    let Finding::SubresourceLost(grant) = &report.matches()[0].finding else {
        panic!("not an RBAC finding");
    };
    assert_eq!(grant.namespace.as_deref(), Some("team"));
    assert_eq!(grant.via.to_string(), "Role reader");
}

/// A wildcard verb granted every verb: the census probes each verb some rule
/// names and the class of all others, and reports each one the shipped
/// authorizer refuses.
#[tokio::test]
async fn a_wildcard_verb_is_probed_per_verb_class() {
    let source = rbac_fixture(
        vec![
            cluster_role(
                "any-verb",
                &json!([{"apiGroups": ["apps"], "resources": ["deployments"], "verbs": ["*"]}]),
            ),
            cluster_role(
                "scaler",
                &json!([{"apiGroups": ["apps"], "resources": ["deployments/scale"], "verbs": ["update"]}]),
            ),
        ],
        vec![
            crb(
                "c1",
                "any-verb",
                &json!([{"kind": "User", "name": "carol"}]),
            ),
            crb("c2", "scaler", &json!([{"kind": "User", "name": "carol"}])),
        ],
    );
    let report = census(Predicate::RbacBareParentOnly, &source).await;
    assert_eq!(
        lost(&report),
        [
            "User carol update deployments/status",
            "User carol (any other) deployments/scale",
            "User carol (any other) deployments/status",
        ],
        "update deployments/scale is granted explicitly"
    );
}

/// A CRD that serves `/status` makes `<plural>/status` a served subresource
/// in its group: a bare grant on the plural reached it.
#[tokio::test]
async fn a_crd_status_subresource_is_probed_in_its_group() {
    let mut crd = widget_crd();
    crd["spec"]["versions"][0]["subresources"] = json!({"status": {}});
    let source = rbac_fixture(
        vec![cluster_role(
            "widget-reader",
            &json!([{"apiGroups": ["example.com"], "resources": ["widgets"], "verbs": ["get"]}]),
        )],
        vec![crb(
            "d",
            "widget-reader",
            &json!([{"kind": "Group", "name": "widget-team"}]),
        )],
    )
    .with(Builtin::CustomResourceDefinition.gvk(), vec![crd]);
    let report = census(Predicate::RbacBareParentOnly, &source).await;
    assert_eq!(lost(&report), ["Group widget-team get widgets/status"]);
}

/// A probe carries the groups the authenticator chain puts on every request
/// of its subject, so a subresource the subject reaches explicitly through
/// one of them is not reported lost. Each row binds `subject` to a bare
/// `pods` rule and grants `pods/log` explicitly to the group `grantee`; `lost`
/// is what the census must still report.
#[tokio::test]
async fn a_grant_through_a_group_the_authenticator_adds_is_not_a_loss() {
    struct Row {
        subject: Value,
        grantee: &'static str,
        lost: &'static [&'static str],
    }
    const SA_STATUS: &[&str] = &["ServiceAccount team/bot get pods/status"];
    const SA_BOTH: &[&str] = &[
        "ServiceAccount team/bot get pods/log",
        "ServiceAccount team/bot get pods/status",
    ];
    let sa = || json!({"kind": "ServiceAccount", "name": "bot", "namespace": "team"});
    let user = |name: &str| json!({"kind": "User", "name": name});
    let group = |name: &str| json!({"kind": "Group", "name": name});
    let rows = [
        // Every ServiceAccount token carries these three groups.
        Row {
            subject: sa(),
            grantee: "system:serviceaccounts",
            lost: SA_STATUS,
        },
        Row {
            subject: sa(),
            grantee: "system:serviceaccounts:team",
            lost: SA_STATUS,
        },
        Row {
            subject: sa(),
            grantee: "system:authenticated",
            lost: SA_STATUS,
        },
        // ...and not another namespace's group.
        Row {
            subject: sa(),
            grantee: "system:serviceaccounts:other",
            lost: SA_BOTH,
        },
        // A certificate user is authenticated; its Organizations are unseen.
        Row {
            subject: user("alice"),
            grantee: "system:authenticated",
            lost: &["User alice get pods/status"],
        },
        // The anonymous user is unauthenticated, and only that.
        Row {
            subject: user("system:anonymous"),
            grantee: "system:authenticated",
            lost: &[
                "User system:anonymous get pods/log",
                "User system:anonymous get pods/status",
            ],
        },
        Row {
            subject: user("system:anonymous"),
            grantee: "system:unauthenticated",
            lost: &["User system:anonymous get pods/status"],
        },
        // A group's members carry what every member of it carries.
        Row {
            subject: group("widget-team"),
            grantee: "system:authenticated",
            lost: &["Group widget-team get pods/status"],
        },
        Row {
            subject: group("system:serviceaccounts:team"),
            grantee: "system:serviceaccounts",
            lost: &["Group system:serviceaccounts:team get pods/status"],
        },
        Row {
            subject: group("system:unauthenticated"),
            grantee: "system:authenticated",
            lost: &[
                "Group system:unauthenticated get pods/log",
                "Group system:unauthenticated get pods/status",
            ],
        },
    ];
    for row in rows {
        let source = rbac_fixture(
            vec![
                cluster_role(
                    "pod-reader",
                    &json!([{"apiGroups": [""], "resources": ["pods"], "verbs": ["get"]}]),
                ),
                cluster_role(
                    "log-reader",
                    &json!([{"apiGroups": [""], "resources": ["pods/log"], "verbs": ["get"]}]),
                ),
            ],
            vec![
                crb("r", "pod-reader", &json!([row.subject])),
                crb("g", "log-reader", &json!([group(row.grantee)])),
            ],
        );
        let report = census(Predicate::RbacBareParentOnly, &source).await;
        assert_eq!(
            lost(&report),
            row.lost,
            "{} with pods/log granted to {}",
            row.subject,
            row.grantee
        );
    }
}

/// The census's copy of the `ServiceAccount` group names agrees with the
/// authenticator that issues them: every group it gives a member of a
/// `ServiceAccount` group is one that group's tokens carry.
#[test]
fn the_service_account_groups_are_the_authenticators() {
    use engenho_apiserver::sa_token::groups_for;

    let token: BTreeSet<String> = groups_for("team").into_iter().collect();
    let namespace_group = [rbac::GROUP_SERVICEACCOUNTS, ":team"].concat();
    assert!(token.contains(rbac::GROUP_SERVICEACCOUNTS), "{token:?}");
    assert!(token.contains(&namespace_group), "{token:?}");
    let member = |g: &str| -> BTreeSet<String> { rbac::member_of(g).groups.into_iter().collect() };
    assert_eq!(member(&namespace_group), token);
    assert!(
        member(rbac::GROUP_SERVICEACCOUNTS).is_subset(&token),
        "a member of every ServiceAccount carries only what each token does"
    );
}

// ── unbound-custom-scheduler (T2.5) ──────────────────────────────────────

/// An unbound pod, Pending, asking for `scheduler`; `scheduler` is written
/// verbatim, so a caller can hand it a value that is not a string.
fn unbound_pod(name: &str, scheduler: Value) -> Value {
    let mut pod = json!({
        "metadata": {"name": name, "namespace": "default"},
        "spec": {"containers": [{"name": "c", "image": "i"}]},
        "status": {"phase": "Pending"}
    });
    pod["spec"]["schedulerName"] = scheduler;
    pod
}

/// An unbound pod naming another scheduler is counted, and the finding
/// names the scheduler it asks for, so the count says which one.
#[tokio::test]
async fn an_unbound_pod_naming_another_scheduler_is_counted_with_that_name() {
    let source = Fixture::default().with(
        Builtin::Pod.gvk(),
        vec![unbound_pod("batch", json!("volcano"))],
    );
    let report = census(Predicate::UnboundCustomScheduler, &source).await;
    assert_eq!(names(&report), ["v1/Pod default/batch"]);
    assert_eq!(
        report.matches()[0].finding,
        Finding::OtherScheduler(SchedulerName::Named("volcano".into()))
    );
    assert_eq!(
        report.counts().get(&("v1/Pod".into(), "volcano".into())),
        Some(&1),
        "{report}"
    );
}

/// A pod already bound to a node is not counted, whatever it names: the
/// scheduler is not going to place it again, so nothing stops moving.
///
/// This is the whole point of the census — it answers "how many pods would
/// stop being placed", not "how many pods name another scheduler" — so a
/// predicate that forgot `spec.nodeName` would count a cluster's entire
/// history of finished custom-scheduler work as pending breakage.
#[tokio::test]
async fn a_pod_already_bound_to_a_node_is_not_counted() {
    let mut bound = unbound_pod("running", json!("volcano"));
    bound["spec"]["nodeName"] = json!("n1");
    let mut running = bound.clone();
    running["metadata"]["name"] = json!("also-running");
    running["status"]["phase"] = json!("Running");
    let source = Fixture::default().with(Builtin::Pod.gvk(), vec![bound, running]);
    let report = census(Predicate::UnboundCustomScheduler, &source).await;
    assert!(
        report.matches().is_empty(),
        "a bound pod was counted as one the scheduler would stop placing: {report}"
    );
    assert_eq!(
        report.examined().get(&Builtin::Pod.gvk()),
        Some(&2),
        "both pods were read, and neither matched"
    );
}

/// The three ways of naming ours are all ours: the name written out, the
/// field absent, and the field empty. The apiserver defaults the last two,
/// so a census that read the string itself would count them as foreign.
#[tokio::test]
async fn a_pod_that_names_our_scheduler_however_it_says_so_is_not_counted() {
    let mut absent = unbound_pod("absent", json!(null));
    absent["spec"]
        .as_object_mut()
        .expect("a pod spec")
        .remove("schedulerName");
    let source = Fixture::default().with(
        Builtin::Pod.gvk(),
        vec![
            unbound_pod("named", json!(DEFAULT_SCHEDULER)),
            unbound_pod("null", json!(null)),
            unbound_pod("empty", json!("")),
            absent,
        ],
    );
    let report = census(Predicate::UnboundCustomScheduler, &source).await;
    assert!(report.matches().is_empty(), "{report}");
}

/// A pod observed `Succeeded` or `Failed` is never placed again, so it is
/// not counted; the same pod still Pending is.
#[tokio::test]
async fn a_terminal_pod_is_not_counted_and_the_same_pod_pending_is() {
    let terminal = |phase: &str| {
        let mut pod = unbound_pod(phase, json!("volcano"));
        pod["status"]["phase"] = json!(phase);
        pod
    };
    let source = Fixture::default().with(
        Builtin::Pod.gvk(),
        vec![
            terminal("Succeeded"),
            terminal("Failed"),
            unbound_pod("still-waiting", json!("volcano")),
        ],
    );
    let report = census(Predicate::UnboundCustomScheduler, &source).await;
    assert_eq!(names(&report), ["v1/Pod default/still-waiting"]);
}

/// A `spec.schedulerName` that is not a string matches no scheduler and
/// takes no default, so the pod is counted — under its own reason, not
/// under some name it never had.
#[tokio::test]
async fn a_scheduler_name_that_is_not_a_name_is_counted_as_one() {
    let source = Fixture::default().with(Builtin::Pod.gvk(), vec![unbound_pod("odd", json!(7))]);
    let report = census(Predicate::UnboundCustomScheduler, &source).await;
    assert_eq!(names(&report), ["v1/Pod default/odd"]);
    assert_eq!(
        report.matches()[0].finding,
        Finding::OtherScheduler(SchedulerName::NotAName)
    );
}

/// The census agrees with the rule it gates, pod for pod: every pod it
/// counts is one the shipped `PodSchedulingState` calls `OtherScheduler`,
/// and every live pod it leaves out is one the rule does not.
#[tokio::test]
async fn every_count_is_a_pod_the_shipped_rule_refuses_and_no_other_live_pod_is() {
    use engenho_controllers::PodSchedulingState;
    use engenho_scheduler::holds_capacity;
    use engenho_store::ResourceKey;

    let mut bound = unbound_pod("bound", json!("volcano"));
    bound["spec"]["nodeName"] = json!("n1");
    let mut deleting = unbound_pod("deleting", json!("volcano"));
    deleting["metadata"]["deletionTimestamp"] = json!(NOW);
    let mut done = unbound_pod("done", json!("volcano"));
    done["status"]["phase"] = json!("Succeeded");
    let pods = vec![
        unbound_pod("foreign", json!("volcano")),
        unbound_pod("odd", json!(7)),
        unbound_pod("ours", json!(DEFAULT_SCHEDULER)),
        unbound_pod("default", json!("")),
        bound,
        deleting,
        done,
    ];
    let source = Fixture::default().with(Builtin::Pod.gvk(), pods.clone());
    let report = census(Predicate::UnboundCustomScheduler, &source).await;
    let counted: BTreeSet<String> = names(&report).into_iter().collect();

    for pod in &pods {
        let key = ResourceKey::namespaced(
            "",
            "v1",
            "Pod",
            "default",
            text_at(pod, "/metadata/name").expect("a name"),
        );
        let refused = matches!(
            PodSchedulingState::of(&key, pod, DEFAULT_SCHEDULER),
            PodSchedulingState::OtherScheduler
        );
        // The rule refuses a terminal pod too, for a reason this census does
        // not gate: nothing places it again, so nothing about it stops.
        let live = holds_capacity(pod).holds();
        let subject = Subject::object(&Builtin::Pod.gvk(), pod).to_string();
        let was_counted = counted.contains(&subject);
        assert_eq!(
            was_counted,
            refused && live,
            "{subject}: counted={was_counted} rule-refuses={refused} live={live}"
        );
    }
}

// ── the apiserver's discovery ────────────────────────────────────────────

/// An apiserver that answers `GET <path>` with the document at that path and
/// 404 for any other.
async fn fake_apiserver(documents: Vec<(&'static str, Value)>) -> String {
    use axum::http::{StatusCode, Uri};
    use axum::response::IntoResponse as _;

    let documents: std::sync::Arc<BTreeMap<&'static str, Value>> =
        std::sync::Arc::new(documents.into_iter().collect());
    let app = axum::Router::new().fallback(move |uri: Uri| {
        let documents = std::sync::Arc::clone(&documents);
        async move {
            match documents.get(uri.path()) {
                Some(body) => (StatusCode::OK, axum::Json(body.clone())).into_response(),
                None => StatusCode::NOT_FOUND.into_response(),
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port for the fake apiserver");
    let addr = listener.local_addr().expect("its address");
    tokio::spawn(async move { axum::serve(listener, app).await.ok() });
    ["http://", &addr.to_string()].concat()
}

async fn discover(documents: Vec<(&'static str, Value)>) -> Result<ApiSource, CensusError> {
    let base = fake_apiserver(documents).await;
    let conn =
        engenho_kube_client::Connection::new(&base, engenho_types::auth::KubeAuth::Anonymous, None)
            .expect("a connection to the fake apiserver");
    ApiSource::connect(conn).await
}

fn resources(rows: &[(&str, &str)]) -> Value {
    let rows: Vec<Value> = rows
        .iter()
        .map(|(plural, kind)| json!({"name": plural, "kind": kind, "verbs": ["list"]}))
        .collect();
    json!({ "resources": rows })
}

/// An apiserver serving `HorizontalPodAutoscaler` at autoscaling/v1 and v2
/// (v2 preferred) and `Widget` at example.com/v1 and v1beta1 (v1 preferred),
/// one object of each, readable at every version; `Gadget` only at v1beta1,
/// which the group does not prefer.
fn two_version_discovery() -> Vec<(&'static str, Value)> {
    let hpa = json!({"metadata": {"name": "web", "namespace": "default"}, "spec": {}});
    let widget = json!({"metadata": {"name": "w", "namespace": "default"}, "spec": {}});
    vec![
        ("/api", json!({"versions": ["v1"]})),
        ("/api/v1", resources(&[("configmaps", "ConfigMap")])),
        (
            "/apis",
            json!({"groups": [
                // Ascending, as engenho lists them: preferredVersion decides.
                {"name": "autoscaling",
                 "versions": [{"version": "v1"}, {"version": "v2"}],
                 "preferredVersion": {"version": "v2"}},
                {"name": "example.com",
                 "versions": [{"version": "v1"}, {"version": "v1beta1"}],
                 "preferredVersion": {"version": "v1"}},
                {"name": "apiextensions.k8s.io",
                 "versions": [{"version": "v1"}],
                 "preferredVersion": {"version": "v1"}}
            ]}),
        ),
        (
            "/apis/autoscaling/v1",
            resources(&[("horizontalpodautoscalers", "HorizontalPodAutoscaler")]),
        ),
        (
            "/apis/autoscaling/v2",
            resources(&[("horizontalpodautoscalers", "HorizontalPodAutoscaler")]),
        ),
        ("/apis/example.com/v1", resources(&[("widgets", "Widget")])),
        (
            "/apis/example.com/v1beta1",
            resources(&[("widgets", "Widget"), ("gadgets", "Gadget")]),
        ),
        (
            "/apis/apiextensions.k8s.io/v1",
            resources(&[("customresourcedefinitions", "CustomResourceDefinition")]),
        ),
        ("/api/v1/configmaps", json!({"items": []})),
        (
            "/apis/autoscaling/v1/horizontalpodautoscalers",
            json!({"items": [hpa.clone()]}),
        ),
        (
            "/apis/autoscaling/v2/horizontalpodautoscalers",
            json!({"items": [hpa]}),
        ),
        (
            "/apis/example.com/v1/widgets",
            json!({"items": [widget.clone()]}),
        ),
        (
            "/apis/example.com/v1beta1/widgets",
            json!({"items": [widget]}),
        ),
        ("/apis/example.com/v1beta1/gadgets", json!({"items": []})),
        (
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
            json!({"items": []}),
        ),
    ]
}

/// A kind served at two versions is one set of objects: the census judges it
/// once, at the group's preferred version (or, where the preferred version
/// does not serve the kind, the next version discovery lists), so no object
/// is counted twice. Every version still answers an explicit LIST.
#[tokio::test]
async fn a_kind_served_at_two_versions_is_judged_at_one() {
    let source = discover(two_version_discovery())
        .await
        .expect("discovery answers");

    let kinds: BTreeSet<Gvk> = source
        .kinds()
        .await
        .expect("the kinds")
        .into_iter()
        .collect();
    let expected: BTreeSet<Gvk> = [
        Gvk::new("", "v1", "ConfigMap"),
        Gvk::new("autoscaling", "v2", "HorizontalPodAutoscaler"),
        Gvk::new("example.com", "v1", "Widget"),
        Gvk::new("example.com", "v1beta1", "Gadget"),
        Builtin::CustomResourceDefinition.gvk(),
    ]
    .into_iter()
    .collect();
    assert_eq!(kinds, expected);

    let other = Gvk::new("autoscaling", "v1", "HorizontalPodAutoscaler");
    assert_eq!(
        source
            .list(&other)
            .await
            .expect("every served version still lists")
            .len(),
        1
    );

    let report = run_at(Predicate::StoredWouldReject, &source, NOW)
        .await
        .expect("stored-would-reject answers over the fake apiserver");
    let examined: Vec<(String, usize)> = report
        .examined()
        .iter()
        .filter(|(_, n)| **n > 0)
        .map(|(gvk, n)| (gvk.to_string(), *n))
        .collect();
    assert_eq!(
        examined,
        [
            ("autoscaling/v2/HorizontalPodAutoscaler".to_owned(), 1),
            ("example.com/v1/Widget".to_owned(), 1),
        ],
        "each object is read once"
    );
}

/// A discovery entry without the string that names it fails the connect: a
/// group, version or resource the census cannot name is one it cannot list,
/// and skipping it would report fewer objects than exist.
#[tokio::test]
async fn an_unnamed_discovery_entry_fails_the_connect() {
    let core = || ("/api", json!({"versions": ["v1"]}));
    let core_v1 = || ("/api/v1", resources(&[]));
    let rows: Vec<(DiscoveryEntry, Vec<(&'static str, Value)>)> = vec![
        (
            DiscoveryEntry::Group,
            vec![
                core(),
                core_v1(),
                (
                    "/apis",
                    json!({"groups": [{"versions": [{"version": "v1"}]}]}),
                ),
            ],
        ),
        (
            DiscoveryEntry::GroupVersion,
            vec![
                core(),
                core_v1(),
                (
                    "/apis",
                    json!({"groups": [{"name": "apps", "versions": [{"groupVersion": "apps/v1"}]}]}),
                ),
            ],
        ),
        (
            DiscoveryEntry::CoreVersion,
            vec![
                ("/api", json!({"versions": [1]})),
                ("/apis", json!({"groups": []})),
            ],
        ),
        (
            DiscoveryEntry::Resource,
            vec![
                core(),
                (
                    "/api/v1",
                    json!({"resources": [{"name": "pods", "verbs": ["list"]}]}),
                ),
                ("/apis", json!({"groups": []})),
            ],
        ),
    ];
    for (what, documents) in rows {
        let Err(err) = discover(documents).await else {
            panic!("{what}: discovery succeeded");
        };
        assert!(
            matches!(err, CensusError::Shape { shape: Shape::Unnamed(entry), .. } if entry == what),
            "{what}: {err}"
        );
    }
}

// ── the data directory's private copy ────────────────────────────────────

/// The copy of the store (every Secret and token in it) is readable by its
/// owner only: each directory of it is created 0700 by the call that creates
/// it, whatever the modes of the files copied in.
#[cfg(unix)]
#[test]
fn the_private_copy_is_readable_by_its_owner_only() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = tempfile::tempdir().expect("tempdir");
    let store = tmp.path().join("store");
    std::fs::create_dir_all(store.join("part")).expect("a store with a subdirectory");
    std::fs::write(store.join("part/secret"), b"token").expect("a world-readable file");
    std::fs::set_permissions(
        store.join("part/secret"),
        std::fs::Permissions::from_mode(0o644),
    )
    .expect("chmod 0644");
    std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o755)).expect("chmod 0755");

    let scratch = source::Scratch::copy_of(&store).expect("the copy");
    let mode =
        |p: &std::path::Path| std::fs::metadata(p).expect("stat").permissions().mode() & 0o777;
    for dir in [
        scratch.root().to_path_buf(),
        scratch.store(),
        scratch.store().join("part"),
    ] {
        assert_eq!(mode(&dir), 0o700, "{} is {:o}", dir.display(), mode(&dir));
    }
    assert_eq!(
        std::fs::read(scratch.store().join("part/secret")).expect("the copied file"),
        b"token"
    );
}

/// A private directory is never one that was already there: an existing
/// directory, or a symlink to one the census's user owns, refuses the
/// create and is left as it was.
#[cfg(unix)]
#[test]
fn a_private_directory_is_never_adopted() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = tempfile::tempdir().expect("tempdir");
    let placed = tmp.path().join("placed");
    std::fs::create_dir(&placed).expect("a directory someone placed");
    std::fs::set_permissions(&placed, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    let link = tmp.path().join("link");
    std::os::unix::fs::symlink(&placed, &link).expect("a symlink to it");

    for path in [&placed, &link] {
        let err = source::create_private_dir(path).expect_err("an existing entry is refused");
        assert_eq!(
            err.kind(),
            std::io::ErrorKind::AlreadyExists,
            "{}",
            path.display()
        );
    }
    let mode = std::fs::metadata(&placed)
        .expect("stat")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o755, "the placed directory is not taken over");

    let fresh = tmp.path().join("fresh");
    source::create_private_dir(&fresh).expect("a fresh name is created");
    let mode = std::fs::metadata(&fresh)
        .expect("stat")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o700);
}

/// Two copies made at once get two roots: the name is drawn from the OS,
/// not derived from the process or the clock.
#[test]
fn every_private_copy_gets_its_own_root() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = tmp.path().join("store");
    std::fs::create_dir(&store).expect("a store");
    let (a, b) = (
        source::Scratch::copy_of(&store).expect("one copy"),
        source::Scratch::copy_of(&store).expect("another"),
    );
    assert_ne!(a.root(), b.root());
    let (a_root, b_root) = (a.root().to_path_buf(), b.root().to_path_buf());
    drop((a, b));
    assert!(
        !a_root.exists() && !b_root.exists(),
        "each copy is deleted on drop"
    );
}

// ── the report ───────────────────────────────────────────────────────────

/// Zero matches is printed as a finding with its totals, and the header says
/// which predicate ran over which source.
#[tokio::test]
async fn an_empty_census_says_so() {
    let report = census(Predicate::DeploymentWouldRoll, &Fixture::default()).await;
    let printed = report.to_string();
    assert!(
        printed.starts_with("census deployment-would-roll (T4.10) over fixture\n"),
        "{printed}"
    );
    assert!(
        printed.contains("examined apps/v1/Deployment: 0\n"),
        "{printed}"
    );
    assert!(
        printed.ends_with("total: 0 finding(s) over 0 subject(s)\n"),
        "{printed}"
    );
}
