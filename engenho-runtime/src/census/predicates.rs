//! The object predicates: each one a pure function over listed objects that
//! calls the shipped rule it counts for.

use std::collections::BTreeMap;

use engenho_apiserver::{ObjectBody, defaulting, schema_validation, validation};
use engenho_controllers::node_lease::LEASE_NAMESPACE;
use engenho_controllers::{
    CrdController, CrdHandlerSpec, DEFAULT_SCHEDULER, NormalizedTemplate, ObjectMeta as _,
    PodSchedulingState, REPLICAS, current_replicaset, is_owned_by,
};
use engenho_scheduler::{
    FilterPlugin, Headroom, NodeLedger, ObservedNode, holds_capacity, pod_requests,
};
use engenho_store::{ImageInconsistency, ImageTripwire, ResourceKey};
use serde_json::Value;

use super::{Builtin, Finding, Gvk, Match, SchedulerName, Subject, text_at};

/// T1.5: every node [`NodeLedger::headroom`] reports overcommitted, from the
/// same [`NodeLedger::seed`] the scheduler opens its books with each tick.
pub(super) fn node_overcommitted(nodes: &[Value], pods: &[Value]) -> Vec<Match> {
    let gvk = Builtin::Node.gvk();
    NodeLedger::seed(nodes, pods)
        .headroom()
        .filter(Headroom::is_overcommitted)
        .map(|row| Match {
            subject: Subject::Object {
                gvk: gvk.clone(),
                namespace: None,
                name: Some(row.node.to_owned()),
            },
            finding: Finding::Overcommitted {
                cpu_milli: row.cpu_milli,
                mem_milli: row.mem_milli,
            },
        })
        .collect()
}

/// T5.7: every bound pod that still [`holds_capacity`], judged by EVERY
/// [`FilterPlugin`] (not only the first to refuse) against its own node.
///
/// The node is projected from its Lease by [`ObservedNode::project`], as the
/// scheduler does. The ledger charges every OTHER pod on the node: the pod is
/// already on it, so charging it too would refuse a pod that fits exactly —
/// the question is whether the filter would place it there now, not whether
/// it fits a second time.
///
/// A pod observed `Succeeded` or `Failed` is skipped: it is never placed
/// again, so no filter decides anything about it. A pod bound to a node the
/// list lacks is reported as such, not judged.
pub(super) fn bound_pod_rejected(
    nodes: &[Value],
    pods: &[Value],
    leases: &[Value],
    now: &str,
) -> Vec<Match> {
    let pod_gvk = Builtin::Pod.gvk();
    let mut found = Vec::new();
    for (i, pod) in pods.iter().enumerate() {
        let Some(node_name) = text_at(pod, "/spec/nodeName").filter(|n| !n.is_empty()) else {
            continue;
        };
        if !holds_capacity(pod).holds() {
            continue;
        }
        let subject = Subject::object(&pod_gvk, pod);
        let Some(node) = nodes
            .iter()
            .find(|n| text_at(n, "/metadata/name") == Some(node_name))
        else {
            found.push(Match {
                subject,
                finding: Finding::NodeNotObserved {
                    node: node_name.to_owned(),
                },
            });
            continue;
        };
        let lease = leases.iter().find(|l| {
            text_at(l, "/metadata/namespace") == Some(LEASE_NAMESPACE)
                && text_at(l, "/metadata/name") == Some(node_name)
        });
        let observed = ObservedNode::project(node.clone(), lease, now);
        let others = pods
            .iter()
            .enumerate()
            .filter(|(j, _)| *j != i)
            .map(|(_, p)| p);
        let ledger = NodeLedger::seed(std::iter::once(node), others);
        let req = pod_requests(pod);
        for plugin in FilterPlugin::ALL {
            if let Err(rejection) = plugin.check(pod, &req, &observed, &ledger) {
                found.push(Match {
                    subject: subject.clone(),
                    finding: Finding::Rejected(rejection),
                });
            }
        }
    }
    found
}

/// T2.5: every unbound, non-terminal pod the shipped
/// [`PodSchedulingState::of`] classifies [`PodSchedulingState::OtherScheduler`]
/// — `spec.schedulerName` names someone other than [`DEFAULT_SCHEDULER`], or
/// holds something that is not a name at all.
///
/// The scheduler places such a pod today. Once it reads
/// [`PodSchedulingState`], it stops, so this counts what would stop moving.
///
/// The classification is the shipped one rather than a copy of its string
/// test, which is the difference between counting and guessing: an absent,
/// `null` or empty `spec.schedulerName` is the apiserver's default and does
/// NOT match, while a `schedulerName` that is not a string does.
///
/// Two pods the shipped rule already leaves alone are not counted either.
/// A pod observed `Succeeded` or `Failed` is skipped exactly as in
/// [`bound_pod_rejected`]: it is never placed again, so no scheduler decides
/// anything about it. A pod carrying `metadata.deletionTimestamp` classifies
/// `Terminating` before its scheduler name is read, so the rule already
/// refuses it for a reason this census does not gate.
pub(super) fn unbound_custom_scheduler(pods: &[Value]) -> Vec<Match> {
    let gvk = Builtin::Pod.gvk();
    let mut found = Vec::new();
    for pod in pods {
        if !holds_capacity(pod).holds() {
            continue;
        }
        let key = ResourceKey::namespaced(
            &gvk.group,
            &gvk.version,
            &gvk.kind,
            pod.namespace().unwrap_or_default(),
            pod.name().unwrap_or_default(),
        );
        if !matches!(
            PodSchedulingState::of(&key, pod, DEFAULT_SCHEDULER),
            PodSchedulingState::OtherScheduler
        ) {
            continue;
        }
        found.push(Match {
            subject: Subject::object(&gvk, pod),
            finding: Finding::OtherScheduler(SchedulerName::of(pod)),
        });
    }
    found
}

/// T4.10: every Deployment for which [`current_replicaset`] finds no owned
/// `ReplicaSet` — the one case in which the controller creates a new one.
///
/// Skipped exactly where the controller does nothing: a Deployment with no
/// `metadata.uid` (the owned-children skeleton skips it), one whose
/// `spec.replicas` cannot be read (it fails with an Event, creating
/// nothing), and one with no template.
pub(super) fn deployment_would_roll(deployments: &[Value], replicasets: &[Value]) -> Vec<Match> {
    let gvk = Builtin::Deployment.gvk();
    let mut found = Vec::new();
    for d in deployments {
        let Some(uid) = d.uid() else { continue };
        if REPLICAS.read(d).is_err() {
            continue;
        }
        let Some(template) = NormalizedTemplate::of_spec_template(d) else {
            continue;
        };
        let namespace = d.namespace();
        let owned: Vec<(ResourceKey, Value)> = replicasets
            .iter()
            .filter(|rs| rs.namespace() == namespace && is_owned_by(rs, uid))
            .map(|rs| {
                (
                    ResourceKey::namespaced(
                        "apps",
                        "v1",
                        "ReplicaSet",
                        namespace.unwrap_or_default(),
                        rs.name().unwrap_or_default(),
                    ),
                    rs.clone(),
                )
            })
            .collect();
        if current_replicaset(&template, &owned).is_none() {
            found.push(Match {
                subject: Subject::object(&gvk, d),
                finding: Finding::NoReplicaSetRunsTemplate,
            });
        }
    }
    found
}

/// Each served CRD version's structural schema, unwrapped exactly as the
/// apiserver's handler gets it: [`CrdController::extract_entries`], then
/// [`CrdHandlerSpec::from`]. A schema that is not an object carries no
/// constraint, so the handler keeps none (`with_crd_schema`) and neither
/// does this.
pub(super) fn crd_schemas(crds: &[Value]) -> BTreeMap<Gvk, Value> {
    crds.iter()
        .flat_map(CrdController::extract_entries)
        .map(|entry| CrdHandlerSpec::from(&entry))
        .filter(|spec| spec.schema.is_object())
        .map(|spec| {
            (
                Gvk::new(&spec.group, &spec.version, &spec.kind),
                spec.schema,
            )
        })
        .collect()
}

/// T4.4 / T4.5 (i): every finding the create path's stages would raise
/// against `objects` of `gvk`, in the create path's order: defaulting, then
/// validation, then the CRD schema's defaults, then the CRD schema.
pub(super) fn would_reject(gvk: &Gvk, objects: &[Value], schema: Option<&Value>) -> Vec<Match> {
    let mut found = Vec::new();
    for object in objects {
        let mut body = object.clone();
        defaulting::apply(&gvk.group, &gvk.version, &gvk.kind, &mut body);
        for violation in validation::validate(&gvk.group, &gvk.version, &gvk.kind, &body) {
            found.push(Match {
                subject: Subject::object(gvk, object),
                finding: Finding::Invalid(violation),
            });
        }
        if let Some(schema) = schema {
            schema_validation::apply_defaults(schema, &mut body);
            for violation in schema_validation::validate(schema, &body) {
                found.push(Match {
                    subject: Subject::object(gvk, object),
                    finding: Finding::SchemaInvalid(violation),
                });
            }
        }
    }
    found
}

/// T4.4 (ii): every stored object the write border's normalizer
/// ([`ObjectBody::normalize`]) would not store back as it stands.
///
/// The census calls the shipped normalizer rather than a copy of its rules,
/// so it counts what the border DOES, and it keeps the border's two answers
/// apart because they cost different things. An object of the wrong JSON
/// shape is REFUSED: a POST or PUT of it is a 400, so anything that reads it
/// and writes it back — a controller, `kubectl replace`, a restore — fails
/// loudly. An object carrying a `null` the border drops or fills is
/// REWRITTEN: the write succeeds and stores something else, silently.
///
/// A rewrite that reaches an `apps/v1` Deployment's `spec.template` is
/// counted a third time. The Deployment controller matches its `ReplicaSet`s
/// by comparing [`NormalizedTemplate`]s, so a template that normalizes to a
/// different value has no `ReplicaSet` running it: the write rolls the
/// Deployment. The question is put to the controller's OWN matcher, so a
/// rewrite that matcher already ignores — a `labels: null` both sides drop —
/// is a rewrite and not a roll.
///
/// An object the border refuses is not asked the template question: there is
/// no normalized form of it to compare against.
pub(super) fn would_normalize(gvk: &Gvk, objects: &[Value]) -> Vec<Match> {
    let deployment = Builtin::Deployment.gvk();
    let mut found = Vec::new();
    for object in objects {
        let body = match ObjectBody::normalize(&gvk.group, &gvk.kind, object.clone()) {
            Ok(body) => body,
            Err(shape) => {
                found.push(Match {
                    subject: Subject::object(gvk, object),
                    finding: Finding::NormalizeRefused(shape),
                });
                continue;
            }
        };
        if body.as_value() == object {
            continue;
        }
        found.push(Match {
            subject: Subject::object(gvk, object),
            finding: Finding::NormalizeRewrote,
        });
        if *gvk == deployment
            && NormalizedTemplate::of_spec_template(body.as_value())
                != NormalizedTemplate::of_spec_template(object)
        {
            found.push(Match {
                subject: Subject::object(gvk, object),
                finding: Finding::NormalizeRollsTemplate,
            });
        }
    }
    found
}

/// Every [`ImageInconsistency`], in the store's declaration order.
///
/// The store's enum has no list of its variants, so this is one, held to it
/// at compile time: [`image_kind_index`] matches the enum exhaustively (a
/// variant the store adds stops it compiling until it has an index), and the
/// `const` block below proves each row sits at its own index, so no kind is
/// listed twice. That a new variant's row is ADDED here is left to whoever
/// gives it an index.
const IMAGE_KINDS: [ImageInconsistency; 5] = [
    ImageInconsistency::SnapshotNewerThanBlob,
    ImageInconsistency::SnapshotUnreadable,
    ImageInconsistency::BlobAheadOfLastApplied,
    ImageInconsistency::ReplayGap,
    ImageInconsistency::AlreadyApplied,
];

/// The position of `kind` in [`IMAGE_KINDS`].
const fn image_kind_index(kind: ImageInconsistency) -> usize {
    match kind {
        ImageInconsistency::SnapshotNewerThanBlob => 0,
        ImageInconsistency::SnapshotUnreadable => 1,
        ImageInconsistency::BlobAheadOfLastApplied => 2,
        ImageInconsistency::ReplayGap => 3,
        ImageInconsistency::AlreadyApplied => 4,
    }
}

const _: () = {
    let mut i = 0;
    while i < IMAGE_KINDS.len() {
        assert!(
            image_kind_index(IMAGE_KINDS[i]) == i,
            "IMAGE_KINDS is out of order"
        );
        i += 1;
    }
};

/// T3.4: each kind of disagreement the boot counted, with its hits.
pub(super) fn image_inconsistent(tripwire: &ImageTripwire) -> Vec<Match> {
    IMAGE_KINDS
        .iter()
        .filter_map(|&kind| {
            let hits = tripwire.count(kind);
            (hits > 0).then_some(Match {
                subject: Subject::StoreImage,
                finding: Finding::ImageInconsistent { kind, hits },
            })
        })
        .collect()
}
