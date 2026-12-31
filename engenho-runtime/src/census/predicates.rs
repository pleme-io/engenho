//! The object predicates: each one a pure function over listed objects that
//! calls the shipped rule it counts for.

use std::collections::BTreeMap;

use engenho_apiserver::{defaulting, schema_validation, validation};
use engenho_controllers::node_lease::LEASE_NAMESPACE;
use engenho_controllers::{
    CrdController, CrdHandlerSpec, NormalizedTemplate, ObjectMeta as _, REPLICAS,
    current_replicaset, is_owned_by,
};
use engenho_scheduler::{
    Around, FilterPlugin, Headroom, NodeLedger, ObservedNode, holds_capacity, pod_requests,
};
use engenho_store::{ImageInconsistency, ImageTripwire, ResourceKey};
use serde_json::Value;

use super::{Builtin, Finding, Gvk, Match, Subject, text_at};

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
    namespaces: &[Value],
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
        let ledger = NodeLedger::seed(std::iter::once(node), others.clone());
        let rules = Around::of(nodes, others, namespaces).rules(pod);
        let req = pod_requests(pod);
        for plugin in FilterPlugin::ALL {
            if let Err(rejection) = plugin.check(pod, &req, &observed, &ledger, &rules) {
                found.push(Match {
                    subject: subject.clone(),
                    finding: Finding::Rejected(rejection),
                });
            }
        }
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

fn refused(gvk: &Gvk, object: &Value, rule: &'static str, what: String) -> Match {
    Match {
        subject: Subject::object(gvk, object),
        finding: Finding::Refused { rule, what },
    }
}

/// Pods a kubelet would not start again, or would fail: a volume or container
/// name that is no name of a file, and a pod of another system than its
/// node's. A pod that is over is started by nobody.
pub(super) fn pods_refused(nodes: &[Value], pods: &[Value]) -> Vec<Match> {
    let gvk = Builtin::Pod.gvk();
    let mut found = Vec::new();
    for pod in pods {
        if matches!(text_at(pod, "/status/phase"), Some("Succeeded" | "Failed")) {
            continue;
        }
        for list in ["volumes", "initContainers", "containers"] {
            for one in pod["spec"][list].as_array().into_iter().flatten() {
                let name = one["name"].as_str().unwrap_or("unnamed");
                if !engenho_types::inside::is_one_name(name) {
                    found.push(refused(&gvk, pod, "name", format!("{list} {name:?}")));
                }
            }
        }
        let of = text_at(pod, "/spec/os/name");
        let at = text_at(pod, "/spec/nodeName");
        let node = nodes
            .iter()
            .find(|n| at.is_some() && text_at(n, "/metadata/name") == at);
        let here = node.and_then(|n| n["metadata"]["labels"]["kubernetes.io/os"].as_str());
        if let (Some(of), Some(here)) = (of, here)
            && of != here
        {
            found.push(refused(&gvk, pod, "os", format!("{of} on {here}")));
        }
    }
    found
}

/// Pods that mount a path another pod could lead elsewhere, and did not ask
/// for mounts of their own. A path that only root can move is named too: that
/// is seen on its machine alone.
pub(super) fn mounted_by_path(pods: &[Value]) -> Vec<Match> {
    use engenho_kubelet::private_mounts::{MOUNTS_ANNOTATION, PRIVATE};
    let gvk = Builtin::Pod.gvk();
    let mut found = Vec::new();
    for pod in pods {
        let asked = pod["metadata"]["annotations"][MOUNTS_ANNOTATION].as_str();
        let over = matches!(text_at(pod, "/status/phase"), Some("Succeeded" | "Failed"));
        if over || asked == Some(PRIVATE) {
            continue;
        }
        let volumes = || pod["spec"]["volumes"].as_array().into_iter().flatten();
        let lists = ["initContainers", "containers"];
        let containers = lists.iter().filter_map(|l| pod["spec"][*l].as_array());
        for mount in containers.flatten().flat_map(|c| {
            let mounts = c["volumeMounts"].as_array();
            mounts.into_iter().flatten()
        }) {
            let Some(volume) = volumes().find(|v| v["name"] == mount["name"]) else {
                continue;
            };
            let sub = ["subPath", "subPathExpr"].map(|field| mount[field].as_str().unwrap_or(""));
            let path = volume["hostPath"]["path"].as_str();
            let written = ["emptyDir", "persistentVolumeClaim", "ephemeral"]
                .iter()
                .any(|kind| volume.get(kind).is_some());
            let what = match (path, sub.concat()) {
                (Some(path), sub) => format!("hostPath {path} {sub}"),
                (None, sub) if written && !sub.is_empty() => format!("subPath {sub}"),
                _ => continue,
            };
            found.push(refused(&gvk, pod, "by-path", what.trim_end().to_owned()));
        }
    }
    found
}

/// Claims whose volume says that it is held by another claim.
pub(super) fn claims_of_another(claims: &[Value], volumes: &[Value]) -> Vec<Match> {
    let gvk = Builtin::PersistentVolumeClaim.gvk();
    let mut found = Vec::new();
    for claim in claims {
        let Some(named) = text_at(claim, "/spec/volumeName") else {
            continue;
        };
        for volume in volumes
            .iter()
            .filter(|v| text_at(v, "/metadata/name") == Some(named))
        {
            if engenho_controllers::pv_binder::is_anothers(volume, claim) {
                let by = volume["spec"]["claimRef"].to_string();
                found.push(refused(
                    &gvk,
                    claim,
                    "claim",
                    format!("{named} is held by {by}"),
                ));
            }
        }
    }
    found
}

/// Snapshots whose content says that it is of another snapshot.
pub(super) fn snapshots_of_another(
    gvk: &Gvk,
    snapshots: &[Value],
    contents: &[Value],
) -> Vec<Match> {
    let mut found = Vec::new();
    for snapshot in snapshots {
        let Some(named) = text_at(snapshot, "/status/boundVolumeSnapshotContentName") else {
            continue;
        };
        let content = contents
            .iter()
            .find(|c| text_at(c, "/metadata/name") == Some(named));
        let of = content.map(|c| &c["spec"]["volumeSnapshotRef"]);
        let meta = &snapshot["metadata"];
        if of.is_none_or(|of| of["namespace"] != meta["namespace"] || of["name"] != meta["name"]) {
            found.push(refused(
                gvk,
                snapshot,
                "snapshot",
                format!("content {named}"),
            ));
        }
    }
    found
}

/// Namespaces whose label says another name. The next write puts it right.
pub(super) fn namespaces_called_another(namespaces: &[Value]) -> Vec<Match> {
    let gvk = Builtin::Namespace.gvk();
    namespaces
        .iter()
        .filter_map(|ns| {
            let said = ns["metadata"]["labels"].get("kubernetes.io/metadata.name")?;
            (*said != ns["metadata"]["name"])
                .then(|| refused(&gvk, ns, "namespace-label", said.to_string()))
        })
        .collect()
}

/// What runs under a root grant: a change of it needs a holder from now on.
pub(super) fn under_a_root_grant(gvk: &Gvk, objects: &[Value]) -> Vec<Match> {
    let places = ["", "/spec/template", "/spec/jobTemplate/spec/template"];
    let mut found = Vec::new();
    for object in objects {
        for place in places {
            let pod = object.pointer(place).unwrap_or(&Value::Null);
            let grant = &pod["metadata"]["annotations"][engenho_kubelet::kakoi::GRANT_ANNOTATION];
            if let Some(why) = grant.as_str() {
                found.push(refused(gvk, object, "root-grant", why.to_owned()));
            }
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
            let admission = schema_validation::structural::admit(schema, &mut body, None);
            for cause in admission.causes {
                found.push(Match {
                    subject: Subject::object(gvk, object),
                    finding: Finding::StructuralInvalid(cause),
                });
            }
            for path in admission.pruned {
                found.push(Match {
                    subject: Subject::object(gvk, object),
                    finding: Finding::StructuralPruned(path),
                });
            }
        }
    }
    found
}

/// T3.4: each kind of disagreement the boot counted, with its hits.
pub(super) fn image_inconsistent(tripwire: &ImageTripwire) -> Vec<Match> {
    ImageInconsistency::ALL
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
