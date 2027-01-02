use std::collections::BTreeSet;

use serde_json::Value;

use crate::state_class::{CUSTOM_RESOURCE_CLASS, StateClass, StoredKind};

const NODE_LEASE_NAMESPACE: &str = "kube-node-lease";
const STAMPED_BY_THE_STORE: [&str; 3] = ["generation", "managedFields", "resourceVersion"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusRule {
    Absent,
    SeenAgain,
    SeenAgainBut(&'static [&'static str]),
    SeenAgainUntilEnded(&'static [&'static str]),
    Facts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KindStatus {
    pub group: &'static str,
    pub kind: &'static str,
    pub rule: StatusRule,
}

macro_rules! kind_statuses {
    ($( $group:literal $kind:literal => $rule:expr, )+) => {
        &[ $( KindStatus { group: $group, kind: $kind, rule: $rule }, )+ ]
    };
}

use StatusRule::{Absent, Facts, SeenAgain, SeenAgainBut, SeenAgainUntilEnded};

pub const KIND_STATUSES: &[KindStatus] = kind_statuses! {
    "" "Pod" => SeenAgainUntilEnded(&["hostIP", "hostIPs", "podIP", "podIPs", "qosClass", "startTime"]),
    "" "Service" => Facts,
    "" "ConfigMap" => Absent,
    "" "Secret" => Absent,
    "" "Namespace" => Facts,
    "" "ServiceAccount" => Absent,
    "" "Node" => SeenAgainBut(&[
        "addresses",
        "allocatable",
        "capacity",
        "daemonEndpoints",
        "nodeInfo",
        "volumesAttached",
        "volumesInUse",
    ]),
    "" "PersistentVolume" => Facts,
    "" "PersistentVolumeClaim" => Facts,
    "" "Endpoints" => Absent,
    "discovery.k8s.io" "EndpointSlice" => Absent,
    "apps" "Deployment" => SeenAgainBut(&["collisionCount", "conditions"]),
    "apps" "ReplicaSet" => SeenAgain,
    "apps" "StatefulSet" => SeenAgainBut(&["collisionCount", "currentRevision", "updateRevision"]),
    "apps" "DaemonSet" => SeenAgainBut(&["collisionCount"]),
    "rbac.authorization.k8s.io" "Role" => Absent,
    "rbac.authorization.k8s.io" "ClusterRole" => Absent,
    "rbac.authorization.k8s.io" "RoleBinding" => Absent,
    "rbac.authorization.k8s.io" "ClusterRoleBinding" => Absent,
    "apiextensions.k8s.io" "CustomResourceDefinition" => Facts,
    "admissionregistration.k8s.io" "MutatingWebhookConfiguration" => Absent,
    "admissionregistration.k8s.io" "ValidatingWebhookConfiguration" => Absent,
    "admissionregistration.k8s.io" "ValidatingAdmissionPolicy" => Facts,
    "admissionregistration.k8s.io" "ValidatingAdmissionPolicyBinding" => Absent,
    "admissionregistration.k8s.io" "MutatingAdmissionPolicy" => Facts,
    "admissionregistration.k8s.io" "MutatingAdmissionPolicyBinding" => Absent,
    "" "ReplicationController" => SeenAgain,
    "" "PodTemplate" => Absent,
    "" "LimitRange" => Absent,
    "" "ResourceQuota" => Facts,
    "" "Event" => Absent,
    "batch" "Job" => Facts,
    "batch" "CronJob" => Facts,
    "apps" "ControllerRevision" => Absent,
    "autoscaling" "HorizontalPodAutoscaler" => SeenAgainBut(&["desiredReplicas", "lastScaleTime"]),
    "policy" "PodDisruptionBudget" => Facts,
    "networking.k8s.io" "Ingress" => Facts,
    "networking.k8s.io" "IngressClass" => Absent,
    "networking.k8s.io" "NetworkPolicy" => Absent,
    "networking.k8s.io" "IPAddress" => Absent,
    "storage.k8s.io" "StorageClass" => Absent,
    "storage.k8s.io" "CSINode" => Absent,
    "storage.k8s.io" "CSIDriver" => Absent,
    "storage.k8s.io" "VolumeAttachment" => Facts,
    "storage.k8s.io" "CSIStorageCapacity" => Absent,
    "node.k8s.io" "RuntimeClass" => Absent,
    "scheduling.k8s.io" "PriorityClass" => Absent,
    "coordination.k8s.io" "Lease" => Absent,
    "authentication.k8s.io" "TokenReview" => SeenAgain,
    "authorization.k8s.io" "SubjectAccessReview" => SeenAgain,
    "authorization.k8s.io" "SelfSubjectAccessReview" => SeenAgain,
    "authorization.k8s.io" "SelfSubjectRulesReview" => SeenAgain,
    "authorization.k8s.io" "LocalSubjectAccessReview" => SeenAgain,
    "certificates.k8s.io" "CertificateSigningRequest" => Facts,
    "apiregistration.k8s.io" "APIService" => SeenAgain,
    "flowcontrol.apiserver.k8s.io" "FlowSchema" => SeenAgain,
    "flowcontrol.apiserver.k8s.io" "PriorityLevelConfiguration" => SeenAgain,
    "engenho.io" "Derivation" => Facts,
    "engenho.io" "MaterializationReceipt" => Absent,
    "engenho.io" "Plantio" => Facts,
    "engenho.io" "System" => Facts,
    "engenho.io" "Neighbour" => Facts,
    "engenho.io" "Hello" => Absent,
    "engenho.io" "News" => Absent,
    "engenho.io" "Offer" => SeenAgain,
    "engenho.io" "TokenKeys" => Absent,
    "snapshot.storage.k8s.io" "VolumeSnapshot" => Facts,
    "snapshot.storage.k8s.io" "VolumeSnapshotContent" => Facts,
};

/// The classes of write that may be told and not kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LightClass {
    /// A node's lease.
    Heartbeat,
    /// An event, which has an hour to live.
    Event,
    /// The part of a built-in kind's status that is seen again.
    Status,
    /// The part of a custom kind's status that its owner says is seen again.
    CustomStatus,
}

impl LightClass {
    pub const ALL: [Self; 4] = [
        Self::Heartbeat,
        Self::Event,
        Self::Status,
        Self::CustomStatus,
    ];

    /// The class that some write of this kind may have, if any.
    #[must_use]
    pub fn of(group: &str, kind: &str, namespace: Option<&str>) -> Option<Self> {
        match (group, kind) {
            ("coordination.k8s.io", "Lease") => namespace
                .is_none_or(|namespace| namespace == NODE_LEASE_NAMESPACE)
                .then_some(Self::Heartbeat),
            ("" | "events.k8s.io", "Event") => Some(Self::Event),
            _ => match KindStatus::lookup(group, kind).map(|row| row.rule) {
                Some(SeenAgain | SeenAgainBut(_) | SeenAgainUntilEnded(_)) => Some(Self::Status),
                Some(Absent | Facts) => None,
                None => StoredKind::lookup(group, kind)
                    .is_none()
                    .then_some(Self::CustomStatus),
            },
        }
    }

    /// Whether the object itself need never be kept, from its birth to its end.
    #[must_use]
    pub const fn needs_no_log(self) -> bool {
        matches!(self, Self::Heartbeat | Self::Event)
    }
}

/// Whether some write of this kind may be told and not kept.
#[must_use]
pub fn may_be_told(group: &str, kind: &str, namespace: Option<&str>) -> bool {
    LightClass::of(group, kind, namespace).is_some()
}

/// On a `CustomResourceDefinition`: how the status of its objects may travel.
/// `all` says every field of it is seen again; `all but phase, volume` keeps the
/// named fields. Without it, or with anything else, every write is kept.
pub const STATUS_SEEN_AGAIN: &str = "engenho.io/status-seen-again";

/// The fields of a custom kind's status that are facts, when its owner says
/// that the rest is seen again.
#[must_use]
pub fn custom_facts(definition: &Value) -> Option<BTreeSet<String>> {
    let says = definition["metadata"]["annotations"][STATUS_SEEN_AGAIN].as_str()?;
    if says == "all" {
        return Some(BTreeSet::new());
    }
    let facts: BTreeSet<String> = says
        .strip_prefix("all but ")?
        .split(',')
        .map(|field| field.trim().to_string())
        .collect();
    (!facts.contains("")).then_some(facts)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct WrittenPart {
    pub path: String,
    pub class: StateClass,
}

#[derive(Debug, Clone, Copy)]
pub struct Subject<'a> {
    pub group: &'a str,
    pub kind: &'a str,
    pub namespace: Option<&'a str>,
}

impl KindStatus {
    #[must_use]
    pub fn lookup(group: &str, kind: &str) -> Option<&'static Self> {
        KIND_STATUSES
            .iter()
            .find(|row| row.group == group && row.kind == kind)
    }
}

impl Subject<'_> {
    #[must_use]
    pub fn class(self) -> StateClass {
        if self.namespace.is_some()
            && LightClass::of(self.group, self.kind, self.namespace)
                .is_some_and(LightClass::needs_no_log)
        {
            return StateClass::Observed;
        }
        StoredKind::lookup(self.group, self.kind).map_or(CUSTOM_RESOURCE_CLASS, |row| row.class)
    }

    fn status_class(
        self,
        field: &str,
        before: Option<&Value>,
        after: Option<&Value>,
    ) -> StateClass {
        let rule = KindStatus::lookup(self.group, self.kind).map(|row| row.rule);
        let seen_again = match rule {
            None | Some(Absent | Facts) => false,
            Some(SeenAgain) => true,
            Some(SeenAgainBut(facts)) => !facts.contains(&field),
            Some(SeenAgainUntilEnded(facts)) => {
                !facts.contains(&field)
                    && ![before, after].into_iter().flatten().any(has_ended)
                    && restarts(before) == restarts(after)
            }
        };
        match (seen_again, self.class()) {
            (true, StateClass::Declared) => StateClass::Observed,
            (false, StateClass::Declared) if rule.is_some() => StateClass::ConsensusMetadata,
            (_, whole) => whole,
        }
    }

    #[must_use]
    pub fn written(self, before: Option<&Value>, after: Option<&Value>) -> Vec<WrittenPart> {
        let (Some(old), Some(new)) = (before, after) else {
            return vec![self.whole("")];
        };
        let mut parts: Vec<WrittenPart> = Vec::new();
        for field in differing(old, new) {
            match field {
                "metadata" => {
                    if differing(&old["metadata"], &new["metadata"])
                        .iter()
                        .any(|f| !STAMPED_BY_THE_STORE.contains(f))
                    {
                        parts.push(self.whole("/metadata"));
                    }
                }
                "status" => {
                    let (old, new) = (old.get("status"), new.get("status"));
                    let none = Value::Null;
                    parts.extend(
                        differing(old.unwrap_or(&none), new.unwrap_or(&none))
                            .into_iter()
                            .map(|f| WrittenPart {
                                path: format!("/status/{f}"),
                                class: self.status_class(f, old, new),
                            }),
                    );
                }
                other => parts.push(self.whole(&format!("/{other}"))),
            }
        }
        if parts.is_empty() {
            parts.push(self.whole(""));
        }
        parts
    }

    fn whole(self, path: &str) -> WrittenPart {
        WrittenPart {
            path: path.to_owned(),
            class: self.class(),
        }
    }
}

fn differing<'v>(old: &'v Value, new: &'v Value) -> Vec<&'v str> {
    let names: BTreeSet<&str> = [old, new]
        .into_iter()
        .filter_map(Value::as_object)
        .flat_map(|fields| fields.keys().map(String::as_str))
        .collect();
    names
        .into_iter()
        .filter(|name| old.get(name) != new.get(name))
        .collect()
}

const CONTAINERS: [&str; 3] = [
    "containerStatuses",
    "initContainerStatuses",
    "ephemeralContainerStatuses",
];

fn restarts(status: Option<&Value>) -> Vec<(&str, u64)> {
    let mut counts: Vec<(&str, u64)> = CONTAINERS
        .iter()
        .filter_map(|list| status?[*list].as_array())
        .flatten()
        .filter_map(|c| {
            Some((
                c["name"].as_str().unwrap_or(""),
                c["restartCount"].as_u64()?,
            ))
        })
        .filter(|(_, count)| *count > 0)
        .collect();
    counts.sort_unstable();
    counts
}

fn has_ended(status: &Value) -> bool {
    if matches!(status["phase"].as_str(), Some("Succeeded" | "Failed")) {
        return true;
    }
    CONTAINERS
        .iter()
        .filter_map(|list| status[*list].as_array())
        .flatten()
        .any(|container| container["state"]["terminated"].is_object())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::state_class::STORED_KINDS;

    fn of(group: &'static str, kind: &'static str) -> Subject<'static> {
        Subject {
            group,
            kind,
            namespace: Some("default"),
        }
    }

    fn classes(subject: Subject<'_>, before: &Value, after: &Value) -> Vec<(String, StateClass)> {
        subject
            .written(Some(before), Some(after))
            .into_iter()
            .map(|p| (p.path, p.class))
            .collect()
    }

    #[test]
    fn every_stored_kind_says_what_its_status_is() {
        let kinds: BTreeSet<_> = STORED_KINDS.iter().map(|r| (r.group, r.kind)).collect();
        let rules: BTreeSet<_> = KIND_STATUSES.iter().map(|r| (r.group, r.kind)).collect();
        assert_eq!(kinds, rules);
        assert_eq!(KIND_STATUSES.len(), rules.len(), "a kind has two rows");
    }

    #[test]
    fn what_is_asked_and_what_is_seen_differ_inside_one_object() {
        let before = json!({"spec": {"replicas": 1}, "status": {"readyReplicas": 0}});
        let after =
            json!({"spec": {"replicas": 2}, "status": {"readyReplicas": 1, "collisionCount": 1}});
        assert_eq!(
            classes(of("apps", "Deployment"), &before, &after),
            [
                ("/spec".into(), StateClass::Declared),
                (
                    "/status/collisionCount".into(),
                    StateClass::ConsensusMetadata
                ),
                ("/status/readyReplicas".into(), StateClass::Observed),
            ]
        );
    }

    #[test]
    fn a_nodes_lease_differs_from_a_leaders() {
        let lease = |namespace| Subject {
            group: "coordination.k8s.io",
            kind: "Lease",
            namespace: Some(namespace),
        };
        assert_eq!(lease("kube-node-lease").class(), StateClass::Observed);
        assert_eq!(lease("kube-system").class(), StateClass::Declared);
    }

    #[test]
    fn a_pod_that_ended_is_a_fact_and_one_that_runs_is_seen_again() {
        let with = |phase: &str, ip: &str, containers: Value| json!({"status": {"phase": phase, "podIP": ip, "containerStatuses": containers}});
        let up = |ready: bool, restarts: u64| json!([{"ready": ready, "restartCount": restarts}]);
        let running = with("Running", "10.0.0.1", up(false, 0));
        let ready = with("Running", "10.0.0.1", up(true, 0));
        let moved = with("Running", "10.0.0.2", up(false, 0));
        let again = with("Running", "10.0.0.1", up(true, 1));
        let done = with("Succeeded", "10.0.0.1", up(false, 0));
        let exited = with(
            "Running",
            "10.0.0.1",
            json!([{"state": {"terminated": {"exitCode": 0}}}]),
        );
        let pod = of("", "Pod");
        assert_eq!(
            classes(pod, &running, &ready),
            [("/status/containerStatuses".into(), StateClass::Observed)]
        );
        for (before, after, why) in [
            (&running, &moved, "an address is given once"),
            (&ready, &again, "a restart is counted"),
            (&running, &done, "it ended"),
            (&done, &running, "it had ended"),
            (&running, &exited, "a container ended"),
        ] {
            for (path, class) in classes(pod, before, after) {
                assert_eq!(class, StateClass::ConsensusMetadata, "{path}: {why}");
            }
        }
    }

    #[test]
    fn a_kind_nobody_registered_is_declared_in_every_part() {
        let before = json!({"spec": 1, "status": {"a": 1}});
        let after = json!({"spec": 2, "status": {"a": 2}, "extra": true});
        for (path, class) in classes(of("example.com", "Thing"), &before, &after) {
            assert_eq!(class, StateClass::Declared, "{path}");
        }
    }

    #[test]
    fn a_definition_says_which_fields_of_a_status_are_facts() {
        let says = |rule: &str| {
            custom_facts(&json!({"metadata": {"annotations": {STATUS_SEEN_AGAIN: rule}}}))
        };
        let facts = |fields: &[&str]| Some(fields.iter().map(|f| (*f).to_string()).collect());
        assert_eq!(says("all"), facts(&[]));
        assert_eq!(says("all but phase, volume"), facts(&["phase", "volume"]));
        for no_rule in ["", "none", "ALL", "all but ", "all but a,,b", "phase"] {
            assert_eq!(says(no_rule), None, "{no_rule:?}");
        }
        assert_eq!(custom_facts(&json!({})), None);
    }

    #[test]
    fn a_status_is_never_lighter_than_a_secret() {
        let before = json!({"data": {"a": "1"}});
        let after = json!({"data": {"a": "2"}, "status": {"x": 1}});
        for (path, class) in classes(of("", "Secret"), &before, &after) {
            assert_eq!(class, StateClass::IdentityAndSecrets, "{path}");
        }
    }

    #[test]
    fn stamps_alone_are_the_whole_object_and_beside_a_change_are_not_named() {
        let before = json!({"metadata": {"resourceVersion": "1"}, "status": {"replicas": 1}});
        let stamped = json!({"metadata": {"resourceVersion": "2"}, "status": {"replicas": 1}});
        let seen = json!({"metadata": {"resourceVersion": "2"}, "status": {"replicas": 2}});
        let kind = of("apps", "ReplicaSet");
        assert_eq!(
            classes(kind, &before, &stamped),
            [(String::new(), StateClass::Declared)]
        );
        assert_eq!(
            classes(kind, &before, &seen),
            [("/status/replicas".into(), StateClass::Observed)]
        );
    }

    #[test]
    fn a_birth_and_an_end_are_the_whole_object() {
        let value = json!({"status": {"readyReplicas": 1}});
        let kind = of("apps", "Deployment");
        for written in [
            kind.written(None, Some(&value)),
            kind.written(Some(&value), None),
        ] {
            assert_eq!(written, [kind.whole("")]);
        }
    }
}
