//! What an object says when it does not say: the defaults upstream fills in
//! (`SetDefaults_*` of each group), so that what is stored, and what every
//! reader gets, is complete.
//!
//! A default fills what is absent, `null` or an empty string, and never
//! changes what was said. The same rules read backwards ([`said`]) take a
//! default away again, so that a pod template that names one and a template
//! that leaves it out are one template.

use serde_json::{Map, Value, json};

type Object = Map<String, Value>;

/// What a rule does with the field it is about.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Way {
    /// Fill it in where nothing is said.
    Fill,
    /// Take it away where it says only the default.
    Strip,
}

fn is_unsaid(slot: Option<&Value>) -> bool {
    match slot {
        None | Some(Value::Null) => true,
        Some(Value::String(s)) => s.is_empty(),
        Some(_) => false,
    }
}

impl Way {
    fn field(self, object: &mut Object, name: &str, default: Value) {
        match self {
            Self::Fill if is_unsaid(object.get(name)) => {
                object.insert(name.into(), default);
            }
            Self::Strip if object.get(name) == Some(&default) => {
                object.remove(name);
            }
            Self::Fill | Self::Strip => {}
        }
    }

    fn fields<const N: usize>(self, object: &mut Object, defaults: [(&str, Value); N]) {
        for (name, default) in defaults {
            self.field(object, name, default);
        }
    }
}

fn at<'a>(object: &'a mut Object, name: &str) -> Option<&'a mut Object> {
    object.get_mut(name).and_then(Value::as_object_mut)
}

fn each<'a>(object: &'a mut Object, name: &str) -> impl Iterator<Item = &'a mut Object> {
    object
        .get_mut(name)
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object_mut)
}

/// The object under `name`, made when it is not there.
fn made<'a>(object: &'a mut Object, name: &str) -> Option<&'a mut Object> {
    if is_unsaid(object.get(name)) {
        object.insert(name.into(), Value::Object(Map::new()));
    }
    at(object, name)
}

/// Fill in what `body`, an object of this kind, does not say.
pub fn apply(group: &str, version: &str, kind: &str, body: &mut Value) {
    let Some(body) = body.as_object_mut() else {
        return;
    };
    match (group, version, kind) {
        ("", "v1", "Pod") => {
            if let Some(spec) = at(body, "spec") {
                pod(spec);
            }
        }
        ("", "v1", "Service") => {
            if let Some(spec) = at(body, "spec") {
                service(spec);
            }
        }
        ("", "v1", "PodTemplate") => template_of(body),
        ("", "v1", "PersistentVolume") => {
            if let Some(spec) = at(body, "spec") {
                Way::Fill.fields(
                    spec,
                    [
                        ("persistentVolumeReclaimPolicy", json!("Retain")),
                        ("volumeMode", json!("Filesystem")),
                    ],
                );
                volume_source(Way::Fill, spec);
            }
        }
        ("", "v1", "PersistentVolumeClaim") => {
            if let Some(spec) = at(body, "spec") {
                Way::Fill.field(spec, "volumeMode", json!("Filesystem"));
            }
        }
        ("", "v1", "Endpoints") => {
            for subset in each(body, "subsets") {
                for port in each(subset, "ports") {
                    Way::Fill.field(port, "protocol", json!("TCP"));
                }
            }
        }
        ("", "v1", "ReplicationController") => replication_controller(body),
        ("discovery.k8s.io", "v1", "EndpointSlice") => {
            for port in each(body, "ports") {
                if port.get("name").is_none_or(Value::is_null) {
                    port.insert("name".into(), json!(""));
                }
                Way::Fill.field(port, "protocol", json!("TCP"));
            }
        }
        ("apps", "v1", _) => workload(kind, body),
        ("batch", "v1", "Job") => {
            if let Some(spec) = at(body, "spec") {
                job(spec);
            }
        }
        ("batch", "v1", "CronJob") => {
            if let Some(spec) = at(body, "spec") {
                Way::Fill.fields(
                    spec,
                    [
                        ("concurrencyPolicy", json!("Allow")),
                        ("suspend", json!(false)),
                        ("successfulJobsHistoryLimit", json!(3)),
                        ("failedJobsHistoryLimit", json!(1)),
                    ],
                );
                if let Some(of_the_job) = at(spec, "jobTemplate").and_then(|t| at(t, "spec")) {
                    template_of(of_the_job);
                }
            }
        }
        ("autoscaling", "v1" | "v2", "HorizontalPodAutoscaler") => {
            if let Some(spec) = at(body, "spec") {
                Way::Fill.field(spec, "minReplicas", json!(1));
            }
        }
        ("networking.k8s.io", "v1", "NetworkPolicy") => {
            if let Some(spec) = at(body, "spec") {
                network_policy(spec);
            }
        }
        ("rbac.authorization.k8s.io", "v1", "RoleBinding" | "ClusterRoleBinding") => {
            if let Some(role) = at(body, "roleRef") {
                Way::Fill.field(role, "apiGroup", json!("rbac.authorization.k8s.io"));
            }
            for subject in each(body, "subjects") {
                if matches!(
                    subject.get("kind").and_then(Value::as_str),
                    Some("User" | "Group")
                ) {
                    Way::Fill.field(subject, "apiGroup", json!("rbac.authorization.k8s.io"));
                }
            }
        }
        ("scheduling.k8s.io", "v1", "PriorityClass") => {
            Way::Fill.field(body, "preemptionPolicy", json!("PreemptLowerPriority"));
        }
        ("storage.k8s.io", "v1", "StorageClass") => Way::Fill.fields(
            body,
            [
                ("reclaimPolicy", json!("Delete")),
                ("volumeBindingMode", json!("Immediate")),
            ],
        ),
        ("storage.k8s.io", "v1", "CSIDriver") => {
            if let Some(spec) = made(body, "spec") {
                Way::Fill.fields(
                    spec,
                    [
                        ("attachRequired", json!(true)),
                        ("podInfoOnMount", json!(false)),
                        ("storageCapacity", json!(false)),
                        ("requiresRepublish", json!(false)),
                        ("seLinuxMount", json!(false)),
                        ("fsGroupPolicy", json!("ReadWriteOnceWithFSType")),
                        ("volumeLifecycleModes", json!(["Persistent"])),
                    ],
                );
            }
        }
        (
            "admissionregistration.k8s.io",
            "v1",
            "MutatingWebhookConfiguration" | "ValidatingWebhookConfiguration",
        ) => {
            let mutates = kind.starts_with("Mutating");
            for hook in each(body, "webhooks") {
                webhook(hook, mutates);
            }
        }
        ("admissionregistration.k8s.io", _, "ValidatingAdmissionPolicy") => {
            if let Some(spec) = at(body, "spec") {
                Way::Fill.field(spec, "failurePolicy", json!("Fail"));
                if let Some(matches) = at(spec, "matchConstraints") {
                    match_resources(matches);
                }
            }
        }
        ("admissionregistration.k8s.io", _, "ValidatingAdmissionPolicyBinding") => {
            if let Some(matches) = at(body, "spec").and_then(|s| at(s, "matchResources")) {
                match_resources(matches);
            }
        }
        _ => {}
    }
}

fn match_resources(matches: &mut Object) {
    Way::Fill.fields(
        matches,
        [
            ("matchPolicy", json!("Equivalent")),
            ("namespaceSelector", json!({})),
            ("objectSelector", json!({})),
        ],
    );
    for rule in each(matches, "resourceRules") {
        Way::Fill.field(rule, "scope", json!("*"));
    }
}

fn webhook(hook: &mut Object, mutates: bool) {
    Way::Fill.fields(
        hook,
        [
            ("failurePolicy", json!("Fail")),
            ("matchPolicy", json!("Equivalent")),
            ("namespaceSelector", json!({})),
            ("objectSelector", json!({})),
            ("timeoutSeconds", json!(10)),
        ],
    );
    if mutates {
        Way::Fill.field(hook, "reinvocationPolicy", json!("Never"));
    }
    for rule in each(hook, "rules") {
        Way::Fill.field(rule, "scope", json!("*"));
    }
    if let Some(service) = at(hook, "clientConfig").and_then(|c| at(c, "service")) {
        Way::Fill.field(service, "port", json!(443));
    }
}

fn network_policy(spec: &mut Object) {
    for (direction, _) in [("ingress", "from"), ("egress", "to")] {
        for rule in each(spec, direction) {
            for port in each(rule, "ports") {
                Way::Fill.field(port, "protocol", json!("TCP"));
            }
        }
    }
    let types = if spec
        .get("egress")
        .and_then(Value::as_array)
        .is_some_and(|rules| !rules.is_empty())
    {
        json!(["Ingress", "Egress"])
    } else {
        json!(["Ingress"])
    };
    if spec
        .get("policyTypes")
        .and_then(Value::as_array)
        .is_none_or(Vec::is_empty)
    {
        spec.insert("policyTypes".into(), types);
    }
}

/// `SetDefaults_Service`. What is allocated (`clusterIP`, `ipFamilies`) is not
/// a default and is not here.
fn service(spec: &mut Object) {
    Way::Fill.fields(
        spec,
        [
            ("type", json!("ClusterIP")),
            ("sessionAffinity", json!("None")),
        ],
    );
    let kind = spec["type"].as_str().unwrap_or_default().to_owned();
    if spec["sessionAffinity"] == "ClientIP"
        && let Some(client) = made(spec, "sessionAffinityConfig").and_then(|c| made(c, "clientIP"))
    {
        Way::Fill.field(client, "timeoutSeconds", json!(10_800));
    }
    if matches!(kind.as_str(), "NodePort" | "LoadBalancer") {
        Way::Fill.field(spec, "externalTrafficPolicy", json!("Cluster"));
    }
    if matches!(kind.as_str(), "ClusterIP" | "NodePort" | "LoadBalancer") {
        Way::Fill.field(spec, "internalTrafficPolicy", json!("Cluster"));
    }
    if kind == "LoadBalancer" {
        Way::Fill.field(spec, "allocateLoadBalancerNodePorts", json!(true));
    }
    for port in each(spec, "ports") {
        Way::Fill.field(port, "protocol", json!("TCP"));
        if is_unsaid(port.get("targetPort")) || port.get("targetPort") == Some(&json!(0)) {
            let same = port.get("port").cloned().unwrap_or_default();
            port.insert("targetPort".into(), same);
        }
    }
}

fn workload(kind: &str, body: &mut Object) {
    let Some(spec) = at(body, "spec") else {
        return;
    };
    let rolling = |spec: &mut Object, field: &str, budget: Value| {
        if let Some(strategy) = made(spec, field) {
            Way::Fill.field(strategy, "type", json!("RollingUpdate"));
            if strategy["type"] == "RollingUpdate"
                && let Some(rolling) = made(strategy, "rollingUpdate")
                && let Value::Object(budget) = budget
            {
                for (name, default) in budget {
                    Way::Fill.field(rolling, &name, default);
                }
            }
        }
    };
    match kind {
        "Deployment" => {
            Way::Fill.fields(
                spec,
                [
                    ("replicas", json!(1)),
                    ("revisionHistoryLimit", json!(10)),
                    ("progressDeadlineSeconds", json!(600)),
                ],
            );
            rolling(
                spec,
                "strategy",
                json!({ "maxUnavailable": "25%", "maxSurge": "25%" }),
            );
        }
        "ReplicaSet" => Way::Fill.field(spec, "replicas", json!(1)),
        "DaemonSet" => {
            Way::Fill.field(spec, "revisionHistoryLimit", json!(10));
            rolling(
                spec,
                "updateStrategy",
                json!({ "maxUnavailable": 1, "maxSurge": 0 }),
            );
        }
        "StatefulSet" => {
            Way::Fill.fields(
                spec,
                [
                    ("replicas", json!(1)),
                    ("revisionHistoryLimit", json!(10)),
                    ("podManagementPolicy", json!("OrderedReady")),
                ],
            );
            rolling(spec, "updateStrategy", json!({ "partition": 0 }));
            if let Some(kept) = made(spec, "persistentVolumeClaimRetentionPolicy") {
                Way::Fill.fields(
                    kept,
                    [
                        ("whenDeleted", json!("Retain")),
                        ("whenScaled", json!("Retain")),
                    ],
                );
            }
            for claim in each(spec, "volumeClaimTemplates") {
                if let Some(claim) = at(claim, "spec") {
                    Way::Fill.field(claim, "volumeMode", json!("Filesystem"));
                }
            }
        }
        _ => return,
    }
    template_of(spec);
}

fn replication_controller(body: &mut Object) {
    let labels = body
        .get("spec")
        .and_then(|s| s.pointer("/template/metadata/labels"))
        .filter(|l| l.as_object().is_some_and(|l| !l.is_empty()))
        .cloned();
    if let Some(labels) = labels {
        if let Some(spec) = at(body, "spec")
            && spec
                .get("selector")
                .and_then(Value::as_object)
                .is_none_or(Map::is_empty)
        {
            spec.insert("selector".into(), labels.clone());
        }
        if let Some(meta) = made(body, "metadata")
            && meta
                .get("labels")
                .and_then(Value::as_object)
                .is_none_or(Map::is_empty)
        {
            meta.insert("labels".into(), labels);
        }
    }
    if let Some(spec) = at(body, "spec") {
        Way::Fill.field(spec, "replicas", json!(1));
        template_of(spec);
    }
}

fn job(spec: &mut Object) {
    if is_unsaid(spec.get("completions")) && is_unsaid(spec.get("parallelism")) {
        spec.insert("completions".into(), json!(1));
    }
    let fails_by_policy = !is_unsaid(spec.get("podFailurePolicy"));
    let limit = if is_unsaid(spec.get("backoffLimitPerIndex")) {
        6
    } else {
        i32::MAX
    };
    Way::Fill.fields(
        spec,
        [
            ("parallelism", json!(1)),
            ("backoffLimit", json!(limit)),
            ("completionMode", json!("NonIndexed")),
            ("suspend", json!(false)),
            ("manualSelector", json!(false)),
            (
                "podReplacementPolicy",
                json!(if fails_by_policy {
                    "Failed"
                } else {
                    "TerminatingOrFailed"
                }),
            ),
        ],
    );
    for rule in at(spec, "podFailurePolicy")
        .into_iter()
        .flat_map(|policy| each(policy, "rules"))
    {
        for condition in each(rule, "onPodConditions") {
            Way::Fill.field(condition, "status", json!("True"));
        }
    }
    template_of(spec);
}

fn template_of(owner: &mut Object) {
    if let Some(spec) = at(owner, "template").and_then(|t| at(t, "spec")) {
        pod_spec(Way::Fill, spec);
    }
}

/// A pod by itself: its template's defaults, and what only a pod has.
fn pod(spec: &mut Object) {
    pod_spec(Way::Fill, spec);
    Way::Fill.field(spec, "enableServiceLinks", json!(true));
    for list in ["containers", "initContainers"] {
        for container in spec
            .get_mut(list)
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            crate::pod_resources::name_requests(container);
        }
    }
}

/// A template with every default that it states taken away: two templates mean
/// the same exactly when this makes them the same.
#[must_use]
pub fn said(template: &Value) -> Value {
    let mut template = template.clone();
    if let Some(spec) = template.get_mut("spec").and_then(Value::as_object_mut) {
        pod_spec(Way::Strip, spec);
    }
    template
}

fn pod_spec(way: Way, spec: &mut Object) {
    way.fields(
        spec,
        [
            ("restartPolicy", json!("Always")),
            ("dnsPolicy", json!("ClusterFirst")),
            ("schedulerName", json!("default-scheduler")),
            ("terminationGracePeriodSeconds", json!(30)),
            ("securityContext", json!({})),
        ],
    );
    let on_the_host = spec.get("hostNetwork") == Some(&Value::Bool(true));
    for list in ["containers", "initContainers", "ephemeralContainers"] {
        for one in each(spec, list) {
            container(way, one, on_the_host);
        }
    }
    for volume in each(spec, "volumes") {
        volume_source(way, volume);
    }
}

fn container(way: Way, container: &mut Object, on_the_host: bool) {
    let pulls = if pulls_always(
        container
            .get("image")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    ) {
        "Always"
    } else {
        "IfNotPresent"
    };
    way.fields(
        container,
        [
            ("terminationMessagePath", json!("/dev/termination-log")),
            ("terminationMessagePolicy", json!("File")),
            ("imagePullPolicy", json!(pulls)),
        ],
    );
    for port in each(container, "ports") {
        way.field(port, "protocol", json!("TCP"));
        if on_the_host && let Some(same) = port.get("containerPort").cloned() {
            way.field(port, "hostPort", same);
        }
    }
    for name in ["livenessProbe", "readinessProbe", "startupProbe"] {
        if let Some(probe) = at(container, name) {
            way.fields(
                probe,
                [
                    ("timeoutSeconds", json!(1)),
                    ("periodSeconds", json!(10)),
                    ("successThreshold", json!(1)),
                    ("failureThreshold", json!(3)),
                ],
            );
            http_get(way, probe);
        }
    }
    if let Some(lifecycle) = at(container, "lifecycle") {
        for hook in ["postStart", "preStop"] {
            if let Some(hook) = at(lifecycle, hook) {
                http_get(way, hook);
            }
        }
    }
    for env in each(container, "env") {
        if let Some(from) = at(env, "valueFrom") {
            field_from(way, from);
        }
    }
}

fn http_get(way: Way, handler: &mut Object) {
    if let Some(get) = at(handler, "httpGet") {
        way.fields(get, [("path", json!("/")), ("scheme", json!("HTTP"))]);
    }
}

fn field_from(way: Way, from: &mut Object) {
    if let Some(field) = at(from, "fieldRef") {
        way.field(field, "apiVersion", json!("v1"));
    }
    if let Some(resource) = at(from, "resourceFieldRef") {
        way.field(resource, "divisor", json!("0"));
    }
}

fn volume_source(way: Way, volume: &mut Object) {
    for name in ["secret", "configMap", "downwardAPI", "projected"] {
        if let Some(source) = at(volume, name) {
            way.field(source, "defaultMode", json!(0o644));
        }
    }
    if let Some(downward) = at(volume, "downwardAPI") {
        for item in each(downward, "items") {
            field_from(way, item);
        }
    }
    if let Some(projected) = at(volume, "projected") {
        for source in each(projected, "sources") {
            if let Some(token) = at(source, "serviceAccountToken") {
                way.field(token, "expirationSeconds", json!(3600));
            }
            if let Some(downward) = at(source, "downwardAPI") {
                for item in each(downward, "items") {
                    field_from(way, item);
                }
            }
        }
    }
    if let Some(path) = at(volume, "hostPath") {
        let unsaid = path.get("type").is_none_or(Value::is_null);
        match way {
            Way::Fill if unsaid => {
                path.insert("type".into(), json!(""));
            }
            Way::Strip if path.get("type") == Some(&json!("")) => {
                path.remove("type");
            }
            Way::Fill | Way::Strip => {}
        }
    }
    if let Some(claim) = at(volume, "ephemeral")
        .and_then(|e| at(e, "volumeClaimTemplate"))
        .and_then(|t| at(t, "spec"))
    {
        way.field(claim, "volumeMode", json!("Filesystem"));
    }
}

/// Whether an image with this name may change under it: its tag is `latest`,
/// or it has none. The tag is what follows the last `:`, unless that is the
/// port of a registry; one named by digest never changes.
#[must_use]
pub fn pulls_always(image: &str) -> bool {
    if image.contains('@') {
        return false;
    }
    match image.rsplit_once(':') {
        Some((_, tag)) if !tag.contains('/') => tag == "latest",
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stated() -> Value {
        json!({ "metadata": { "labels": { "app": "a" } }, "spec": {
            "containers": [{ "name": "a", "image": "a:1",
                "ports": [{ "containerPort": 80 }],
                "env": [{ "name": "N", "valueFrom": { "fieldRef": { "fieldPath": "metadata.name" } } }],
                "readinessProbe": { "httpGet": { "port": 80 } } }],
            "volumes": [{ "name": "c", "configMap": { "name": "c" } },
                { "name": "h", "hostPath": { "path": "/x" } }],
        } })
    }

    #[test]
    fn a_template_that_states_a_default_means_what_one_that_does_not_means() {
        let bare = stated();
        let mut owner = json!({ "spec": { "template": bare } });
        apply("apps", "v1", "Deployment", &mut owner);
        let filled = &owner["spec"]["template"];
        assert_eq!(filled["spec"]["restartPolicy"], "Always");
        assert_eq!(
            filled["spec"]["volumes"][0]["configMap"]["defaultMode"],
            420
        );
        assert_eq!(
            filled["spec"]["containers"][0]["readinessProbe"]["httpGet"]["path"],
            "/"
        );
        assert_ne!(filled, &bare);
        assert_eq!(said(filled), said(&bare));
        assert_eq!(said(&bare), bare, "what states no default is left as it is");

        let mut other = filled.clone();
        other["spec"]["restartPolicy"] = json!("Never");
        assert_ne!(said(&other), said(&bare));
    }

    #[test]
    fn a_workload_says_how_many_and_how_it_changes() {
        let filled = |kind: &str, spec: Value| {
            let mut body = json!({ "spec": spec });
            let group = if matches!(kind, "Job" | "CronJob") {
                "batch"
            } else {
                "apps"
            };
            apply(group, "v1", kind, &mut body);
            body["spec"].clone()
        };
        let deployment = filled("Deployment", json!({}));
        assert_eq!(deployment["replicas"], 1);
        assert_eq!(deployment["strategy"]["rollingUpdate"]["maxSurge"], "25%");
        let recreate = filled("Deployment", json!({ "strategy": { "type": "Recreate" } }));
        assert_eq!(recreate["strategy"], json!({ "type": "Recreate" }));
        assert_eq!(
            filled("Deployment", json!({ "replicas": 0 }))["replicas"],
            0
        );
        assert_eq!(
            filled("StatefulSet", json!({}))["podManagementPolicy"],
            "OrderedReady"
        );
        let job = filled("Job", json!({}));
        assert_eq!(
            (&job["completions"], &job["parallelism"]),
            (&json!(1), &json!(1))
        );
        let queue = filled("Job", json!({ "parallelism": 2 }));
        assert!(queue.get("completions").is_none());
        assert_eq!(filled("CronJob", json!({}))["concurrencyPolicy"], "Allow");
    }

    #[test]
    fn a_service_says_where_each_port_leads() {
        let mut service = json!({ "spec": { "type": "NodePort",
            "ports": [{ "port": 80 }, { "port": 81, "targetPort": "web" }] } });
        apply("", "v1", "Service", &mut service);
        let spec = &service["spec"];
        assert_eq!(spec["ports"][0]["targetPort"], 80);
        assert_eq!(spec["ports"][1]["targetPort"], "web");
        assert_eq!(spec["externalTrafficPolicy"], "Cluster");
        assert_eq!(spec["internalTrafficPolicy"], "Cluster");
    }

    #[test]
    fn a_replication_controller_takes_its_labels_from_its_template() {
        let mut rc = json!({ "metadata": { "name": "r" },
            "spec": { "template": { "metadata": { "labels": { "a": "b" } }, "spec": {} } } });
        apply("", "v1", "ReplicationController", &mut rc);
        assert_eq!(rc["spec"]["selector"], json!({ "a": "b" }));
        assert_eq!(rc["metadata"]["labels"], json!({ "a": "b" }));
    }
}
