//! Pod security: a namespace names the level its pods keep.
//!
//! `pod-security.kubernetes.io/enforce` refuses a pod that asks for more than
//! `baseline` or `restricted` allow, `warn` tells whoever wrote it, by the
//! level of `enforce` where it is not named, and `audit` keeps it in the
//! record of the API. What makes pods is told, and never
//! refused: its pods are. The checks are those of Kubernetes 1.34; a version
//! a namespace names is read as the latest.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use engenho_store::StoreMesh;
use engenho_store::resource::ResourceKey;
use serde_json::Value;

use crate::admission::{
    AdmissionAction, AdmissionDecision, AdmissionError, AdmissionRequest, AdmissionWebhook, Half,
    Refusal,
};
use crate::admission_webhook::Asks;
use crate::label_selector::labels_of;
use crate::resource_quota::forbidden;
use crate::warned;

const LABEL: &str = "pod-security.kubernetes.io/";

/// How much a pod may ask for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    /// Everything.
    Privileged,
    /// Nothing that is known to lead out of the pod.
    Baseline,
    /// What a hardened pod needs.
    Restricted,
}

impl Level {
    /// A level nobody knows is the strictest, as upstream reads it.
    fn read(name: &str) -> Self {
        match name {
            "privileged" => Self::Privileged,
            "baseline" => Self::Baseline,
            _ => Self::Restricted,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Privileged => "privileged",
            Self::Baseline => "baseline",
            Self::Restricted => "restricted",
        }
    }
}

const ADDED: [&str; 13] = [
    "AUDIT_WRITE",
    "CHOWN",
    "DAC_OVERRIDE",
    "FOWNER",
    "FSETID",
    "KILL",
    "MKNOD",
    "NET_BIND_SERVICE",
    "SETFCAP",
    "SETGID",
    "SETPCAP",
    "SETUID",
    "SYS_CHROOT",
];
const SELINUX: [&str; 5] = [
    "",
    "container_t",
    "container_init_t",
    "container_kvm_t",
    "container_engine_t",
];
const SYSCTLS: [&str; 10] = [
    "kernel.shm_rmid_forced",
    "net.ipv4.ip_local_port_range",
    "net.ipv4.ip_unprivileged_port_start",
    "net.ipv4.tcp_syncookies",
    "net.ipv4.ping_group_range",
    "net.ipv4.ip_local_reserved_ports",
    "net.ipv4.tcp_keepalive_time",
    "net.ipv4.tcp_fin_timeout",
    "net.ipv4.tcp_keepalive_intvl",
    "net.ipv4.tcp_keepalive_probes",
];
const VOLUMES: [&str; 8] = [
    "configMap",
    "csi",
    "downwardAPI",
    "emptyDir",
    "ephemeral",
    "persistentVolumeClaim",
    "projected",
    "secret",
];
const HANDLERS: [&str; 5] = [
    "/livenessProbe",
    "/readinessProbe",
    "/startupProbe",
    "/lifecycle/postStart",
    "/lifecycle/preStop",
];
const APPARMOR: &str = "container.apparmor.security.beta.kubernetes.io/";

fn rows<'a>(of: &'a Value, field: &str) -> impl Iterator<Item = &'a Value> {
    of.get(field)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

fn text<'a>(of: &'a Value, at: &str) -> &'a str {
    of.pointer(at).and_then(Value::as_str).unwrap_or_default()
}

fn is(of: &Value, at: &str, want: bool) -> bool {
    of.pointer(at).and_then(Value::as_bool) == Some(want)
}

fn containers(spec: &Value) -> impl Iterator<Item = &Value> {
    ["initContainers", "containers", "ephemeralContainers"]
        .into_iter()
        .flat_map(|list| rows(spec, list))
}

fn quoted<'a>(names: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let all: BTreeSet<&str> = names.into_iter().collect();
    all.into_iter().map(|n| ["\"", n, "\""].concat()).collect()
}

fn named(kind: &str, names: &[String]) -> String {
    let s = if names.len() == 1 { " " } else { "s " };
    [kind, s, &names.join(", ")].concat()
}

/// What the containers `wrong` picks break: `what (container "a" must say)`.
fn of_containers(
    spec: &Value,
    what: &str,
    must: &str,
    wrong: impl Fn(&Value) -> bool,
) -> Option<String> {
    let names = quoted(
        containers(spec)
            .filter(|c| wrong(c))
            .map(|c| text(c, "/name")),
    );
    (!names.is_empty()).then(|| [what, " (", &named("container", &names), " ", must, ")"].concat())
}

/// `field` of the pod's security context and of each container's.
fn contexts<'a>(spec: &'a Value, field: &str) -> Vec<&'a Value> {
    let at = ["/securityContext", field].concat();
    std::iter::once(spec)
        .chain(containers(spec))
        .filter_map(|of| of.pointer(&at))
        .collect()
}

fn baseline(metadata: &Value, spec: &Value) -> Vec<Option<String>> {
    let shares: Vec<String> = ["hostNetwork", "hostPID", "hostIPC"]
        .into_iter()
        .filter(|field| spec.get(*field) == Some(&Value::Bool(true)))
        .map(|field| [field, "=true"].concat())
        .collect();
    let own: Vec<&str> = containers(spec)
        .flat_map(|c| {
            rows(
                c.pointer("/securityContext/capabilities")
                    .unwrap_or(&Value::Null),
                "add",
            )
        })
        .filter_map(Value::as_str)
        .filter(|cap| !ADDED.contains(cap))
        .collect();
    let paths = quoted(
        rows(spec, "volumes")
            .filter(|v| v.get("hostPath").is_some_and(|p| !p.is_null()))
            .map(|v| text(v, "/name")),
    );
    let ports: BTreeSet<u64> = containers(spec)
        .flat_map(|c| rows(c, "ports"))
        .filter_map(|p| p.get("hostPort")?.as_u64())
        .filter(|port| *port != 0)
        .collect();
    let selinux = contexts(spec, "/seLinuxOptions").into_iter().any(|o| {
        !SELINUX.contains(&text(o, "/type"))
            || !text(o, "/user").is_empty()
            || !text(o, "/role").is_empty()
    });
    let noted = metadata.get("annotations").and_then(Value::as_object);
    let unarmored = contexts(spec, "/appArmorProfile")
        .into_iter()
        .any(|p| text(p, "/type") == "Unconfined")
        || noted.into_iter().flatten().any(|(name, value)| {
            let value = value.as_str().unwrap_or_default();
            name.starts_with(APPARMOR)
                && !value.is_empty()
                && value != "runtime/default"
                && !value.starts_with("localhost/")
        });
    let sysctls = quoted(
        rows(
            spec.get("securityContext").unwrap_or(&Value::Null),
            "sysctls",
        )
        .map(|s| text(s, "/name"))
        .filter(|name| !SYSCTLS.contains(name)),
    );
    let some = |what: &str, which: Vec<String>| {
        (!which.is_empty()).then(|| [what, " (", &which.join(", "), ")"].concat())
    };
    vec![
        some("host namespaces", shares),
        of_containers(spec, "privileged", "must not set securityContext.privileged=true", |c| {
            is(c, "/securityContext/privileged", true)
        }),
        some("non-default capabilities", quoted(own)),
        (!paths.is_empty())
            .then(|| ["hostPath volumes (", &named("volume", &paths), ")"].concat()),
        some("hostPort", ports.iter().map(ToString::to_string).collect()),
        contexts(spec, "/windowsOptions")
            .into_iter()
            .any(|w| is(w, "/hostProcess", true))
            .then(|| "hostProcess (pod or container must not set securityContext.windowsOptions.hostProcess=true)".into()),
        unarmored.then(|| "forbidden AppArmor profile".into()),
        selinux.then(|| "seLinuxOptions (it sets forbidden securityContext.seLinuxOptions)".into()),
        of_containers(spec, "procMount", "must not set securityContext.procMount", |c| {
            !matches!(text(c, "/securityContext/procMount"), "" | "Default")
        }),
        contexts(spec, "/seccompProfile")
            .into_iter()
            .any(|p| text(p, "/type") == "Unconfined")
            .then(|| "seccompProfile (it must not set securityContext.seccompProfile.type to \"Unconfined\")".into()),
        some("forbidden sysctls", sysctls),
        of_containers(spec, "probe or lifecycle host", "must not set the host of a probe or a lifecycle handler", |c| {
            HANDLERS.iter().any(|at| {
                ["/httpGet/host", "/tcpSocket/host"]
                    .iter()
                    .any(|host| !text(c, &[at, *host].concat()).is_empty())
            })
        }),
    ]
}

fn restricted(spec: &Value) -> Vec<Option<String>> {
    let windows = text(spec, "/os/name") == "windows";
    let kinds: Vec<(String, String)> = rows(spec, "volumes")
        .filter_map(|v| {
            let kind = v
                .as_object()?
                .iter()
                .find(|(field, of)| *field != "name" && !of.is_null())?
                .0;
            (!VOLUMES.contains(&kind.as_str()))
                .then(|| (text(v, "/name").to_string(), kind.clone()))
        })
        .collect();
    let volumes = quoted(kinds.iter().map(|k| k.0.as_str()));
    let types = quoted(kinds.iter().map(|k| k.1.as_str()));
    let of_pod = spec.pointer("/securityContext/runAsNonRoot");
    let profiled = |of: &Value| {
        matches!(
            text(of, "/securityContext/seccompProfile/type"),
            "RuntimeDefault" | "Localhost"
        )
    };
    let has_profile = |of: &Value| {
        of.pointer("/securityContext/seccompProfile")
            .is_some_and(|p| !p.is_null())
    };
    let pod_profiled = profiled(spec);
    let root = std::iter::once(spec).chain(containers(spec)).any(|of| {
        of.pointer("/securityContext/runAsUser")
            .and_then(Value::as_i64)
            == Some(0)
    });
    let linux = |found: Option<String>| found.filter(|_| !windows);
    vec![
        (!volumes.is_empty()).then(|| {
            let uses = [
                "uses restricted volume type",
                if types.len() == 1 { " " } else { "s " },
            ];
            [
                "restricted volume types (",
                &named("volume", &volumes),
                " ",
                &uses.concat(),
                &types.join(", "),
                ")",
            ]
            .concat()
        }),
        linux(of_containers(
            spec,
            "allowPrivilegeEscalation != false",
            "must set securityContext.allowPrivilegeEscalation=false",
            |c| !is(c, "/securityContext/allowPrivilegeEscalation", false),
        )),
        linux(of_containers(
            spec,
            "unrestricted capabilities",
            "must set securityContext.capabilities.drop=[\"ALL\"] and add no more than \"NET_BIND_SERVICE\"",
            |c| {
                let of = c
                    .pointer("/securityContext/capabilities")
                    .unwrap_or(&Value::Null);
                !rows(of, "drop").any(|cap| cap == "ALL")
                    || rows(of, "add").any(|cap| cap != "NET_BIND_SERVICE")
            },
        )),
        of_containers(
            spec,
            "runAsNonRoot != true",
            "or its pod must set securityContext.runAsNonRoot=true",
            |c| {
                let own = c
                    .pointer("/securityContext/runAsNonRoot")
                    .filter(|v| !v.is_null());
                own.or(of_pod) != Some(&Value::Bool(true))
            },
        ),
        root.then(|| "runAsUser=0 (pod and containers must not set runAsUser=0)".into()),
        linux(of_containers(
            spec,
            "seccompProfile",
            "or its pod must set securityContext.seccompProfile.type to \"RuntimeDefault\" or \"Localhost\"",
            |c| {
                if has_profile(c) {
                    !profiled(c)
                } else {
                    !pod_profiled
                }
            },
        )),
    ]
}

/// What of a pod `level` does not allow.
#[must_use]
pub fn broken(level: Level, metadata: &Value, spec: &Value) -> Vec<String> {
    let mut all = Vec::new();
    if level >= Level::Baseline {
        all.extend(baseline(metadata, spec));
    }
    if level >= Level::Restricted {
        all.extend(restricted(spec));
    }
    all.into_iter().flatten().collect()
}

/// The pod an object is or makes: its metadata and spec.
fn pod_of<'a>(key: &ResourceKey, object: &'a Value) -> Option<(&'a Value, &'a Value)> {
    let at = match (key.group.as_str(), key.kind.as_str()) {
        ("", "Pod") => "",
        ("", "PodTemplate") => "/template",
        (
            "" | "apps" | "batch",
            "ReplicationController"
            | "Deployment"
            | "ReplicaSet"
            | "StatefulSet"
            | "DaemonSet"
            | "Job",
        ) => "/spec/template",
        ("batch", "CronJob") => "/spec/jobTemplate/spec/template",
        _ => return None,
    };
    let pod = object.pointer(at)?;
    Some((
        pod.get("metadata").unwrap_or(&Value::Null),
        pod.get("spec")?,
    ))
}

/// Holds the pods of a namespace to the level it names.
pub struct PodSecurityPlugin {
    store: Arc<StoreMesh>,
    asks: Asks,
    logged: Mutex<BTreeSet<String>>,
}

impl PodSecurityPlugin {
    #[allow(missing_docs)]
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, asks: Asks) -> Self {
        Self {
            store,
            asks,
            logged: Mutex::default(),
        }
    }
}

#[async_trait]
impl AdmissionWebhook for PodSecurityPlugin {
    fn name(&self) -> &'static str {
        "pod-security"
    }

    fn half(&self) -> Half {
        Half::Judge
    }

    fn judges_parts(&self) -> bool {
        true
    }

    async fn review(
        &self,
        request: &AdmissionRequest,
    ) -> Result<AdmissionDecision, AdmissionError> {
        let part = request.under.as_ref().map(|u| u.subresource);
        let writes = matches!(
            request.action,
            AdmissionAction::Put | AdmissionAction::Patch
        ) && matches!(part, None | Some("ephemeralcontainers"));
        let (true, Some(object), Some(namespace)) = (
            writes && self.asks != Asks::Off,
            &request.value,
            &request.key.namespace,
        ) else {
            return Ok(AdmissionDecision::Allow);
        };
        let Some((metadata, spec)) = pod_of(&request.key, object) else {
            return Ok(AdmissionDecision::Allow);
        };
        let before = request
            .current
            .as_ref()
            .and_then(|c| pod_of(&request.key, c));
        if before.is_some_and(|(_, was)| was == spec) {
            return Ok(AdmissionDecision::Allow);
        }
        let at = ResourceKey::cluster_scoped("", "v1", "Namespace", namespace.as_str());
        let labels = self.store.get(&at).await.map(|n| labels_of(&n));
        let labels = labels.unwrap_or_default();
        let wants = |mode: &str| {
            let named = |mode: &str| labels.get(&[LABEL, mode].concat());
            let mode = match (named(mode), mode) {
                (None, "warn") => "enforce",
                _ => mode,
            };
            let level = Level::read(named(mode)?);
            let why = broken(level, metadata, spec);
            let version = named(&[mode, "-version"].concat());
            let named = [
                "PodSecurity \"",
                level.name(),
                ":",
                version.map_or("latest", String::as_str),
                "\": ",
                &why.join(", "),
            ];
            (!why.is_empty()).then(|| named.concat())
        };
        if self.asks == Asks::Enforce {
            if let Some(why) = wants("audit") {
                warned::note(
                    [LABEL, "audit-violations"].concat(),
                    ["would violate ", &why].concat(),
                );
            }
        }
        let refused = wants("enforce");
        if refused.is_none() || request.key.kind != "Pod" {
            if let (Asks::Enforce, Some(why)) = (self.asks, wants("warn")) {
                warned::warn(["would violate ", &why].concat());
            }
            return Ok(AdmissionDecision::Allow);
        }
        let why = ["violates ", &refused.unwrap_or_default()].concat();
        if self.asks == Asks::Audit {
            let once = [namespace, " ", &why].concat();
            let first = self
                .logged
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(once);
            if first {
                tracing::warn!(pod = %request.key.label(), would = %why, "under runtime.pod_security: enforce");
            }
            return Ok(AdmissionDecision::Allow);
        }
        Ok(AdmissionDecision::Refused(
            Refusal::Forbidden,
            forbidden(&request.key, &why),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn hardened() -> Value {
        json!({
            "securityContext": { "runAsNonRoot": true, "seccompProfile": { "type": "RuntimeDefault" } },
            "volumes": [{ "name": "a", "emptyDir": {} }, { "name": "b", "secret": {} }],
            "containers": [{ "name": "c", "securityContext": {
                "allowPrivilegeEscalation": false, "capabilities": { "drop": ["ALL"] } } }]
        })
    }

    fn with(at: &str, value: Value) -> Value {
        let mut spec = hardened();
        let (parent, field) = at.rsplit_once('/').unwrap();
        let parent = spec.pointer_mut(parent).unwrap();
        match parent {
            Value::Array(rows) => rows.push(value),
            _ => parent[field] = value,
        }
        spec
    }

    #[test]
    fn a_hardened_pod_passes_and_a_plain_one_is_told_what_it_lacks() {
        assert!(broken(Level::Restricted, &Value::Null, &hardened()).is_empty());
        let plain = json!({ "containers": [{ "name": "c" }] });
        assert!(broken(Level::Baseline, &Value::Null, &plain).is_empty());
        let why = broken(Level::Restricted, &Value::Null, &plain);
        assert_eq!(why.len(), 4, "{why:?}");
        assert_eq!(
            why[0],
            "allowPrivilegeEscalation != false (container \"c\" must set \
             securityContext.allowPrivilegeEscalation=false)"
        );
    }

    #[test]
    fn each_thing_a_level_forbids_is_named_alone() {
        let own = "/containers/0/securityContext";
        let at = |field: &str| [own, field].concat();
        for (level, path, value, want) in [
            (
                Level::Baseline,
                "/hostNetwork".to_string(),
                json!(true),
                "host namespaces (hostNetwork=true)",
            ),
            (
                Level::Baseline,
                "/hostPID".into(),
                json!(true),
                "host namespaces (hostPID=true)",
            ),
            (
                Level::Baseline,
                at("/privileged"),
                json!(true),
                "privileged (container \"c\"",
            ),
            (
                Level::Baseline,
                at("/capabilities/add"),
                json!(["SYS_ADMIN"]),
                "non-default capabilities (\"SYS_ADMIN\")",
            ),
            (
                Level::Baseline,
                "/volumes/-".into(),
                json!({ "name": "h", "hostPath": { "path": "/" } }),
                "hostPath volumes (volume \"h\")",
            ),
            (
                Level::Baseline,
                "/containers/0/ports".into(),
                json!([{ "hostPort": 80 }]),
                "hostPort (80)",
            ),
            (
                Level::Baseline,
                "/securityContext/seccompProfile".into(),
                json!({ "type": "Unconfined" }),
                "seccompProfile",
            ),
            (
                Level::Baseline,
                at("/procMount"),
                json!("Unmasked"),
                "procMount",
            ),
            (
                Level::Baseline,
                "/securityContext/sysctls".into(),
                json!([{ "name": "kernel.msgmax" }]),
                "forbidden sysctls (\"kernel.msgmax\")",
            ),
            (
                Level::Baseline,
                "/securityContext/seLinuxOptions".into(),
                json!({ "user": "x" }),
                "seLinuxOptions",
            ),
            (
                Level::Baseline,
                "/securityContext/appArmorProfile".into(),
                json!({ "type": "Unconfined" }),
                "forbidden AppArmor profile",
            ),
            (
                Level::Baseline,
                "/securityContext/windowsOptions".into(),
                json!({ "hostProcess": true }),
                "hostProcess",
            ),
            (
                Level::Baseline,
                "/containers/0/livenessProbe".into(),
                json!({ "httpGet": { "host": "10.0.0.1" } }),
                "probe or lifecycle host",
            ),
            (
                Level::Restricted,
                "/volumes/-".into(),
                json!({ "name": "n", "nfs": {} }),
                "restricted volume types (volume \"n\" uses restricted volume type \"nfs\")",
            ),
            (
                Level::Restricted,
                at("/capabilities/add"),
                json!(["CHOWN"]),
                "unrestricted capabilities",
            ),
            (
                Level::Restricted,
                at("/runAsNonRoot"),
                json!(false),
                "runAsNonRoot != true",
            ),
            (Level::Restricted, at("/runAsUser"), json!(0), "runAsUser=0"),
            (
                Level::Restricted,
                "/ephemeralContainers".into(),
                json!([{ "name": "d", "securityContext": { "allowPrivilegeEscalation": false } }]),
                "unrestricted capabilities (container \"d\"",
            ),
        ] {
            let why = broken(level, &Value::Null, &with(&path, value));
            assert_eq!(why.len(), 1, "{path}: {why:?}");
            assert!(why[0].starts_with(want), "{path}: {why:?}");
        }
    }

    #[test]
    fn a_level_nobody_knows_is_the_strictest() {
        assert_eq!(Level::read("strict"), Level::Restricted);
        assert_eq!(Level::read("privileged"), Level::Privileged);
    }
}
