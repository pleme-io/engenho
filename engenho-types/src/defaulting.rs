//! POD-SPEC DEFAULTING — upstream's `SetDefaults_PodSpec` and
//! `SetDefaults_Container`, as a pure function every plane shares.
//!
//! ★ WHY THIS LIVES IN `engenho-types` AND NOT INSIDE ONE PLANE. Two planes
//! that never talk to each other have to agree about what an omitted field
//! means:
//!
//! * the apiserver's write path defaults an object on CREATE, so what is
//!   STORED carries `restartPolicy: Always` whether or not the client sent
//!   it;
//! * a controller comparing two pod templates — a Deployment's against the
//!   one a stored `ReplicaSet` already runs — has to decide whether the two
//!   MEAN the same thing, and a template stored before defaulting reached
//!   its kind is never re-defaulted in place.
//!
//! Let those two disagree by one field and the second plane reads "the
//! template changed" for every workload at once: a new `ReplicaSet` per
//! Deployment, every running one scaled to zero — a cluster-wide rollout of
//! identical pods, with nothing failing and nothing logged. That is the
//! reason these rules are one pure function over `serde_json` instead of a
//! private helper on each side.
//!
//! ★ DEFAULTING NEVER OVERWRITES. Every rule here fills an ABSENT field. A
//! field the client set — including one engenho considers wrong — travels
//! through untouched, and rejecting it is validation's job. A defaulter
//! that overwrites is indistinguishable from a mutating admission
//! controller nobody asked for; inside a template matcher it would erase a
//! real edit and swallow the rollout that edit was asking for.
//!
//! ★ THE VALUES ARE UPSTREAM'S, NOT OURS. A "sensible" value that disagrees
//! with Kubernetes is worse than no default at all: it diverges only for
//! the clients that omit the field, which is precisely the population that
//! cannot notice.
//!
//! ★ TIER, STATED PLAINLY. This module is the canonical home, and the
//! matcher in `engenho-controllers` reads it. `engenho-apiserver`'s
//! `defaulting` module still carries its own copy of these rules and has
//! NOT yet been pointed here, so "there is no second copy to drift" is the
//! destination rather than today's state, and nothing gates the drift: until
//! that delegation lands, an edit here is an edit there too.

use serde_json::{Map, Value};

/// Default the `PodSpec` embedded in `template`, a `PodTemplateSpec` — the
/// `spec.template` of a Deployment, a `ReplicaSet`, a Job or a `DaemonSet`.
///
/// A template whose `spec` is absent, `null` or not an object is left
/// byte-identical: there is no `PodSpec` there to default, and inventing one
/// would make an empty template unequal to itself.
///
/// This is the level at which BOTH planes must default — the apiserver's
/// `apps/v1` arm and the controllers' template matcher — so they share the
/// entry point and not merely the rules.
pub fn default_pod_template_spec(template: &mut Value) {
    if let Some(spec) = template.get_mut("spec").and_then(Value::as_object_mut) {
        default_pod_spec(spec);
    }
}

/// The `PodSpec` defaults upstream applies in `SetDefaults_PodSpec` plus the
/// per-container ones from `SetDefaults_Container`. Values are upstream's,
/// not ours — a "sensible" value that disagrees with upstream is worse than
/// no default, because it silently diverges only for clients that omit the
/// field.
pub fn default_pod_spec(spec: &mut Map<String, Value>) {
    fill_str(spec, "restartPolicy", "Always");
    fill_str(spec, "dnsPolicy", "ClusterFirst");
    fill_str(spec, "schedulerName", "default-scheduler");
    spec.entry("terminationGracePeriodSeconds")
        .or_insert_with(|| Value::from(30));
    // An absent securityContext is an EMPTY OBJECT upstream, not null — a
    // client doing `spec.securityContext.runAsUser` gets undefined rather
    // than a type error.
    spec.entry("securityContext")
        .or_insert_with(|| Value::Object(Map::new()));

    for field in ["containers", "initContainers"] {
        if let Some(list) = spec.get_mut(field).and_then(Value::as_array_mut) {
            for c in list.iter_mut().filter_map(Value::as_object_mut) {
                default_container(c);
            }
        }
    }
}

/// `SetDefaults_Container`, for one container of a `PodSpec`.
pub fn default_container(c: &mut Map<String, Value>) {
    fill_str(c, "terminationMessagePath", "/dev/termination-log");
    fill_str(c, "terminationMessagePolicy", "File");

    // imagePullPolicy is the one default that READS another field: upstream
    // is `Always` for a `:latest` (or untagged, which resolves to latest)
    // image and `IfNotPresent` otherwise. Getting this wrong is invisible
    // until a pod silently runs a stale image.
    if !c.contains_key("imagePullPolicy") {
        let image = c.get("image").and_then(Value::as_str).unwrap_or_default();
        let policy = if pulls_always(image) {
            "Always"
        } else {
            "IfNotPresent"
        };
        c.insert("imagePullPolicy".into(), Value::from(policy));
    }

    if let Some(ports) = c.get_mut("ports").and_then(Value::as_array_mut) {
        for p in ports.iter_mut().filter_map(Value::as_object_mut) {
            fill_str(p, "protocol", "TCP");
        }
    }
}

/// `:latest` or no tag at all ⇒ `Always`.
///
/// The tag is the segment after the LAST `:` that contains no `/` — a
/// registry port (`localhost:5000/img`) is not a tag, and reading it as one
/// would flip the policy for every private-registry image.
#[must_use]
pub fn pulls_always(image: &str) -> bool {
    match image.rsplit_once(':') {
        Some((_, tag)) if !tag.contains('/') => tag == "latest",
        // No colon at all, or the colon belonged to a registry port and the
        // remainder has no tag: untagged ⇒ latest ⇒ Always.
        _ => true,
    }
}

/// Fill `key` with `value` when it is ABSENT, and never otherwise — the
/// one primitive every rule above is written in, so "never overwrites" is a
/// property of one function rather than a habit repeated per field.
pub fn fill_str(m: &mut Map<String, Value>, key: &str, value: &str) {
    m.entry(key.to_string())
        .or_insert_with(|| Value::from(value));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A `PodTemplateSpec` carrying `spec`, defaulted through the entry
    /// point both planes use.
    fn defaulted(spec: Value) -> Value {
        let mut t = json!({"metadata": {"labels": {"app": "web"}}});
        t["spec"] = spec;
        default_pod_template_spec(&mut t);
        t
    }

    #[test]
    fn restart_policy_defaults_to_always() {
        // The live defect, pinned: this exact spec read back with no
        // restartPolicy while the kubelet restarted it 160 times.
        let b = defaulted(json!({"containers":[{"name":"c","image":"busybox:1.36"}]}));
        assert_eq!(b["spec"]["restartPolicy"], "Always");
    }

    #[test]
    fn defaulting_never_overwrites_what_the_client_set() {
        let b = defaulted(json!({
            "restartPolicy": "Never",
            "dnsPolicy": "None",
            "schedulerName": "custom",
            "terminationGracePeriodSeconds": 5,
            "containers":[{"name":"c","image":"busybox:latest","imagePullPolicy":"Never"}]
        }));
        assert_eq!(b["spec"]["restartPolicy"], "Never");
        assert_eq!(b["spec"]["dnsPolicy"], "None");
        assert_eq!(b["spec"]["schedulerName"], "custom");
        assert_eq!(b["spec"]["terminationGracePeriodSeconds"], 5);
        // Even though `:latest` would default to Always, an explicit Never wins.
        assert_eq!(b["spec"]["containers"][0]["imagePullPolicy"], "Never");
    }

    #[test]
    fn pod_spec_defaults_match_upstream() {
        let b = defaulted(json!({"containers":[{"name":"c","image":"nginx:1.27"}]}));
        assert_eq!(b["spec"]["dnsPolicy"], "ClusterFirst");
        assert_eq!(b["spec"]["schedulerName"], "default-scheduler");
        assert_eq!(b["spec"]["terminationGracePeriodSeconds"], 30);
        assert!(
            b["spec"]["securityContext"].is_object(),
            "absent securityContext is an empty OBJECT upstream, not null"
        );
    }

    #[test]
    fn container_defaults_match_upstream() {
        let b = defaulted(json!({"containers":[{"name":"c","image":"nginx:1.27",
            "ports":[{"containerPort":80}]}]}));
        let c = &b["spec"]["containers"][0];
        assert_eq!(c["terminationMessagePath"], "/dev/termination-log");
        assert_eq!(c["terminationMessagePolicy"], "File");
        assert_eq!(c["ports"][0]["protocol"], "TCP");
    }

    #[test]
    fn init_containers_are_defaulted_too() {
        let b = defaulted(json!({
            "initContainers":[{"name":"i","image":"busybox:1.36"}],
            "containers":[{"name":"c","image":"busybox:1.36"}]
        }));
        assert_eq!(
            b["spec"]["initContainers"][0]["imagePullPolicy"],
            "IfNotPresent"
        );
        assert_eq!(
            b["spec"]["initContainers"][0]["terminationMessagePolicy"],
            "File"
        );
    }

    #[test]
    fn image_pull_policy_follows_the_tag_not_the_colon() {
        let cases = [
            ("busybox:latest", "Always"),
            ("busybox", "Always"), // untagged ⇒ latest
            ("busybox:1.36", "IfNotPresent"),
            ("docker.io/library/busybox:1.36", "IfNotPresent"),
            // The trap: a registry PORT is not a tag. Read as one, every
            // private-registry image would flip to IfNotPresent-vs-Always
            // on the wrong signal.
            ("localhost:5000/img", "Always"),
            ("localhost:5000/img:2.1", "IfNotPresent"),
            ("localhost:5000/img:latest", "Always"),
        ];
        for (image, want) in cases {
            let b = defaulted(json!({"containers":[{"name":"c","image":image}]}));
            assert_eq!(
                b["spec"]["containers"][0]["imagePullPolicy"], want,
                "image {image}"
            );
        }
    }

    #[test]
    fn a_template_with_no_pod_spec_is_left_byte_identical() {
        // Nothing to default, and inventing a PodSpec would make an empty
        // template unequal to itself under the matcher.
        for mut t in [
            json!({}),
            json!({"metadata": {"labels": {"app": "web"}}}),
            json!({"spec": null}),
            json!({"spec": "not-an-object"}),
            Value::Null,
        ] {
            let before = t.clone();
            default_pod_template_spec(&mut t);
            assert_eq!(t, before);
        }
    }

    #[test]
    fn defaulting_is_idempotent() {
        // The matcher defaults on EVERY comparison, including of a template
        // that was already defaulted when it was stored. A second pass that
        // changed anything would make a template unequal to itself.
        let once = defaulted(json!({"containers":[{"name":"c","image":"web:1"}]}));
        let mut twice = once.clone();
        default_pod_template_spec(&mut twice);
        assert_eq!(twice, once);
    }
}
