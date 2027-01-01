//! API VALIDATION — the stage upstream calls `validation.ValidateX`.
//!
//! ★ WHY THIS MODULE EXISTS. Upstream's pipeline is
//! `decode → default → VALIDATE → admit → persist`. engenho gained
//! defaulting; validation was still absent for every core kind. The only
//! validator in the workspace ran CRD structural schemas, so a **built-in**
//! object could be stored with a `restartPolicy` of `"Sometimes"`, a
//! `protocol` of `"SCTPP"`, a containerPort of `99999`, or no containers at
//! all — accepted with 201 and rejected by nothing.
//!
//! ★ THE HARM IS DOWNSTREAM AND SILENT. A validator is not politeness: it
//! is the boundary that lets every consumer BELOW it assume its input is
//! well-formed. Without one, an invalid object is stored, replicated, and
//! then handed to a controller and a kubelet that were written against the
//! declared types — so the failure surfaces far from the request that
//! caused it, as a confusing runtime error on a node rather than a 422 to
//! the client who typed it.
//!
//! ★ VALIDATION RUNS AFTER DEFAULTING, and the order is what makes the
//! enum checks below legal at all. `restartPolicy` is optional on the wire;
//! if validation ran first it would have to accept absent-or-valid, and
//! then every rule would carry an "or missing" arm that hides real typos.
//! Because defaulting has already filled it, validation can demand a legal
//! value outright.
//!
//! ★ MESSAGES NAME THE FIELD PATH, because that is what a client renders.
//! `spec.containers[0].ports[0].protocol` tells an operator where to look;
//! "invalid pod" does not, and an error nobody can act on is close to no
//! error at all.

use engenho_types::name::{NameRule, ResourceName};
use serde_json::Value;

/// One validation failure, in upstream's `Status.details.causes` shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    /// The dotted field path, e.g. `spec.containers[0].name`.
    pub field: String,
    /// What is wrong, phrased so a client can render it verbatim.
    pub message: String,
}

/// Upstream's cause rendering, `<field>: <message>` — the text a client
/// shows next to the field it names.
impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.field, self.message)
    }
}

impl Violation {
    fn new(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            message: message.into(),
        }
    }
}

/// Validate `body` for `kind`, returning every violation found.
///
/// ★ EVERY violation, not the first. A client that fixes one error and
/// resubmits only to hit the next spends a round trip per mistake; upstream
/// returns them together and so does this.
#[must_use]
pub fn validate(group: &str, version: &str, kind: &str, body: &Value) -> Vec<Violation> {
    let mut found = shape(group, version, kind, body);
    found.extend(brought(group, kind, body));
    found
}

/// What is judged apart from the rest, so that a stored object which has it
/// already can still be changed: an update answers for what it brings.
#[must_use]
pub fn brought(group: &str, kind: &str, body: &Value) -> Vec<Violation> {
    let mut found = what_leads_out(group, kind, body);
    match (group, kind) {
        ("", "Endpoints") => {
            for (s, subset) in list(body, "subsets") {
                for field in ["addresses", "notReadyAddresses"] {
                    for (i, address) in list(subset, field) {
                        let at = format!("subsets[{s}].{field}[{i}].ip");
                        found.extend(no_endpoint(at, &address["ip"], None));
                    }
                }
            }
        }
        ("discovery.k8s.io", "EndpointSlice") => {
            let family = body["addressType"].as_str();
            for (e, endpoint) in list(body, "endpoints").filter(|_| family != Some("FQDN")) {
                for (i, address) in list(endpoint, "addresses") {
                    let at = format!("endpoints[{e}].addresses[{i}]");
                    found.extend(no_endpoint(at, address, family));
                }
            }
        }
        _ => {}
    }
    found
}

/// Why `address` is no address traffic may be sent to: upstream's
/// `ValidateEndpointIP`. An address of the machine itself, or of its link,
/// would hand whoever writes it what only the machine may reach.
fn no_endpoint(at: String, address: &Value, family: Option<&str>) -> Option<Violation> {
    use std::net::IpAddr;
    let said = address.as_str().unwrap_or_default();
    let why = match said.parse::<IpAddr>().map(|ip| ip.to_canonical()) {
        Err(_) => "must be a valid IP address",
        Ok(IpAddr::V6(_)) if family == Some("IPv4") => "must be a valid IPv4 address",
        Ok(IpAddr::V4(_)) if family == Some("IPv6") => "must be a valid IPv6 address",
        Ok(ip) if ip.is_unspecified() => "may not be unspecified (0.0.0.0 or ::)",
        Ok(ip) if ip.is_loopback() => "may not be in the loopback range (127.0.0.0/8, ::1/128)",
        Ok(IpAddr::V4(ip)) if ip.is_link_local() => {
            "may not be in the link-local range (169.254.0.0/16, fe80::/10)"
        }
        Ok(IpAddr::V6(ip)) if ip.is_unicast_link_local() => {
            "may not be in the link-local range (169.254.0.0/16, fe80::/10)"
        }
        Ok(ip) if ip.is_multicast() => "may not be in the multicast range (224.0.0.0/4, ff00::/8)",
        Ok(_) => return None,
    };
    Some(Violation::new(
        at,
        format!("Invalid value: {said:?}: {why}"),
    ))
}

/// The strings of `body` that become a name or a path on a machine and would
/// lead out of the directory they belong in.
fn what_leads_out(group: &str, kind: &str, body: &Value) -> Vec<Violation> {
    let mut found = Vec::new();
    if group.is_empty() && ["ConfigMap", "Secret"].contains(&kind) {
        for field in ["data", "binaryData", "stringData"] {
            let keys = body.get(field).and_then(Value::as_object);
            for key in keys.into_iter().flat_map(serde_json::Map::keys) {
                if !engenho_types::inside::is_a_key(key) {
                    found.push(Violation::new(
                        format!("{field}[{key}]"),
                        format!(
                            "Invalid value: {key:?}: a valid config key must consist of \
                             alphanumeric characters, '-', '_' or '.'"
                        ),
                    ));
                }
            }
        }
    }
    for path in crate::object_body::pod_spec_paths(group, kind) {
        let at = path.join(".");
        let spec = path.iter().try_fold(body, |v, part| v.get(*part));
        if let Some(spec) = spec {
            paths_of_a_pod(&at, spec, &mut found);
        }
    }
    found
}

fn list<'a>(of: &'a Value, field: &str) -> impl Iterator<Item = (usize, &'a Value)> {
    of.get(field)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
}

fn paths_of_a_pod(at: &str, spec: &Value, found: &mut Vec<Violation>) {
    let mut label = |at: String, name: Option<&str>| {
        if let Some(name) = name.filter(|n| !n.is_empty())
            && ResourceName::parse(name, NameRule::Label).is_err()
        {
            found.push(Violation::new(
                at,
                format!(
                    "Invalid value: {name:?}: a lowercase RFC 1123 label must consist of lower \
                     case alphanumeric characters or '-', and must start and end with an \
                     alphanumeric character"
                ),
            ));
        }
    };
    let mut paths: Vec<(String, &Value)> = Vec::new();
    for (i, volume) in list(spec, "volumes") {
        let at = format!("{at}.volumes[{i}]");
        label(format!("{at}.name"), volume["name"].as_str());
        for source in ["configMap", "secret", "downwardAPI"] {
            for (n, item) in list(&volume[source], "items") {
                paths.push((format!("{at}.{source}.items[{n}].path"), &item["path"]));
            }
        }
        for (s, source) in list(&volume["projected"], "sources") {
            let at = format!("{at}.projected.sources[{s}]");
            for arm in ["configMap", "secret", "downwardAPI"] {
                for (n, item) in list(&source[arm], "items") {
                    paths.push((format!("{at}.{arm}.items[{n}].path"), &item["path"]));
                }
            }
            for arm in ["serviceAccountToken", "clusterTrustBundle"] {
                paths.push((format!("{at}.{arm}.path"), &source[arm]["path"]));
            }
        }
    }
    for containers in crate::object_body::POD_CONTAINER_LISTS {
        for (i, container) in list(spec, containers) {
            let at = format!("{at}.{containers}[{i}]");
            label(format!("{at}.name"), container["name"].as_str());
            for (n, mount) in list(container, "volumeMounts") {
                let sub = &mount["subPath"];
                let climbs =
                    |sub: &str| sub.starts_with('/') || sub.split('/').any(|part| part == "..");
                if sub.as_str().is_some_and(climbs) {
                    paths.push((format!("{at}.volumeMounts[{n}].subPath"), sub));
                }
                for field in ["subPath", "subPathExpr"] {
                    let said = &mount[field];
                    if said.as_str().is_some_and(|said| said.contains('\0')) {
                        paths.push((format!("{at}.volumeMounts[{n}].{field}"), said));
                    }
                }
            }
        }
    }
    for (at, path) in paths {
        let said = path.as_str().unwrap_or_default();
        if !said.is_empty()
            && (said.starts_with("..") || !engenho_types::inside::stays_inside(said))
        {
            found.push(Violation::new(
                at,
                format!(
                    "Invalid value: {said:?}: must be a relative path, must not contain '..' and \
                     must not start with '..'"
                ),
            ));
        }
    }
}

fn shape(group: &str, version: &str, kind: &str, body: &Value) -> Vec<Violation> {
    if group == "admissionregistration.k8s.io"
        && ["ValidatingAdmissionPolicy", "MutatingAdmissionPolicy"].contains(&kind)
    {
        return engenho_controllers::admission_policy::unreadable(body)
            .into_iter()
            .map(|(field, why)| Violation::new(field, why))
            .collect();
    }
    // Core `v1` only, matching the defaulting stage's scope. A CRD is
    // validated by its structural schema, which is a different mechanism
    // with a different source of truth.
    if !(group.is_empty() && version == "v1") {
        return Vec::new();
    }
    match kind {
        "Pod" => validate_pod(body),
        "Service" => validate_service(body),
        _ => Vec::new(),
    }
}

/// Values upstream accepts for `spec.restartPolicy`.
const RESTART_POLICIES: &[&str] = &["Always", "OnFailure", "Never"];
/// Values upstream accepts for `spec.dnsPolicy`.
const DNS_POLICIES: &[&str] = &["ClusterFirst", "ClusterFirstWithHostNet", "Default", "None"];
/// Values upstream accepts for a container's `imagePullPolicy`.
const PULL_POLICIES: &[&str] = &["Always", "IfNotPresent", "Never"];
/// Values upstream accepts for a port's `protocol`.
const PROTOCOLS: &[&str] = &["TCP", "UDP", "SCTP"];
/// Values upstream accepts for `Service.spec.type`.
const SERVICE_TYPES: &[&str] = &["ClusterIP", "NodePort", "LoadBalancer", "ExternalName"];

fn enum_field(out: &mut Vec<Violation>, obj: &Value, path: &str, key: &str, allowed: &[&str]) {
    let Some(v) = obj.get(key) else { return };
    let Some(s) = v.as_str() else {
        out.push(Violation::new(
            format!("{path}.{key}"),
            "must be a string".to_string(),
        ));
        return;
    };
    if !allowed.contains(&s) {
        out.push(Violation::new(
            format!("{path}.{key}"),
            format!(
                "unsupported value \"{s}\": supported values: {}",
                allowed.join(", ")
            ),
        ));
    }
}

fn validate_pod(body: &Value) -> Vec<Violation> {
    let mut out = Vec::new();
    let Some(spec) = body.get("spec") else {
        out.push(Violation::new("spec", "is required"));
        return out;
    };

    enum_field(&mut out, spec, "spec", "restartPolicy", RESTART_POLICIES);
    enum_field(&mut out, spec, "spec", "dnsPolicy", DNS_POLICIES);

    let containers = spec.get("containers").and_then(Value::as_array);
    match containers {
        // Upstream requires at least one. A pod with none is not a
        // degenerate pod — it can never become Running, so accepting it
        // creates an object whose only possible future is confusion.
        None => {
            out.push(Violation::new(
                "spec.containers",
                "must have at least one container",
            ));
        }
        Some(list) if list.is_empty() => {
            out.push(Violation::new(
                "spec.containers",
                "must have at least one container",
            ));
        }
        Some(list) => {
            let mut seen: Vec<&str> = Vec::new();
            for (i, c) in list.iter().enumerate() {
                let path = format!("spec.containers[{i}]");
                validate_container(&mut out, c, &path, &mut seen);
            }
        }
    }

    // Init containers are optional, but each is validated identically —
    // upstream shares the same routine, and a rule that applied to one and
    // not the other would be a gap nobody could predict from the docs.
    if let Some(list) = spec.get("initContainers").and_then(Value::as_array) {
        let mut seen: Vec<&str> = Vec::new();
        for (i, c) in list.iter().enumerate() {
            let path = format!("spec.initContainers[{i}]");
            validate_container(&mut out, c, &path, &mut seen);
        }
    }
    out
}

fn validate_container<'a>(
    out: &mut Vec<Violation>,
    c: &'a Value,
    path: &str,
    seen: &mut Vec<&'a str>,
) {
    match c.get("name").and_then(Value::as_str) {
        None | Some("") => out.push(Violation::new(format!("{path}.name"), "is required")),
        Some(name) => {
            if seen.contains(&name) {
                // Duplicate names make container status unaddressable:
                // `kubectl logs -c <name>` cannot say which one is meant.
                out.push(Violation::new(
                    format!("{path}.name"),
                    format!("duplicate container name \"{name}\""),
                ));
            } else {
                seen.push(name);
            }
        }
    }
    if c.get("image")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .is_empty()
    {
        out.push(Violation::new(format!("{path}.image"), "is required"));
    }
    enum_field(out, c, path, "imagePullPolicy", PULL_POLICIES);

    if let Some(ports) = c.get("ports").and_then(Value::as_array) {
        for (i, p) in ports.iter().enumerate() {
            let ppath = format!("{path}.ports[{i}]");
            enum_field(out, p, &ppath, "protocol", PROTOCOLS);
            if let Some(n) = p.get("containerPort").and_then(Value::as_i64) {
                if !(1..=65535).contains(&n) {
                    out.push(Violation::new(
                        format!("{ppath}.containerPort"),
                        format!("must be between 1 and 65535, inclusive (got {n})"),
                    ));
                }
            } else {
                out.push(Violation::new(
                    format!("{ppath}.containerPort"),
                    "is required",
                ));
            }
        }
    }
}

fn validate_service(body: &Value) -> Vec<Violation> {
    let mut out = Vec::new();
    let Some(spec) = body.get("spec") else {
        return out;
    };
    enum_field(&mut out, spec, "spec", "type", SERVICE_TYPES);

    // An ExternalName service is the one shape whose required field differs,
    // and omitting the check would let a Service exist that resolves to
    // nothing while reporting healthy.
    if spec.get("type").and_then(Value::as_str) == Some("ExternalName")
        && spec
            .get("externalName")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .is_empty()
    {
        out.push(Violation::new(
            "spec.externalName",
            "is required for type ExternalName",
        ));
    }

    if let Some(ports) = spec.get("ports").and_then(Value::as_array) {
        for (i, p) in ports.iter().enumerate() {
            let ppath = format!("spec.ports[{i}]");
            enum_field(&mut out, p, &ppath, "protocol", PROTOCOLS);
            if let Some(n) = p.get("port").and_then(Value::as_i64) {
                if !(1..=65535).contains(&n) {
                    out.push(Violation::new(
                        format!("{ppath}.port"),
                        format!("must be between 1 and 65535, inclusive (got {n})"),
                    ));
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pod(spec: Value) -> Value {
        json!({"apiVersion":"v1","kind":"Pod","metadata":{"name":"p"},"spec":spec})
    }

    fn v(body: &Value) -> Vec<Violation> {
        validate("", "v1", body["kind"].as_str().unwrap_or("Pod"), body)
    }

    fn fields(vs: &[Violation]) -> Vec<&str> {
        vs.iter().map(|x| x.field.as_str()).collect()
    }

    fn ok_pod() -> Value {
        pod(json!({
            "restartPolicy": "Always",
            "dnsPolicy": "ClusterFirst",
            "containers": [{
                "name": "c", "image": "busybox:1.36", "imagePullPolicy": "IfNotPresent",
                "ports": [{ "containerPort": 80, "protocol": "TCP" }]
            }]
        }))
    }

    #[test]
    fn what_would_lead_out_on_a_machine_is_refused_in_every_pod_spec() {
        let volumes = json!([
            {"name": "/etc/cron.d", "emptyDir": {}},
            {"name": "../..", "emptyDir": {}},
            {"name": "ok", "configMap": {"items": [{"key": "a", "path": "../../x"}]}},
            {"name": "s", "secret": {"items": [{"key": "a", "path": "/etc/x"}]}},
            {"name": "d", "downwardAPI": {"items": [{"path": "a/../b"}]}},
            {"name": "p", "projected": {"sources": [
                {"configMap": {"items": [{"key": "a", "path": "..x"}]}},
                {"serviceAccountToken": {"path": "/t"}},
                {"secret": {"items": [{"key": "a", "path": "fine/./x"}]}}
            ]}}
        ]);
        let spec = json!({
            "volumes": volumes,
            "initContainers": [{"name": "../../i", "image": "i"}],
            "containers": [{"name": "a/b", "image": "i",
                "volumeMounts": [{"name": "ok", "mountPath": "/m", "subPath": "a/../../b"},
                    {"name": "ok", "mountPath": "/n", "subPath": "/etc"},
                    {"name": "ok", "mountPath": "/o", "subPath": "fine/x"},
                    {"name": "ok", "mountPath": "/p", "subPath": "fine\u{0}/x"},
                    {"name": "ok", "mountPath": "/q", "subPathExpr": "$(A)\u{0}"}]}]
        });
        for (group, kind, body, at) in [
            ("", "Pod", json!({"spec": spec}), "spec"),
            (
                "apps",
                "Deployment",
                json!({"spec": {"template": {"spec": spec}}}),
                "spec.template.spec",
            ),
            (
                "batch",
                "CronJob",
                json!({"spec": {"jobTemplate": {"spec": {"template": {"spec": spec}}}}}),
                "spec.jobTemplate.spec.template.spec",
            ),
        ] {
            let found = what_leads_out(group, kind, &body);
            let want: Vec<String> = [
                "volumes[0].name",
                "volumes[1].name",
                "initContainers[0].name",
                "containers[0].name",
            ]
            .into_iter()
            .chain([
                "volumes[2].configMap.items[0].path",
                "volumes[3].secret.items[0].path",
                "volumes[4].downwardAPI.items[0].path",
                "volumes[5].projected.sources[0].configMap.items[0].path",
                "volumes[5].projected.sources[1].serviceAccountToken.path",
                "containers[0].volumeMounts[0].subPath",
                "containers[0].volumeMounts[1].subPath",
                "containers[0].volumeMounts[3].subPath",
                "containers[0].volumeMounts[4].subPathExpr",
            ])
            .map(|field| format!("{at}.{field}"))
            .collect();
            let mut got = fields(&found);
            let mut want: Vec<&str> = want.iter().map(String::as_str).collect();
            got.sort_unstable();
            want.sort_unstable();
            assert_eq!(got, want, "{kind}");
        }
        let keys = json!({"data": {"../../etc/x": "", "a.b-c_D": ""}});
        for kind in ["ConfigMap", "Secret"] {
            assert_eq!(validate("", "v1", kind, &keys).len(), 1, "{kind}");
        }
    }

    #[test]
    fn an_endpoint_is_never_the_machine_itself_or_its_link() {
        let wrong = [
            "127.0.0.1",
            "127.9.9.9",
            "::1",
            "169.254.169.254",
            "fe80::1",
            "0.0.0.0",
            "::",
            "224.0.0.1",
            "ff02::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "x",
            "",
        ];
        for (ip, good) in wrong
            .map(|ip| (ip, false))
            .into_iter()
            .chain([("10.0.0.7", true)])
        {
            for field in ["addresses", "notReadyAddresses"] {
                let body = json!({"subsets": [{field: [{"ip": "10.0.0.1"}, {"ip": ip}]}]});
                let found = validate("", "v1", "Endpoints", &body);
                assert_eq!(found.is_empty(), good, "{field} {ip}: {found:?}");
                assert!(good || found[0].field == format!("subsets[0].{field}[1].ip"));
            }
            let slice = |family: &str| {
                let body = json!({"addressType": family, "endpoints": [{"addresses": [ip]}]});
                validate("discovery.k8s.io", "v1", "EndpointSlice", &body).is_empty()
            };
            assert_eq!(slice("IPv4"), good, "{ip}");
            assert!(!slice("IPv6"), "{ip}");
        }
        let named = json!({"addressType": "FQDN", "endpoints": [{"addresses": ["a.example"]}]});
        assert!(validate("discovery.k8s.io", "v1", "EndpointSlice", &named).is_empty());
    }

    #[test]
    fn a_well_formed_pod_has_no_violations() {
        // The anti-vacuity half: a validator that rejected everything would
        // pass every "invalid input is caught" test below.
        assert!(v(&ok_pod()).is_empty(), "{:?}", v(&ok_pod()));
    }

    #[test]
    fn an_illegal_enum_value_is_caught_with_the_supported_set() {
        // These were all accepted with 201 before this stage existed.
        let vs = v(&pod(json!({
            "restartPolicy": "Sometimes",
            "dnsPolicy": "Whatever",
            "containers": [{ "name": "c", "image": "i", "imagePullPolicy": "Maybe" }]
        })));
        assert_eq!(
            fields(&vs),
            vec![
                "spec.restartPolicy",
                "spec.dnsPolicy",
                "spec.containers[0].imagePullPolicy"
            ]
        );
        // The message must name the legal values, or the client cannot fix
        // it without reading source.
        assert!(vs[0].message.contains("Always"), "{}", vs[0].message);
    }

    #[test]
    fn every_violation_is_returned_not_just_the_first() {
        // One round trip per mistake is what returning early costs.
        let vs = v(&pod(json!({
            "restartPolicy": "Nope",
            "containers": [{ "name": "", "image": "" }]
        })));
        assert!(vs.len() >= 3, "expected several, got {:?}", fields(&vs));
    }

    #[test]
    fn a_pod_with_no_containers_is_rejected() {
        // It can never become Running, so accepting it creates an object
        // whose only possible future is confusion.
        assert_eq!(fields(&v(&pod(json!({})))), vec!["spec.containers"]);
        assert_eq!(
            fields(&v(&pod(json!({ "containers": [] })))),
            vec!["spec.containers"]
        );
    }

    #[test]
    fn duplicate_container_names_are_rejected() {
        // They make container status unaddressable: `kubectl logs -c name`
        // cannot say which one is meant.
        let vs = v(&pod(json!({
            "containers": [
                { "name": "dup", "image": "i" },
                { "name": "dup", "image": "i" }
            ]
        })));
        assert_eq!(fields(&vs), vec!["spec.containers[1].name"]);
        assert!(vs[0].message.contains("duplicate"));
    }

    #[test]
    fn port_numbers_are_bounded_and_the_path_names_the_exact_element() {
        // `spec.containers[0].ports[1].containerPort` is what a client
        // renders; "invalid pod" is an error nobody can act on.
        let vs = v(&pod(json!({
            "containers": [{
                "name": "c", "image": "i",
                "ports": [
                    { "containerPort": 80 },
                    { "containerPort": 99999 },
                    { "containerPort": 0 },
                    { "protocol": "TCP" }
                ]
            }]
        })));
        assert_eq!(
            fields(&vs),
            vec![
                "spec.containers[0].ports[1].containerPort",
                "spec.containers[0].ports[2].containerPort",
                "spec.containers[0].ports[3].containerPort",
            ]
        );
    }

    #[test]
    fn init_containers_get_the_same_rules() {
        // A rule applying to one list and not the other is a gap nobody
        // could predict from the docs.
        let vs = v(&pod(json!({
            "containers": [{ "name": "c", "image": "i" }],
            "initContainers": [{ "name": "", "image": "" }]
        })));
        assert_eq!(
            fields(&vs),
            vec![
                "spec.initContainers[0].name",
                "spec.initContainers[0].image"
            ]
        );
    }

    #[test]
    fn service_type_and_external_name_are_validated_together() {
        let bad = json!({"apiVersion":"v1","kind":"Service","metadata":{"name":"s"},
            "spec":{"type":"Nonsense"}});
        assert_eq!(fields(&v(&bad)), vec!["spec.type"]);

        // An ExternalName service with no externalName resolves to nothing
        // while reporting healthy.
        let missing = json!({"apiVersion":"v1","kind":"Service","metadata":{"name":"s"},
            "spec":{"type":"ExternalName"}});
        assert_eq!(fields(&v(&missing)), vec!["spec.externalName"]);

        let good = json!({"apiVersion":"v1","kind":"Service","metadata":{"name":"s"},
            "spec":{"type":"ExternalName","externalName":"example.com"}});
        assert!(v(&good).is_empty());
    }

    #[test]
    fn a_crd_is_left_to_its_structural_schema() {
        // A different mechanism with a different source of truth; running
        // Pod rules against a CR would reject valid objects.
        let cr = json!({"apiVersion":"example.com/v1","kind":"Pod","spec":{}});
        assert!(validate("example.com", "v1", "Pod", &cr).is_empty());
    }

    #[test]
    fn an_unvalidated_kind_passes_rather_than_being_rejected() {
        // Absence of rules must not become denial — that would break every
        // kind this stage has not learned yet.
        let cm = json!({"apiVersion":"v1","kind":"ConfigMap","data":{"k":"v"}});
        assert!(validate("", "v1", "ConfigMap", &cm).is_empty());
    }
}
