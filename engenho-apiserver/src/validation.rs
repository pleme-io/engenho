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
//! ★ PROBES ARE THE WORKED CASE. A probe with no handler, or with two, is
//! not a probe: the kubelet can never run it. Until this stage learned the
//! rule, the only refusal in the workspace was the kubelet's own
//! (`ProbeParseError::NoHandler`) — which fires on the NODE, after the pod
//! is scheduled, with nothing but a container-runtime-shaped error to tell
//! the author that the object they typed was never admissible. Upstream
//! refuses it at admission; so does this. The kubelet's check stays as
//! defence in depth for an object that reached the store by another road.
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
//! error at all. The path is a typed [`FieldPath`] and the text a typed
//! [`Fault`], each with exactly one `Display` — so a new rule is a variant,
//! never a fresh string built at a call site.

use std::fmt;

use serde_json::Value;

use crate::object_body::FieldPath;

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
impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.field, self.message)
    }
}

impl Violation {
    /// The ONLY constructor: a typed path and a typed fault. There is no arm
    /// that takes prose, so a rule cannot invent a message shape without
    /// declaring it as a [`Fault`] variant next to every other rule's text.
    fn at(field: &FieldPath, fault: Fault<'_>) -> Self {
        Self {
            field: field.to_string(),
            message: fault.to_string(),
        }
    }
}

/// Why one field is not legal — every client-facing sentence this module can
/// produce, spelled once, in one `Display`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault<'a> {
    /// Upstream's `field.Required`.
    Required,
    /// `Service.spec.externalName`, required only for one `type`.
    RequiredForExternalName,
    /// An enum-valued field that is not a JSON string at all.
    MustBeAString,
    /// A JSON value where upstream's Go type is an integer.
    MustBeAnInteger,
    /// A probe that is not a JSON object, so no handler could be read from it.
    MustBeAnObject,
    /// An enum-valued field outside its closed set.
    UnsupportedValue {
        /// What the client sent.
        value: &'a str,
        /// The closed set, named so the client can fix it without reading
        /// source.
        allowed: &'static [&'static str],
    },
    /// A pod with no containers can never become Running.
    AtLeastOneContainer,
    /// Two containers answering to one name.
    DuplicateContainerName(&'a str),
    /// A port number outside `1..=65535`.
    PortOutOfRange(i64),
    /// A port that is neither a number nor an `IANA_SVC_NAME`.
    PortNotNumberOrName,
    /// An `IANA_SVC_NAME` longer than the 15 characters IANA allows.
    PortNameTooLong(usize),
    /// An `IANA_SVC_NAME` with a character outside `[a-z0-9-]`.
    PortNameCharset,
    /// An all-digit or all-hyphen `IANA_SVC_NAME`.
    PortNameNeedsALetter,
    /// `my--port`.
    PortNameConsecutiveHyphens,
    /// `-port` or `port-`.
    PortNameHyphenAtEdge,
    /// A probe with none of `exec`/`httpGet`/`tcpSocket`/`grpc`.
    NoHandler,
    /// The second and later handlers on one probe.
    MoreThanOneHandler,
    /// A probe counter upstream requires to be `>= 0`.
    MustBeNonNegative(i64),
    /// `successThreshold` on a liveness or startup probe.
    SuccessThresholdMustBeOne(i64),
    /// `terminationGracePeriodSeconds` on a readiness probe.
    TerminationGraceNotOnReadiness,
    /// `terminationGracePeriodSeconds` of zero or less.
    TerminationGraceMustBePositive(i64),
}

impl fmt::Display for Fault<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Required => f.write_str("is required"),
            Self::RequiredForExternalName => f.write_str("is required for type ExternalName"),
            Self::MustBeAString => f.write_str("must be a string"),
            Self::MustBeAnInteger => f.write_str("must be an integer"),
            Self::MustBeAnObject => f.write_str("must be an object"),
            Self::UnsupportedValue { value, allowed } => {
                write!(f, "unsupported value \"{value}\": supported values: ")?;
                for (i, name) in allowed.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    f.write_str(name)?;
                }
                Ok(())
            }
            Self::AtLeastOneContainer => f.write_str("must have at least one container"),
            Self::DuplicateContainerName(name) => write!(f, "duplicate container name \"{name}\""),
            Self::PortOutOfRange(n) => {
                write!(f, "must be between 1 and 65535, inclusive (got {n})")
            }
            Self::PortNotNumberOrName => f.write_str("must be a port number or an IANA_SVC_NAME"),
            Self::PortNameTooLong(n) => write!(f, "must be no more than 15 characters (got {n})"),
            Self::PortNameCharset => f.write_str(
                "must contain only lower-case alphanumeric characters (a-z, 0-9) and hyphens (-)",
            ),
            Self::PortNameNeedsALetter => f.write_str("must contain at least one letter (a-z)"),
            Self::PortNameConsecutiveHyphens => f.write_str("must not contain consecutive hyphens"),
            Self::PortNameHyphenAtEdge => f.write_str("must not begin or end with a hyphen"),
            Self::NoHandler => f.write_str("must specify a handler type"),
            Self::MoreThanOneHandler => f.write_str("may not specify more than 1 handler type"),
            Self::MustBeNonNegative(n) => {
                write!(f, "must be greater than or equal to 0 (got {n})")
            }
            Self::SuccessThresholdMustBeOne(n) => write!(f, "must be 1 (got {n})"),
            Self::TerminationGraceNotOnReadiness => {
                f.write_str("must not be set for readinessProbes")
            }
            Self::TerminationGraceMustBePositive(n) => {
                write!(f, "must be greater than 0 (got {n})")
            }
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

/// The root of every path this module reports.
fn root(field: &'static str) -> FieldPath {
    FieldPath::default().field(field)
}

fn enum_field(
    out: &mut Vec<Violation>,
    obj: &Value,
    path: &FieldPath,
    key: &'static str,
    allowed: &'static [&'static str],
) {
    let Some(v) = obj.get(key) else { return };
    let at = path.clone().field(key);
    let Some(s) = v.as_str() else {
        out.push(Violation::at(&at, Fault::MustBeAString));
        return;
    };
    if !allowed.contains(&s) {
        out.push(Violation::at(
            &at,
            Fault::UnsupportedValue { value: s, allowed },
        ));
    }
}

fn validate_pod(body: &Value) -> Vec<Violation> {
    let mut out = Vec::new();
    let spec_path = root("spec");
    let Some(spec) = body.get("spec") else {
        out.push(Violation::at(&spec_path, Fault::Required));
        return out;
    };

    enum_field(
        &mut out,
        spec,
        &spec_path,
        "restartPolicy",
        RESTART_POLICIES,
    );
    enum_field(&mut out, spec, &spec_path, "dnsPolicy", DNS_POLICIES);

    let containers_path = spec_path.clone().field("containers");
    let containers = spec.get("containers").and_then(Value::as_array);
    match containers {
        // Upstream requires at least one. A pod with none is not a
        // degenerate pod — it can never become Running, so accepting it
        // creates an object whose only possible future is confusion.
        None => {
            out.push(Violation::at(&containers_path, Fault::AtLeastOneContainer));
        }
        Some(list) if list.is_empty() => {
            out.push(Violation::at(&containers_path, Fault::AtLeastOneContainer));
        }
        Some(list) => {
            let mut seen: Vec<&str> = Vec::new();
            for (i, c) in list.iter().enumerate() {
                let path = containers_path.clone().index(i);
                validate_container(&mut out, c, &path, &mut seen);
            }
        }
    }

    // Init containers are optional, but each is validated identically —
    // upstream shares the same routine, and a rule that applied to one and
    // not the other would be a gap nobody could predict from the docs. A
    // sidecar is an init container with `restartPolicy: Always`, so its
    // probes are validated by the same pass.
    if let Some(list) = spec.get("initContainers").and_then(Value::as_array) {
        let init_path = spec_path.clone().field("initContainers");
        let mut seen: Vec<&str> = Vec::new();
        for (i, c) in list.iter().enumerate() {
            let path = init_path.clone().index(i);
            validate_container(&mut out, c, &path, &mut seen);
        }
    }
    out
}

fn validate_container<'a>(
    out: &mut Vec<Violation>,
    c: &'a Value,
    path: &FieldPath,
    seen: &mut Vec<&'a str>,
) {
    let name_path = path.clone().field("name");
    match c.get("name").and_then(Value::as_str) {
        None | Some("") => out.push(Violation::at(&name_path, Fault::Required)),
        Some(name) => {
            if seen.contains(&name) {
                // Duplicate names make container status unaddressable:
                // `kubectl logs -c <name>` cannot say which one is meant.
                out.push(Violation::at(
                    &name_path,
                    Fault::DuplicateContainerName(name),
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
        out.push(Violation::at(&path.clone().field("image"), Fault::Required));
    }
    enum_field(out, c, path, "imagePullPolicy", PULL_POLICIES);

    if let Some(ports) = c.get("ports").and_then(Value::as_array) {
        let ports_path = path.clone().field("ports");
        for (i, p) in ports.iter().enumerate() {
            let ppath = ports_path.clone().index(i);
            enum_field(out, p, &ppath, "protocol", PROTOCOLS);
            let cport = ppath.clone().field("containerPort");
            if let Some(n) = p.get("containerPort").and_then(Value::as_i64) {
                if !(1..=65535).contains(&n) {
                    out.push(Violation::at(&cport, Fault::PortOutOfRange(n)));
                }
            } else {
                out.push(Violation::at(&cport, Fault::Required));
            }
        }
    }

    // Probes, on every container shape — upstream validates them inside the
    // shared container routine for exactly this reason.
    for slot in ProbeSlot::ALL {
        if let Some(probe) = c.get(slot.field()) {
            validate_probe(out, probe, slot, &path.clone().field(slot.field()));
        }
    }
}

// ── Probes ───────────────────────────────────────────────────────────────

/// The three probe slots a container carries. They share every rule but two,
/// and the two are what the slot decides — so the slot is a type rather than
/// a string compared at each site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbeSlot {
    Liveness,
    Readiness,
    Startup,
}

impl ProbeSlot {
    const ALL: [Self; 3] = [Self::Liveness, Self::Readiness, Self::Startup];

    /// The container field this slot occupies.
    const fn field(self) -> &'static str {
        match self {
            Self::Liveness => "livenessProbe",
            Self::Readiness => "readinessProbe",
            Self::Startup => "startupProbe",
        }
    }

    /// Liveness and startup act on the FIRST failure by restarting, so a
    /// `successThreshold` above 1 would describe a policy the kubelet
    /// cannot implement. Readiness genuinely flaps, so it may require
    /// several successes.
    const fn success_threshold_must_be_one(self) -> bool {
        matches!(self, Self::Liveness | Self::Startup)
    }

    /// `terminationGracePeriodSeconds` overrides how long the kubelet waits
    /// before killing a container the probe condemned. Readiness never
    /// condemns anything, so the field has no meaning there.
    const fn may_override_termination_grace(self) -> bool {
        !matches!(self, Self::Readiness)
    }
}

/// The four handler kinds a probe may carry — a closed set, so "some other
/// key" is not a handler and cannot be mistaken for one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Handler {
    Exec,
    HttpGet,
    TcpSocket,
    Grpc,
}

impl Handler {
    /// Upstream's evaluation order in `validateHandler`, which decides which
    /// handler is the accepted one and which are reported as extra.
    const ALL: [Self; 4] = [Self::Exec, Self::HttpGet, Self::TcpSocket, Self::Grpc];

    const fn field(self) -> &'static str {
        match self {
            Self::Exec => "exec",
            Self::HttpGet => "httpGet",
            Self::TcpSocket => "tcpSocket",
            Self::Grpc => "grpc",
        }
    }
}

/// The probe counters upstream runs `ValidateNonnegativeField` over.
const PROBE_COUNTERS: [&str; 5] = [
    "initialDelaySeconds",
    "timeoutSeconds",
    "periodSeconds",
    "successThreshold",
    "failureThreshold",
];

/// Upstream's `validateProbe` + `validateReadinessProbe`/`validateStartupProbe`.
fn validate_probe(out: &mut Vec<Violation>, probe: &Value, slot: ProbeSlot, path: &FieldPath) {
    if !probe.is_object() {
        out.push(Violation::at(path, Fault::MustBeAnObject));
        return;
    }

    // ★ EXACTLY ONE handler. None means the kubelet has nothing to run;
    // two means it would have to choose, and upstream refuses rather than
    // pick. Reported in upstream's order so the first handler named is the
    // one whose contents are checked.
    let mut accepted = 0u8;
    for handler in Handler::ALL {
        let Some(body) = probe.get(handler.field()) else {
            continue;
        };
        let hpath = path.clone().field(handler.field());
        if accepted > 0 {
            out.push(Violation::at(&hpath, Fault::MoreThanOneHandler));
            continue;
        }
        accepted += 1;
        validate_handler(out, body, handler, &hpath);
    }
    if accepted == 0 {
        out.push(Violation::at(path, Fault::NoHandler));
    }

    for counter in PROBE_COUNTERS {
        let Some(v) = probe.get(counter) else {
            continue;
        };
        let cpath = path.clone().field(counter);
        match v.as_i64() {
            Some(n) if n < 0 => out.push(Violation::at(&cpath, Fault::MustBeNonNegative(n))),
            Some(_) => {}
            None => out.push(Violation::at(&cpath, Fault::MustBeAnInteger)),
        }
    }

    if slot.success_threshold_must_be_one()
        && let Some(n) = probe.get("successThreshold").and_then(Value::as_i64)
        && n != 1
    {
        out.push(Violation::at(
            &path.clone().field("successThreshold"),
            Fault::SuccessThresholdMustBeOne(n),
        ));
    }

    if let Some(v) = probe.get("terminationGracePeriodSeconds") {
        let gpath = path.clone().field("terminationGracePeriodSeconds");
        if slot.may_override_termination_grace() {
            match v.as_i64() {
                Some(n) if n > 0 => {}
                Some(n) => out.push(Violation::at(
                    &gpath,
                    Fault::TerminationGraceMustBePositive(n),
                )),
                None => out.push(Violation::at(&gpath, Fault::MustBeAnInteger)),
            }
        } else {
            out.push(Violation::at(&gpath, Fault::TerminationGraceNotOnReadiness));
        }
    }
}

/// Upstream's `validateExecAction` / `validateHTTPGetAction` /
/// `validateTCPSocketAction` / `validateGRPC`, dispatched on the typed
/// handler so there is no arm that guesses at an unrecognised key.
fn validate_handler(out: &mut Vec<Violation>, body: &Value, handler: Handler, path: &FieldPath) {
    match handler {
        Handler::Exec => {
            // An empty command is a probe that runs nothing and therefore
            // never fails — a health check that is structurally incapable
            // of reporting ill health.
            let empty = body
                .get("command")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty);
            if empty {
                out.push(Violation::at(
                    &path.clone().field("command"),
                    Fault::Required,
                ));
            }
        }
        // `IntOrString` on the wire: a number or an IANA_SVC_NAME naming a
        // containerPort.
        Handler::HttpGet | Handler::TcpSocket => {
            validate_port(out, body.get("port"), &path.clone().field("port"), true);
        }
        // `GRPCAction.Port` is an `int32`: there is no name form to accept.
        Handler::Grpc => {
            validate_port(out, body.get("port"), &path.clone().field("port"), false);
        }
    }
}

/// Upstream's `ValidatePortNumOrName`. `named` is false where the Go type is
/// a plain `int32`, so a name there is a type error rather than a lookup.
fn validate_port(out: &mut Vec<Violation>, port: Option<&Value>, path: &FieldPath, named: bool) {
    let not_a_port = if named {
        Fault::PortNotNumberOrName
    } else {
        Fault::MustBeAnInteger
    };
    match port {
        None => out.push(Violation::at(path, Fault::Required)),
        Some(Value::Number(_)) => match port.and_then(Value::as_i64) {
            Some(n) if (1..=65535).contains(&n) => {}
            Some(n) => out.push(Violation::at(path, Fault::PortOutOfRange(n))),
            None => out.push(Violation::at(path, Fault::MustBeAnInteger)),
        },
        Some(Value::String(s)) if named => validate_port_name(out, s, path),
        Some(_) => out.push(Violation::at(path, not_a_port)),
    }
}

/// Upstream's `validation.IsValidPortName` — the `IANA_SVC_NAME` rule, every
/// clause reported separately so a name that breaks two says so.
fn validate_port_name(out: &mut Vec<Violation>, name: &str, path: &FieldPath) {
    if name.len() > 15 {
        out.push(Violation::at(path, Fault::PortNameTooLong(name.len())));
    }
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        out.push(Violation::at(path, Fault::PortNameCharset));
    }
    if !name.bytes().any(|b| b.is_ascii_lowercase()) {
        out.push(Violation::at(path, Fault::PortNameNeedsALetter));
    }
    if name.contains("--") {
        out.push(Violation::at(path, Fault::PortNameConsecutiveHyphens));
    }
    if name.starts_with('-') || name.ends_with('-') {
        out.push(Violation::at(path, Fault::PortNameHyphenAtEdge));
    }
}

// ── Service ──────────────────────────────────────────────────────────────

fn validate_service(body: &Value) -> Vec<Violation> {
    let mut out = Vec::new();
    let Some(spec) = body.get("spec") else {
        return out;
    };
    let spec_path = root("spec");
    enum_field(&mut out, spec, &spec_path, "type", SERVICE_TYPES);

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
        out.push(Violation::at(
            &spec_path.clone().field("externalName"),
            Fault::RequiredForExternalName,
        ));
    }

    if let Some(ports) = spec.get("ports").and_then(Value::as_array) {
        let ports_path = spec_path.clone().field("ports");
        for (i, p) in ports.iter().enumerate() {
            let ppath = ports_path.clone().index(i);
            enum_field(&mut out, p, &ppath, "protocol", PROTOCOLS);
            if let Some(n) = p.get("port").and_then(Value::as_i64) {
                if !(1..=65535).contains(&n) {
                    out.push(Violation::at(
                        &ppath.clone().field("port"),
                        Fault::PortOutOfRange(n),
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

    /// One container carrying `probe` in `slot`, and nothing else wrong.
    fn probed(slot: &str, probe: &Value) -> Value {
        pod(json!({
            "containers": [{ "name": "c", "image": "i", slot: probe }]
        }))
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

    // ── Probes ───────────────────────────────────────────────────────────

    #[test]
    fn well_formed_probes_in_every_slot_pass() {
        // The anti-vacuity half for the probe rules: without it, a
        // validator that rejected every probe would pass all of the
        // rejection tests below.
        let vs = v(&pod(json!({
            "containers": [{
                "name": "c", "image": "i",
                "livenessProbe": {
                    "httpGet": { "path": "/healthz", "port": "http-1" },
                    "initialDelaySeconds": 0, "periodSeconds": 10,
                    "successThreshold": 1, "failureThreshold": 3,
                    "terminationGracePeriodSeconds": 30
                },
                "readinessProbe": { "tcpSocket": { "port": 8080 }, "successThreshold": 3 },
                "startupProbe": { "exec": { "command": ["true"] }, "failureThreshold": 30 }
            }],
            "initContainers": [{
                "name": "side", "image": "i", "restartPolicy": "Always",
                "livenessProbe": { "grpc": { "port": 9000 } }
            }]
        })));
        assert!(vs.is_empty(), "{vs:?}");
    }

    #[test]
    fn a_probe_with_no_handler_is_refused_at_admission() {
        // Until this rule existed the only refusal was the kubelet's, which
        // fires on the node long after the pod was accepted with 201.
        let vs = v(&probed("livenessProbe", &json!({ "periodSeconds": 10 })));
        assert_eq!(fields(&vs), vec!["spec.containers[0].livenessProbe"]);
        assert_eq!(vs[0].message, "must specify a handler type");
    }

    #[test]
    fn a_probe_with_two_handlers_names_the_extra_one() {
        // The kubelet would have to choose; upstream refuses rather than
        // pick, and the path points at the handler that must go.
        let vs = v(&probed(
            "readinessProbe",
            &json!({ "exec": { "command": ["true"] }, "httpGet": { "port": 80 } }),
        ));
        assert_eq!(
            fields(&vs),
            vec!["spec.containers[0].readinessProbe.httpGet"]
        );
        assert_eq!(vs[0].message, "may not specify more than 1 handler type");
    }

    #[test]
    fn an_exec_probe_with_no_command_is_refused() {
        // It runs nothing, so it can never report ill health — a health
        // check structurally incapable of failing.
        for command in [json!({}), json!({ "command": [] })] {
            let vs = v(&probed("startupProbe", &json!({ "exec": command })));
            assert_eq!(
                fields(&vs),
                vec!["spec.containers[0].startupProbe.exec.command"],
                "{command:?}"
            );
        }
    }

    #[test]
    fn a_probe_port_is_a_number_in_range_or_an_iana_name() {
        let cases: [(Value, &str); 5] = [
            (json!(0), "spec.containers[0].livenessProbe.httpGet.port"),
            (
                json!(65536),
                "spec.containers[0].livenessProbe.httpGet.port",
            ),
            (
                json!("Http"),
                "spec.containers[0].livenessProbe.httpGet.port",
            ),
            (
                json!("a-very-long-port-name"),
                "spec.containers[0].livenessProbe.httpGet.port",
            ),
            (json!(true), "spec.containers[0].livenessProbe.httpGet.port"),
        ];
        for (port, field) in cases {
            let vs = v(&probed(
                "livenessProbe",
                &json!({ "httpGet": { "port": port } }),
            ));
            assert!(!vs.is_empty(), "{port} was accepted");
            assert_eq!(vs[0].field, field, "{port}");
        }
        // A missing port is not a defaulted port: tcpSocket has nothing to
        // dial without it.
        let vs = v(&probed("readinessProbe", &json!({ "tcpSocket": {} })));
        assert_eq!(
            fields(&vs),
            vec!["spec.containers[0].readinessProbe.tcpSocket.port"]
        );
    }

    #[test]
    fn an_iana_port_name_reports_every_clause_it_breaks() {
        // `--` AND a trailing hyphen AND no letter: a client that fixes one
        // and resubmits should not discover the next.
        let vs = v(&probed(
            "livenessProbe",
            &json!({ "httpGet": { "port": "1--2-" } }),
        ));
        let messages: Vec<&str> = vs.iter().map(|x| x.message.as_str()).collect();
        assert!(
            messages.iter().any(|m| m.contains("at least one letter")),
            "{messages:?}"
        );
        assert!(
            messages.iter().any(|m| m.contains("consecutive hyphens")),
            "{messages:?}"
        );
        assert!(
            messages.iter().any(|m| m.contains("begin or end")),
            "{messages:?}"
        );
    }

    #[test]
    fn probe_counters_may_not_be_negative() {
        let vs = v(&probed(
            "readinessProbe",
            &json!({
                "tcpSocket": { "port": 80 },
                "initialDelaySeconds": -1, "timeoutSeconds": -1, "periodSeconds": -1,
                "successThreshold": -1, "failureThreshold": -1
            }),
        ));
        assert_eq!(
            fields(&vs),
            vec![
                "spec.containers[0].readinessProbe.initialDelaySeconds",
                "spec.containers[0].readinessProbe.timeoutSeconds",
                "spec.containers[0].readinessProbe.periodSeconds",
                "spec.containers[0].readinessProbe.successThreshold",
                "spec.containers[0].readinessProbe.failureThreshold",
            ]
        );
    }

    #[test]
    fn liveness_and_startup_demand_a_success_threshold_of_one() {
        // They restart on the first failure, so "succeed twice" describes a
        // policy the kubelet cannot implement. Readiness genuinely flaps and
        // may require several.
        for slot in ["livenessProbe", "startupProbe"] {
            let vs = v(&probed(
                slot,
                &json!({ "tcpSocket": { "port": 80 }, "successThreshold": 2 }),
            ));
            assert_eq!(vs.len(), 1, "{slot}: {vs:?}");
            assert!(vs[0].field.ends_with(".successThreshold"), "{slot}");
        }
        let ok = v(&probed(
            "readinessProbe",
            &json!({ "tcpSocket": { "port": 80 }, "successThreshold": 2 }),
        ));
        assert!(ok.is_empty(), "{ok:?}");
    }

    #[test]
    fn termination_grace_belongs_to_the_probes_that_can_kill() {
        // Readiness never condemns a container, so the override has no
        // meaning there.
        let vs = v(&probed(
            "readinessProbe",
            &json!({ "tcpSocket": { "port": 80 }, "terminationGracePeriodSeconds": 30 }),
        ));
        assert_eq!(
            fields(&vs),
            vec!["spec.containers[0].readinessProbe.terminationGracePeriodSeconds"]
        );

        // Zero would mean "kill with no grace at all", which upstream spells
        // as a different field.
        let zero = v(&probed(
            "livenessProbe",
            &json!({ "tcpSocket": { "port": 80 }, "terminationGracePeriodSeconds": 0 }),
        ));
        assert_eq!(
            fields(&zero),
            vec!["spec.containers[0].livenessProbe.terminationGracePeriodSeconds"]
        );
    }

    #[test]
    fn an_init_container_probe_is_validated_like_any_other() {
        // A sidecar is an init container with `restartPolicy: Always`; a
        // rule that skipped this list would be a gap nobody could predict.
        let vs = v(&pod(json!({
            "containers": [{ "name": "c", "image": "i" }],
            "initContainers": [{ "name": "s", "image": "i", "startupProbe": { "periodSeconds": 1 } }]
        })));
        assert_eq!(fields(&vs), vec!["spec.initContainers[0].startupProbe"]);
    }

    #[test]
    fn a_probe_that_is_not_an_object_says_so() {
        // Reporting "must specify a handler type" for a string would send
        // the author looking for a handler in something that has no fields.
        let vs = v(&probed("livenessProbe", &json!("httpGet")));
        assert_eq!(fields(&vs), vec!["spec.containers[0].livenessProbe"]);
        assert_eq!(vs[0].message, "must be an object");
    }
}
