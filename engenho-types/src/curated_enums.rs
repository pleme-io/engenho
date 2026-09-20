//! Curated enums for fields the upstream OpenAPI types as a plain `string`
//! but whose value set is closed in prose (no `enum` array in the schema).
//!
//! The generator (`engenho-kube-codegen`) cannot mechanically derive these —
//! the OpenAPI gives only a description listing the values. They live here,
//! hand-authored, and the generator REFERENCES them via its field-type
//! override table (`emit_typed::FIELD_OVERRIDES`) so a regenerate keeps the
//! typed surface. Everything else in `generated_v1_34/` is machine-emitted;
//! this module is the small, declared exception.
//!
//! Add an entry here + a matching row in `emit_typed::FIELD_OVERRIDES` to
//! promote any other prose-only-enum field to a typed enum.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::json_kind::JsonKind;

/// `PodPhase` — the simple high-level summary of a Pod's lifecycle.
///
/// The five phases engenho's own kubelet PRODUCES, and the closed set every
/// consumer matches exhaustively. It is deliberately closed: a new phase must
/// be a compile error at each `match`, not a silent fall-through.
///
/// It is NOT the wire type. Upstream's `core/v1.PodPhase` is a Go string and
/// decodes any value there, so a body carrying some other phase would be
/// refused outright — the whole Pod, not the field. What arrives off the wire
/// is [`PodPhaseWire`], which carries the unrecognized case as its own state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PodPhase {
    /// Accepted by the cluster but not yet running.
    Pending,
    /// Bound to a node, all containers created.
    Running,
    /// All containers terminated successfully.
    Succeeded,
    /// At least one container terminated in failure.
    Failed,
    /// State could not be obtained.
    Unknown,
}

impl PodPhase {
    /// The canonical wire text of this phase.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::Running => "Running",
            Self::Succeeded => "Succeeded",
            Self::Failed => "Failed",
            Self::Unknown => "Unknown",
        }
    }
}

impl std::fmt::Display for PodPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `PodPhase` as it arrives on the wire — open, following [`SecretType`].
///
/// Upstream types `status.phase` as a Go string: the apiserver writes one of
/// the five [`PodPhase`] values but DECODES any string there. A closed Rust
/// enum in that position refuses bodies the cluster it mirrors accepts, and
/// the refusal is not scoped to the field — serde fails the enclosing Pod.
///
/// So the generated `PodStatus.phase` is this type: a recognized phase is
/// [`Known`](Self::Known) and anything else rides through as
/// [`Other`](Self::Other) verbatim, re-serializing byte-exactly rather than
/// being dropped or normalized. An unrecognized phase is its own state — it is
/// not `Unknown`, which is a phase upstream actually writes when a node's
/// status cannot be obtained.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PodPhaseWire {
    /// One of the five phases upstream documents.
    Known(PodPhase),
    /// Any other phase string, preserved verbatim.
    Other(String),
}

impl PodPhaseWire {
    /// The phase text as it appeared on the wire.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Known(phase) => phase.as_str(),
            Self::Other(text) => text,
        }
    }

    /// The recognized phase, or `None` when the wire carried something else.
    ///
    /// `None` here means *not one of the five* — it never collapses to
    /// [`PodPhase::Unknown`], which is a phase upstream writes on purpose.
    #[must_use]
    pub const fn known(&self) -> Option<PodPhase> {
        match self {
            Self::Known(phase) => Some(*phase),
            Self::Other(_) => None,
        }
    }
}

impl From<PodPhase> for PodPhaseWire {
    fn from(phase: PodPhase) -> Self {
        Self::Known(phase)
    }
}

impl std::fmt::Display for PodPhaseWire {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Typed Secret type — upstream's canonical types as a closed enum. Custom
/// string types deserialize as `Other(s)` to keep the wire faithful.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SecretType {
    /// Known upstream-canonical type identifiers.
    Known(KnownSecretType),
    /// Any other string passed through verbatim.
    Other(String),
}

/// The closed set of `kubernetes.io/*` Secret types upstream documents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KnownSecretType {
    /// `Opaque` — default catch-all.
    Opaque,
    /// `kubernetes.io/service-account-token`
    #[serde(rename = "kubernetes.io/service-account-token")]
    ServiceAccountToken,
    /// `kubernetes.io/dockercfg`
    #[serde(rename = "kubernetes.io/dockercfg")]
    Dockercfg,
    /// `kubernetes.io/dockerconfigjson`
    #[serde(rename = "kubernetes.io/dockerconfigjson")]
    DockerConfigJson,
    /// `kubernetes.io/basic-auth`
    #[serde(rename = "kubernetes.io/basic-auth")]
    BasicAuth,
    /// `kubernetes.io/ssh-auth`
    #[serde(rename = "kubernetes.io/ssh-auth")]
    SshAuth,
    /// `kubernetes.io/tls`
    #[serde(rename = "kubernetes.io/tls")]
    Tls,
    /// `bootstrap.kubernetes.io/token`
    #[serde(rename = "bootstrap.kubernetes.io/token")]
    BootstrapToken,
}

/// How one `spec.initContainers[i]` runs, read from its `restartPolicy`.
///
/// The field is a plain `string` upstream with no `enum` array, and its value
/// set is closed in prose: `Always` is the ONLY value the API permits on an
/// init container. That is exactly the shape this module exists for.
///
/// ── ★ ONE RULE, ONE PLACE ───────────────────────────────────────────────
/// Two subsystems read this field for different reasons — the kubelet, to
/// decide whether to block the next init container on this one, and the
/// scheduler, to decide how much of a node the pod occupies while it starts.
/// Each carried its own copy of the rule, and the copies had already drifted
/// on the same pod: for `restartPolicy: 1` the kubelet read the field through
/// `Value::as_str`, saw `None`, and ran a REGULAR init container, while the
/// scheduler charged it as a SIDECAR and latched the spec malformed. One
/// pod, two answers, neither of them an error. The rule is stated here once
/// and both read it from here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InitKind {
    /// A classic init container: runs to completion, and the next one does
    /// not start until it exits 0.
    ///
    /// The default, and the serde default: the kubelet persists this on every
    /// container record it writes, app containers included.
    #[default]
    Regular,
    /// A **native sidecar** — `initContainers[i].restartPolicy: Always`,
    /// KEP-753, GA in Kubernetes 1.29.
    ///
    /// The kubelet starts it, does NOT wait for it to exit, proceeds to the
    /// next init container once it has STARTED, keeps it running for the
    /// pod's whole lifetime, and terminates it AFTER the app containers.
    Sidecar,
}

impl InitKind {
    /// Read `restartPolicy` off one `initContainers[i]` object.
    ///
    /// The field name is spelled here, once, so no caller can look up a
    /// different key and get an answer that still type-checks.
    ///
    /// # Errors
    /// [`InitKindError`], naming what was found — see [`Self::of`].
    pub fn from_container(container: &Value) -> Result<Self, InitKindError> {
        Self::of(container.get("restartPolicy"))
    }

    /// Read an already-extracted `initContainers[i].restartPolicy`.
    ///
    /// Absent and `null` are both [`Self::Regular`]: upstream's Go decoder
    /// turns a JSON `null` into the empty policy and defaults it exactly as
    /// it defaults a missing key, so this is the same answer, not a leniency.
    ///
    /// ── ★ AN UNRECOGNISED VALUE IS AN ERROR, NEVER A DEFAULT ────────────
    /// `Always` is the only value the API permits here. Defaulting anything
    /// else to [`Self::Regular`] — the way `RestartPolicy::from_spec_str`
    /// defaults a bad POD-level policy to `Always` — would make
    /// `restartPolicy: always` (lowercase) silently revert to blocking
    /// semantics: straight back to the forever-Pending hang native sidecars
    /// exist to remove, now triggered by a typo, with no error anywhere.
    ///
    /// A value that is not a string at all is the same mistake wearing a
    /// different shape, and is refused the same way. It is the case the two
    /// hand-written copies disagreed on.
    ///
    /// # Errors
    /// [`InitKindError::UnknownPolicy`] for a string other than `Always`,
    /// [`InitKindError::NotAString`] for any other JSON shape.
    pub fn of(raw: Option<&Value>) -> Result<Self, InitKindError> {
        match raw {
            None | Some(Value::Null) => Ok(Self::Regular),
            Some(Value::String(policy)) if policy == "Always" => Ok(Self::Sidecar),
            Some(Value::String(policy)) => Err(InitKindError::UnknownPolicy(policy.clone())),
            Some(Value::Bool(_)) => Err(InitKindError::NotAString(JsonKind::Bool)),
            Some(Value::Number(_)) => Err(InitKindError::NotAString(JsonKind::Number)),
            Some(Value::Array(_)) => Err(InitKindError::NotAString(JsonKind::Array)),
            Some(Value::Object(_)) => Err(InitKindError::NotAString(JsonKind::Object)),
        }
    }

    /// The same rule for a caller that already holds a `&str`.
    ///
    /// ★ This entry point cannot see the non-string case: a caller that got
    /// here through `Value::as_str` has already turned `restartPolicy: 1`
    /// into `None`, i.e. into a regular init container, which is the defect
    /// [`Self::of`] exists to close. Prefer [`Self::from_container`]; this is
    /// for callers whose input was never a [`Value`].
    ///
    /// # Errors
    /// [`InitKindError::UnknownPolicy`] naming the offending value.
    pub fn from_spec_str(raw: Option<&str>) -> Result<Self, InitKindError> {
        match raw {
            None => Ok(Self::Regular),
            Some("Always") => Ok(Self::Sidecar),
            Some(other) => Err(InitKindError::UnknownPolicy(other.to_string())),
        }
    }

    /// Whether this is a sidecar.
    #[must_use]
    pub const fn is_sidecar(self) -> bool {
        matches!(self, Self::Sidecar)
    }
}

/// An `initContainers[i].restartPolicy` value Kubernetes does not permit.
///
/// Two arms, because there are two ways to be wrong and the operator fixes
/// them differently: a misspelled policy, and a field that is not a policy
/// at all.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InitKindError {
    /// A string other than `Always`.
    #[error("initContainers[].restartPolicy must be absent or \"Always\", got {0:?}")]
    UnknownPolicy(String),
    /// Present, and not a string at all. The shape is named rather than the
    /// value, which can be an entire object.
    #[error("initContainers[].restartPolicy must be absent or the string \"Always\", got {0}")]
    NotAString(JsonKind),
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn pod_phase_round_trips_canonical_strings() {
        assert_eq!(
            serde_json::to_string(&PodPhase::Running).unwrap(),
            "\"Running\""
        );
        assert_eq!(
            serde_json::from_str::<PodPhase>("\"Succeeded\"").unwrap(),
            PodPhase::Succeeded
        );
    }

    /// The defect this pins: `PodStatus.phase` typed as the CLOSED
    /// `PodPhase`, so a phase string upstream accepts refuses the whole Pod.
    #[test]
    fn an_unrecognized_pod_phase_is_carried_not_refused() {
        let carried: PodPhaseWire =
            serde_json::from_str("\"phaseValue\"").expect("an unrecognized phase decodes");
        assert_eq!(carried.as_str(), "phaseValue");
        assert_eq!(
            serde_json::to_string(&carried).expect("re-serializes"),
            "\"phaseValue\"",
            "an unrecognized phase round-trips verbatim"
        );
        assert_eq!(
            carried.known(),
            None,
            "an unrecognized phase is its own state, not one of the five"
        );
        assert_ne!(
            carried,
            PodPhaseWire::Known(PodPhase::Unknown),
            "`phaseValue` is not upstream's `Unknown` phase"
        );
    }

    /// The five phases keep decoding as themselves, so opening the wire type
    /// did not turn a recognized phase into a string.
    #[test]
    fn every_documented_pod_phase_decodes_as_known_and_round_trips() {
        for phase in [
            PodPhase::Pending,
            PodPhase::Running,
            PodPhase::Succeeded,
            PodPhase::Failed,
            PodPhase::Unknown,
        ] {
            let wire = ["\"", phase.as_str(), "\""].concat();
            let decoded: PodPhaseWire =
                serde_json::from_str(&wire).expect("a documented phase decodes");
            assert_eq!(decoded, PodPhaseWire::Known(phase), "{phase}");
            assert_eq!(decoded.known(), Some(phase), "{phase}");
            assert_eq!(
                serde_json::to_string(&decoded).expect("re-serializes"),
                wire,
                "{phase}"
            );
        }
    }

    #[test]
    fn secret_type_serializes_canonical_and_custom() {
        assert_eq!(
            serde_json::to_string(&SecretType::Known(KnownSecretType::ServiceAccountToken))
                .unwrap(),
            "\"kubernetes.io/service-account-token\""
        );
        assert_eq!(
            serde_json::to_string(&SecretType::Other("custom".into())).unwrap(),
            "\"custom\""
        );
        assert_eq!(
            serde_json::from_str::<SecretType>("\"Opaque\"").unwrap(),
            SecretType::Known(KnownSecretType::Opaque)
        );
    }

    /// The whole `initContainers[i].restartPolicy` rule as one table, which
    /// is the point: the kubelet and the scheduler read this table, they do
    /// not each carry a reading of it.
    #[test]
    fn the_init_restart_policy_rule_is_one_table() {
        let table: [(Option<Value>, Result<InitKind, InitKindError>); 8] = [
            (None, Ok(InitKind::Regular)),
            (Some(json!(null)), Ok(InitKind::Regular)),
            (Some(json!("Always")), Ok(InitKind::Sidecar)),
            (
                Some(json!("always")),
                Err(InitKindError::UnknownPolicy("always".to_string())),
            ),
            (
                Some(json!("OnFailure")),
                Err(InitKindError::UnknownPolicy("OnFailure".to_string())),
            ),
            (
                Some(json!(1)),
                Err(InitKindError::NotAString(JsonKind::Number)),
            ),
            (
                Some(json!(true)),
                Err(InitKindError::NotAString(JsonKind::Bool)),
            ),
            (
                Some(json!({})),
                Err(InitKindError::NotAString(JsonKind::Object)),
            ),
        ];
        for (raw, expected) in table {
            assert_eq!(InitKind::of(raw.as_ref()), expected, "{raw:?}");
        }
    }

    /// ★ THE DEFECT THIS PINS. A `restartPolicy` that is not a string was
    /// read through `Value::as_str`, which answers `None` for a number — the
    /// same answer as an ABSENT field — so `restartPolicy: 1` ran as a
    /// regular init container and nothing anywhere said so. The scheduler,
    /// reading the same pod with its own copy of the rule, charged it as a
    /// sidecar. A present-but-unreadable value is neither: it is refused.
    #[test]
    fn a_non_string_restart_policy_is_refused_not_read_as_absent() {
        let container = json!({ "name": "init-0", "restartPolicy": 1 });
        let read = InitKind::from_container(&container);
        assert_ne!(
            read,
            Ok(InitKind::Regular),
            "a present restartPolicy must not read as an absent one"
        );
        assert_eq!(read, Err(InitKindError::NotAString(JsonKind::Number)));
        let refusal = read.expect_err("a non-string restartPolicy is refused");
        assert!(
            refusal.to_string().contains("a number"),
            "the refusal names what was found: {refusal}"
        );
    }

    /// The offending policy appears in the message, so the log says what to
    /// fix rather than that something was wrong.
    #[test]
    fn an_unrecognised_policy_names_itself() {
        let refusal =
            InitKind::from_spec_str(Some("always")).expect_err("`always` is not `Always`");
        assert!(refusal.to_string().contains("always"), "{refusal}");
    }

    /// The field name is spelled in one place, so a caller cannot read a
    /// neighbouring key and still type-check.
    #[test]
    fn from_container_reads_the_restart_policy_field_and_no_other() {
        assert_eq!(
            InitKind::from_container(&json!({ "restartPolicy": "Always" })),
            Ok(InitKind::Sidecar)
        );
        assert_eq!(
            InitKind::from_container(&json!({ "name": "init-0" })),
            Ok(InitKind::Regular)
        );
        assert_eq!(
            InitKind::from_container(&json!({ "restartpolicy": "Always" })),
            Ok(InitKind::Regular),
            "JSON keys are case-sensitive: that pod declares no restartPolicy"
        );
    }

    /// The `&str` shim and the `Value` reading must not drift: every string
    /// gets the same answer from both. Drift between two readings of this
    /// one field is the defect the shared type exists to remove.
    #[test]
    fn the_str_shim_agrees_with_the_value_reading_on_every_string() {
        for policy in ["Always", "always", "OnFailure", "", "ALWAYS"] {
            assert_eq!(
                InitKind::from_spec_str(Some(policy)),
                InitKind::of(Some(&json!(policy))),
                "{policy:?}"
            );
        }
        assert_eq!(InitKind::from_spec_str(None), InitKind::of(None));
    }

    /// The kubelet persists this on every container record it writes, so the
    /// wire text is part of the contract: renaming an arm would misread a
    /// record written by the previous binary.
    #[test]
    fn init_kind_persists_as_snake_case_and_defaults_to_regular() {
        assert_eq!(InitKind::default(), InitKind::Regular);
        assert_eq!(
            serde_json::to_string(&InitKind::Regular).unwrap(),
            "\"regular\""
        );
        assert_eq!(
            serde_json::to_string(&InitKind::Sidecar).unwrap(),
            "\"sidecar\""
        );
        assert_eq!(
            serde_json::from_str::<InitKind>("\"sidecar\"").unwrap(),
            InitKind::Sidecar
        );
        assert!(InitKind::Sidecar.is_sidecar());
        assert!(!InitKind::Regular.is_sidecar());
    }
}
