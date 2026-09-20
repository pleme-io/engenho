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

#[cfg(test)]
mod tests {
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
}
