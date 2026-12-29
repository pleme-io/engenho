//! What a DELETE asks for, read once from its query and its body.
//!
//! `DeleteOptions` comes as JSON from kubectl and as protobuf from a Go client
//! told to use it. Both are read here, so an option is never dropped for the
//! form it came in: a dry run that was dropped would be a delete.

use engenho_controllers::gc::{FOREGROUND_DELETION, ORPHAN_DEPENDENTS};
use engenho_store::Revision;
use engenho_types::client::PropagationPolicy;
use serde_json::Value;

use crate::error::ApiError;

/// Under what conditions an object goes, and what becomes of what it made.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Removal {
    /// The revision it must still be at.
    pub expected: Option<Revision>,
    /// The uid it must have.
    pub uid: Option<String>,
    /// What becomes of what it made; `None` leaves the object's finalizers as
    /// they are, and the collector takes the rest behind it.
    pub dependents: Option<PropagationPolicy>,
    /// How many seconds its machine has to stop a pod; `None` leaves it to the
    /// pod, and 0 waits for no machine.
    pub grace_seconds: Option<u32>,
}

/// A request's `DeleteOptions` as JSON, or `None` when it carries none.
///
/// A body that is neither form is no options, as it always was.
///
/// # Errors
/// [`ApiError::BadRequest`] for a protobuf frame that cannot be read.
pub(crate) fn options(body: &[u8]) -> Result<Option<Value>, ApiError> {
    if body.starts_with(&engenho_kube_proto::PROTOBUF_MAGIC) {
        return crate::proto_transcode::decode(body)
            .map(|decoded| Some(decoded.value))
            .map_err(|e| ApiError::BadRequest(e.to_string()));
    }
    Ok(serde_json::from_slice(body).ok())
}

fn policy(asked: &str) -> Result<PropagationPolicy, ApiError> {
    match asked {
        "Background" => Ok(PropagationPolicy::Background),
        "Foreground" => Ok(PropagationPolicy::Foreground),
        "Orphan" => Ok(PropagationPolicy::Orphan),
        other => Err(ApiError::Invalid(
            [
                "DeleteOptions.meta.k8s.io \"\" is invalid: propagationPolicy: Unsupported value: \"",
                other,
                "\": supported values: \"Foreground\", \"Background\", \"Orphan\"",
            ]
            .concat(),
        )),
    }
}

/// The `gracePeriodSeconds` of a request's options.
///
/// # Errors
/// [`ApiError::Invalid`] for one below zero.
fn grace(options: &Value) -> Result<Option<u32>, ApiError> {
    match options.get("gracePeriodSeconds").and_then(Value::as_i64) {
        None => Ok(None),
        Some(seconds) => u32::try_from(seconds).map(Some).map_err(|_| {
            ApiError::Invalid(
                "DeleteOptions.meta.k8s.io \"\" is invalid: gracePeriodSeconds: must be greater \
                 than or equal to 0"
                    .to_string(),
            )
        }),
    }
}

impl Removal {
    /// A delete that asks only for this revision.
    #[must_use]
    pub fn at(expected: Option<Revision>) -> Self {
        Self {
            expected,
            ..Self::default()
        }
    }

    /// Read what a DELETE asks for. `expected` is the query's precondition,
    /// `query_policy` its `propagationPolicy` and `query_grace` its
    /// `gracePeriodSeconds`; the body speaks first.
    ///
    /// # Errors
    /// [`ApiError::BadRequest`] for a body or a revision that cannot be read,
    /// and [`ApiError::Invalid`] for a policy nobody knows.
    pub fn asked(
        expected: Option<Revision>,
        query_policy: Option<&str>,
        query_grace: Option<u32>,
        body: &[u8],
    ) -> Result<Self, ApiError> {
        let options = options(body)?.unwrap_or_default();
        let text = |at: &str| {
            options
                .pointer(at)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        };
        let revision = match text("/preconditions/resourceVersion") {
            Some(rv) => Some(Revision(rv.parse().map_err(|_| {
                ApiError::BadRequest(["invalid resourceVersion precondition: ", rv].concat())
            })?)),
            None => expected,
        };
        let asked = text("/propagationPolicy").or(query_policy.filter(|p| !p.is_empty()));
        let orphans = options.get("orphanDependents").and_then(Value::as_bool);
        let dependents = match (asked, orphans) {
            (Some(_), Some(_)) => {
                return Err(ApiError::Invalid(
                    "DeleteOptions.meta.k8s.io \"\" is invalid: propagationPolicy: Invalid value: \
                     orphanDependents and deletionPropagation cannot be both set"
                        .to_string(),
                ));
            }
            (Some(asked), None) => Some(policy(asked)?),
            (None, Some(true)) => Some(PropagationPolicy::Orphan),
            (None, Some(false)) => Some(PropagationPolicy::Background),
            (None, None) => None,
        };
        Ok(Self {
            expected: revision,
            uid: text("/preconditions/uid").map(str::to_owned),
            dependents,
            grace_seconds: grace(&options)?.or(query_grace),
        })
    }

    /// The finalizers `object` needs before it is deleted, or `None` when it
    /// has them. An object that is already going keeps what it was given.
    pub(crate) fn finalizers(&self, object: &Value) -> Option<Vec<Value>> {
        let wanted = match self.dependents? {
            PropagationPolicy::Background => None,
            PropagationPolicy::Foreground => Some(FOREGROUND_DELETION),
            PropagationPolicy::Orphan => Some(ORPHAN_DEPENDENTS),
        };
        if object
            .pointer("/metadata/deletionTimestamp")
            .is_some_and(|at| !at.is_null())
        {
            return None;
        }
        let have = object
            .pointer("/metadata/finalizers")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let ours = |f: &Value| matches!(f.as_str(), Some(f) if f == FOREGROUND_DELETION || f == ORPHAN_DEPENDENTS);
        let next: Vec<Value> = have
            .iter()
            .filter(|f| !ours(f) || f.as_str() == wanted)
            .cloned()
            .chain(
                wanted
                    .filter(|w| !have.iter().any(|f| f.as_str() == Some(w)))
                    .map(Value::from),
            )
            .collect();
        (next != have).then_some(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn asked(query: Option<&str>, body: &Value) -> Result<Removal, ApiError> {
        Removal::asked(None, query, None, &serde_json::to_vec(body).unwrap())
    }

    /// `DeleteOptions` as client-go frames it: `runtime.Unknown` around the
    /// message, `propagationPolicy` (4) and `dryRun` (5).
    fn framed(policy: &str, dry_run: &str) -> Vec<u8> {
        fn field(tag: u8, bytes: &[u8]) -> Vec<u8> {
            let mut out = vec![tag, u8::try_from(bytes.len()).unwrap()];
            out.extend_from_slice(bytes);
            out
        }
        let type_meta = [field(0x0a, b"v1"), field(0x12, b"DeleteOptions")].concat();
        let options = [
            field(0x22, policy.as_bytes()),
            field(0x2a, dry_run.as_bytes()),
        ]
        .concat();
        [
            engenho_kube_proto::PROTOBUF_MAGIC.to_vec(),
            field(0x0a, &type_meta),
            field(0x12, &options),
        ]
        .concat()
    }

    #[test]
    fn options_say_the_same_in_either_form() {
        let body = framed("Orphan", "All");
        assert_eq!(
            Removal::asked(None, None, None, &body).unwrap().dependents,
            Some(PropagationPolicy::Orphan)
        );
        assert!(
            crate::params::DryRun::for_delete(None, &body)
                .unwrap()
                .is_dry()
        );
        let mut broken = engenho_kube_proto::PROTOBUF_MAGIC.to_vec();
        broken.push(0xff);
        assert!(Removal::asked(None, None, None, &broken).is_err());
    }

    #[test]
    fn every_option_is_read_and_a_word_nobody_knows_is_refused() {
        let all = asked(
            None,
            &json!({"propagationPolicy": "Foreground", "gracePeriodSeconds": 7,
                "preconditions": {"uid": "u", "resourceVersion": "7"}}),
        )
        .unwrap();
        assert_eq!(
            all,
            Removal {
                expected: Some(Revision(7)),
                uid: Some("u".into()),
                dependents: Some(PropagationPolicy::Foreground),
                grace_seconds: Some(7),
            }
        );
        assert_eq!(asked(None, &json!({})).unwrap(), Removal::default());
        let query = asked(Some("Orphan"), &json!({})).unwrap();
        assert_eq!(query.dependents, Some(PropagationPolicy::Orphan));
        let old = asked(None, &json!({"orphanDependents": true})).unwrap();
        assert_eq!(old.dependents, Some(PropagationPolicy::Orphan));
        for bad in [
            json!({"propagationPolicy": "orphan"}),
            json!({"propagationPolicy": "Orphan", "orphanDependents": true}),
            json!({"preconditions": {"resourceVersion": "x"}}),
            json!({"gracePeriodSeconds": -1}),
        ] {
            assert!(asked(None, &bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_policy_is_carried_by_one_finalizer_and_others_stay() {
        let how = |dependents| Removal {
            dependents,
            ..Removal::default()
        };
        let object = |finalizers: Value| json!({"metadata": {"finalizers": finalizers}});
        let orphan = how(Some(PropagationPolicy::Orphan));
        assert_eq!(
            orphan.finalizers(&object(json!(["x/y", FOREGROUND_DELETION]))),
            Some(vec![json!("x/y"), json!(ORPHAN_DEPENDENTS)])
        );
        assert_eq!(orphan.finalizers(&object(json!([ORPHAN_DEPENDENTS]))), None);
        let background = how(Some(PropagationPolicy::Background));
        assert_eq!(background.finalizers(&object(json!(["x/y"]))), None);
        assert_eq!(
            background.finalizers(&object(json!([ORPHAN_DEPENDENTS]))),
            Some(vec![])
        );
        assert_eq!(
            how(None).finalizers(&object(json!([ORPHAN_DEPENDENTS]))),
            None
        );
        let going = json!({"metadata": {"deletionTimestamp": "2026-01-01T00:00:00Z"}});
        assert_eq!(orphan.finalizers(&going), None);
    }
}
