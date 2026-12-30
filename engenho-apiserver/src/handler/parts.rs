//! Writes to a part of an object: its `/status` and its `/scale`.
//!
//! One road for both: the object as this version shows it, the edit cut down
//! to the part it may touch, the admission chain, then one write that holds
//! only if the object is still the one that was read.

use engenho_controllers::admission::{AdmissionAction, AdmissionDecision, Under};
use engenho_controllers::reads::gvk;
use engenho_store::command::{Reason, ResourceCommand, ResourceOp};
use engenho_store::{Revision, resource::ResourceKey};
use engenho_types::auth::UserInfo;
use serde_json::Value;

use super::{DryRun, ResourceHandler, StoreBackedHandler, admission_request, inject_type_meta};
use crate::error::ApiError;
use crate::scale::project_scale;

const ATTEMPTS: usize = 5;

/// Which part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Part {
    Status,
    Scale,
    /// The conditions of a status, which is what an approver may say.
    Approval,
    /// A Namespace's `spec.finalizers`.
    Finalize,
    /// A pod's `spec.ephemeralContainers`.
    EphemeralContainers,
}

/// What of an object's metadata a write of its status may change, as upstream
/// lets it.
const SAID_WITH_A_STATUS: [&str; 3] = ["annotations", "labels", "finalizers"];

impl Part {
    fn under(self) -> Under {
        match self {
            Self::Status => Under {
                subresource: "status",
                sends: None,
            },
            Self::EphemeralContainers => Under {
                subresource: "ephemeralcontainers",
                sends: None,
            },
            Self::Scale => Under {
                subresource: "scale",
                sends: Some(gvk("autoscaling", "v1", "Scale")),
            },
            Self::Approval => Under {
                subresource: "approval",
                sends: None,
            },
            Self::Finalize => Under {
                subresource: "finalize",
                sends: None,
            },
            Self::EphemeralContainers => Under {
                subresource: "ephemeralcontainers",
                sends: None,
            },
        }
    }

    /// `object` as it is sent to and from this part.
    fn view(self, object: &Value) -> Result<Value, ApiError> {
        match self {
            Self::Status | Self::Approval | Self::Finalize | Self::EphemeralContainers => {
                Ok(object.clone())
            }
            Self::Scale => {
                let mut scale = serde_json::to_value(project_scale(object)?)
                    .map_err(|e| ApiError::Internal(e.to_string()))?;
                if let Some(fields) = scale.as_object_mut() {
                    fields.insert("apiVersion".into(), "autoscaling/v1".into());
                    fields.insert("kind".into(), "Scale".into());
                }
                Ok(scale)
            }
        }
    }

    /// `object` with this part, and nothing else, taken from `from`.
    fn taken(self, from: &Value, object: &Value) -> Value {
        let mut object = object.clone();
        let (section, name) = match self {
            Self::Status => (None, "status"),
            Self::Scale => (Some("spec"), "replicas"),
            Self::Approval => (Some("status"), "conditions"),
            Self::Finalize => (Some("spec"), "finalizers"),
            Self::EphemeralContainers => (Some("spec"), "ephemeralContainers"),
        };
        let part = section
            .map_or(Some(from), |s| from.get(s))
            .and_then(|s| s.get(name));
        let at = match section {
            None => object.as_object_mut(),
            Some(section) => object.as_object_mut().and_then(|o| {
                o.entry(section)
                    .or_insert_with(|| Value::Object(serde_json::Map::new()))
                    .as_object_mut()
            }),
        };
        if let Some(at) = at {
            match part.filter(|p| !p.is_null()) {
                Some(part) => {
                    at.insert(name.into(), part.clone());
                }
                None => {
                    at.remove(name);
                }
            }
        }
        object
    }

    /// The labels, annotations and finalizers that came with a status.
    fn with_what_was_said_of_it(from: &Value, mut object: Value) -> Value {
        if let Some(meta) = object.get_mut("metadata").and_then(Value::as_object_mut) {
            for name in SAID_WITH_A_STATUS {
                match from.pointer(&["/metadata/", name].concat()) {
                    Some(said) if !said.is_null() => meta.insert(name.into(), said.clone()),
                    _ => meta.remove(name),
                };
            }
        }
        object
    }
}

/// Fields of a container that one added to a running pod cannot have.
const NOT_EPHEMERAL: [&str; 6] = [
    "ports",
    "livenessProbe",
    "readinessProbe",
    "startupProbe",
    "lifecycle",
    "resources",
];

/// Whether `next` only adds ephemeral containers to those of the pod `was`,
/// each whole and under a name of its own.
pub(super) fn only_added(name: &str, was: &Value, next: &Value) -> Result<(), ApiError> {
    let of = |pod: &Value, list: &str| {
        pod.pointer(&["/spec/", list].concat())
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
    };
    let refused = |why: &str| {
        let what = [
            "Pod \"",
            name,
            "\" is invalid: spec.ephemeralContainers: ",
            why,
        ];
        Err(ApiError::Invalid(what.concat()))
    };
    let (before, after) = (
        of(was, "ephemeralContainers"),
        of(next, "ephemeralContainers"),
    );
    let named = |c: &Value| c.get("name").and_then(Value::as_str).map(str::to_string);
    for old in &before {
        if !after.contains(old) {
            return refused("existing ephemeral containers may not be removed or changed");
        }
    }
    let mut taken: Vec<String> = ["initContainers", "containers"]
        .iter()
        .flat_map(|list| of(was, list))
        .filter_map(|c| named(&c))
        .collect();
    let targets = taken.clone();
    for container in &after {
        let Some(own) = named(container).filter(|n| !n.is_empty()) else {
            return refused("a name is required");
        };
        if taken.contains(&own) {
            return refused(&["duplicate name \"", &own, "\""].concat());
        }
        taken.push(own);
        let text = |field: &str| container.get(field).and_then(Value::as_str);
        if text("image").is_none_or(str::is_empty) {
            return refused("an image is required");
        }
        if let Some(target) = text("targetContainerName").filter(|t| !t.is_empty())
            && !targets.iter().any(|c| c == target)
        {
            return refused(&["targetContainerName \"", target, "\" is not found"].concat());
        }
        for field in NOT_EPHEMERAL {
            let there = container.get(field).filter(|v| !v.is_null());
            if there.is_some_and(|v| *v != serde_json::json!({}) && *v != serde_json::json!([])) {
                return refused(&[field, " is forbidden"].concat());
            }
        }
    }
    Ok(())
}

/// A request to a door of an object, one that is not a write of the object:
/// an exec, an eviction, a token.
#[derive(Clone, Debug)]
pub struct Door {
    #[allow(missing_docs)]
    pub action: AdmissionAction,
    #[allow(missing_docs)]
    pub under: Under,
    /// What is sent there.
    pub sent: Value,
}

impl StoreBackedHandler {
    /// Put `door` to the admission chain. What comes back is what was sent,
    /// as the chain left it.
    pub(super) async fn admit_door(
        &self,
        key: &ResourceKey,
        door: Door,
        user_info: &UserInfo,
        dry_run: DryRun,
    ) -> Result<Value, ApiError> {
        let Some(chain) = &self.admission else {
            return Ok(door.sent);
        };
        let mut request = admission_request(
            door.action,
            &self.asked_key(key),
            Some(door.sent.clone()),
            None,
            user_info,
            dry_run,
        );
        request.under = Some(door.under);
        match chain.review(request).await {
            AdmissionDecision::Allow => Ok(door.sent),
            AdmissionDecision::Mutate(admitted) => Ok(admitted),
            AdmissionDecision::Deny(reason) => Err(ApiError::Forbidden(reason)),
            AdmissionDecision::Refused(why, said) => Err(ApiError::refused(why, said)),
            AdmissionDecision::Unanswered(why) => Err(ApiError::Internal(why)),
        }
    }

    /// Write `part` of an object. `edit` is given the object as this version
    /// shows it and answers it with the part changed; whatever else it
    /// changes is left as it was.
    ///
    /// The whole object is written and not its part alone: a custom one may
    /// still be stored in an older version, and half of it in another would
    /// be neither.
    pub(super) async fn write_part(
        &self,
        key: &ResourceKey,
        part: Part,
        pinned: Option<Revision>,
        (user_info, dry_run): (&UserInfo, DryRun),
        edit: impl Fn(&Value) -> Result<Value, ApiError> + Send + Sync,
    ) -> Result<Value, ApiError> {
        for _ in 0..ATTEMPTS {
            let (live, meta) =
                self.store.get_with_meta(key).await.ok_or_else(|| {
                    ApiError::NotFound([self.kind.as_str(), "/", &key.name].concat())
                })?;
            if pinned.is_some_and(|rv| rv != meta.mod_revision) {
                break;
            }
            let shown = self.one_shown(live).await?;
            // A parent that has no such part to show is not written to.
            let was = part.view(&shown)?;
            let edited = edit(&shown)?;
            let mut next = part.taken(&edited, &shown);
            if matches!(part, Part::Status | Part::Approval) && self.crd_schema.is_none() {
                next = Part::with_what_was_said_of_it(&edited, next);
            }
            if let Some(chain) = &self.admission {
                let mut request = admission_request(
                    AdmissionAction::Patch,
                    &self.asked_key(key),
                    Some(part.view(&next)?),
                    Some(was),
                    user_info,
                    dry_run,
                );
                request.under = Some(part.under());
                next = match chain.review(request).await {
                    AdmissionDecision::Allow => next,
                    AdmissionDecision::Mutate(admitted) => part.taken(&admitted, &next),
                    AdmissionDecision::Deny(reason) => return Err(ApiError::Forbidden(reason)),
                    AdmissionDecision::Refused(why, said) => {
                        return Err(ApiError::refused(why, said));
                    }
                    AdmissionDecision::Unanswered(why) => return Err(ApiError::Internal(why)),
                };
            }
            if part == Part::Status && self.crd_schema.is_some() {
                self.default_and_validate(&mut next, &key.name, Some(&shown))?;
            }
            if dry_run.is_dry() {
                return Ok(inject_type_meta(&next, self.api_version(), &self.kind));
            }
            let result = self
                .store
                .propose(ResourceCommand::Put {
                    key: key.clone(),
                    value: self.as_stored(next).await?,
                    expected: Some(meta.mod_revision),
                    reason: Reason::Operator,
                })
                .await
                .map_err(ApiError::from)?;
            if result.op != ResourceOp::Conflict {
                return self.get(key.namespace.as_deref(), &key.name).await;
            }
        }
        Err(self.rv_conflict(&key.name, pinned))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn containers_are_added_to_a_pod_and_none_is_changed() {
        let pod = |ephemeral: Value| json!({ "spec": { "containers": [{ "name": "app" }], "ephemeralContainers": ephemeral } });
        let debug = json!({ "name": "d", "image": "x", "targetContainerName": "app" });
        let (none, one) = (pod(json!([])), pod(json!([debug.clone()])));
        assert!(only_added("p", &none, &one).is_ok());
        assert!(only_added("p", &one, &one).is_ok());
        for (was, next) in [
            (&one, none.clone()),
            (&one, pod(json!([{ "name": "d", "image": "y" }]))),
            (&none, pod(json!([{ "name": "app", "image": "x" }]))),
            (&none, pod(json!([{ "name": "d" }]))),
            (&none, pod(json!([debug.clone(), debug.clone()]))),
            (
                &none,
                pod(json!([{ "name": "d", "image": "x", "targetContainerName": "z" }])),
            ),
            (
                &none,
                pod(json!([{ "name": "d", "image": "x", "ports": [{ "containerPort": 1 }] }])),
            ),
        ] {
            assert!(only_added("p", was, &next).is_err(), "{next}");
        }
    }

    #[test]
    fn a_part_is_taken_and_nothing_beside_it() {
        let object = json!({ "spec": { "replicas": 1, "a": 1 }, "status": { "x": 1 } });
        let other = json!({ "spec": { "replicas": 3, "a": 2 }, "status": { "y": 1 } });
        assert_eq!(
            Part::Status.taken(&other, &object),
            json!({ "spec": { "replicas": 1, "a": 1 }, "status": { "y": 1 } })
        );
        assert_eq!(
            Part::Scale.taken(&other, &object),
            json!({ "spec": { "replicas": 3, "a": 1 }, "status": { "x": 1 } })
        );
        assert_eq!(
            Part::Status.taken(&json!({}), &object),
            json!({ "spec": { "replicas": 1, "a": 1 } })
        );
    }
}
