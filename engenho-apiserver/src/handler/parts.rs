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
}

impl Part {
    fn under(self) -> Under {
        match self {
            Self::Status => Under {
                subresource: "status",
                sends: None,
            },
            Self::Scale => Under {
                subresource: "scale",
                sends: Some(gvk("autoscaling", "v1", "Scale")),
            },
        }
    }

    /// `object` as it is sent to and from this part.
    fn view(self, object: &Value) -> Result<Value, ApiError> {
        match self {
            Self::Status => Ok(object.clone()),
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
        let (at, name) = match self {
            Self::Status => (object.as_object_mut(), "status"),
            Self::Scale => (
                object.get_mut("spec").and_then(Value::as_object_mut),
                "replicas",
            ),
        };
        let part = match self {
            Self::Status => from.get("status"),
            Self::Scale => from.pointer("/spec/replicas"),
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
            let mut next = part.taken(&edit(&shown)?, &shown);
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
                .map_err(|e| ApiError::StorageError(e.to_string()))?;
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
