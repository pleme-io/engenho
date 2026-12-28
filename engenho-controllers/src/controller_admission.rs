//! What a controller writes is put to the webhooks as what a client writes is.
//!
//! engenho's controllers write to the store and never pass the apiserver, so
//! a guard on pods saw the pod somebody made by hand and none of the ones a
//! Deployment made. Upstream's controllers are clients like any other; here
//! the one place they write through asks first, under the name upstream's
//! controller has.

use std::sync::Arc;

use engenho_store::StoreMesh;
use engenho_store::command::ResourceCommand;
use engenho_store::patch_apply::{Gvk, MockPatchEnv, PatchBody, apply};
use engenho_store::resource::ResourceKey;
use engenho_types::auth::UserInfo;
use serde_json::{Value, json};

use crate::admission::{AdmissionAction, AdmissionChain, AdmissionDecision, AdmissionRequest};
use crate::error::ControllerError;

/// Puts one controller's writes to `chain`.
#[derive(Clone)]
pub struct ControllerAdmission {
    chain: Arc<AdmissionChain>,
    who: UserInfo,
}

impl ControllerAdmission {
    /// `component` is the controller's upstream component name.
    #[must_use]
    pub fn new(chain: Arc<AdmissionChain>, component: &str) -> Self {
        let account = match component {
            "daemonset-controller" => "daemon-set-controller",
            other => other,
        };
        Self {
            chain,
            who: UserInfo {
                username: ["system:serviceaccount:kube-system:", account].concat(),
                groups: [
                    "system:serviceaccounts",
                    "system:serviceaccounts:kube-system",
                    "system:authenticated",
                ]
                .map(String::from)
                .to_vec(),
                ..UserInfo::default()
            },
        }
    }

    /// `command` as the webhooks leave it.
    ///
    /// # Errors
    /// [`ControllerError::Refused`] when one says no,
    /// [`ControllerError::Unanswered`] when one that had to answer did not.
    pub async fn admitted(
        &self,
        store: &StoreMesh,
        command: ResourceCommand,
    ) -> Result<ResourceCommand, ControllerError> {
        match command {
            ResourceCommand::Put {
                key,
                value,
                expected,
                reason,
            } => {
                let current = store.get(&key).await;
                let action = if current.is_some() {
                    AdmissionAction::Patch
                } else {
                    AdmissionAction::Put
                };
                let value = self
                    .ask(action, &key, Some(&value), current)
                    .await?
                    .unwrap_or(value);
                Ok(ResourceCommand::Put {
                    key,
                    value,
                    expected,
                    reason,
                })
            }
            ResourceCommand::Patch {
                key,
                patch,
                patch_type,
                apply: applying,
                expected,
                reason,
            } => {
                let changed = match store.get_with_meta(&key).await {
                    Some((current, meta)) => {
                        let gvk = Gvk::from(&key);
                        let after = PatchBody::from_raw(patch_type, patch.clone())
                            .ok()
                            .and_then(|body| {
                                apply(patch_type, &current, &body, &MockPatchEnv::new(), &gvk).ok()
                            });
                        match after {
                            Some(after) => self
                                .ask(AdmissionAction::Patch, &key, Some(&after), Some(current))
                                .await?
                                .map(|value| (value, meta.mod_revision)),
                            None => None,
                        }
                    }
                    None => None,
                };
                Ok(match changed {
                    Some((value, at)) => ResourceCommand::Put {
                        key,
                        value,
                        expected: expected.or(Some(at)),
                        reason,
                    },
                    None => ResourceCommand::Patch {
                        key,
                        patch,
                        patch_type,
                        apply: applying,
                        expected,
                        reason,
                    },
                })
            }
            ResourceCommand::Delete { ref key, .. } => {
                let current = store.get(key).await;
                self.ask(AdmissionAction::Delete, key, None, current)
                    .await?;
                Ok(command)
            }
            other => Ok(other),
        }
    }

    /// `Some` when a webhook changed the object. The key is the controller's:
    /// a webhook does not move an object to another name.
    async fn ask(
        &self,
        action: AdmissionAction,
        key: &ResourceKey,
        value: Option<&Value>,
        current: Option<Value>,
    ) -> Result<Option<Value>, ControllerError> {
        let request = AdmissionRequest {
            under: None,
            dry_run: false,
            action,
            key: key.clone(),
            value: value.cloned(),
            current,
            user_info: self.who.clone(),
        };
        match self.chain.review(request).await {
            AdmissionDecision::Deny(why) | AdmissionDecision::Refused(_, why) => {
                Err(ControllerError::Refused(why))
            }
            AdmissionDecision::Unanswered(why) => Err(ControllerError::Unanswered(why)),
            AdmissionDecision::Mutate(mut new) if Some(&new) != value => {
                if let Some(meta) = new.get_mut("metadata").and_then(Value::as_object_mut) {
                    meta.insert("name".into(), json!(key.name));
                    if let Some(namespace) = &key.namespace {
                        meta.insert("namespace".into(), json!(namespace));
                    }
                }
                Ok(Some(new))
            }
            AdmissionDecision::Allow | AdmissionDecision::Mutate(_) => Ok(None),
        }
    }
}
