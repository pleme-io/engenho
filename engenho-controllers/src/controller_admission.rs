//! What a controller writes is put to the webhooks as what a client writes is.
//!
//! engenho's controllers write to the store and never pass the apiserver, so
//! a guard on pods saw the pod somebody made by hand and none of the ones a
//! Deployment made. Upstream's controllers are clients like any other; here
//! the one place they write through asks first, under the name upstream's
//! controller has.
//!
//! A status is written in many places, by the kubelet and the scheduler too,
//! so what is asked about it is asked where they all meet: [`StatusAdmission`]
//! stands before the store.

use std::sync::{Arc, Weak};

use async_trait::async_trait;
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::patch_apply::{Gvk, MockPatchEnv, PatchBody, apply};
use engenho_store::resource::ResourceKey;
use engenho_store::{Guard, StoreMesh};
use engenho_types::auth::UserInfo;
use serde_json::{Value, json};

use crate::admission::{
    AdmissionAction, AdmissionChain, AdmissionDecision, AdmissionRequest, Under,
};
use crate::error::ControllerError;

/// The object `command` makes of `current`, when it is one that writes an
/// object and it can be told.
fn after(command: &ResourceCommand, current: &Value) -> Option<Value> {
    match command {
        ResourceCommand::Put { value, .. } => Some(value.clone()),
        ResourceCommand::Patch {
            key,
            patch,
            patch_type,
            ..
        } => {
            let body = PatchBody::from_raw(*patch_type, patch.clone()).ok()?;
            let kind = Gvk::from(key);
            apply(*patch_type, current, &body, &MockPatchEnv::new(), &kind).ok()
        }
        _ => None,
    }
}

/// Puts a status engenho writes itself to what guards that kind's `status`,
/// as a client's is.
///
/// It holds the chain weakly: the chain reads the store that owns this, and
/// once the chain is gone nothing is asked.
pub struct StatusAdmission(Weak<AdmissionChain>);

impl StatusAdmission {
    /// `chain` is asked for as long as somebody else keeps it.
    #[must_use]
    pub fn new(chain: &Arc<AdmissionChain>) -> Self {
        Self(Arc::downgrade(chain))
    }
}

/// Who writes a status, as upstream would name them.
fn who(key: &ResourceKey, reason: Reason, current: &Value) -> UserInfo {
    let node = match (key.kind.as_str(), key.group.as_str()) {
        ("Node", "") => Some(key.name.as_str()),
        ("Pod", "") => current.pointer("/spec/nodeName").and_then(Value::as_str),
        _ => None,
    };
    let (username, group) = match (reason, node) {
        (Reason::Scheduler, _) => ("system:kube-scheduler".to_string(), None),
        (_, Some(node)) => (["system:node:", node].concat(), Some("system:nodes")),
        (_, None) => ("system:kube-controller-manager".to_string(), None),
    };
    UserInfo {
        username,
        groups: group
            .into_iter()
            .chain(["system:authenticated"])
            .map(String::from)
            .collect(),
        ..UserInfo::default()
    }
}

#[async_trait]
impl Guard for StatusAdmission {
    async fn admitted(
        &self,
        store: &StoreMesh,
        command: ResourceCommand,
    ) -> Result<ResourceCommand, String> {
        let (ResourceCommand::Put {
            key,
            expected,
            reason: reason @ (Reason::Controller | Reason::Scheduler),
            ..
        }
        | ResourceCommand::Patch {
            key,
            expected,
            reason: reason @ (Reason::Controller | Reason::Scheduler),
            ..
        }) = &command
        else {
            return Ok(command);
        };
        let Some(chain) = self.0.upgrade() else {
            return Ok(command);
        };
        let Some((current, meta)) = store.get_with_meta(key).await else {
            return Ok(command);
        };
        let Some(mut after) = after(&command, &current) else {
            return Ok(command);
        };
        let Some(status) = after.get("status") else {
            return Ok(command);
        };
        if current.get("status") == Some(status) {
            return Ok(command);
        }
        let mut shown = current.clone();
        shown["status"] = status.clone();
        let request = AdmissionRequest {
            under: Some(Under {
                subresource: "status",
                sends: None,
            }),
            dry_run: false,
            action: AdmissionAction::Patch,
            key: key.clone(),
            value: Some(shown),
            user_info: who(key, *reason, &current),
            current: Some(current),
        };
        match chain.review(request).await {
            AdmissionDecision::Deny(why)
            | AdmissionDecision::Refused(_, why)
            | AdmissionDecision::Unanswered(why) => Err(why),
            AdmissionDecision::Mutate(new) if new.get("status") != after.get("status") => {
                after["status"] = new.get("status").cloned().unwrap_or_default();
                Ok(ResourceCommand::Put {
                    key: key.clone(),
                    value: after,
                    expected: expected.or(Some(meta.mod_revision)),
                    reason: *reason,
                })
            }
            AdmissionDecision::Allow | AdmissionDecision::Mutate(_) => Ok(command),
        }
    }
}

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
                ref key,
                expected,
                reason,
                ..
            } => {
                let changed = match store.get_with_meta(key).await {
                    Some((current, meta)) => match after(&command, &current) {
                        Some(after) => self
                            .ask(AdmissionAction::Patch, key, Some(&after), Some(current))
                            .await?
                            .map(|value| (value, meta.mod_revision)),
                        None => None,
                    },
                    None => None,
                };
                Ok(match changed {
                    Some((value, at)) => ResourceCommand::Put {
                        key: key.clone(),
                        value,
                        expected: expected.or(Some(at)),
                        reason,
                    },
                    None => command,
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
