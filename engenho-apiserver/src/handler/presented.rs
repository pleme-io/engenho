//! What a handler shows of a custom kind whose versions are one set of
//! objects ([`engenho_controllers::crd_conversion`]): the store holds each
//! object once, and the conversion is done here, on the way out and on the
//! way in. Everything between, a patch, the schema, admission, sees the
//! object in the version the client asked in.

use engenho_controllers::crd_conversion::{Converter, KindVersions, api_version};
use engenho_store::command::{Reason, ResourceCommand, ResourceOp};
use engenho_store::{Revision, resource::ResourceKey};
use serde_json::Value;
use std::sync::Arc;

use super::{ResourceHandler, StoreBackedHandler};
use crate::error::ApiError;

const STATUS_ATTEMPTS: usize = 5;

/// A kind's versions and what converts between them.
#[derive(Clone)]
pub(super) struct Presented {
    pub(super) versions: KindVersions,
    pub(super) converter: Arc<Converter>,
}

impl StoreBackedHandler {
    /// Serve this version as one face of a kind kept once.
    #[must_use]
    pub fn with_versions(mut self, versions: KindVersions, converter: Arc<Converter>) -> Self {
        self.presented = Some(Presented {
            versions,
            converter,
        });
        self
    }

    /// `key` as the client named it.
    pub(super) fn asked_key(&self, key: &ResourceKey) -> ResourceKey {
        ResourceKey {
            version: self.version.clone(),
            ..key.clone()
        }
    }

    async fn turned(
        &self,
        written_in: &str,
        into: &str,
        mut objects: Vec<Value>,
    ) -> Result<Vec<Value>, ApiError> {
        let Some(presented) = &self.presented else {
            return Ok(objects);
        };
        for object in objects.iter_mut().filter_map(Value::as_object_mut) {
            object
                .entry("apiVersion")
                .or_insert_with(|| api_version(&self.group, written_in).into());
            object
                .entry("kind")
                .or_insert_with(|| self.kind.clone().into());
        }
        presented
            .converter
            .convert(
                &presented.versions.strategy,
                &api_version(&self.group, into),
                objects,
            )
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))
    }

    /// Stored objects, in the version this handler serves.
    pub(super) async fn all_shown(&self, objects: Vec<Value>) -> Result<Vec<Value>, ApiError> {
        self.turned(self.kept_version(), &self.version, objects)
            .await
    }

    pub(super) async fn entries_shown(
        &self,
        entries: Vec<(ResourceKey, Value)>,
    ) -> Result<Vec<(ResourceKey, Value)>, ApiError> {
        if self.presented.is_none() {
            return Ok(entries);
        }
        let (keys, objects): (Vec<_>, Vec<_>) = entries.into_iter().unzip();
        Ok(keys
            .into_iter()
            .zip(self.all_shown(objects).await?)
            .collect())
    }

    pub(super) async fn one_shown(&self, object: Value) -> Result<Value, ApiError> {
        one(self.all_shown(vec![object]).await?)
    }

    /// An object a client sent, in the version it is stored in.
    pub(super) async fn as_stored(&self, object: Value) -> Result<Value, ApiError> {
        let Some(presented) = &self.presented else {
            return Ok(object);
        };
        one(self
            .turned(&self.version, &presented.versions.stored, vec![object])
            .await?)
    }

    /// Write `.status` through this version. `edit` is given the object as
    /// this version shows it and answers it with the new status.
    ///
    /// The whole object is written and not its status alone: the one that is
    /// there may still be in an older version, and half of it in another
    /// would be neither.
    pub(super) async fn write_shown_status(
        &self,
        key: &ResourceKey,
        name: &str,
        pinned: Option<Revision>,
        edit: impl Fn(&Value) -> Result<Value, ApiError>,
    ) -> Result<Value, ApiError> {
        for _ in 0..STATUS_ATTEMPTS {
            let (live, meta) = self
                .store
                .get_with_meta(key)
                .await
                .ok_or_else(|| ApiError::NotFound([self.kind.as_str(), "/", name].concat()))?;
            if pinned.is_some_and(|rv| rv != meta.mod_revision) {
                break;
            }
            let shown = self.one_shown(live).await?;
            let status = edit(&shown)?.get("status").cloned();
            let mut next = shown;
            if let Some(next) = next.as_object_mut() {
                match status.filter(|s| !s.is_null()) {
                    Some(status) => next.insert("status".into(), status),
                    None => next.remove("status"),
                };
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
                return self.get(key.namespace.as_deref(), name).await;
            }
        }
        Err(self.rv_conflict(name, pinned))
    }
}

fn one(objects: Vec<Value>) -> Result<Value, ApiError> {
    objects
        .into_iter()
        .next()
        .ok_or_else(|| ApiError::Internal("a conversion lost its object".into()))
}
