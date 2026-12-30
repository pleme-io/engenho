//! What a handler shows of a custom kind whose versions are one set of
//! objects ([`engenho_controllers::crd_conversion`]): the store holds each
//! object once, and the conversion is done here, on the way out and on the
//! way in. Everything between, a patch, the schema, admission, sees the
//! object in the version the client asked in.

use engenho_controllers::crd_conversion::{Converter, KindVersions, api_version};
use engenho_store::resource::ResourceKey;
use serde_json::Value;
use std::sync::Arc;

use super::{ResourceHandler, StoreBackedHandler};
use crate::error::ApiError;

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
            group: self.group.clone(),
            version: self.version.clone(),
            ..key.clone()
        }
    }

    async fn turned(
        &self,
        written_in: String,
        into: &str,
        mut objects: Vec<Value>,
    ) -> Result<Vec<Value>, ApiError> {
        let Some(presented) = &self.presented else {
            return Ok(objects);
        };
        for object in objects.iter_mut().filter_map(Value::as_object_mut) {
            object
                .entry("apiVersion")
                .or_insert_with(|| written_in.clone().into());
            object
                .entry("kind")
                .or_insert_with(|| self.kind.clone().into());
        }
        presented
            .converter
            .convert(&presented.versions.strategy, into, objects)
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))
    }

    /// Stored objects, in the version this handler serves.
    pub(super) async fn all_shown(&self, objects: Vec<Value>) -> Result<Vec<Value>, ApiError> {
        let kept = api_version(self.kept_group(), self.kept_version());
        let served = api_version(&self.group, &self.version);
        let mut shown = self.turned(kept, &served, objects).await?;
        // A default a schema was given after an object was stored is that
        // object's too.
        if let Some(schema) = self.crd_schema.as_ref().filter(|_| self.fills_on_read) {
            for object in &mut shown {
                crate::schema_validation::apply_defaults(schema, object);
            }
        }
        Ok(shown)
    }

    pub(super) async fn entries_shown(
        &self,
        entries: Vec<(ResourceKey, Value)>,
    ) -> Result<Vec<(ResourceKey, Value)>, ApiError> {
        if self.presented.is_none() && !self.fills_on_read {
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
        let served = api_version(&self.group, &self.version);
        let stored = api_version(self.kept_group(), &presented.versions.stored);
        one(self.turned(served, &stored, vec![object]).await?)
    }
}

fn one(objects: Vec<Value>) -> Result<Value, ApiError> {
    objects
        .into_iter()
        .next()
        .ok_or_else(|| ApiError::Internal("a conversion lost its object".into()))
}
