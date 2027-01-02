//! An object of any kind, carried as the JSON it is.
//!
//! It is handed on whole: a field the client does not know, such as an owner,
//! is neither read nor lost.

use std::borrow::Cow;
use std::marker::PhantomData;

use engenho_types::kind::KubeResource;
pub use engenho_types::kind::{GroupVersionKind, GroupVersionResource, Scope};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Where a kind is served.
pub trait Known: Clone + Send + Sync + 'static {
    /// Its group, version and kind.
    const GVK: GroupVersionKind;
    /// Its group, version and plural.
    const GVR: GroupVersionResource;
    /// Whether it is in a namespace.
    const SCOPE: Scope;
}

/// One object of a kind.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(transparent, bound = "")]
pub struct Thing<K> {
    value: Value,
    #[serde(skip)]
    kind: PhantomData<K>,
}

impl<K> Thing<K> {
    /// The object as the API holds it.
    #[must_use]
    pub const fn value(&self) -> &Value {
        &self.value
    }

    /// The text at a JSON pointer, or none of it.
    #[must_use]
    pub fn text(&self, at: &str) -> &str {
        self.value
            .pointer(at)
            .and_then(Value::as_str)
            .unwrap_or_default()
    }

    /// The text at a JSON pointer, unless there is none.
    #[must_use]
    pub fn some(&self, at: &str) -> Option<&str> {
        Some(self.text(at)).filter(|text| !text.is_empty())
    }
}

impl<K> From<Value> for Thing<K> {
    fn from(value: Value) -> Self {
        Self {
            value,
            kind: PhantomData,
        }
    }
}

impl<K: Known> KubeResource for Thing<K> {
    const GVK: GroupVersionKind = K::GVK;
    const GVR: GroupVersionResource = K::GVR;
    const SCOPE: Scope = K::SCOPE;

    fn name(&self) -> Cow<'_, str> {
        self.text("/metadata/name").into()
    }

    fn namespace(&self) -> Option<Cow<'_, str>> {
        self.some("/metadata/namespace").map(Cow::from)
    }

    fn resource_version(&self) -> Option<Cow<'_, str>> {
        self.some("/metadata/resourceVersion").map(Cow::from)
    }
}

/// A kind that is served as `v1` of its group: its name, its group, its plural
/// and whether it is in a namespace.
#[macro_export]
macro_rules! known_kind {
    ($(#[$doc:meta])* $name:ident $group:literal $resource:literal $scope:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug)]
        pub struct $name;

        impl $crate::thing::Known for $name {
            const GVK: $crate::thing::GroupVersionKind = $crate::thing::GroupVersionKind {
                group: $group,
                version: "v1",
                kind: stringify!($name),
            };
            const GVR: $crate::thing::GroupVersionResource = $crate::thing::GroupVersionResource {
                group: $group,
                version: "v1",
                resource: $resource,
            };
            const SCOPE: $crate::thing::Scope = $crate::thing::Scope::$scope;
        }
    };
}
