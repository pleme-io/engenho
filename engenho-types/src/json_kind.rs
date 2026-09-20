//! The name of a JSON value's shape, for an error that has to say what it
//! found without carrying the value itself.
//!
//! Every reader of an opaque object ([`SpecInt`](crate::SpecInt), the
//! `metadata`/`spec` accessors in `engenho-controllers`, the
//! `initContainers[].restartPolicy` rule in
//! [`curated_enums`](crate::curated_enums)) hits the same moment: the field
//! is present and is not the shape the field is defined to have. The error
//! then has to name what was there. Naming it with the VALUE is unbounded —
//! a whole object can sit in that slot — so what is carried is this bounded,
//! closed name of its shape.
//!
//! It lives in engenho-types because the shape of a JSON value is a fact
//! about the wire, not about any one consumer. It was written first in
//! `engenho-controllers::meta`, which now re-exports it, so every existing
//! `engenho_controllers::JsonKind` path still resolves to this type.
//!
//! There is no `Null` arm. Every reader in the tree treats a JSON `null` the
//! way upstream's Go decoder does — as the field being empty, which is the
//! field's absent case and never a type error — so null is reported by
//! [`JsonKind::of`] as `None` rather than as a kind.

use std::fmt;

use serde_json::Value;

/// The JSON type found where a differently-shaped value was required.
///
/// There is no `Null` arm: null is the empty case, never a type error, so it
/// is never reported. See the module docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonKind {
    /// `true` / `false`.
    Bool,
    /// Any JSON number, integer or float.
    Number,
    /// A JSON string.
    String,
    /// A JSON array.
    Array,
    /// A JSON object.
    Object,
}

impl JsonKind {
    /// The kind of `value`; `None` for `null`, which is never reported.
    #[must_use]
    pub const fn of(value: &Value) -> Option<Self> {
        match value {
            Value::Null => None,
            Value::Bool(_) => Some(Self::Bool),
            Value::Number(_) => Some(Self::Number),
            Value::String(_) => Some(Self::String),
            Value::Array(_) => Some(Self::Array),
            Value::Object(_) => Some(Self::Object),
        }
    }
}

impl fmt::Display for JsonKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Bool => "a boolean",
            Self::Number => "a number",
            Self::String => "a string",
            Self::Array => "an array",
            Self::Object => "an object",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn every_non_null_shape_has_a_name_and_null_has_none() {
        assert_eq!(JsonKind::of(&Value::Null), None, "null is the empty case");
        for (value, kind, named) in [
            (json!(true), JsonKind::Bool, "a boolean"),
            (json!(1), JsonKind::Number, "a number"),
            (json!("s"), JsonKind::String, "a string"),
            (json!([]), JsonKind::Array, "an array"),
            (json!({}), JsonKind::Object, "an object"),
        ] {
            assert_eq!(JsonKind::of(&value), Some(kind), "{value}");
            assert_eq!(kind.to_string(), named, "{value}");
        }
    }
}
