//! The `OpenAPI` v3 documents of kinds the vendored ones do not hold: one for
//! each version of a group of custom kinds, which `kubectl explain` reads.
//!
//! A path says which kind it is of, and the components hold its schema and
//! what that schema refers to.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use serde_json::{Map, Value, json};

use crate::openapi_v2::{GVK_EXTENSION, OBJECT_META, definition_name};

/// Upstream's own words, which `kubectl explain` shows.
const API_VERSION_SAYS: &str = "APIVersion defines the versioned schema of this representation of an object. Servers should convert recognized schemas to the latest internal value, and may reject unrecognized values. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#resources";
const KIND_SAYS: &str = "Kind is a string value representing the REST resource this object represents. Servers may infer this from the endpoint the client submits requests to. Cannot be updated. In CamelCase. More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#types-kinds";

/// One custom kind, in one version.
pub struct CustomKind<'a> {
    pub group: &'a str,
    pub version: &'a str,
    pub kind: &'a str,
    pub plural: &'a str,
    pub namespaced: bool,
    pub schema: &'a Value,
}

const COMPONENT: &str = "#/components/schemas/";

/// `ObjectMeta` and every schema it refers to.
static METADATA: LazyLock<Map<String, Value>> = LazyLock::new(|| {
    let body = engenho_types::openapi_v3::document_for("", "v1").unwrap_or_default();
    let mut core: Value = serde_json::from_str(body).unwrap_or_default();
    let mut all = match core["components"]["schemas"].take() {
        Value::Object(all) => all,
        _ => Map::new(),
    };
    let mut wanted = vec![OBJECT_META.to_string()];
    let mut kept = Map::new();
    while let Some(name) = wanted.pop() {
        if let Some(schema) = all.remove(&name) {
            referred(&schema, &mut wanted);
            kept.insert(name, schema);
        }
    }
    kept
});

fn referred(schema: &Value, into: &mut Vec<String>) {
    match schema {
        Value::Object(fields) => {
            if let Some(name) = fields
                .get("$ref")
                .and_then(Value::as_str)
                .and_then(|r| r.strip_prefix(COMPONENT))
            {
                into.push(name.to_string());
            }
            fields.values().for_each(|v| referred(v, into));
        }
        Value::Array(items) => items.iter().for_each(|v| referred(v, into)),
        _ => {}
    }
}

/// The document of the version `kinds` are all in.
#[must_use]
pub fn document(git_version: &str, kinds: &[CustomKind<'_>]) -> Value {
    let mut paths = Map::new();
    let mut schemas = METADATA.clone();
    for one in kinds {
        let name = definition_name(one.group, one.version, one.kind);
        let mut root = version_root(one);
        if one.namespaced {
            root.push_str("/namespaces/{namespace}");
        }
        let of = json!({ "group": one.group, "version": one.version, "kind": one.kind });
        let path = [&root, "/", one.plural, "/{name}"].concat();
        paths.insert(path, read_one(one, &name, &of));
        schemas.insert(name, component(one.schema, &of));
    }
    json!({
        "openapi": "3.0.0",
        "info": { "title": "Kubernetes CRD Swagger", "version": git_version },
        "paths": paths,
        "components": { "schemas": schemas },
    })
}

fn version_root(one: &CustomKind<'_>) -> String {
    ["/apis/", one.group, "/", one.version].concat()
}

fn read_one(one: &CustomKind<'_>, name: &str, of: &Value) -> Value {
    let mut parameters = vec![json!({
        "name": "name", "in": "path", "required": true,
        "schema": { "type": "string", "uniqueItems": true }
    })];
    if one.namespaced {
        parameters.push(json!({
            "name": "namespace", "in": "path", "required": true,
            "schema": { "type": "string", "uniqueItems": true }
        }));
    }
    let schema = [COMPONENT, name].concat();
    let described = ["read the specified ", one.kind].concat();
    json!({
        "parameters": parameters,
        "get": {
            "description": described,
            "responses": {
                "200": {
                    "description": "OK",
                    "content": { "application/json": { "schema": { "$ref": schema } } }
                }
            },
            "x-kubernetes-action": "get",
            "x-kubernetes-group-version-kind": of,
        }
    })
}

/// A custom kind's schema with what every object has filled in.
fn component(schema: &Value, of: &Value) -> Value {
    let mut out = schema.as_object().cloned().unwrap_or_default();
    let metadata = [COMPONENT, OBJECT_META].concat();
    let properties = out
        .entry("properties")
        .or_insert_with(|| Value::Object(Map::new()));
    if let Value::Object(properties) = properties {
        for (field, says) in [("apiVersion", API_VERSION_SAYS), ("kind", KIND_SAYS)] {
            properties
                .entry(field)
                .or_insert_with(|| json!({ "type": "string", "description": says }));
        }
        properties.insert(
            "metadata".to_string(),
            json!({ "description": "Standard object's metadata.", "allOf": [{ "$ref": metadata }] }),
        );
    }
    out.insert(GVK_EXTENSION.to_string(), json!([of]));
    Value::Object(out)
}

/// What changes when a version's schemas do, for the index.
#[must_use]
pub fn hashes(kinds: &[CustomKind<'_>]) -> BTreeMap<(String, String), String> {
    let mut hashers: BTreeMap<(String, String), blake3::Hasher> = BTreeMap::new();
    for one in kinds {
        let hasher = hashers
            .entry((one.group.to_string(), one.version.to_string()))
            .or_default();
        let said = json!([one.kind, one.plural, one.namespaced]).to_string();
        hasher.update(said.as_bytes());
        hasher.update(one.schema.to_string().as_bytes());
    }
    hashers
        .into_iter()
        .map(|(at, hasher)| (at, hasher.finalize().to_hex().to_string()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_custom_kind_is_found_by_its_path_and_every_reference_leads_somewhere() {
        let schema = json!({
            "type": "object", "description": "A widget.",
            "properties": { "spec": { "type": "object" } }
        });
        let of = |namespaced| CustomKind {
            group: "x.example",
            version: "v1",
            kind: "Widget",
            plural: "widgets",
            namespaced,
            schema: &schema,
        };
        for (namespaced, path) in [
            (
                true,
                "/apis/x.example/v1/namespaces/{namespace}/widgets/{name}",
            ),
            (false, "/apis/x.example/v1/widgets/{name}"),
        ] {
            let said = document("v1.34.0", &[of(namespaced)]);
            let gvk = json!({ "group": "x.example", "version": "v1", "kind": "Widget" });
            assert_eq!(said["paths"][path]["get"][GVK_EXTENSION], gvk);
            let schemas = said["components"]["schemas"].as_object().unwrap();
            let widget = &schemas["example.x.v1.Widget"];
            assert_eq!(widget[GVK_EXTENSION], json!([gvk]));
            assert_eq!(widget["description"], "A widget.");
            assert_eq!(widget["properties"]["kind"]["type"], "string");
            let mut names = Vec::new();
            referred(&said, &mut names);
            assert!(names.iter().any(|n| n == OBJECT_META));
            for name in names {
                assert!(schemas.contains_key(&name), "{name}");
            }
        }
        assert_ne!(hashes(&[of(true)]), hashes(&[of(false)]));
    }
}
