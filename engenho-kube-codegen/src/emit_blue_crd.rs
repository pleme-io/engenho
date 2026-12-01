use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde_json::{Map, Value};

use crate::emit_blue::{
    BlueField, BlueKind, BlueRecord, BlueType, ModuleDocs, order, render_blue, wire_names,
};
use crate::emit_typed::snake_case;

#[derive(Clone, Debug)]
pub struct Crd {
    pub kind: BlueKind,
    pub description: String,
    pub schema: Value,
}

const SCHEMA_KEYWORDS: &[&str] = &[
    "additionalProperties",
    "allOf",
    "anyOf",
    "default",
    "description",
    "enum",
    "example",
    "exclusiveMaximum",
    "exclusiveMinimum",
    "externalDocs",
    "format",
    "items",
    "maxItems",
    "maxLength",
    "maxProperties",
    "maximum",
    "minItems",
    "minLength",
    "minProperties",
    "minimum",
    "multipleOf",
    "not",
    "nullable",
    "oneOf",
    "pattern",
    "properties",
    "required",
    "title",
    "type",
    "uniqueItems",
    "x-kubernetes-embedded-resource",
    "x-kubernetes-int-or-string",
    "x-kubernetes-list-map-keys",
    "x-kubernetes-list-type",
    "x-kubernetes-map-type",
    "x-kubernetes-preserve-unknown-fields",
    "x-kubernetes-validations",
];

const SCHEMA_TYPES: &[&str] = &["array", "boolean", "integer", "number", "object", "string"];

const ENVELOPE: &[&str] = &["apiVersion", "kind"];

fn text_at<'a>(v: &'a Value, path: &[&str]) -> Result<&'a str> {
    let mut at = v;
    for p in path {
        at = at
            .get(p)
            .ok_or_else(|| anyhow!("the CRD has no {}", path.join(".")))?;
    }
    at.as_str()
        .ok_or_else(|| anyhow!("the CRD's {} is not text", path.join(".")))
}

pub fn parse_crd(yaml: &str) -> Result<Crd> {
    let doc: Value = serde_norway::from_str(yaml).context("a CRD is not YAML")?;
    let api_version = text_at(&doc, &["apiVersion"])?;
    let kind = text_at(&doc, &["kind"])?;
    ensure!(
        api_version == "apiextensions.k8s.io/v1" && kind == "CustomResourceDefinition",
        "{api_version} {kind} is not an apiextensions.k8s.io/v1 CustomResourceDefinition"
    );
    let crd_kind = text_at(&doc, &["spec", "names", "kind"])?;
    let cluster_scoped = match text_at(&doc, &["spec", "scope"])? {
        "Namespaced" => false,
        "Cluster" => true,
        other => bail!("{crd_kind} has the scope {other:?}; a CRD is Namespaced or Cluster"),
    };
    let versions = doc
        .pointer("/spec/versions")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("{crd_kind} has no spec.versions"))?;
    let stored: Vec<&Value> = versions
        .iter()
        .filter(|v| v.get("storage").and_then(Value::as_bool) == Some(true))
        .collect();
    ensure!(
        stored.len() == 1,
        "{crd_kind} has {} storage versions; a CRD has exactly one",
        stored.len()
    );
    let version = stored[0];
    let schema = version
        .pointer("/schema/openAPIV3Schema")
        .cloned()
        .ok_or_else(|| anyhow!("{crd_kind}'s storage version has no openAPIV3Schema"))?;
    check_schema(&schema, crd_kind)?;
    Ok(Crd {
        kind: BlueKind {
            group: text_at(&doc, &["spec", "group"])?.to_string(),
            version: text_at(version, &["name"])?.to_string(),
            kind: crd_kind.to_string(),
            plural: text_at(&doc, &["spec", "names", "plural"])?.to_string(),
            cluster_scoped,
        },
        description: description(&schema),
        schema,
    })
}

pub fn load_crds(dir: &Path) -> Result<Vec<Crd>> {
    let mut paths: Vec<_> = std::fs::read_dir(dir)
        .with_context(|| format!("read {}", dir.display()))?
        .map(|e| e.map(|e| e.path()))
        .collect::<std::io::Result<_>>()
        .with_context(|| format!("read {}", dir.display()))?;
    paths.retain(|p| matches!(p.extension().and_then(|e| e.to_str()), Some("yaml" | "yml")));
    paths.sort();
    paths
        .iter()
        .map(|p| {
            let yaml =
                std::fs::read_to_string(p).with_context(|| format!("read {}", p.display()))?;
            parse_crd(&yaml).with_context(|| format!("{}", p.display()))
        })
        .collect()
}

fn check_schema(node: &Value, at: &str) -> Result<()> {
    let obj = node
        .as_object()
        .ok_or_else(|| anyhow!("{at} is not a schema object"))?;
    for (key, value) in obj {
        ensure!(
            SCHEMA_KEYWORDS.contains(&key.as_str()),
            "{at} has the schema keyword {key:?}, which a CRD's structural schema does not define"
        );
        match key.as_str() {
            "type" => {
                let t = value
                    .as_str()
                    .ok_or_else(|| anyhow!("{at}'s type is not text"))?;
                ensure!(
                    SCHEMA_TYPES.contains(&t),
                    "{at} has the type {t:?}; a schema type is one of {SCHEMA_TYPES:?}"
                );
            }
            "properties" => {
                let props = value
                    .as_object()
                    .ok_or_else(|| anyhow!("{at}'s properties is not a map"))?;
                for (name, child) in props {
                    check_schema(child, &format!("{at}.{name}"))?;
                }
            }
            "items" | "not" => check_schema(value, &format!("{at}[]"))?,
            "additionalProperties" if value.is_object() => {
                check_schema(value, &format!("{at}{{}}"))?;
            }
            "allOf" | "anyOf" | "oneOf" => {
                let members = value
                    .as_array()
                    .ok_or_else(|| anyhow!("{at}'s {key} is not a list"))?;
                for m in members {
                    check_schema(m, &format!("{at}({key})"))?;
                }
            }
            "required" => {
                let names = value
                    .as_array()
                    .ok_or_else(|| anyhow!("{at}'s required is not a list"))?;
                let props = obj.get("properties").and_then(Value::as_object);
                for n in names {
                    let n = n
                        .as_str()
                        .ok_or_else(|| anyhow!("{at} requires a name that is not text"))?;
                    ensure!(
                        props.is_some_and(|p| p.contains_key(n)),
                        "{at} requires {n:?}, which is not one of its properties"
                    );
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn description(node: &Value) -> String {
    node.get("description")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn properties(node: &Value) -> Vec<(&String, &Value)> {
    let mut props: Vec<_> = node
        .get("properties")
        .and_then(Value::as_object)
        .map(|m| m.iter().collect())
        .unwrap_or_default();
    props.sort_by(|a, b| a.0.cmp(b.0));
    props
}

fn is_record(node: &Value) -> bool {
    node.get("type").and_then(Value::as_str) == Some("object") && !properties(node).is_empty()
}

fn shape_identity(node: &Value) -> Value {
    let Some(obj) = node.as_object() else {
        return node.clone();
    };
    let mut out = Map::new();
    for (key, value) in obj {
        let v = match key.as_str() {
            "description" | "title" | "example" | "externalDocs" => continue,
            "properties" => Value::Object(
                value
                    .as_object()
                    .map(|m| {
                        m.iter()
                            .map(|(k, v)| (k.clone(), shape_identity(v)))
                            .collect()
                    })
                    .unwrap_or_default(),
            ),
            "items" | "additionalProperties" | "not" => shape_identity(value),
            "allOf" | "anyOf" | "oneOf" => Value::Array(
                value
                    .as_array()
                    .map(|a| a.iter().map(shape_identity).collect())
                    .unwrap_or_default(),
            ),
            _ => value.clone(),
        };
        out.insert(key.clone(), v);
    }
    Value::Object(out)
}

#[must_use]
pub fn singular(word: &str) -> String {
    if let Some(stem) = word.strip_suffix("ies") {
        format!("{stem}y")
    } else if ["sses", "xes", "ches", "shes"]
        .iter()
        .any(|s| word.ends_with(s))
    {
        word[..word.len() - 2].to_string()
    } else if word.ends_with('s') && !word.ends_with("ss") && !word.ends_with("us") {
        word[..word.len() - 1].to_string()
    } else {
        word.to_string()
    }
}

fn singular_last(segments: &[String]) -> Vec<String> {
    let mut seg = segments.to_vec();
    if let Some(last) = seg.last_mut() {
        *last = singular(last);
    }
    seg
}

struct Occurrence {
    segments: Vec<String>,
    key: String,
    floor: usize,
}

struct Shape {
    segments: Vec<String>,
    key: String,
    floor: usize,
    node: Value,
    occurrences: Vec<Occurrence>,
}

impl Shape {
    fn settle(&mut self) {
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        for o in &self.occurrences {
            *counts
                .entry(o.segments.last().map_or("", String::as_str))
                .or_default() += 1;
        }
        let count = |o: &Occurrence| counts[o.segments.last().map_or("", String::as_str)];
        let mut best = 0;
        for (i, o) in self.occurrences.iter().enumerate() {
            if count(o) > count(&self.occurrences[best]) {
                best = i;
            }
        }
        let chosen = &self.occurrences[best];
        self.segments.clone_from(&chosen.segments);
        self.key.clone_from(&chosen.key);
        self.floor = chosen.floor;
    }
}

struct Shapes {
    by_identity: BTreeMap<String, usize>,
    at_path: BTreeMap<String, usize>,
    list: Vec<Shape>,
}

impl Shapes {
    fn visit(&mut self, node: &Value, segments: &[String], key: &str, floor: usize) {
        if is_record(node) {
            let identity = shape_identity(node).to_string();
            let next = self.list.len();
            let id = *self.by_identity.entry(identity).or_insert(next);
            if id == next {
                self.list.push(Shape {
                    segments: Vec::new(),
                    key: String::new(),
                    floor,
                    node: node.clone(),
                    occurrences: Vec::new(),
                });
            }
            self.list[id].occurrences.push(Occurrence {
                segments: segments.to_vec(),
                key: key.to_string(),
                floor,
            });
            self.at_path.insert(key.to_string(), id);
            for (wire, child) in properties(node) {
                let mut seg = segments.to_vec();
                seg.push(snake_case(wire));
                self.visit(child, &seg, &format!("{key}.{wire}"), 1);
            }
        } else if let Some(items) = node.get("items") {
            self.visit(items, &singular_last(segments), &format!("{key}[]"), floor);
        } else if let Some(values) = node.get("additionalProperties").filter(|v| v.is_object()) {
            self.visit(
                values,
                &singular_last(segments),
                &format!("{key}{{}}"),
                floor,
            );
        }
    }
}

fn shape_names(shapes: &[Shape], kinds: &BTreeSet<String>) -> Result<Vec<String>> {
    let mut depth: Vec<usize> = shapes
        .iter()
        .map(|s| s.floor.min(s.segments.len()))
        .collect();
    let name = |i: usize, depth: &[usize]| -> String {
        let segs = &shapes[i].segments;
        segs[segs.len() - depth[i]..].join("_")
    };
    loop {
        let mut by_name: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for i in 0..shapes.len() {
            by_name.entry(name(i, &depth)).or_default().push(i);
        }
        let clashing: Vec<(String, Vec<usize>)> = by_name
            .into_iter()
            .filter(|(n, ids)| ids.len() > 1 || kinds.contains(n))
            .collect();
        if clashing.is_empty() {
            return Ok((0..shapes.len()).map(|i| name(i, &depth)).collect());
        }
        for (n, ids) in clashing {
            let most = ids
                .iter()
                .map(|i| shapes[*i].occurrences.len())
                .max()
                .unwrap_or(0);
            let keeper = match ids
                .iter()
                .filter(|i| shapes[**i].occurrences.len() == most)
                .collect::<Vec<_>>()
                .as_slice()
            {
                [one] if !kinds.contains(&n) => Some(**one),
                _ => None,
            };
            let mut widened = false;
            for i in ids {
                if Some(i) != keeper && depth[i] < shapes[i].segments.len() {
                    depth[i] += 1;
                    widened = true;
                }
            }
            ensure!(
                widened,
                "two shapes need the record name {n} and neither has a parent left to widen it"
            );
        }
    }
}

fn field_type(node: &Value, key: &str, names: &BTreeMap<String, String>) -> BlueType {
    if node
        .get("x-kubernetes-int-or-string")
        .and_then(Value::as_bool)
        == Some(true)
    {
        return BlueType::Any;
    }
    match node.get("type").and_then(Value::as_str) {
        Some("string") => BlueType::Value("Str"),
        Some("integer") => BlueType::Value("Int"),
        Some("number") => BlueType::Value("Float"),
        Some("boolean") => BlueType::Value("Bool"),
        Some("array") => match node.get("items") {
            Some(items) => match field_type(items, &format!("{key}[]"), names) {
                BlueType::Any => BlueType::Any,
                t => BlueType::List(Box::new(t)),
            },
            None => BlueType::Any,
        },
        Some("object") => {
            if let Some(record) = names.get(key) {
                BlueType::Record(record.clone())
            } else if node
                .get("additionalProperties")
                .is_some_and(Value::is_object)
            {
                BlueType::Value("Map")
            } else {
                BlueType::Any
            }
        }
        _ => BlueType::Any,
    }
}

fn fields(node: &Value, key: &str, names: &BTreeMap<String, String>) -> Result<Vec<BlueField>> {
    let required: BTreeSet<&str> = node
        .get("required")
        .and_then(Value::as_array)
        .map(|r| r.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let mut seen: BTreeMap<String, String> = BTreeMap::new();
    let mut out = Vec::new();
    for (wire, child) in properties(node) {
        let name = snake_case(wire);
        if let Some(other) = seen.insert(name.clone(), wire.clone()) {
            bail!("{key} has the fields {other} and {wire}, which are both {name} in blue");
        }
        out.push(BlueField {
            ty: field_type(child, &format!("{key}.{wire}"), names),
            required: required.contains(wire.as_str()),
            name,
            wire: wire.clone(),
        });
    }
    Ok(out)
}

pub fn crd_records(crds: &[Crd]) -> Result<Vec<BlueRecord>> {
    let mut kinds: BTreeMap<String, &Crd> = BTreeMap::new();
    for crd in crds {
        let name = snake_case(&crd.kind.kind);
        ensure!(
            kinds.insert(name.clone(), crd).is_none(),
            "two CRDs are the kind {name}"
        );
    }
    let kind_names: BTreeSet<String> = kinds.keys().cloned().collect();

    let mut shapes = Shapes {
        by_identity: BTreeMap::new(),
        at_path: BTreeMap::new(),
        list: Vec::new(),
    };
    for (kind, crd) in &kinds {
        for (wire, child) in properties(&crd.schema) {
            if ENVELOPE.contains(&wire.as_str()) {
                continue;
            }
            shapes.visit(
                child,
                &[kind.clone(), snake_case(wire)],
                &format!("{}.{wire}", crd.kind.kind),
                2,
            );
        }
    }
    for shape in &mut shapes.list {
        shape.settle();
    }
    let shape_name = shape_names(&shapes.list, &kind_names)?;
    let names: BTreeMap<String, String> = shapes
        .at_path
        .iter()
        .map(|(path, id)| (path.clone(), shape_name[*id].clone()))
        .collect();

    let mut records = Vec::new();
    for (kind, crd) in &kinds {
        let root_key = crd.kind.kind.clone();
        let mut root = fields(&crd.schema, &root_key, &names)?;
        root.retain(|f| !ENVELOPE.contains(&f.wire.as_str()));
        if !root.iter().any(|f| f.wire == "metadata") {
            root.push(BlueField {
                name: "metadata".into(),
                wire: "metadata".into(),
                ty: BlueType::Any,
                required: false,
            });
            root.sort_by(|a, b| a.wire.cmp(&b.wire));
        }
        records.push(BlueRecord {
            name: kind.clone(),
            key: root_key,
            description: crd.description.clone(),
            fields: root,
            kind: Some(crd.kind.clone()),
        });
    }
    for (shape, name) in shapes.list.iter().zip(&shape_name) {
        records.push(BlueRecord {
            name: name.clone(),
            key: shape.key.clone(),
            description: description(&shape.node),
            fields: fields(&shape.node, &shape.key, &names)?,
            kind: None,
        });
    }
    order(records)
}

pub fn crd_docs(records: &[BlueRecord], source: &str) -> Result<ModuleDocs> {
    let (kind, k) = records
        .iter()
        .filter_map(|r| r.kind.as_ref().map(|k| (r, k)))
        .min_by(|a, b| a.0.name.cmp(&b.0.name))
        .ok_or_else(|| anyhow!("no CRD kinds to describe"))?;
    let scope = if k.cluster_scoped {
        "cluster"
    } else {
        "namespaced"
    };
    let wire = wire_names(records)?;
    let wire_lines: Vec<String> = wire
        .iter()
        .take(2)
        .map(|(n, w)| format!("    wire_names.{n} #=> \"{w}\""))
        .collect();
    let first_optional = |want: fn(&BlueType) -> bool| {
        records.iter().find_map(|r| {
            r.fields
                .iter()
                .find(|f| !f.required && want(&f.ty))
                .map(|f| (r.name.clone(), f.name.clone()))
        })
    };
    let mut unset_lines = Vec::new();
    if let Some((r, f)) = first_optional(|t| matches!(t, BlueType::List(_))) {
        unset_lines.push(format!("    unset.{r}.{f} #=> []"));
    }
    if let Some((r, f)) =
        first_optional(|t| !matches!(t, BlueType::List(_)) && *t != BlueType::Value("Map"))
    {
        unset_lines.push(format!("    unset.{r}.{f} #=> nil"));
    }
    ensure!(
        !unset_lines.is_empty(),
        "no optional field to show in unset's doc"
    );
    let mut moduledoc = format!(
        "kinds: the custom resource kinds of {source}, as records. engenho-kube-codegen writes this file from their CustomResourceDefinitions, reading each storage version's openAPIV3Schema; edit the generator or the CRDs, never this file.

A record refuses an unknown field and a missing one. A field the schema marks required is a typed field the call must give; every other field is in `unset`, so a call spreads `**unset.<record>` and names only what it sets. A list or map field keeps its type and starts empty; any other optional field starts nil. Every kind also carries `metadata`, which the CRD schema leaves out. A nested object is a record named for its field, singular for a list's items and widened by its parents' names where two shapes would share a name; one shape found at several fields is one record. Field names are snake_case; `wire_names` gives each one's spelling on the wire, and `catalog` the apiVersion, kind, plural and scope of each kind.

    catalog.{}.plural #=> \"{}\"",
        kind.name, k.plural
    );
    if let Some(line) = wire_lines.first() {
        moduledoc.push('\n');
        moduledoc.push_str(line);
    }
    let wire_doc = if wire_lines.is_empty() {
        "wire_names: the wire spelling of every field whose blue name differs from it.\n\n    wire_names #=> {}".to_string()
    } else {
        format!(
            "wire_names: the wire spelling of every field whose blue name differs from it.\n\n{}",
            wire_lines.join("\n")
        )
    };
    Ok(ModuleDocs {
        moduledoc,
        catalog: format!(
            "catalog: each kind's apiVersion, kind, plural and scope, keyed by its record.\n\n    catalog.{n}.api_version #=> \"{av}\"\n    catalog.{n}.scope #=> :{scope}",
            n = kind.name,
            av = k.api_version()
        ),
        unset: format!(
            "unset: each record's optional fields at their empty value, keyed by the record: an empty list, an empty map, or nil.\n\n{}",
            unset_lines.join("\n")
        ),
        wire: wire_doc,
    })
}

pub fn emit_blue_crd_kinds(crds: &[Crd], source: &str) -> Result<String> {
    ensure!(!crds.is_empty(), "no CRDs to generate records from");
    let records = crd_records(crds)?;
    render_blue(&records, &crd_docs(&records, source)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn crd(kind: &str, schema: &Value) -> Crd {
        Crd {
            kind: BlueKind {
                group: "example.io".into(),
                version: "v1".into(),
                kind: kind.into(),
                plural: format!("{}s", kind.to_lowercase()),
                cluster_scoped: false,
            },
            description: format!("A {kind}."),
            schema: schema.clone(),
        }
    }

    fn secret_ref() -> Value {
        json!({"type": "object", "required": ["name"], "properties": {"name": {"type": "string"}}})
    }

    fn by_name(records: &[BlueRecord]) -> BTreeMap<String, BlueRecord> {
        records
            .iter()
            .map(|r| (r.name.clone(), r.clone()))
            .collect()
    }

    #[test]
    fn no_crds_give_no_records() {
        assert!(crd_records(&[]).unwrap().is_empty());
        assert!(emit_blue_crd_kinds(&[], "nothing").is_err());
    }

    #[test]
    fn one_shape_at_two_fields_is_one_record_and_spec_is_named_for_its_kind() {
        let schema = json!({"type": "object", "required": ["spec"], "properties": {
            "spec": {"type": "object", "properties": {
                "aws": {"type": "object", "properties": {"secretRef": secret_ref()}},
                "github": {"type": "object", "properties": {"secretRef": secret_ref()}},
                "variableRefs": {"type": "array", "items": {"type": "object", "required": ["name"], "properties": {"name": {"type": "string"}, "port": {"x-kubernetes-int-or-string": true}}}},
                "labels": {"type": "object", "additionalProperties": {"type": "string"}}
            }}
        }});
        let records = by_name(&crd_records(&[crd("Widget", &schema)]).unwrap());
        assert!(records.contains_key("secret_ref"));
        assert!(records.contains_key("widget_spec"));
        let spec = &records["widget_spec"];
        let f: BTreeMap<&str, &BlueField> =
            spec.fields.iter().map(|f| (f.name.as_str(), f)).collect();
        assert_eq!(
            f["variable_refs"].ty,
            BlueType::List(Box::new(BlueType::Record("variable_ref".into())))
        );
        assert_eq!(f["labels"].ty, BlueType::Value("Map"));
        assert_eq!(records["variable_ref"].fields[1].ty, BlueType::Any);
        let widget: Vec<&str> = records["widget"]
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(widget, ["metadata", "spec"]);
    }

    #[test]
    fn two_shapes_wanting_one_name_are_widened_by_their_parents() {
        let schema = json!({"type": "object", "properties": {"spec": {"type": "object", "properties": {
            "aws": {"type": "object", "properties": {"secretRef": secret_ref()}},
            "pg": {"type": "object", "properties": {"secretRef": {"type": "object", "properties": {"key": {"type": "string"}}}}}
        }}}});
        let records = by_name(&crd_records(&[crd("Widget", &schema)]).unwrap());
        assert!(records.contains_key("aws_secret_ref"));
        assert!(records.contains_key("pg_secret_ref"));
        assert!(!records.contains_key("secret_ref"));
    }

    #[test]
    fn the_shape_at_the_most_fields_keeps_the_name_and_the_rest_widen() {
        let schema = json!({"type": "object", "properties": {"spec": {"type": "object", "properties": {
            "aws": {"type": "object", "properties": {"secretRef": secret_ref()}},
            "github": {"type": "object", "properties": {"secretRef": secret_ref()}},
            "pg": {"type": "object", "properties": {"secretRef": {"type": "object", "properties": {"key": {"type": "string"}}}}}
        }}}});
        let records = by_name(&crd_records(&[crd("Widget", &schema)]).unwrap());
        assert!(records.contains_key("secret_ref"));
        assert!(records.contains_key("pg_secret_ref"));
        assert!(!records.contains_key("aws_secret_ref"));
    }

    #[test]
    fn required_names_follow_the_schema() {
        let schema = json!({"type": "object", "required": ["spec"], "properties": {"spec": {
            "type": "object", "required": ["source"], "properties": {"source": {"type": "string"}, "suspend": {"type": "boolean"}}
        }}});
        let records = by_name(&crd_records(&[crd("Widget", &schema)]).unwrap());
        let required: Vec<&str> = records["widget_spec"]
            .fields
            .iter()
            .filter(|f| f.required)
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(required, ["source"]);
    }

    #[test]
    fn an_unknown_schema_keyword_is_refused_with_its_path() {
        let schema = json!({"type": "object", "properties": {"spec": {"type": "object", "properties": {
            "name": {"type": "string", "x-secret": true}
        }}}});
        let err = check_schema(&schema, "Widget").unwrap_err().to_string();
        assert!(err.contains("Widget.spec.name"), "{err}");
        assert!(err.contains("x-secret"), "{err}");
    }

    #[test]
    fn an_unknown_type_and_a_dangling_required_name_are_refused() {
        let typed = json!({"type": "object", "properties": {"a": {"type": "text"}}});
        assert!(check_schema(&typed, "Widget").is_err());
        let dangling =
            json!({"type": "object", "required": ["b"], "properties": {"a": {"type": "string"}}});
        assert!(check_schema(&dangling, "Widget").is_err());
    }

    #[test]
    fn plurals_become_singular() {
        for (plural, one) in [
            ("policies", "policy"),
            ("secret_variables", "secret_variable"),
            ("addresses", "address"),
            ("status", "status"),
            ("blocked", "blocked"),
        ] {
            assert_eq!(singular(plural), one);
        }
    }
}
