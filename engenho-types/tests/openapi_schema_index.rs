//! The lowered OpenAPI v3 index answers the questions its consumers used to
//! answer for themselves, and answers them about the real vendored bytes.
//!
//! `engenho-store` resolves a strategic-merge list strategy by walking a
//! kind's schema to a field and reading its `x-kubernetes-*` extensions;
//! `engenho-apiserver` lowers the same components into validation shapes.
//! Both used to parse the documents themselves. These tests pin the shared
//! lowering they now share, in terms of what it RESOLVES rather than how it
//! is stored: the assertions below would survive the index being rebuilt on
//! a different data structure, and would not survive it losing a hop.
//!
//! Tier: tests, not types. `SchemaIndex` makes an unbounded `$ref` walk
//! unrepresentable (the hop budget is not optional — `deref` has no variant
//! without it), but "the apps/v1 Deployment schema really does mark
//! containers as merged by name" is a fact about the vendored bytes, and the
//! only way to hold it is to go and read them.

use engenho_types::openapi_v3::{INDEX, SERVED, SchemaIndex, ServedDoc};
use serde_json::Value;
use std::collections::BTreeMap;

/// Walk `path` from the root schema of `group/version, kind`, dereferencing
/// each intermediate node, and return the FIELD schema at the last segment —
/// the node the `x-kubernetes-*` list extensions live on.
///
/// This is the store's strategic-merge walk, written against the index's
/// public surface. If it cannot be written this way, the index is missing
/// something the store needs.
fn walk<'a>(index: &'a SchemaIndex, gvk: (&str, &str, &str), path: &[&str]) -> Option<&'a Value> {
    let (group, version, kind) = gvk;
    let mut node = index.root(group, version, kind)?;
    for (i, segment) in path.iter().enumerate() {
        let resolved = index.deref(node)?;
        let field = resolved.get("properties")?.as_object()?.get(*segment)?;
        if i + 1 == path.len() {
            return Some(field);
        }
        node = field;
    }
    None
}

#[test]
fn a_vendored_kind_resolves_to_its_root_schema() {
    assert!(
        INDEX.root("apps", "v1", "Deployment").is_some(),
        "apps/v1 Deployment is vendored, so the index must reach it via \
         x-kubernetes-group-version-kind"
    );
    assert!(
        INDEX.root("", "v1", "Pod").is_some(),
        "core/v1 Pod is vendored"
    );
    assert!(
        INDEX.root("batch", "v1", "Job").is_some(),
        "batch/v1 Job is vendored"
    );
}

#[test]
fn walking_a_deployment_to_its_containers_reaches_the_merge_key() {
    // The single fact the store's whole strategic-merge path depends on:
    // a Deployment's pod containers merge BY NAME, not wholesale. Getting
    // here requires the index to cross four properties maps, three `$ref`
    // hops (PodTemplateSpec, PodSpec) and to stop at the array node rather
    // than descending into `items` — which is where the extensions are.
    let containers = walk(
        &INDEX,
        ("apps", "v1", "Deployment"),
        &["spec", "template", "spec", "containers"],
    )
    .expect("apps/v1 Deployment declares spec.template.spec.containers");

    assert_eq!(
        containers
            .get("x-kubernetes-patch-merge-key")
            .and_then(Value::as_str),
        Some("name"),
        "upstream marks a pod's containers merged by name; a walk that \
         stopped one node short (or dereferenced one node too far) would \
         read no extensions at all and the store would replace the whole \
         list on every patch"
    );
    assert_eq!(
        containers
            .get("x-kubernetes-patch-strategy")
            .and_then(Value::as_str),
        Some("merge"),
        "and the patch strategy that makes the merge key mean something"
    );
}

#[test]
fn a_kind_no_document_declares_resolves_to_none() {
    assert!(
        INDEX.root("nope.example.com", "v1", "Widget").is_none(),
        "a custom resource has no vendored schema — that is ignorance, and \
         the caller must be able to tell it from a schema with no fields"
    );
    assert!(
        INDEX.root("apps", "v2", "Deployment").is_none(),
        "an unvendored VERSION of a vendored group is ignorance too"
    );
    assert!(
        INDEX.root("apps", "v1", "NotAKind").is_none(),
        "and an unvendored kind inside a vendored document"
    );
}

#[test]
fn every_vendored_document_contributes() {
    // The denominator. Every other assertion in this file is a claim about
    // what the index holds, so an index built from nothing would pass them
    // by never contradicting anything.
    let faults: Vec<String> = INDEX.faults().iter().map(ToString::to_string).collect();
    assert!(
        faults.is_empty(),
        "every SERVED document is include_str!-embedded and BLAKE3-attested, \
         so a fault means the binary carries bytes the attestation did not \
         cover:\n  {}",
        faults.join("\n  ")
    );
    assert!(
        INDEX.kind_count() > 100 && INDEX.component_count() > 300,
        "the index holds {} kinds over {} components, which is not a \
         plausible view of {} vendored documents",
        INDEX.kind_count(),
        INDEX.component_count(),
        SERVED.len()
    );
}

#[test]
fn a_document_that_does_not_parse_is_recorded_not_fatal() {
    let index = SchemaIndex::from_documents(&[
        ServedDoc {
            group: "broken.example.com",
            version: "v1",
            body: "{ this is not json",
            blake3: "",
        },
        ServedDoc {
            group: "apps",
            version: "v1",
            body: engenho_types::openapi_v3::APPS_V1,
            blake3: "",
        },
    ]);

    assert_eq!(
        index.faults().len(),
        1,
        "the broken document is recorded, so a consumer can say WHICH \
         document went missing rather than discovering a kind has no schema"
    );
    assert!(
        index.root("broken.example.com", "v1", "Thing").is_none(),
        "its kinds resolve to None — ignorance, not a panic and not a \
         confident empty schema"
    );
    assert!(
        index.root("apps", "v1", "Deployment").is_some(),
        "and one bad document does not take the others with it"
    );
}

#[test]
fn a_reference_cycle_is_answered_rather_than_followed() {
    // `A` refers to `B`, `B` back to `A`, and neither ever reaches a
    // `properties` node. An unbounded walk does not return a wrong answer
    // here — it overflows the stack and takes the process with it, which is
    // why `deref` carries a hop budget rather than trusting its input.
    const CYCLE: &str = r##"{"components":{"schemas":{
        "A":{"x-kubernetes-group-version-kind":[{"group":"g","version":"v","kind":"K"}],
             "$ref":"#/components/schemas/B"},
        "B":{"$ref":"#/components/schemas/A"}}}}"##;

    let index = SchemaIndex::from_documents(&[ServedDoc {
        group: "g",
        version: "v",
        body: CYCLE,
        blake3: "",
    }]);
    let root = index
        .root("g", "v", "K")
        .expect("the cyclic root is indexed");

    assert!(
        index.deref(root).is_none(),
        "a cycle has no concrete node, so the honest answer is None"
    );
}

#[test]
fn a_dangling_reference_is_none_not_a_guess() {
    const DANGLING: &str = r##"{"components":{"schemas":{
        "A":{"x-kubernetes-group-version-kind":[{"group":"g","version":"v","kind":"K"}],
             "$ref":"#/components/schemas/Missing"}}}}"##;

    let index = SchemaIndex::from_documents(&[ServedDoc {
        group: "g",
        version: "v",
        body: DANGLING,
        blake3: "",
    }]);
    let root = index.root("g", "v", "K").expect("the root is indexed");
    assert!(index.deref(root).is_none());
}

#[test]
fn a_component_two_documents_share_is_the_same_schema_in_both() {
    // The index merges components across documents into one map, and that
    // is only sound because every vendored document is cut from one
    // release. This is that assumption, checked against the bytes rather
    // than asserted in a comment: if a future vendor bump ever shipped two
    // readings of `ObjectMeta`, the merge would silently pick one and every
    // consumer downstream of it would validate against the wrong shape.
    let mut first: BTreeMap<String, (&str, &Value)> = BTreeMap::new();
    let mut parsed = Vec::new();
    for doc in SERVED {
        parsed.push((
            doc,
            serde_json::from_str::<Value>(doc.body).expect("a vendored document is JSON"),
        ));
    }

    let mut shared = 0usize;
    for (doc, document) in &parsed {
        let components = document
            .pointer("/components/schemas")
            .and_then(Value::as_object)
            .expect("a vendored document carries components/schemas");
        for (name, schema) in components {
            match first.get(name) {
                None => {
                    first.insert(name.clone(), (doc.group, schema));
                }
                Some((other, earlier)) => {
                    shared += 1;
                    assert_eq!(
                        *earlier, schema,
                        "component `{name}` differs between the `{other}` and \
                         `{}` documents; merging them into one map would pick \
                         one reading and hide the other",
                        doc.group
                    );
                }
            }
        }
    }
    assert!(
        shared > 0,
        "no component appeared in two documents, so this check never \
         compared anything — the merge it is supposed to justify is untested"
    );
}
