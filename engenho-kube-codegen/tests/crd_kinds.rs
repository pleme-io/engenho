use std::path::{Path, PathBuf};

use engenho_kube_codegen::emit_blue_crd::crd_records;
use engenho_kube_codegen::emit_typed::snake_case;
use engenho_kube_codegen::{emit_blue_crd_kinds, load_crds, parse_crd};

const SOURCE: &str = "pangea-operator";

fn workspace() -> PathBuf {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    if here.join("engenho-types").is_dir() {
        here.to_path_buf()
    } else {
        here.join("..")
    }
}

fn vendored() -> PathBuf {
    workspace().join("engenho-types/vendor/crds/pangea-operator")
}

fn emitted() -> String {
    emit_blue_crd_kinds(&load_crds(&vendored()).expect("vendored CRDs load"), SOURCE)
        .expect("CRD kinds emit")
}

#[test]
fn the_committed_crd_kinds_are_what_the_vendored_crds_generate() {
    let golden = workspace().join("engenho-types/blue/pangea-operator/kinds.b");
    let committed = std::fs::read_to_string(&golden).unwrap_or_default();
    assert!(
        committed == emitted(),
        "{} is stale: run engenho-kube-codegen --crds engenho-types/vendor/crds/pangea-operator --blue-crds engenho-types/blue/pangea-operator/kinds.b --crd-source pangea-operator",
        golden.display()
    );
}

#[test]
fn every_vendored_kind_is_a_record_with_a_catalog_row() {
    let src = emitted();
    for (record, plural) in [
        ("architecture_gem", "architecturegems"),
        ("infrastructure_template", "infrastructuretemplates"),
        ("pangea_namespace", "pangeanamespaces"),
        ("workspace_catalog", "workspacecatalogs"),
    ] {
        assert!(src.contains(&format!("\nrecord {record}(")), "{record}");
        assert!(src.contains(&format!("plural: \"{plural}\"")), "{plural}");
    }
}

#[test]
fn infrastructure_template_spec_requires_what_the_crd_requires() {
    let yaml = std::fs::read_to_string(vendored().join("infrastructuretemplate.yaml"))
        .expect("read the InfrastructureTemplate CRD");
    let doc: serde_json::Value = serde_norway::from_str(&yaml).expect("parse YAML");
    let mut from_crd: Vec<String> = doc
        .pointer("/spec/versions/0/schema/openAPIV3Schema/properties/spec/required")
        .and_then(serde_json::Value::as_array)
        .expect("spec.required")
        .iter()
        .map(|v| snake_case(v.as_str().expect("a name")))
        .collect();
    from_crd.sort();
    assert_eq!(from_crd, ["pangea_namespace", "source"]);

    let crd = parse_crd(&yaml).expect("parse the CRD");
    let records = crd_records(&[crd]).expect("records");
    let spec = records
        .iter()
        .find(|r| r.name == "infrastructure_template_spec")
        .expect("the spec record");
    let mut required: Vec<String> = spec
        .fields
        .iter()
        .filter(|f| f.required)
        .map(|f| f.name.clone())
        .collect();
    required.sort();
    assert_eq!(required, from_crd);
    let src = emitted();
    assert!(src.contains("  pangea_namespace: Str,\n"));
    assert!(src.contains("  source: infrastructure_template_spec_source,\n"));
}

#[test]
fn a_crd_with_a_keyword_outside_the_structural_schema_is_refused() {
    let yaml = std::fs::read_to_string(vendored().join("pangeanamespace.yaml"))
        .expect("read the PangeaNamespace CRD");
    assert!(parse_crd(&yaml).is_ok());
    let tampered = yaml.replacen(
        "        properties:\n          spec:\n",
        "        properties:\n          spec:\n            x-pangea-unknown: true\n",
        1,
    );
    assert_ne!(tampered, yaml);
    let err = format!("{:#}", parse_crd(&tampered).unwrap_err());
    assert!(err.contains("x-pangea-unknown"), "{err}");
}

#[test]
fn an_empty_crd_set_gives_no_records() {
    assert!(crd_records(&[]).expect("no records").is_empty());
}
