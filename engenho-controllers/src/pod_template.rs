//! Pod-template identity — upstream's `EqualIgnoreHash`.
//!
//! A Deployment finds the `ReplicaSet` that runs its template by COMPARING
//! the two templates, not by comparing a hash of one against a label on the
//! other. Upstream (`deploymentutil.FindNewReplicaSet`) does exactly this:
//! it deep-copies both `PodTemplateSpec`s, deletes the `pod-template-hash`
//! label from each, and runs `apiequality.Semantic.DeepEqual`. The hash is
//! only ever used to NAME a new `ReplicaSet`.
//!
//! ★ WHY NOT THE HASH. A hash over the raw template bytes changes whenever
//! the bytes change, including when the template means the same thing: a
//! `labels: null` the apiserver starts dropping (T4.4), an `env: []` a
//! client starts omitting, a change to the hash function itself. Each of
//! those, under a hash matcher, finds no `ReplicaSet` for EVERY Deployment
//! at once, creates a new one for each, and scales every running one to
//! zero — a cluster-wide rollout nobody asked for. Under this matcher none
//! of them can: two templates that decode to the same `PodTemplateSpec`
//! compare equal, whatever their bytes and whatever their hash.
//!
//! ★ WHAT "THE SAME" MEANS HERE — a SUBSET of upstream's equality, never a
//! superset. Every rule below is one upstream's typed decode + `Semantic`
//! comparison already applies, so this module never calls two templates
//! equal that upstream would call different (a missed rollout is worse
//! than a spurious one):
//!
//! * the template's `pod-template-hash` label is ignored (`EqualIgnoreHash`);
//! * a STRUCT field whose value is `null` is absent — `encoding/json`
//!   decodes a JSON `null` into a nil pointer/map/slice, or leaves any other
//!   field at its zero value, which is what absence does;
//! * a STRUCT field whose value is `[]` is absent — every array in a
//!   `PodTemplateSpec` decodes to a Go slice, and `Semantic.DeepEqual`
//!   treats a nil slice and an empty one as equal;
//! * a MAP field (the closed list [`MAP_FIELDS`]) whose value is `{}` is
//!   absent — nil and empty maps are equal under the same rule — and so is
//!   a `metadata` that is `{}`: both `ObjectMeta`s a pod template can carry
//!   are embedded by value, never by pointer.
//!
//! A map's KEYS are never dropped: `labels: {"a": null}` decodes to
//! `{"a": ""}` upstream — a label that EXISTS — which is NOT `{}`. Its
//! VALUES follow the map's Go type. A `null` entry of a STRING map
//! ([`STRING_MAP_FIELDS`], Go `map[string]string`) becomes `""`, because
//! that is the zero value `encoding/json` leaves the element at, and it is
//! what T4.4 (32a74d6) stores on POST/PUT — so a template stored before
//! that landed still matches the same template stored after it. A `null`
//! entry of a QUANTITY map ([`QUANTITY_MAP_FIELDS`],
//! `map[ResourceName]Quantity`) is kept verbatim: it too decodes to a zero
//! upstream, but leaving `null` unequal to `"0"` costs at most a spurious
//! rollout, which is the side of the subset rule above this module errs on.
//!
//! An empty object anywhere else is kept: most of those are pointers to a
//! struct (`emptyDir: {}`, `securityContext: {}`), where `{}` and absent
//! are different values upstream — `emptyDir: {}` is the volume's whole
//! source.
//!
//! ★ DEFAULTS ARE FILLED IN, NOT ASSUMED. An omitted `restartPolicy` and an
//! explicit `restartPolicy: Always` are the same `PodSpec` upstream, because
//! the apiserver defaults one into the other before storing it. Which of
//! the two a template carries therefore depends only on WHEN it was written
//! — before or after defaulting reached its kind — and a stored
//! `ReplicaSet`'s template is never re-defaulted in place. So
//! [`NormalizedTemplate::of`] runs the shared pod-spec defaulter
//! ([`engenho_types::defaulting`], the same rules the apiserver's write path
//! applies) on the clone before normalizing it. `of` is the only
//! constructor, so BOTH sides of every comparison are defaulted, and the
//! first defaulted Deployment write can no longer look like an edit to every
//! Deployment at once.
//!
//! The naming hash moves with the template it is computed from, so a
//! template that lacked defaults hashes differently than it used to. That
//! renames nothing: an existing `ReplicaSet` is found by template EQUALITY,
//! never by its name or its `pod-template-hash` label, and only a newly
//! created one takes the new name.
//!
//! Tier, stated plainly: SOUND but INCOMPLETE, and the soundness rests on
//! one list. Some pairs upstream calls equal still compare unequal here —
//! `hostNetwork: false` vs absent, a `Quantity` of `"1"` vs `"1000m"`. Such
//! a pair rolls out, exactly as it did under the hash, so nothing
//! regresses. The defaulted-vs-undefaulted case is closed on THIS side, and
//! only on this side: what the apiserver STORES for an `apps/v1` template
//! is still undefaulted until its template-defaulting arm lands (T4.4), and
//! this crate defaults only the fields [`engenho_types::defaulting`] knows —
//! a rule upstream has and that module does not is still a template pair
//! that rolls out. A map field missing from [`MAP_FIELDS`]
//! would be normalized as a STRUCT: its `null` ENTRIES would be DROPPED, so
//! `{"a": null}` — upstream's `{"a": ""}` — would compare equal to `{}`.
//! Nothing upstream of here prevents that: T4.4 normalizes `labels` and
//! `annotations` only, and there it STORES a null value as `""` rather than
//! refusing it (a mis-shaped `metadata` is answered with 400, not 422).

use std::fmt;
use std::io;

use engenho_types::defaulting::default_pod_template_spec;
use serde_json::{Map, Value};

/// The label a `ReplicaSet` carries naming the hash of the template it was
/// created for. Upstream's `apps.DefaultDeploymentUniqueLabelKey`.
pub const POD_TEMPLATE_HASH_LABEL: &str = "pod-template-hash";

/// A pod template reduced to the form two templates are compared in.
///
/// The only constructor is [`NormalizedTemplate::of`], so a comparison of
/// two `NormalizedTemplate`s is always a comparison of normalized forms —
/// there is no way to hand this type raw template bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedTemplate(Value);

impl NormalizedTemplate {
    /// Normalize `template` (a `PodTemplateSpec`: `spec.template` of a
    /// Deployment or a `ReplicaSet`). Total: every JSON value has a
    /// normalized form, and a template that is not an object is compared
    /// as it stands.
    ///
    /// The clone is DEFAULTED before it is normalized, with the same rules
    /// the apiserver's write path applies, so a template stored without
    /// defaults and the same template stored with them compare equal. Since
    /// this is the only constructor, that holds for both sides of every
    /// comparison — see the module docs.
    #[must_use]
    pub fn of(template: &Value) -> Self {
        let mut t = template.clone();
        if let Some(labels) = t
            .get_mut("metadata")
            .and_then(|m| m.get_mut("labels"))
            .and_then(Value::as_object_mut)
        {
            labels.remove(POD_TEMPLATE_HASH_LABEL);
        }
        default_pod_template_spec(&mut t);
        normalize(None, &mut t);
        Self(t)
    }

    /// The `spec.template` of `owner` (a Deployment or a `ReplicaSet`),
    /// normalized. `None` when it declares no template — absent or `null`,
    /// which are the same thing.
    #[must_use]
    pub fn of_spec_template(owner: &Value) -> Option<Self> {
        owner
            .get("spec")
            .and_then(|s| s.get("template"))
            .filter(|t| !t.is_null())
            .map(Self::of)
    }

    /// The hash that NAMES a `ReplicaSet` created for this template (and
    /// fills its `pod-template-hash` label). It identifies nothing: two
    /// templates are the same when they compare equal, never because their
    /// hashes do. Computed over the normalized form, so equal templates
    /// also get equal names.
    ///
    /// `None` only if the normalized value fails to serialize, which a
    /// `serde_json::Value` with string keys does not do.
    #[must_use]
    pub fn naming_hash(&self) -> Option<TemplateHash> {
        let mut fnv = Fnv1a::new();
        serde_json::to_writer(&mut fnv, &self.0).ok()?;
        Some(TemplateHash(fnv.0))
    }
}

/// The name-only hash of a template: FNV-1a over the normalized template's
/// compact JSON, rendered as its top 40 bits in 10 lowercase hex digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TemplateHash(u64);

impl fmt::Display for TemplateHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Top 40 bits = the first 10 of the 16 zero-padded hex digits the
        // name has always carried.
        write!(f, "{:010x}", self.0 >> 24)
    }
}

/// FNV-1a, 64-bit, fed as a byte sink so the JSON never has to be
/// materialized to be hashed.
struct Fnv1a(u64);

impl Fnv1a {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0100_0000_01b3;

    fn new() -> Self {
        Self(Self::OFFSET)
    }
}

impl io::Write for Fnv1a {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        for b in buf {
            self.0 ^= u64::from(*b);
            self.0 = self.0.wrapping_mul(Self::PRIME);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The fields of a `PodTemplateSpec` that are Go `map[string]string`, by
/// name: `ObjectMeta` (the template's and an ephemeral volume claim
/// template's) `labels`/`annotations`; `PodSpec.nodeSelector`;
/// `LabelSelector.matchLabels` (affinity terms, spread constraints, claim
/// selectors); `CSIVolumeSource.volumeAttributes`; `FlexVolumeSource.options`
/// (`PodDNSConfig.options` is an array, never an object).
///
/// A `null` ENTRY of one of these decodes to `""` upstream, so it is stored
/// as `""` here too.
pub const STRING_MAP_FIELDS: &[&str] = &[
    "labels",
    "annotations",
    "nodeSelector",
    "matchLabels",
    "volumeAttributes",
    "options",
];

/// The fields of a `PodTemplateSpec` that are a `ResourceList`
/// (`map[ResourceName]Quantity`), by name: `PodSpec.overhead`, and
/// `ResourceRequirements` (a container's, the pod's, a claim template's)
/// `limits`/`requests`.
///
/// Their entries are kept VERBATIM. A `null` Quantity decodes to a zero
/// upstream, as `"0"` does, but a `Quantity` has no canonical JSON form
/// here (`"1"` and `"1000m"` are already left unequal), and calling two
/// templates different that upstream calls equal only ever costs a spurious
/// rollout.
pub const QUANTITY_MAP_FIELDS: &[&str] = &["overhead", "limits", "requests"];

const MAP_FIELD_COUNT: usize = STRING_MAP_FIELDS.len() + QUANTITY_MAP_FIELDS.len();

/// The two lists above, joined — every name that holds a map anywhere in
/// the tree, and no name that holds a struct object anywhere in it.
/// Derived, so a name added to either list is a map field here with no
/// second edit.
const fn map_fields() -> [&'static str; MAP_FIELD_COUNT] {
    let mut all = [""; MAP_FIELD_COUNT];
    let mut i = 0;
    while i < STRING_MAP_FIELDS.len() {
        all[i] = STRING_MAP_FIELDS[i];
        i += 1;
    }
    let mut j = 0;
    while j < QUANTITY_MAP_FIELDS.len() {
        all[i + j] = QUANTITY_MAP_FIELDS[j];
        j += 1;
    }
    all
}

/// Every map field of a `PodTemplateSpec`: [`STRING_MAP_FIELDS`] and
/// [`QUANTITY_MAP_FIELDS`] together. A field NOT named here is normalized
/// as a struct, which drops its `null` entries — see the module docs.
pub const MAP_FIELDS: &[&str] = &map_fields();

fn is_map_field(field: &str) -> bool {
    MAP_FIELDS.contains(&field)
}

fn is_string_map_field(field: &str) -> bool {
    STRING_MAP_FIELDS.contains(&field)
}

/// Normalize `v`, the value of `field` (`None` for the template root and
/// for array elements, which are structs or scalars). A map keeps every
/// entry it has, with a `null` value of a STRING map read as the `""` it
/// decodes to upstream; a struct loses every field [`is_absent_field`]
/// names, at every depth. Array elements are normalized but never removed:
/// a slice's length and order are part of its value.
fn normalize(field: Option<&str>, v: &mut Value) {
    match v {
        Value::Object(entries) if field.is_some_and(is_string_map_field) => {
            for (_, entry) in entries.iter_mut() {
                if entry.is_null() {
                    *entry = Value::String(String::new());
                }
            }
        }
        Value::Object(_) if field.is_some_and(is_map_field) => {}
        Value::Object(fields) => fields.retain(|name, member| {
            normalize(Some(name.as_str()), member);
            !is_absent_field(name, member)
        }),
        Value::Array(items) => items.iter_mut().for_each(|item| normalize(None, item)),
        _ => {}
    }
}

/// A struct field whose value decodes to what its absence decodes to, and
/// compares equal to it under `Semantic.DeepEqual`.
fn is_absent_field(name: &str, v: &Value) -> bool {
    v.is_null()
        || v.as_array().is_some_and(Vec::is_empty)
        || (v.as_object().is_some_and(Map::is_empty) && (is_map_field(name) || name == "metadata"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn web() -> Value {
        json!({
            "metadata": {"labels": {"app": "web"}},
            "spec": {
                "containers": [{"name": "c", "image": "web:1"}]
            }
        })
    }

    fn same(a: &Value, b: &Value) -> bool {
        NormalizedTemplate::of(a) == NormalizedTemplate::of(b)
    }

    #[test]
    fn the_pod_template_hash_label_is_ignored() {
        let mut hashed = web();
        hashed["metadata"]["labels"]["pod-template-hash"] = json!("0123456789");
        assert!(same(&web(), &hashed));
    }

    #[test]
    fn a_label_set_holding_only_the_hash_is_no_label_set() {
        let bare = json!({"spec": {"containers": [{"name": "c"}]}});
        let hashed = json!({
            "metadata": {"labels": {"pod-template-hash": "0123456789"}},
            "spec": {"containers": [{"name": "c"}]}
        });
        assert!(same(&bare, &hashed));
    }

    #[test]
    fn a_null_member_is_an_absent_member_at_any_depth() {
        let mut nulls = web();
        nulls["metadata"]["annotations"] = Value::Null;
        nulls["metadata"]["creationTimestamp"] = Value::Null;
        nulls["spec"]["nodeSelector"] = Value::Null;
        nulls["spec"]["containers"][0]["resources"] = Value::Null;
        assert!(same(&web(), &nulls));
    }

    #[test]
    fn an_empty_list_is_an_absent_list_at_any_depth() {
        let mut empties = web();
        empties["spec"]["volumes"] = json!([]);
        empties["spec"]["containers"][0]["env"] = json!([]);
        empties["spec"]["containers"][0]["args"] = json!([]);
        assert!(same(&web(), &empties));
    }

    #[test]
    fn empty_template_labels_annotations_and_metadata_are_absent() {
        let bare = json!({"spec": {"containers": [{"name": "c"}]}});
        let empty_maps = json!({
            "metadata": {"labels": {}, "annotations": {}},
            "spec": {"containers": [{"name": "c"}]}
        });
        let empty_meta = json!({"metadata": {}, "spec": {"containers": [{"name": "c"}]}});
        assert!(same(&bare, &empty_maps));
        assert!(same(&bare, &empty_meta));
    }

    #[test]
    fn an_empty_map_field_is_absent_at_any_depth() {
        let mut empties = web();
        empties["spec"]["nodeSelector"] = json!({});
        empties["spec"]["containers"][0]["resources"] = json!({"limits": {}, "requests": {}});
        let mut bare_resources = web();
        bare_resources["spec"]["containers"][0]["resources"] = json!({});
        assert!(same(&bare_resources, &empties));
    }

    #[test]
    fn a_null_map_entry_is_an_empty_string_not_an_absent_key() {
        // `map[string]string` decodes `{"tier": null}` to `{"tier": ""}` —
        // a label that exists, with an empty value. Dropping it would call
        // a relabel "no change"; reading it as anything but `""` rolls a
        // pre-T4.4 stored template out against its own re-PUT.
        let mut null_entry = web();
        null_entry["metadata"]["labels"]["tier"] = Value::Null;
        let mut empty_entry = web();
        empty_entry["metadata"]["labels"]["tier"] = json!("");
        assert!(same(&null_entry, &empty_entry));
        assert!(!same(&web(), &null_entry));
        assert!(!same(&web(), &empty_entry));

        let mut null_selector = web();
        null_selector["spec"]["nodeSelector"] = json!({"disk": null});
        let mut empty_selector = web();
        empty_selector["spec"]["nodeSelector"] = json!({"disk": ""});
        assert!(same(&null_selector, &empty_selector));
        assert!(!same(&web(), &null_selector));
        assert!(!same(&web(), &empty_selector));
    }

    #[test]
    fn a_null_quantity_entry_is_kept_verbatim() {
        // A `ResourceList` is `map[ResourceName]Quantity`, not
        // `map[string]string`: `null` decodes to a zero Quantity, which is
        // also what `"0"` decodes to — but this module has no Quantity
        // parser, so it leaves them unequal. That errs toward a spurious
        // rollout, never toward a missed one.
        let mut null_limit = web();
        null_limit["spec"]["containers"][0]["resources"] = json!({"limits": {"cpu": null}});
        let mut zero_limit = web();
        zero_limit["spec"]["containers"][0]["resources"] = json!({"limits": {"cpu": "0"}});
        assert!(!same(&null_limit, &zero_limit));
        assert!(!same(&web(), &null_limit));
    }

    #[test]
    fn every_map_field_is_a_string_map_or_a_quantity_map() {
        // The two lists partition [`MAP_FIELDS`]: a name in neither would
        // silently normalize as a struct and drop its null entries.
        for field in MAP_FIELDS {
            assert!(
                STRING_MAP_FIELDS.contains(field) ^ QUANTITY_MAP_FIELDS.contains(field),
                "{field} is in neither list, or in both"
            );
        }
        assert_eq!(
            MAP_FIELDS.len(),
            STRING_MAP_FIELDS.len() + QUANTITY_MAP_FIELDS.len()
        );
    }

    /// The template a client sends, and the same template as the apiserver
    /// stores it once defaulting reaches its kind — upstream's values,
    /// written out by hand rather than read back from the defaulter, so
    /// this test fails if the two ever stop agreeing.
    fn upstream_defaulted() -> Value {
        let mut t = web();
        t["spec"]["restartPolicy"] = json!("Always");
        t["spec"]["dnsPolicy"] = json!("ClusterFirst");
        t["spec"]["schedulerName"] = json!("default-scheduler");
        t["spec"]["terminationGracePeriodSeconds"] = json!(30);
        t["spec"]["securityContext"] = json!({});
        let c = &mut t["spec"]["containers"][0];
        c["imagePullPolicy"] = json!("IfNotPresent");
        c["terminationMessagePath"] = json!("/dev/termination-log");
        c["terminationMessagePolicy"] = json!("File");
        t
    }

    #[test]
    fn a_template_without_defaults_equals_the_same_template_defaulted() {
        // The defect this closes. A `ReplicaSet` stored before the apiserver
        // defaulted `apps/v1` templates holds the bare form; the Deployment
        // is re-PUT and now holds the defaulted one. Read as an edit, EVERY
        // Deployment gets a new ReplicaSet the first time a defaulted
        // template is written, and every running one is scaled to zero —
        // one cluster-wide rollout of identical pods.
        assert!(same(&web(), &upstream_defaulted()));
        // …and so they are named alike: the hash is taken over the same
        // normalized form.
        assert_eq!(
            NormalizedTemplate::of(&web()).naming_hash(),
            NormalizedTemplate::of(&upstream_defaulted()).naming_hash()
        );
    }

    #[test]
    fn a_value_the_client_set_is_still_a_different_template() {
        // Defaulting fills an ABSENT field and never overwrites, so a
        // `restartPolicy` the author chose stays the edit it is. A defaulter
        // that overwrote would call this pair equal and swallow the rollout
        // the edit asked for — the failure mode that is worse than the one
        // being fixed.
        let mut on_failure = web();
        on_failure["spec"]["restartPolicy"] = json!("OnFailure");
        assert!(!same(&web(), &on_failure));
        assert!(!same(&upstream_defaulted(), &on_failure));

        let mut never_pull = web();
        never_pull["spec"]["containers"][0]["imagePullPolicy"] = json!("Never");
        assert!(!same(&web(), &never_pull));
    }

    #[test]
    fn a_changed_image_is_a_different_template() {
        let mut v2 = web();
        v2["spec"]["containers"][0]["image"] = json!("web:2");
        assert!(!same(&web(), &v2));
    }

    #[test]
    fn a_restart_annotation_is_a_different_template() {
        // `kubectl rollout restart` works by exactly this edit.
        let mut restarted = web();
        restarted["metadata"]["annotations"] =
            json!({"kubectl.kubernetes.io/restartedAt": "2026-09-19T00:00:00Z"});
        assert!(!same(&web(), &restarted));
    }

    #[test]
    fn a_label_other_than_the_hash_is_part_of_the_template() {
        let mut relabelled = web();
        relabelled["metadata"]["labels"]["tier"] = json!("front");
        assert!(!same(&web(), &relabelled));
    }

    #[test]
    fn an_empty_object_that_is_a_pointer_upstream_is_kept() {
        // `emptyDir: {}` IS the volume's source: without it the volume has
        // none. Collapsing `{}` to absent here would hide a real edit.
        let mut with_source = web();
        with_source["spec"]["volumes"] = json!([{"name": "scratch", "emptyDir": {}}]);
        let mut without_source = web();
        without_source["spec"]["volumes"] = json!([{"name": "scratch"}]);
        assert!(!same(&with_source, &without_source));

        // A `{}` a DEFAULT writes is a different case and is covered by
        // `a_template_without_defaults_equals_the_same_template_defaulted`:
        // `securityContext: {}` is what upstream fills an absent one with,
        // so the two templates are the same PodSpec, not a hidden edit.
        let mut probe = web();
        probe["spec"]["containers"][0]["livenessProbe"] = json!({});
        assert!(!same(&web(), &probe));
    }

    #[test]
    fn list_order_and_length_are_part_of_the_template() {
        let two = json!({"spec": {"containers": [{"name": "a"}, {"name": "b"}]}});
        let swapped = json!({"spec": {"containers": [{"name": "b"}, {"name": "a"}]}});
        let with_null = json!({"spec": {"containers": [{"name": "a"}, {"name": "b"}, null]}});
        assert!(!same(&two, &swapped));
        assert!(!same(&two, &with_null));
    }

    #[test]
    fn normalizing_twice_changes_nothing() {
        let messy = json!({
            "metadata": {"labels": {"pod-template-hash": "x", "tier": null}, "annotations": null},
            "spec": {"containers": [{"name": "c", "env": [], "resources": null}]}
        });
        let once = NormalizedTemplate::of(&messy);
        assert_eq!(NormalizedTemplate::of(&once.0), once);
    }

    #[test]
    fn of_spec_template_reads_absent_and_null_as_no_template() {
        assert!(NormalizedTemplate::of_spec_template(&json!({"spec": {}})).is_none());
        assert!(
            NormalizedTemplate::of_spec_template(&json!({"spec": {"template": null}})).is_none()
        );
        assert!(
            NormalizedTemplate::of_spec_template(&json!({"spec": {"template": web()}})).is_some()
        );
    }

    #[test]
    fn the_naming_hash_is_ten_hex_digits_and_follows_the_template() {
        let h1 = NormalizedTemplate::of(&web())
            .naming_hash()
            .map(|h| h.to_string());
        let mut v2 = web();
        v2["spec"]["containers"][0]["image"] = json!("web:2");
        let h2 = NormalizedTemplate::of(&v2)
            .naming_hash()
            .map(|h| h.to_string());
        let h1 = h1.expect("hashable");
        assert_eq!(h1.len(), 10);
        assert!(
            h1.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
        assert_ne!(Some(h1), h2);
    }

    #[test]
    fn equal_templates_get_equal_names() {
        let mut nulls = web();
        nulls["metadata"]["annotations"] = Value::Null;
        nulls["spec"]["volumes"] = json!([]);
        assert_eq!(
            NormalizedTemplate::of(&web()).naming_hash(),
            NormalizedTemplate::of(&nulls).naming_hash()
        );
    }

    #[test]
    fn the_naming_hash_keeps_the_names_it_always_gave() {
        // FNV-1a over the compact JSON, top 10 of 16 hex digits — the
        // rendering the ReplicaSet names have always had, so a template the
        // normalization AND the defaulting leave untouched keeps its old
        // name. A template with no `spec` is exactly such a template: there
        // is no PodSpec to default.
        let t = json!({"metadata": {"labels": {"app": "web"}}});
        let bytes = serde_json::to_vec(&t).expect("serializable");
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for b in &bytes {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        let old: String = format!("{h:016x}").chars().take(10).collect();
        assert_eq!(
            NormalizedTemplate::of(&t)
                .naming_hash()
                .map(|h| h.to_string()),
            Some(old)
        );
    }
}
