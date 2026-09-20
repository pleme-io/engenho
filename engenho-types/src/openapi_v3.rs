//! Vendored Kubernetes OpenAPI v3 group documents, embedded into the
//! binary.
//!
//! The apiserver serves the K8s OpenAPI-v3 discovery surface
//! (`/openapi/v3` index + `/openapi/v3/api/v1` + `/openapi/v3/apis/<g>/<v>`)
//! that `kubectl explain` and client-side `--validate` consume. Those
//! consumers expect the FULL per-kind schemas with
//! `x-kubernetes-group-version-kind` metadata — exactly the bodies vendored
//! under `vendor/openapi/v1.34.0/` (BLAKE3-attested via `MANIFEST.yaml`,
//! CI-roundtrip-verified by `tests/vendored_openapi_blake3.rs`).
//!
//! Embedding via `include_str!` means the apiserver never reads the
//! filesystem at runtime — the documents are part of the binary, so the
//! served bytes can never drift from the attested source.
//!
//! ## Single source of truth
//!
//! [`SERVED`] is the ONE table that drives both the `/openapi/v3` index and
//! the per-group [`document_for`] lookup. It mirrors `MANIFEST.yaml`'s
//! `files` list, scoped to the schema-backed (non-opaque) cataloged groups.
//! Per the ★★ CATALOG REFLECTION invariant the set of `(group, version)`
//! pairs here MUST equal the distinct NON-OPAQUE pairs in
//! [`crate::generated_v1_34::RESOURCE_CATALOG`] — a test
//! (`tests/generated_catalog_invariants.rs`) asserts it, so adding a group is
//! one catalog change + one vendored file + one [`SERVED`] row, never a
//! hand-wired route.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use serde_json::Value;

/// The vendored core (`""`/v1) OpenAPI v3 document.
pub const CORE_V1: &str = include_str!("../vendor/openapi/v1.34.0/api__v1_openapi.json");

/// The vendored apps/v1 OpenAPI v3 document.
pub const APPS_V1: &str = include_str!("../vendor/openapi/v1.34.0/apis__apps__v1_openapi.json");

/// The vendored rbac.authorization.k8s.io/v1 OpenAPI v3 document.
pub const RBAC_V1: &str =
    include_str!("../vendor/openapi/v1.34.0/apis__rbac.authorization.k8s.io__v1_openapi.json");

/// The vendored batch/v1 OpenAPI v3 document (Job, CronJob).
pub const BATCH_V1: &str = include_str!("../vendor/openapi/v1.34.0/apis__batch__v1_openapi.json");

/// The vendored networking.k8s.io/v1 OpenAPI v3 document (Ingress,
/// IngressClass, NetworkPolicy).
pub const NETWORKING_V1: &str =
    include_str!("../vendor/openapi/v1.34.0/apis__networking.k8s.io__v1_openapi.json");

/// The vendored policy/v1 OpenAPI v3 document (PodDisruptionBudget).
pub const POLICY_V1: &str = include_str!("../vendor/openapi/v1.34.0/apis__policy__v1_openapi.json");

/// The vendored storage.k8s.io/v1 OpenAPI v3 document (StorageClass, CSINode,
/// CSIDriver, VolumeAttachment, CSIStorageCapacity).
pub const STORAGE_V1: &str =
    include_str!("../vendor/openapi/v1.34.0/apis__storage.k8s.io__v1_openapi.json");

/// The vendored scheduling.k8s.io/v1 OpenAPI v3 document (PriorityClass).
pub const SCHEDULING_V1: &str =
    include_str!("../vendor/openapi/v1.34.0/apis__scheduling.k8s.io__v1_openapi.json");

/// The vendored coordination.k8s.io/v1 OpenAPI v3 document (Lease).
pub const COORDINATION_V1: &str =
    include_str!("../vendor/openapi/v1.34.0/apis__coordination.k8s.io__v1_openapi.json");

/// The vendored node.k8s.io/v1 OpenAPI v3 document (RuntimeClass).
pub const NODE_V1: &str =
    include_str!("../vendor/openapi/v1.34.0/apis__node.k8s.io__v1_openapi.json");

/// The vendored autoscaling/v2 OpenAPI v3 document (HorizontalPodAutoscaler).
pub const AUTOSCALING_V2: &str =
    include_str!("../vendor/openapi/v1.34.0/apis__autoscaling__v2_openapi.json");

/// One served OpenAPI v3 group document: the `(group, version)` it
/// describes, the embedded body, and the BLAKE3 digest from the manifest
/// (used as the `?hash=` cache key in the discovery index).
#[derive(Clone, Copy, Debug)]
pub struct ServedDoc {
    /// API group (`""` for core).
    pub group: &'static str,
    /// API version (`"v1"`).
    pub version: &'static str,
    /// The full vendored OpenAPI v3 document body.
    pub body: &'static str,
    /// The BLAKE3 digest of `body` per `MANIFEST.yaml` — a stable per-doc
    /// cache key kubectl appends as `?hash=`.
    pub blake3: &'static str,
}

impl ServedDoc {
    /// The discovery-index path key for this document: `api/v1` for the
    /// core group, `apis/<group>/<version>` for a named group. (Matches the
    /// upstream kube-apiserver `/openapi/v3` key convention.)
    #[must_use]
    pub fn index_key(&self) -> String {
        if self.group.is_empty() {
            ["api/", self.version].concat()
        } else {
            ["apis/", self.group, "/", self.version].concat()
        }
    }
}

/// Every served OpenAPI v3 group document — the SINGLE source the discovery
/// index + [`document_for`] both iterate. Scoped to exactly the schema-backed
/// (non-opaque) cataloged groups. BLAKE3 digests mirror `MANIFEST.yaml` (and
/// are re-verified against `body` by a test, so a manifest/body drift fails
/// CI). Per the ★★ CATALOG REFLECTION invariant the set of `(group, version)`
/// pairs here MUST equal the distinct pairs of the NON-OPAQUE rows in
/// [`crate::generated_v1_34::RESOURCE_CATALOG`].
pub const SERVED: &[ServedDoc] = &[
    ServedDoc {
        group: "",
        version: "v1",
        body: CORE_V1,
        blake3: "3ef14c1747e3d2cb04d45dfd8376e2ff639d48d8a335ce4d8dbe7daa828eafda",
    },
    ServedDoc {
        group: "apps",
        version: "v1",
        body: APPS_V1,
        blake3: "61ed5cd6c4197a656225ff8e69ae011b29a8bcdcc0b1b5394e5f4feea021a5f2",
    },
    ServedDoc {
        group: "rbac.authorization.k8s.io",
        version: "v1",
        body: RBAC_V1,
        blake3: "d4ee15fa2165bfa334aa39722f84f1cc0f80fbe9e4fc7190559e6de94e9f5309",
    },
    // ── M0.0.4 typed-promotion groups (previously served opaque) ──────────
    ServedDoc {
        group: "batch",
        version: "v1",
        body: BATCH_V1,
        blake3: "22cf4a19be81fe87ca2f81db66865ee8b9f22c8ba604d3f12df4d52733b15579",
    },
    ServedDoc {
        group: "networking.k8s.io",
        version: "v1",
        body: NETWORKING_V1,
        blake3: "9ec72a7c7eecbd5c9d979ae4b5fb96231b49cf8e94d5e6bcdc10cf2640723856",
    },
    ServedDoc {
        group: "policy",
        version: "v1",
        body: POLICY_V1,
        blake3: "51b97b1f84d1ace1928016e27ee23b3704aca19939d7476cd507ba7e735ff115",
    },
    ServedDoc {
        group: "storage.k8s.io",
        version: "v1",
        body: STORAGE_V1,
        blake3: "5e696a939eeea0817be84b881bab309fe982ce387074cf364c8cfa520e0ef60a",
    },
    ServedDoc {
        group: "scheduling.k8s.io",
        version: "v1",
        body: SCHEDULING_V1,
        blake3: "8e0fb9ed304a7195c504e6db33ddfb0d2c917a98dcc5704c7723ce7f5476cb92",
    },
    ServedDoc {
        group: "coordination.k8s.io",
        version: "v1",
        body: COORDINATION_V1,
        blake3: "47db299aebd28c76a39b3180def778184f92aa3edad2ad1c261ad971f70f47dc",
    },
    ServedDoc {
        group: "node.k8s.io",
        version: "v1",
        body: NODE_V1,
        blake3: "bcae475e24b86173dccf1c9fbe4212548cac2d24d8c8285608db5fab7628b529",
    },
    ServedDoc {
        group: "autoscaling",
        version: "v2",
        body: AUTOSCALING_V2,
        blake3: "c9985c686485a5d03bf250b32ac48d73d287e56e3493242f5b354565d8e5d396",
    },
];

/// The verbatim OpenAPI v3 document for `(group, version)`, or `None` if no
/// document is served for that pair. The core group is the empty string.
///
/// Driven by [`SERVED`] so the lookup can never advertise a pair the
/// discovery index doesn't list (and vice versa).
#[must_use]
pub fn document_for(group: &str, version: &str) -> Option<&'static str> {
    SERVED
        .iter()
        .find(|d| d.group == group && d.version == version)
        .map(|d| d.body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn document_for_apps_is_some_and_openapi_3() {
        let doc = document_for("apps", "v1").expect("apps/v1 served");
        let parsed: serde_json::Value =
            serde_json::from_str(doc).expect("apps/v1 doc is valid JSON");
        assert_eq!(
            parsed.get("openapi").and_then(|v| v.as_str()),
            Some("3.0.0"),
            "apps/v1 vendored doc is openapi 3.0.0"
        );
        assert!(
            parsed
                .get("components")
                .and_then(|c| c.get("schemas"))
                .and_then(|s| s.get("io.k8s.api.apps.v1.Deployment"))
                .is_some(),
            "apps/v1 doc carries the Deployment schema"
        );
    }

    #[test]
    fn document_for_core_carries_pod() {
        let doc = document_for("", "v1").expect("core/v1 served");
        let parsed: serde_json::Value =
            serde_json::from_str(doc).expect("core/v1 doc is valid JSON");
        assert!(
            parsed
                .get("components")
                .and_then(|c| c.get("schemas"))
                .and_then(|s| s.get("io.k8s.api.core.v1.Pod"))
                .is_some(),
            "core/v1 doc carries the Pod schema"
        );
    }

    #[test]
    fn document_for_uncataloged_is_none() {
        assert!(document_for("nope.example.com", "v1").is_none());
        assert!(document_for("apps", "v2").is_none());
    }

    #[test]
    fn index_keys_follow_core_vs_grouped_convention() {
        for d in SERVED {
            let key = d.index_key();
            if d.group.is_empty() {
                assert_eq!(key, "api/v1", "core index key is api/v1");
            } else {
                assert_eq!(
                    key,
                    format!("apis/{}/{}", d.group, d.version),
                    "named-group index key is apis/<g>/<v>"
                );
            }
        }
    }

    #[test]
    fn served_blake3_matches_embedded_body() {
        // The digest in SERVED is a cache key; it MUST equal the BLAKE3 of
        // the embedded body, else the manifest and the binary disagree.
        for d in SERVED {
            let actual = blake3::hash(d.body.as_bytes()).to_hex().to_string();
            assert_eq!(
                actual, d.blake3,
                "BLAKE3 drift for served {}/{} — body hashes to {actual}, SERVED says {}",
                d.group, d.version, d.blake3
            );
        }
    }
}

// ── The lowered schema index — parsed once, owned by neither consumer ─────

/// Why one vendored document contributed nothing to [`SchemaIndex`].
///
/// A fault is DATA, not a panic and not a silent skip: the documents are
/// `include_str!`-embedded and BLAKE3-attested, so a fault here means the
/// binary carries something the attestation did not cover. The kinds that
/// document would have declared then resolve to `None` — ignorance, never
/// an empty-but-confident answer.
#[derive(Debug, thiserror::Error)]
pub enum IndexFault {
    /// The embedded body is not JSON.
    #[error("the vendored body is not JSON: {0}")]
    NotJson(#[from] serde_json::Error),
    /// The body parsed but carries no `components/schemas` object.
    #[error("the vendored body carries no components/schemas object")]
    NoComponents,
}

/// One document that did not make it into the index, and why.
#[derive(Debug, thiserror::Error)]
#[error("openapi v3 document for group `{group}` version `{version}`: {fault}")]
pub struct DocFault {
    /// API group of the document that faulted (`""` for core).
    pub group: &'static str,
    /// API version of the document that faulted.
    pub version: &'static str,
    /// What went wrong.
    pub fault: IndexFault,
}

/// How many `$ref` / `allOf` / `items` hops [`SchemaIndex::deref`] will take
/// before it reports ignorance.
///
/// The vendored documents resolve a reference in one or two hops, so this is
/// slack, not a tuning knob. It exists because the alternative to a bound is
/// a stack overflow: a `$ref` cycle (`A → B → A`) has no terminating
/// `properties` node, and an unbounded walk aborts the process rather than
/// returning an answer. A bound turns that into `None`.
const DEREF_HOPS: usize = 32;

/// Every vendored OpenAPI v3 document, parsed once and indexed by what
/// callers actually ask for: the root schema of a `(group, version, kind)`,
/// and the concrete node behind a `$ref`.
///
/// ## Why this lives here
///
/// Resolving an OpenAPI component is not a store concern or an apiserver
/// concern — both need it, and each had grown its own copy: `engenho-store`
/// re-parsed a whole group document on every strategic-merge cache miss to
/// find a schema name, and `engenho-apiserver` parsed the same bytes again
/// to lower its field-validation shapes. Two parses of one attested byte
/// string, each with its own idea of what `$ref` means. The index is the
/// one lowering, owned by neither.
///
/// ## What it does not do
///
/// It does not interpret. `root` and `component` hand back the schema
/// `Value` as vendored, and `deref` only resolves indirection — the
/// `x-kubernetes-*` extensions on a field stay for the caller to read,
/// because the store reads them as patch strategies and the apiserver reads
/// them as shapes, and folding either reading in here would make the index
/// answer a question it was not asked.
#[derive(Debug)]
pub struct SchemaIndex {
    /// Component name (`io.k8s.api.apps.v1.Deployment`) → its schema node.
    ///
    /// Merged across documents. That is sound because every vendored
    /// document is cut from the same release, so a component two documents
    /// both carry (`…meta.v1.ObjectMeta`) is the same bytes in each — and
    /// it is not assumed: `tests/openapi_schema_index.rs` asserts that no
    /// name is defined twice with different content.
    components: BTreeMap<String, Value>,
    /// `(group, version, kind)` → the component name of its root schema,
    /// read from `x-kubernetes-group-version-kind`.
    roots: BTreeMap<(String, String, String), String>,
    /// Documents that contributed nothing, and why. Empty in a sound build.
    faults: Vec<DocFault>,
}

/// The index over [`SERVED`], built on first use.
///
/// One per process, however many `PatchSchemaEnv`s or validators exist: the
/// documents are static bytes, so a second parse would produce the same map
/// at the cost of parsing megabytes of JSON again.
pub static INDEX: LazyLock<SchemaIndex> = LazyLock::new(|| SchemaIndex::from_documents(SERVED));

impl SchemaIndex {
    /// Index `docs`. A document that does not parse is recorded in
    /// [`Self::faults`] and skipped; it never panics, and the kinds it would
    /// have declared resolve to `None`.
    #[must_use]
    pub fn from_documents(docs: &[ServedDoc]) -> Self {
        let mut components: BTreeMap<String, Value> = BTreeMap::new();
        let mut roots: BTreeMap<(String, String, String), String> = BTreeMap::new();
        let mut faults = Vec::new();

        for doc in docs {
            let parsed: Value = match serde_json::from_str(doc.body) {
                Ok(parsed) => parsed,
                Err(error) => {
                    faults.push(DocFault {
                        group: doc.group,
                        version: doc.version,
                        fault: IndexFault::NotJson(error),
                    });
                    continue;
                }
            };
            let Some(schemas) = parsed
                .pointer("/components/schemas")
                .and_then(Value::as_object)
            else {
                faults.push(DocFault {
                    group: doc.group,
                    version: doc.version,
                    fault: IndexFault::NoComponents,
                });
                continue;
            };

            for (name, schema) in schemas {
                if let Some(gvks) = schema
                    .get("x-kubernetes-group-version-kind")
                    .and_then(Value::as_array)
                {
                    for gvk in gvks {
                        let field =
                            |key: &str| gvk.get(key).and_then(Value::as_str).unwrap_or_default();
                        roots
                            .entry((
                                field("group").to_owned(),
                                field("version").to_owned(),
                                field("kind").to_owned(),
                            ))
                            .or_insert_with(|| name.clone());
                    }
                }
                components
                    .entry(name.clone())
                    .or_insert_with(|| schema.clone());
            }
        }

        Self {
            components,
            roots,
            faults,
        }
    }

    /// The root schema node for `(group, version, kind)`, or `None` when no
    /// vendored document declares it.
    ///
    /// `None` is a statement of ignorance — the eight opaque groups and
    /// every custom resource land here — never "this kind has no schema".
    #[must_use]
    pub fn root(&self, group: &str, version: &str, kind: &str) -> Option<&Value> {
        let name = self
            .roots
            .get(&(group.to_owned(), version.to_owned(), kind.to_owned()))?;
        self.components.get(name)
    }

    /// The schema node of the component `name`
    /// (`io.k8s.api.core.v1.Container`), as vendored.
    #[must_use]
    pub fn component(&self, name: &str) -> Option<&Value> {
        self.components.get(name)
    }

    /// Resolve `allOf` / `$ref` / `items` indirection and return the concrete
    /// schema node — the one that carries `properties`.
    ///
    /// Handles the `{"allOf":[{"$ref":…}]}` shape the vendored documents use
    /// for an object-valued field, a bare `{"$ref":…}`, an already-concrete
    /// node (returned unchanged), and an array node (descends into `items`).
    ///
    /// `None` when the chain does not reach a node with `properties` — a
    /// dangling `$ref`, a scalar, or a cycle, which is bounded by
    /// [`DEREF_HOPS`] rather than followed until the stack runs out.
    #[must_use]
    pub fn deref<'a>(&'a self, node: &'a Value) -> Option<&'a Value> {
        self.deref_within(node, DEREF_HOPS)
    }

    fn deref_within<'a>(&'a self, node: &'a Value, hops: usize) -> Option<&'a Value> {
        if node.get("properties").is_some() {
            return Some(node);
        }
        // A cycle has no `properties` node to stop at, so the hop budget is
        // what turns "would never terminate" into "cannot answer".
        let hops = hops.checked_sub(1)?;

        if let Some(reference) = node.get("$ref").and_then(Value::as_str) {
            let name = reference.rsplit('/').next()?;
            return self.deref_within(self.components.get(name)?, hops);
        }
        if let Some(all_of) = node.get("allOf").and_then(Value::as_array) {
            for sub in all_of {
                if let Some(reference) = sub.get("$ref").and_then(Value::as_str) {
                    let name = reference.rsplit('/').next()?;
                    if let Some(target) = self.components.get(name) {
                        return self.deref_within(target, hops);
                    }
                } else if sub.get("properties").is_some() {
                    return Some(sub);
                }
            }
        }
        if let Some(items) = node.get("items") {
            return self.deref_within(items, hops);
        }
        None
    }

    /// The documents that contributed nothing to this index, and why.
    ///
    /// A consumer with a logger reports these once at startup; the index
    /// itself records rather than logs, so that it owes nothing to a
    /// tracing subscriber being installed.
    #[must_use]
    pub fn faults(&self) -> &[DocFault] {
        &self.faults
    }

    /// How many `(group, version, kind)` triples resolve to a root schema.
    /// The denominator for any claim made about this index.
    #[must_use]
    pub fn kind_count(&self) -> usize {
        self.roots.len()
    }

    /// How many distinct components the index holds.
    #[must_use]
    pub fn component_count(&self) -> usize {
        self.components.len()
    }
}

// ── Verb derivation — the contract, not a hand-list ───────────────────────

/// A Kubernetes API verb, as advertised in discovery's `verbs` array.
///
/// Closed by construction: the set of verbs upstream advertises is fixed by
/// the API contract, so a new one is a deliberate widening here rather than a
/// string appearing somewhere in a handler.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Verb {
    /// Read one object by name.
    Get,
    /// Read the collection.
    List,
    /// Stream changes.
    Watch,
    /// Create into the collection.
    Create,
    /// Replace one object (HTTP PUT).
    Update,
    /// Merge into one object (HTTP PATCH).
    Patch,
    /// Remove one object by name.
    Delete,
    /// Remove the whole collection (HTTP DELETE on the collection path).
    DeleteCollection,
}

impl Verb {
    /// The discovery wire string.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::List => "list",
            Self::Watch => "watch",
            Self::Create => "create",
            Self::Update => "update",
            Self::Patch => "patch",
            Self::Delete => "delete",
            Self::DeleteCollection => "deletecollection",
        }
    }
}

impl core::fmt::Display for Verb {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// Derive the verb set upstream advertises for `plural` in `group`/`version`,
/// **read out of the vendored OpenAPI document** rather than hand-listed.
///
/// This is the L1 half of the conformance differential: the pinned document is
/// an oracle that is always present, needs no running cluster, and is the same
/// bytes upstream publishes. A hand-written verb table can drift from it
/// silently; a derivation cannot.
///
/// The mapping is upstream's own REST convention:
///
/// | OpenAPI path | method | verb |
/// |---|---|---|
/// | `…/{plural}` | `get` | `list` |
/// | `…/{plural}` | `post` | `create` |
/// | `…/{plural}` | `delete` | `deletecollection` |
/// | `…/{plural}/{name}` | `get` | `get` |
/// | `…/{plural}/{name}` | `put` | `update` |
/// | `…/{plural}/{name}` | `patch` | `patch` |
/// | `…/{plural}/{name}` | `delete` | `delete` |
/// | `…/watch/{plural}` | `get` | `watch` |
///
/// Returns `None` when the group/version has no vendored document — the eight
/// opaque groups. `None` is a *statement of ignorance*, never an empty set:
/// an empty set would read as "upstream advertises no verbs", which is the
/// vacuity failure this distinction exists to prevent.
///
/// Namespaced kinds appear under both `/namespaces/{namespace}/{plural}` and
/// a cluster-wide `…/{plural}` list path; both are scanned, and the verbs are
/// unioned, because discovery advertises one verb set per resource.
#[must_use]
pub fn verbs_for(group: &str, version: &str, plural: &str) -> Option<BTreeSet<Verb>> {
    let body = document_for(group, version)?;
    let doc: serde_json::Value = serde_json::from_str(body).ok()?;
    let paths = doc.get("paths")?.as_object()?;

    let mut verbs = BTreeSet::new();
    for (path, item) in paths {
        let Some(methods) = item.as_object() else {
            continue;
        };
        // Trailing segment analysis. `{name}` is upstream's path-parameter
        // spelling for the item path.
        let trimmed = path.trim_end_matches('/');
        let is_watch = trimmed.contains("/watch/");
        let ends_with_plural = trimmed.ends_with(&["/", plural].concat());
        let ends_with_item = trimmed.ends_with(&["/", plural, "/{name}"].concat());

        if !ends_with_plural && !ends_with_item {
            continue;
        }

        for method in methods.keys() {
            let verb = match (method.as_str(), is_watch, ends_with_item) {
                // The deprecated /watch/ paths are how the document spells
                // the watch capability; discovery still advertises `watch`.
                ("get", true, _) => Some(Verb::Watch),
                ("get", false, false) => Some(Verb::List),
                ("post", false, false) => Some(Verb::Create),
                ("delete", false, false) => Some(Verb::DeleteCollection),
                ("get", false, true) => Some(Verb::Get),
                ("put", false, true) => Some(Verb::Update),
                ("patch", false, true) => Some(Verb::Patch),
                ("delete", false, true) => Some(Verb::Delete),
                _ => None,
            };
            if let Some(v) = verb {
                verbs.insert(v);
            }
        }
    }

    // A document that mentions the plural but yields no verb is a parse
    // failure, not a resource with no verbs — report ignorance.
    if verbs.is_empty() { None } else { Some(verbs) }
}

#[cfg(test)]
mod verb_tests {
    use super::*;

    /// A full-CRUD kind derives the complete upstream verb set.
    #[test]
    fn clusterroles_derive_full_crud() {
        let v = verbs_for("rbac.authorization.k8s.io", "v1", "clusterroles")
            .expect("rbac/v1 is vendored");
        for want in [
            Verb::Get,
            Verb::List,
            Verb::Watch,
            Verb::Create,
            Verb::Update,
            Verb::Patch,
            Verb::Delete,
            Verb::DeleteCollection,
        ] {
            assert!(v.contains(&want), "clusterroles must advertise {want}");
        }
    }

    /// Namespaced kinds union their namespaced and cluster-wide list paths.
    #[test]
    fn namespaced_kind_derives_verbs() {
        let v = verbs_for("apps", "v1", "deployments").expect("apps/v1 is vendored");
        assert!(v.contains(&Verb::List) && v.contains(&Verb::Create) && v.contains(&Verb::Watch));
    }

    /// The core group derives too (group is the empty string).
    #[test]
    fn core_group_derives_verbs() {
        let v = verbs_for("", "v1", "configmaps").expect("core/v1 is vendored");
        assert!(
            v.contains(&Verb::DeleteCollection),
            "configmaps support deletecollection"
        );
    }

    /// **Ignorance is not an empty set.** An unvendored group returns `None`,
    /// which callers must not read as "advertises nothing".
    #[test]
    fn unvendored_group_is_none_not_empty() {
        assert_eq!(
            verbs_for("authorization.k8s.io", "v1", "selfsubjectaccessreviews"),
            None,
            "the 8 opaque groups have no vendored document — report ignorance"
        );
        assert_eq!(verbs_for("no.such.group", "v1", "widgets"), None);
    }

    /// A plural that does not appear in a vendored doc is also ignorance.
    #[test]
    fn unknown_plural_in_a_vendored_group_is_none() {
        assert_eq!(verbs_for("apps", "v1", "notathing"), None);
    }

    #[test]
    fn verb_wire_strings_are_the_discovery_spellings() {
        assert_eq!(Verb::DeleteCollection.as_str(), "deletecollection");
        assert_eq!(Verb::List.to_string(), "list");
    }
}
