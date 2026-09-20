//! `metadata.ownerReferences` at WRITE TIME, against upstream's
//! `validateOwnerReference` / `ValidateOwnerReferences`
//! (`apimachinery/pkg/api/validation/objectmeta.go:69-108`, Kubernetes
//! v1.34.0), row by row, over real HTTP into a real store.
//!
//! ★ WHY THESE ROWS LIVE HERE. They arrived in the gc table because that is
//! where owner references are READ, and sat `OutOfScope` there with the
//! reason "write-time validation belongs to the apiserver, and
//! engenho-apiserver does not validate ownerReferences yet". The rule now
//! exists, so the rows are claimed by the lane that owns them. The gc table
//! still holds them; `engenho-controllers/tests/oracle_gc.rs` should point
//! its two exemptions at this file (a one-line change in that crate, left to
//! its lane).
//!
//! ★ WHAT THE ADAPTER DRIVES, AND WHY IT IS THE HTTP PATH. The rule is a
//! `metadata` rule, so it is only worth anything if the WRITE PIPELINE runs
//! it. Calling `validation::validate_object_meta` here would pass whether or
//! not `handler/write_plan.rs` ever called it — the defect this file exists
//! to catch. So each row is POSTed as a real object and the verdict is read
//! off the answer: 201 is `valid: true`, 422 is `valid: false` plus the
//! causes parsed back out of the `Status.message`, which is the text a
//! client renders.
//!
//! ★ ONE KEY IS LEFT UNCHECKED, on purpose. Two rows also carry
//! `parsed_gvk`, upstream's intermediate parse of `apiVersion`. It is not
//! observable from an HTTP answer and is not behaviour: what the parse
//! DECIDES is, and that is the `apiVersion` violation the same rows assert.
//! The harness records the key in the report rather than letting the
//! narrowing go unnoticed.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use engenho_apiserver::{ApiServer, ResourceHandler, StoreBackedHandler};
use engenho_oracle::{Answer, Case, OutOfScope, Vector, assert_table};
use engenho_store::{InProcessRouter, StoreMesh, default_config};

// ═══════════════════════════════════════════════════════════════════════════
//  Harness — one store, a built-in kind and a custom one.
// ═══════════════════════════════════════════════════════════════════════════

/// Both kinds are served so the same rule can be asked of a built-in and of
/// a custom resource: `metadata` is not a per-kind table, and a check that
/// only ever saw `Pod` could not tell the difference.
struct Harness {
    /// Held for the life of the test: dropping it stops serving.
    _server: ApiServer,
    client: reqwest::Client,
    pods: String,
    widgets: String,
}

impl Harness {
    async fn boot(cluster: &str) -> Self {
        let router = InProcessRouter::new();
        let cfg = default_config(cluster).expect("a store config");
        let store = Arc::new(
            StoreMesh::start(1, "in-process://1".into(), router, cfg)
                .await
                .expect("the store starts"),
        );
        store.initialize_singleton().await.expect("singleton");
        assert!(store.wait_for_leadership(Duration::from_secs(5)).await);

        let pods: Arc<dyn ResourceHandler> =
            Arc::new(StoreBackedHandler::for_kind(store.clone(), "Pod").expect("Pod is cataloged"));
        let widgets: Arc<dyn ResourceHandler> = Arc::new(StoreBackedHandler::new(
            store.clone(),
            "example.com",
            "v1",
            "Widget",
            "widgets",
            true,
        ));
        let server = ApiServer::start(
            "127.0.0.1:0".parse().expect("a loopback address"),
            vec![pods, widgets],
            None,
        )
        .await
        .expect("the server binds");
        let addr = server.local_addr();
        Self {
            _server: server,
            client: reqwest::Client::new(),
            pods: format!("http://{addr}/api/v1/namespaces/default/pods"),
            widgets: format!("http://{addr}/apis/example.com/v1/namespaces/default/widgets"),
        }
    }

    async fn post(&self, collection: &str, body: &Value) -> (u16, Value) {
        let response = self
            .client
            .post(collection)
            .json(body)
            .send()
            .await
            .expect("the request reaches the server");
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }
}

/// A pod that is legal in every respect except the references it carries.
fn pod(name: &str, references: &Value) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "ownerReferences": references},
        "spec": {"containers": [{"name": "c", "image": "busybox:1.36"}]},
    })
}

// ═══════════════════════════════════════════════════════════════════════════
//  Reading a verdict back off the wire.
// ═══════════════════════════════════════════════════════════════════════════

/// engenho reports an ABSOLUTE path (`metadata.ownerReferences[0].uid`);
/// upstream's row names the field RELATIVE to the reference (`uid`), and the
/// empty string when the fault is the reference — or the list — as a whole
/// rather than one of its fields.
fn field_within_the_reference(path: &str) -> &str {
    let Some(rest) = path.strip_prefix("metadata.ownerReferences") else {
        return "";
    };
    rest.split_once("].").map_or("", |(_, field)| field)
}

/// Upstream's cause list, read back out of the one sentence a 422 carries:
/// `<Kind> "<name>" is invalid: <field>: <detail>; <field>: <detail>`.
fn causes(message: &str) -> Vec<Value> {
    let Some((_, tail)) = message.split_once(" is invalid: ") else {
        return Vec::new();
    };
    tail.split("; ")
        .map(|cause| {
            let (path, detail) = cause.split_once(": ").unwrap_or(("", cause));
            json!({"field": field_within_the_reference(path), "detail": detail})
        })
        .collect()
}

/// The references one row asks about: a single-reference row wraps its one
/// `owner_ref`, a list row uses `owner_refs` as it stands.
fn references_of(case: &Case) -> Option<Value> {
    match case.input.get("fn").and_then(Value::as_str) {
        Some("validateOwnerReference") => Some(json!([case.input["owner_ref"].clone()])),
        Some("ValidateOwnerReferences") => Some(case.input["owner_refs"].clone()),
        _ => None,
    }
}

async fn answer(harness: &Harness, index: usize, case: &Case) -> Answer {
    let Some(references) = references_of(case) else {
        return Answer::NotChecked;
    };
    let name = format!("owner-{index}");
    let (status, body) = harness.post(&harness.pods, &pod(&name, &references)).await;
    assert!(
        status == 201 || status == 422,
        "{}: a create is admitted or refused as invalid, not {status}: {body}",
        case.name
    );
    let errors = if status == 201 {
        Vec::new()
    } else {
        causes(body["message"].as_str().unwrap_or_default())
    };
    Answer::Checked(json!({"valid": status == 201, "errors": errors}))
}

// ═══════════════════════════════════════════════════════════════════════════
//  What this file does not answer.
// ═══════════════════════════════════════════════════════════════════════════

/// Every other kind in the gc table is the garbage collector's own
/// behaviour — how a reference is RESOLVED on a tick, not whether it may be
/// written. Those rows are claimed (checked, or exempted with their own
/// reason) by `engenho-controllers/tests/oracle_gc.rs`; repeating either
/// verdict here would make two files answer for one rule.
const GC_OWN: &str = "owner RESOLUTION, not write-time validation: claimed by \
     engenho-controllers/tests/oracle_gc.rs, which checks or exempts it there";

const OUT_OF_SCOPE: &[OutOfScope] = &[
    OutOfScope::kind("DeferredDiscoveryRESTMapper.RESTMapping", GC_OWN),
    OutOfScope::kind("absentOwnerCache.lru", GC_OWN),
    OutOfScope::kind("addDependentToOwners", GC_OWN),
    OutOfScope::kind("apiResource", GC_OWN),
    OutOfScope::kind("attemptToDeleteItem", GC_OWN),
    OutOfScope::kind("attemptToDeleteItem.sequence", GC_OWN),
    OutOfScope::kind("attemptToDeleteWorker", GC_OWN),
    OutOfScope::kind("classifyReferences", GC_OWN),
    OutOfScope::kind("deleteObject", GC_OWN),
    OutOfScope::kind("getAlternateOwnerIdentity", GC_OWN),
    OutOfScope::kind("integration", GC_OWN),
    OutOfScope::kind("isDangling", GC_OWN),
    OutOfScope::kind("isDangling.sequence", GC_OWN),
    OutOfScope::kind(
        "kube_runtime::reflector::ObjectRef::<Pod>::from_owner_ref",
        GC_OWN,
    ),
    OutOfScope::kind("kube_runtime::reflector::ObjectRef::eq/hash", GC_OWN),
    OutOfScope::kind("processGraphChanges", GC_OWN),
    OutOfScope::kind("processGraphChanges.sequence", GC_OWN),
    OutOfScope::kind("scenario", GC_OWN),
];

// ═══════════════════════════════════════════════════════════════════════════
//  The runs.
// ═══════════════════════════════════════════════════════════════════════════

#[tokio::test]
async fn owner_reference_validation_agrees_with_upstream() {
    let harness = Harness::boot("apiserver-oracle-owner-refs").await;
    let table = Vector::GcOwnerResolution.load();
    let mut answers = HashMap::new();
    for (index, case) in table.cases.iter().enumerate() {
        answers.insert(case.name.clone(), answer(&harness, index, case).await);
    }
    let report = assert_table(&table, OUT_OF_SCOPE, &[], |case| {
        answers.remove(&case.name).expect("answered")
    });
    // Both write-time kinds, every row of them. A row that stopped being
    // checked would otherwise slide into the out-of-scope count in silence.
    assert_eq!(
        report.checked, 6,
        "every validateOwnerReference / ValidateOwnerReferences row is checked: {report:?}"
    );
    assert_eq!(report.agree, 6, "and every one agrees: {report:?}");
}

#[tokio::test]
async fn the_rule_reaches_a_custom_resource_too() {
    // `metadata` belongs to every kind. A rule wired into the per-kind
    // table would refuse this reference on a Pod and store it on a Widget,
    // and no Pod test could tell.
    let harness = Harness::boot("apiserver-oracle-owner-refs-cr").await;
    let banned = json!([{"apiVersion": "v1", "kind": "Event", "name": "e", "uid": "u1"}]);
    let widget = json!({
        "apiVersion": "example.com/v1",
        "kind": "Widget",
        "metadata": {"name": "w", "ownerReferences": banned},
        "spec": {"size": 1},
    });
    let (status, body) = harness.post(&harness.widgets, &widget).await;
    assert_eq!(status, 422, "a custom resource is judged too: {body}");
    assert_eq!(
        causes(body["message"].as_str().unwrap_or_default()),
        vec![json!({"field": "", "detail": "/v1, Kind=Event is disallowed from being an owner"})],
        "{body}"
    );

    // The positive control: the same kind, a legal owner, stored.
    let good = json!([{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "rs", "uid": "u2"}]);
    let widget = json!({
        "apiVersion": "example.com/v1",
        "kind": "Widget",
        "metadata": {"name": "ok", "ownerReferences": good},
        "spec": {"size": 1},
    });
    let (status, body) = harness.post(&harness.widgets, &widget).await;
    assert_eq!(status, 201, "a legal reference is still admitted: {body}");
}
