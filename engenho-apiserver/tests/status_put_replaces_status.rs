use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::params::DryRun;
use engenho_apiserver::{ObjectBody, ResourceHandler, StoreBackedHandler};
use engenho_store::{InProcessRouter, StoreMesh, default_config};
use engenho_types::auth::UserInfo;
use engenho_types::generated_v1_34::Subresource;
use serde_json::{Value, json};

const NS: &str = "default";
const GROUP: &str = "example.com";
const KIND: &str = "Environment";
const STATUS_ONLY: &[Subresource] = &[Subresource::Status];

async fn environments() -> StoreBackedHandler {
    let router = InProcessRouter::new();
    let cfg = default_config("status-put-replaces").expect("store config");
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .expect("store starts"),
    );
    store.initialize_singleton().await.expect("singleton init");
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    StoreBackedHandler::new(store, GROUP, "v1", KIND, "environments", true)
        .with_subresources(STATUS_ONLY)
}

fn environment(spec: Value, status: Option<Value>) -> Value {
    let mut obj = json!({
        "apiVersion": "example.com/v1",
        "kind": KIND,
        "metadata": {"name": "core1", "namespace": NS},
        "spec": spec,
    });
    if let Some(status) = status {
        obj["status"] = status;
    }
    obj
}

fn body(value: Value) -> ObjectBody {
    ObjectBody::normalize(GROUP, KIND, value).expect("a well-shaped body")
}

#[tokio::test]
async fn a_status_put_replaces_the_whole_status_and_a_main_put_drops_omitted_spec_fields() {
    let h = environments().await;
    h.create(
        Some(NS),
        body(environment(json!({"size": "s", "region": "r"}), None)),
        &UserInfo::default(),
        DryRun::Off,
    )
    .await
    .expect("environment created");

    h.put_status(
        Some(NS),
        "core1",
        environment(json!({}), Some(json!({"phase": "a", "held": ["x"]}))),
        &UserInfo::default(),
        DryRun::Off,
    )
    .await
    .expect("first status put");
    h.put_status(
        Some(NS),
        "core1",
        environment(json!({"size": "ignored"}), Some(json!({"phase": "b"}))),
        &UserInfo::default(),
        DryRun::Off,
    )
    .await
    .expect("second status put");

    let stored = h.get(Some(NS), "core1").await.expect("get");
    assert_eq!(
        stored["status"],
        json!({"phase": "b"}),
        "a /status PUT replaces .status: held must be gone"
    );
    assert_eq!(
        stored["spec"],
        json!({"size": "s", "region": "r"}),
        "a /status PUT ignores .spec"
    );

    h.put_status(
        Some(NS),
        "core1",
        environment(json!({}), None),
        &UserInfo::default(),
        DryRun::Off,
    )
    .await
    .expect("status put with no status");
    let stored = h.get(Some(NS), "core1").await.expect("get");
    assert!(
        stored.get("status").is_none(),
        "a /status PUT with no .status clears it: {stored}"
    );

    h.put_status(
        Some(NS),
        "core1",
        environment(json!({}), Some(json!({"phase": "c", "held": ["y"]}))),
        &UserInfo::default(),
        DryRun::Off,
    )
    .await
    .expect("status put before main put");
    h.replace(
        Some(NS),
        "core1",
        body(environment(
            json!({"size": "m"}),
            Some(json!({"phase": "ignored"})),
        )),
        &UserInfo::default(),
        DryRun::Off,
    )
    .await
    .expect("main put");

    let stored = h.get(Some(NS), "core1").await.expect("get");
    assert_eq!(
        stored["spec"],
        json!({"size": "m"}),
        "a main PUT replaces .spec: region must be gone"
    );
    assert_eq!(
        stored["status"],
        json!({"phase": "c", "held": ["y"]}),
        "a main PUT keeps the stored .status"
    );
}

#[tokio::test]
async fn a_rule_a_custom_kind_declares_about_its_fields_is_kept() {
    let number = json!({ "type": "integer" });
    let h = environments().await.with_crd_schema(json!({
        "type": "object",
        "properties": {
            "spec": {
                "type": "object",
                "properties": { "min": number, "max": number },
                "x-kubernetes-validations": [
                    { "rule": "self.min <= self.max", "message": "min is above max" },
                    { "rule": "!has(oldSelf.max) || self.max >= oldSelf.max",
                      "message": "max never goes down" }
                ]
            },
            "status": {
                "type": "object",
                "properties": { "phase": { "type": "string" } },
                "x-kubernetes-validations": [
                    { "rule": "self.phase in ['up', 'down']", "message": "no such phase" }
                ]
            }
        }
    }));
    let who = UserInfo::default();
    let said = |refused: Result<Value, engenho_apiserver::ApiError>| {
        refused.expect_err("a broken rule is refused").to_string()
    };
    let of = |min: i64, max: i64| environment(json!({ "min": min, "max": max }), None);

    let refused = h.create(Some(NS), body(of(3, 2)), &who, DryRun::Off).await;
    assert!(said(refused).contains("min is above max"));
    h.create(Some(NS), body(of(1, 5)), &who, DryRun::Off)
        .await
        .expect("one that keeps the rules");
    let refused = h
        .replace(Some(NS), "core1", body(of(1, 4)), &who, DryRun::Off)
        .await;
    assert!(said(refused).contains("max never goes down"));

    let phase = |phase: &str| environment(json!({}), Some(json!({ "phase": phase })));
    let refused = h
        .put_status(Some(NS), "core1", phase("sideways"), &who, DryRun::Off)
        .await;
    assert!(said(refused).contains("no such phase"));
    h.put_status(Some(NS), "core1", phase("up"), &who, DryRun::Off)
        .await
        .expect("a status that keeps them");
    assert_eq!(
        h.get(Some(NS), "core1").await.expect("get")["spec"],
        json!({ "min": 1, "max": 5 })
    );
}
