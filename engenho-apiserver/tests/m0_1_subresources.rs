//! `/status` + `/scale` subresources — catalog-declared, dispatched through
//! the real coords → handler path, in-process over the real `ApiServer`.
//!
//! Covers:
//!   1. `/scale` GET projects an autoscaling/v1 Scale off the parent.
//!   2. `/scale` PUT writes ONLY `spec.replicas` (status untouched).
//!   3. `/scale` PATCH applies the algorithm the Content-Type NAMED to the
//!      projected Scale: a merge patch sets `spec.replicas`, one whose
//!      replica count is a string is refused 422 and lands nothing, an
//!      RFC 6902 op list is APPLIED, and a strategic merge sets the count.
//!   4. `/status` PUT preserves `spec` (status-only write).
//!   5. `/status` PATCH preserves `spec` (a /status patch naming spec is
//!      ignored).
//!   6. A kind WITHOUT scale (ConfigMap) → typed 404 on `/scale`.
//!   7. Discovery advertises `deployments/scale` + `deployments/status`
//!      under apps/v1, `pods/status` (but NOT `pods/scale`) under /api/v1.
//!   8. POST/DELETE on a subresource → typed 4xx (no stub Ok).
//!   9. A parent whose replica count is not an integer has no Scale: GET,
//!      PUT and PATCH `/scale` answer 500 naming the field, never a Scale of
//!      the default, and the writes land nothing (T1.6).

use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::{ApiServer, handlers_from_catalog};
use engenho_store::{InProcessRouter, StoreMesh, default_config};

async fn boot() -> (Arc<StoreMesh>, ApiServer) {
    let router = InProcessRouter::new();
    let cfg = default_config("apiserver-subresources").unwrap();
    let store = Arc::new(
        StoreMesh::start(1, "in-process://1".into(), router, cfg)
            .await
            .unwrap(),
    );
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
    let handlers = handlers_from_catalog(store.clone());
    let server = ApiServer::start("127.0.0.1:0".parse().unwrap(), handlers, None)
        .await
        .unwrap();
    (store, server)
}

/// POST a 3-replica Deployment `web` into default; return its base URL.
async fn create_web(addr: std::net::SocketAddr, client: &reqwest::Client) -> String {
    let base = format!("http://{addr}/apis/apps/v1/namespaces/default/deployments");
    let body = serde_json::json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": { "name": "web" },
        "spec": { "replicas": 3, "selector": { "matchLabels": { "app": "web" } } }
    });
    let resp = client.post(&base).json(&body).send().await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    base
}

async fn get_json(client: &reqwest::Client, url: &str) -> serde_json::Value {
    client.get(url).send().await.unwrap().json().await.unwrap()
}

fn replicas(v: &serde_json::Value) -> i64 {
    v.get("spec")
        .and_then(|s| s.get("replicas"))
        .and_then(|r| r.as_i64())
        .unwrap_or(-1)
}

#[tokio::test]
async fn scale_get_projects_autoscaling_v1_scale() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;

    let scale = get_json(&client, &format!("{base}/web/scale")).await;
    assert_eq!(scale.get("apiVersion").unwrap(), "autoscaling/v1");
    assert_eq!(scale.get("kind").unwrap(), "Scale");
    assert_eq!(scale.get("spec").unwrap().get("replicas").unwrap(), 3);
    // selector projected as a label string.
    assert_eq!(
        scale
            .get("status")
            .unwrap()
            .get("selector")
            .and_then(|s| s.as_str()),
        Some("app=web")
    );
    // The Scale's rv IS the parent's rv (CAS round-trips).
    let parent = get_json(&client, &format!("{base}/web")).await;
    assert_eq!(
        scale.get("metadata").unwrap().get("resourceVersion"),
        parent.get("metadata").unwrap().get("resourceVersion")
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn scale_put_writes_only_spec_replicas() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;

    // PUT /scale with replicas=5.
    let scale_body = serde_json::json!({
        "apiVersion": "autoscaling/v1",
        "kind": "Scale",
        "metadata": { "name": "web", "namespace": "default" },
        "spec": { "replicas": 5 }
    });
    let resp = client
        .put(format!("{base}/web/scale"))
        .json(&scale_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let returned: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(returned.get("kind").unwrap(), "Scale");
    assert_eq!(returned.get("spec").unwrap().get("replicas").unwrap(), 5);

    // The parent's spec.replicas is now 5.
    let parent = get_json(&client, &format!("{base}/web")).await;
    assert_eq!(
        replicas(&parent),
        5,
        "scale PUT updated parent spec.replicas"
    );
    // The selector (other spec content) is preserved.
    assert_eq!(
        parent
            .get("spec")
            .unwrap()
            .get("selector")
            .unwrap()
            .get("matchLabels")
            .unwrap()
            .get("app")
            .unwrap(),
        "web",
        "scale PUT preserved the rest of spec"
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn scale_patch_updates_spec_replicas() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;

    let patch = serde_json::json!({ "spec": { "replicas": 7 } });
    let resp = client
        .patch(format!("{base}/web/scale"))
        .header("Content-Type", "application/merge-patch+json")
        .json(&patch)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let returned: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(returned.get("spec").unwrap().get("replicas").unwrap(), 7);

    let parent = get_json(&client, &format!("{base}/web")).await;
    assert_eq!(replicas(&parent), 7);

    server.shutdown().await.unwrap();
}

/// A merge patch of `/scale` whose replica count is a STRING is refused, and
/// the parent keeps the count it had.
///
/// The count is read out of the PATCHED Scale, so a document that is no
/// longer a Scale has no count to write: upstream answers `NewInvalid` (422)
/// on the object its patch produced. Reading `spec.replicas` off the patch
/// body with `as_i64` instead saw `None`, wrote nothing, and answered 200 —
/// a client told its scale landed when it never did.
#[tokio::test]
async fn scale_patch_with_a_non_integer_count_is_refused_and_lands_nothing() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;

    let patch = serde_json::json!({ "spec": { "replicas": "3" } });
    let resp = client
        .patch(format!("{base}/web/scale"))
        .header("Content-Type", "application/merge-patch+json")
        .json(&patch)
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::UNPROCESSABLE_ENTITY,
        "a Scale whose replicas is a string is Invalid, never a silent 200"
    );
    let status: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(status.get("kind").unwrap(), "Status");
    assert_eq!(status.get("reason").unwrap(), "Invalid");

    // Nothing was written: the parent still holds the count it was created
    // with. (A 422 that had already written would be the worse bug.)
    let parent = get_json(&client, &format!("{base}/web")).await;
    assert_eq!(replicas(&parent), 3, "the refused patch wrote nothing");

    server.shutdown().await.unwrap();
}

/// An RFC 6902 op list on `/scale` is APPLIED — the ops address the projected
/// Scale, so `/spec/replicas` is a path the interpreter resolves.
///
/// The old reader looked for `spec.replicas` in the patch body; a json-patch
/// body is an ARRAY of ops, so that lookup found nothing, wrote nothing, and
/// answered 200 with the unchanged Scale. Upstream applies it.
#[tokio::test]
async fn scale_patch_applies_an_rfc6902_op_list() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;

    let patch = serde_json::json!([
        { "op": "replace", "path": "/spec/replicas", "value": 5 }
    ]);
    let resp = client
        .patch(format!("{base}/web/scale"))
        .header("Content-Type", "application/json-patch+json")
        .json(&patch)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let returned: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(returned.get("kind").unwrap(), "Scale");
    assert_eq!(
        returned.get("spec").unwrap().get("replicas").unwrap(),
        5,
        "the Scale answered back carries the patched count"
    );

    let parent = get_json(&client, &format!("{base}/web")).await;
    assert_eq!(replicas(&parent), 5, "the op list reached the parent");
    // The write is still scoped to spec.replicas.
    assert_eq!(
        parent
            .get("spec")
            .unwrap()
            .get("selector")
            .unwrap()
            .get("matchLabels")
            .unwrap()
            .get("app")
            .unwrap(),
        "web",
        "a /scale json patch left the rest of spec alone"
    );

    server.shutdown().await.unwrap();
}

/// A strategic merge patch of `/scale` sets the count. Same answer as the
/// merge patch — the point is that the algorithm is the one the Content-Type
/// named, so all three arms are exercised rather than one arm standing in for
/// the others.
#[tokio::test]
async fn scale_patch_strategic_merge_sets_the_count() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;

    let patch = serde_json::json!({ "spec": { "replicas": 4 } });
    let resp = client
        .patch(format!("{base}/web/scale"))
        .header("Content-Type", "application/strategic-merge-patch+json")
        .json(&patch)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let returned: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(returned.get("spec").unwrap().get("replicas").unwrap(), 4);

    let parent = get_json(&client, &format!("{base}/web")).await;
    assert_eq!(replicas(&parent), 4);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn status_put_preserves_spec() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;

    // PUT /status carrying a stale spec.replicas — it MUST be ignored.
    let status_body = serde_json::json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": { "name": "web", "namespace": "default" },
        "spec": { "replicas": 99 },
        "status": { "observedGeneration": 7, "replicas": 3, "readyReplicas": 3 }
    });
    let resp = client
        .put(format!("{base}/web/status"))
        .json(&status_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let parent = get_json(&client, &format!("{base}/web")).await;
    // spec.replicas is STILL 3 (the /status PUT did NOT touch spec).
    assert_eq!(
        replicas(&parent),
        3,
        "status PUT must NOT clobber spec.replicas"
    );
    // status.observedGeneration was written.
    assert_eq!(
        parent
            .get("status")
            .unwrap()
            .get("observedGeneration")
            .unwrap(),
        7
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn status_patch_ignores_spec() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;

    // A /status merge patch naming both spec and status — spec is dropped.
    let patch = serde_json::json!({
        "spec": { "replicas": 42 },
        "status": { "observedGeneration": 9 }
    });
    let resp = client
        .patch(format!("{base}/web/status"))
        .header("Content-Type", "application/merge-patch+json")
        .json(&patch)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let parent = get_json(&client, &format!("{base}/web")).await;
    assert_eq!(replicas(&parent), 3, "status PATCH must ignore spec");
    assert_eq!(
        parent
            .get("status")
            .unwrap()
            .get("observedGeneration")
            .unwrap(),
        9
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn main_put_preserves_status() {
    // The REVERSE of `status_put_preserves_spec`: a MAIN-object PUT on a
    // status-bearing kind MUST NOT change `.status` (k8s writes status only
    // through `/status`). engenho's `replace()` preserves the live status for
    // any kind declaring a Status subresource.
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;

    // Seed a status via /status (so the live object HAS a status to protect).
    let status_body = serde_json::json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": { "name": "web", "namespace": "default" },
        "status": { "observedGeneration": 5, "replicas": 3 }
    });
    let resp = client
        .put(format!("{base}/web/status"))
        .json(&status_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    // MAIN PUT: change spec.replicas (a real spec edit) AND carry a bogus
    // status. The spec edit MUST land; the status edit MUST be dropped.
    let main_body = serde_json::json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": { "name": "web", "namespace": "default" },
        "spec": { "replicas": 8, "selector": { "matchLabels": { "app": "web" } } },
        "status": { "observedGeneration": 999, "replicas": 999 }
    });
    let resp = client
        .put(format!("{base}/web"))
        .json(&main_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let parent = get_json(&client, &format!("{base}/web")).await;
    // The spec edit landed.
    assert_eq!(replicas(&parent), 8, "main PUT applied the spec edit");
    // The status edit was DROPPED — the live status (observedGeneration 5)
    // survives, NOT the 999 the client tried to write through the main object.
    assert_eq!(
        parent
            .get("status")
            .unwrap()
            .get("observedGeneration")
            .unwrap(),
        5,
        "main PUT must NOT clobber status (status is /status-only)"
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn scale_on_kind_without_scale_is_typed_404() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();

    // Create a ConfigMap, then GET /scale on it — ConfigMap declares no
    // scale subresource → typed 404 K8s Status (NOT panic / 500).
    let cm_base = format!("http://{addr}/api/v1/namespaces/default/configmaps");
    let cm = serde_json::json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": { "name": "x" }, "data": { "k": "v" }
    });
    let resp = client.post(&cm_base).json(&cm).send().await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);

    let resp = client
        .get(format!("{cm_base}/x/scale"))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::NOT_FOUND,
        "configmaps/x/scale must be a typed 404"
    );
    let status: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(status.get("kind").unwrap(), "Status");
    assert_eq!(status.get("status").unwrap(), "Failure");

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn discovery_advertises_subresource_rows() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();

    // apps/v1: deployments + deployments/scale + deployments/status.
    let apps: serde_json::Value = get_json(&client, &format!("http://{addr}/apis/apps/v1")).await;
    let names: Vec<&str> = apps
        .get("resources")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.get("name").unwrap().as_str().unwrap())
        .collect();
    assert!(names.contains(&"deployments"));
    assert!(names.contains(&"deployments/scale"), "scale row advertised");
    assert!(
        names.contains(&"deployments/status"),
        "status row advertised"
    );

    // The scale row carries autoscaling/v1/Scale.
    let scale_row = apps
        .get("resources")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r.get("name").unwrap() == "deployments/scale")
        .unwrap();
    assert_eq!(scale_row.get("kind").unwrap(), "Scale");
    assert_eq!(scale_row.get("group").unwrap(), "autoscaling");
    assert_eq!(scale_row.get("version").unwrap(), "v1");
    let verbs: Vec<&str> = scale_row
        .get("verbs")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(verbs.contains(&"get") && verbs.contains(&"patch") && verbs.contains(&"update"));

    // The status row inherits the parent's GV (group/version OMITTED).
    let status_row = apps
        .get("resources")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r.get("name").unwrap() == "deployments/status")
        .unwrap();
    assert_eq!(status_row.get("kind").unwrap(), "Deployment");
    assert!(status_row.get("group").is_none(), "status row inherits GV");

    // /api/v1: pods/status present, pods/scale absent (Pod has no scale).
    let core: serde_json::Value = get_json(&client, &format!("http://{addr}/api/v1")).await;
    let core_names: Vec<&str> = core
        .get("resources")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.get("name").unwrap().as_str().unwrap())
        .collect();
    assert!(
        core_names.contains(&"pods/status"),
        "pods/status advertised"
    );
    assert!(
        !core_names.contains(&"pods/scale"),
        "pods/scale must NOT be advertised (Pod has no scale)"
    );
    // configmaps has NO subresource rows.
    assert!(!core_names.contains(&"configmaps/status"));
    assert!(!core_names.contains(&"configmaps/scale"));

    // Rows sort stable: deployments < deployments/scale < deployments/status.
    let dep_idx = names.iter().position(|n| *n == "deployments").unwrap();
    let scale_idx = names
        .iter()
        .position(|n| *n == "deployments/scale")
        .unwrap();
    let status_idx = names
        .iter()
        .position(|n| *n == "deployments/status")
        .unwrap();
    assert!(
        dep_idx < scale_idx && scale_idx < status_idx,
        "rows sorted by name"
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn post_and_delete_on_subresource_are_typed_rejections() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;

    // POST /scale → typed BadRequest (no subresource supports create).
    let resp = client
        .post(format!("{base}/web/scale"))
        .json(&serde_json::json!({"spec": {"replicas": 1}}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);

    // DELETE /status → typed BadRequest.
    let resp = client
        .delete(format!("{base}/web/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);

    server.shutdown().await.unwrap();
}

/// Merge-patch `url` with `body`; the response status.
async fn merge_patch(
    client: &reqwest::Client,
    url: &str,
    body: &serde_json::Value,
) -> reqwest::StatusCode {
    client
        .patch(url)
        .header("Content-Type", "application/merge-patch+json")
        .json(body)
        .send()
        .await
        .unwrap()
        .status()
}

/// Assert `resp` is the 500 Status for an unprojectable Scale naming `field`.
/// The code, not the reason: upstream's nearest path (a custom resource's
/// scale, whose replica accessor fails) returns a bare error, which renders
/// as a 500 with no reason of its own.
async fn assert_unprojectable(resp: reqwest::Response, field: &str) {
    assert_eq!(resp.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);
    let status: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(status.get("kind").unwrap(), "Status");
    assert_eq!(status.get("code").unwrap(), 500);
    let message = status.get("message").and_then(|m| m.as_str()).unwrap();
    assert!(message.contains(field), "{message}");
}

#[tokio::test]
async fn scale_of_a_parent_whose_spec_replicas_is_not_an_integer_is_a_500() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;
    let parent_url = format!("{base}/web");
    let scale_url = format!("{parent_url}/scale");

    // A PATCH on the parent is not validated today, so this is storable.
    let bad = serde_json::json!({ "spec": { "replicas": "3" } });
    assert_eq!(
        merge_patch(&client, &parent_url, &bad).await,
        reqwest::StatusCode::OK
    );

    // GET: before T1.6 this was a 200 Scale of 1, the absent default, for a
    // parent that declared something else entirely.
    let resp = client.get(&scale_url).send().await.unwrap();
    assert_unprojectable(resp, "spec.replicas").await;

    // PUT and PATCH refuse before writing: the parent still says "3".
    let put = serde_json::json!({
        "apiVersion": "autoscaling/v1",
        "kind": "Scale",
        "metadata": { "name": "web", "namespace": "default" },
        "spec": { "replicas": 5 }
    });
    let resp = client.put(&scale_url).json(&put).send().await.unwrap();
    assert_unprojectable(resp, "spec.replicas").await;
    let resp = client
        .patch(&scale_url)
        .header("Content-Type", "application/merge-patch+json")
        .json(&serde_json::json!({ "spec": { "replicas": 7 } }))
        .send()
        .await
        .unwrap();
    assert_unprojectable(resp, "spec.replicas").await;

    let parent = get_json(&client, &parent_url).await;
    assert_eq!(
        parent.get("spec").unwrap().get("replicas").unwrap(),
        "3",
        "a refused /scale write changed the parent"
    );

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn scale_write_on_a_parent_whose_status_replicas_is_not_an_integer_lands_nothing() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let base = create_web(addr, &client).await;
    let parent_url = format!("{base}/web");
    let scale_url = format!("{parent_url}/scale");

    let bad = serde_json::json!({ "status": { "replicas": "2" } });
    assert_eq!(
        merge_patch(&client, &format!("{parent_url}/status"), &bad).await,
        reqwest::StatusCode::OK
    );

    let resp = client.get(&scale_url).send().await.unwrap();
    assert_unprojectable(resp, "status.replicas").await;

    // A PUT that wrote first and projected after would land replicas=5 and
    // still answer 500. It must answer 500 with the parent untouched.
    let put = serde_json::json!({
        "apiVersion": "autoscaling/v1",
        "kind": "Scale",
        "metadata": { "name": "web", "namespace": "default" },
        "spec": { "replicas": 5 }
    });
    let resp = client.put(&scale_url).json(&put).send().await.unwrap();
    assert_unprojectable(resp, "status.replicas").await;
    let parent = get_json(&client, &parent_url).await;
    assert_eq!(
        replicas(&parent),
        3,
        "a refused /scale PUT wrote the parent"
    );

    server.shutdown().await.unwrap();
}
