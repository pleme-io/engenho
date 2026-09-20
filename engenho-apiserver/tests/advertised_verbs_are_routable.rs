//! Discovery's `verbs` array is a PROMISE about what the router will serve.
//!
//! The review kinds break the promise in the direction nobody notices: they are
//! answered by a POST that computes a verdict, never by stored objects, so
//! upstream advertises `verbs: ["create"]` for them and nothing else. engenho
//! folded every cataloged kind through one unconditional CRUD list, so
//! `/apis/authorization.k8s.io/v1` promised `list` on `subjectaccessreviews`
//! while a LIST of that path answered 405 — and promised `list` on
//! `tokenreviews`, where the generic router happily returned an EMPTY
//! COLLECTION, which reads to a client as "this cluster has no token reviews"
//! rather than "that question has no collection".
//!
//! These tests pin the promise from both ends: what discovery says, and what
//! the router does when a client believes it.
//!
//! In-proc HTTP over the real `ApiServer` with `handlers_from_catalog`, so the
//! full generated `RESOURCE_CATALOG` is live — the same harness
//! `m0_1_group_routing_discovery` uses.

use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::{ApiServer, handlers_from_catalog};
use engenho_store::{InProcessRouter, StoreMesh, default_config};

// ── boot harness ───────────────────────────────────────────────────────

async fn boot() -> (Arc<StoreMesh>, ApiServer) {
    let router = InProcessRouter::new();
    let cfg = default_config("apiserver-verbs-routable").unwrap();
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

/// The `verbs` of one row of an `APIResourceList`, by resource name.
fn verbs_of(list: &serde_json::Value, name: &str) -> Vec<String> {
    list.get("resources")
        .and_then(|r| r.as_array())
        .unwrap_or_else(|| panic!("discovery document has a resources array: {list}"))
        .iter()
        .find(|r| r.get("name").and_then(|n| n.as_str()) == Some(name))
        .unwrap_or_else(|| panic!("{name} is advertised"))
        .get("verbs")
        .and_then(|v| v.as_array())
        .unwrap_or_else(|| panic!("{name} carries a verbs array"))
        .iter()
        .map(|v| v.as_str().expect("a verb is a string").to_string())
        .collect()
}

async fn discovery(addr: std::net::SocketAddr, path: &str) -> serde_json::Value {
    let resp = reqwest::Client::new()
        .get(format!("http://{addr}{path}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "GET {path}");
    resp.json().await.unwrap()
}

// =========================================================================
// 1. WHAT DISCOVERY SAYS
// =========================================================================

/// Every `authorization.k8s.io/v1` review kind advertises `create` and ONLY
/// `create` — upstream's verb set for a kind whose REST storage is a
/// `rest.Creater` and nothing else.
#[tokio::test]
async fn authorization_review_kinds_advertise_create_only() {
    let (_store, server) = boot().await;
    let list = discovery(server.local_addr(), "/apis/authorization.k8s.io/v1").await;

    for name in [
        "subjectaccessreviews",
        "selfsubjectaccessreviews",
        "selfsubjectrulesreviews",
        "localsubjectaccessreviews",
    ] {
        assert_eq!(
            verbs_of(&list, name),
            vec!["create"],
            "{name} advertises create and nothing else"
        );
    }

    server.shutdown().await.unwrap();
}

/// `authentication.k8s.io/v1` TokenReview too — the one with no dedicated
/// route, where the over-advertisement was served rather than refused.
#[tokio::test]
async fn tokenreviews_advertise_create_only() {
    let (_store, server) = boot().await;
    let list = discovery(server.local_addr(), "/apis/authentication.k8s.io/v1").await;

    assert_eq!(verbs_of(&list, "tokenreviews"), vec!["create"]);

    server.shutdown().await.unwrap();
}

/// The narrowing is SCOPED to the review kinds: an ordinary stored kind keeps
/// the full CRUD set, `deletecollection` included. Without this the same test
/// file would pass with `base_verbs` hard-wired to `["create"]` for everything.
#[tokio::test]
async fn ordinary_kinds_keep_the_full_crud_set() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();

    let core = discovery(addr, "/api/v1").await;
    assert_eq!(
        verbs_of(&core, "pods"),
        vec![
            "get",
            "list",
            "watch",
            "create",
            "update",
            "patch",
            "delete",
            "deletecollection",
        ],
        "pods keeps CRUD + list/watch + deletecollection"
    );

    // …and the one deletecollection exception is still an exception: it is the
    // absence of a CollectionDeleter, not create-only-ness.
    assert_eq!(
        verbs_of(&core, "namespaces"),
        vec![
            "get", "list", "watch", "create", "update", "patch", "delete"
        ],
        "namespaces keep CRUD but not deletecollection"
    );

    let apps = discovery(addr, "/apis/apps/v1").await;
    assert!(
        verbs_of(&apps, "deployments").contains(&"list".to_string()),
        "a grouped stored kind still advertises list"
    );

    server.shutdown().await.unwrap();
}

// =========================================================================
// 2. WHAT THE ROUTER DOES WHEN A CLIENT BELIEVES IT
// =========================================================================

/// A LIST of a create-only kind is refused, not answered.
///
/// `tokenreviews` is the load-bearing case: it has no dedicated route, so
/// before the serve gate this GET fell through to the generic store-backed
/// handler and returned HTTP 200 with an empty `TokenReviewList` — an absence
/// rendered as a verdict. It must now be a typed 405 carrying a K8s `Status`
/// a client can decode (`apierrors.IsMethodNotSupported` reads `reason`).
#[tokio::test]
async fn list_of_a_create_only_kind_is_a_typed_405() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();

    let resp = reqwest::Client::new()
        .get(format!(
            "http://{addr}/apis/authentication.k8s.io/v1/tokenreviews"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        reqwest::StatusCode::METHOD_NOT_ALLOWED,
        "LIST tokenreviews is refused, never answered with an empty collection"
    );

    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body.get("kind").unwrap(), "Status");
    assert_eq!(body.get("status").unwrap(), "Failure");
    assert_eq!(body.get("code").unwrap(), 405);
    assert_eq!(body.get("reason").unwrap(), "MethodNotAllowed");
    assert_eq!(
        body.get("message").unwrap(),
        "list is not supported on resources of kind \"tokenreviews.authentication.k8s.io\"",
        "the message names the verb and the GroupResource, as upstream's does"
    );
    let details = body
        .get("details")
        .expect("details names the GroupResource");
    assert_eq!(details.get("group").unwrap(), "authentication.k8s.io");
    assert_eq!(details.get("kind").unwrap(), "tokenreviews");

    server.shutdown().await.unwrap();
}

/// Every non-create verb on a create-only kind is refused, on both scopes.
///
/// `localsubjectaccessreviews` is namespaced and has no dedicated route;
/// `subjectaccessreviews` is cluster-scoped and does. Both must end at 405 —
/// the promise is about the verb, not about which route happens to win.
#[tokio::test]
async fn no_non_create_verb_reaches_a_create_only_kind() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();

    let collections = [
        format!("http://{addr}/apis/authorization.k8s.io/v1/subjectaccessreviews"),
        format!("http://{addr}/apis/authentication.k8s.io/v1/tokenreviews"),
        format!(
            "http://{addr}/apis/authorization.k8s.io/v1/namespaces/default/localsubjectaccessreviews"
        ),
    ];

    for collection in &collections {
        let instance = format!("{collection}/probe");
        let watch = format!("{collection}?watch=true");
        // Each case names the URL it actually requested — a collection verb
        // and an instance verb on the same kind are different paths, and a
        // failure that printed only the collection could not tell them apart.
        let cases = [
            ("LIST", collection.clone(), client.get(collection.as_str())),
            ("WATCH", watch.clone(), client.get(watch.as_str())),
            (
                "DELETECOLLECTION",
                collection.clone(),
                client.delete(collection.as_str()),
            ),
            ("GET", instance.clone(), client.get(instance.as_str())),
            (
                "UPDATE",
                instance.clone(),
                client.put(instance.as_str()).json(&serde_json::json!({})),
            ),
            ("DELETE", instance.clone(), client.delete(instance.as_str())),
        ];
        for (verb, url, req) in cases {
            let status = req.send().await.unwrap().status();
            assert_eq!(
                status,
                reqwest::StatusCode::METHOD_NOT_ALLOWED,
                "{verb} {url} is refused"
            );
        }
    }

    server.shutdown().await.unwrap();
}

/// The gate is scoped to create-only kinds: an ordinary kind still serves
/// every verb it advertises. A gate that refused everything would pass the
/// tests above and break the cluster.
#[tokio::test]
async fn an_ordinary_kind_still_serves_its_advertised_verbs() {
    let (_store, server) = boot().await;
    let addr = server.local_addr();
    let client = reqwest::Client::new();
    let collection = format!("http://{addr}/api/v1/namespaces/default/configmaps");

    let created = client
        .post(&collection)
        .json(&serde_json::json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": { "name": "cm" },
            "data": { "k": "v" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), reqwest::StatusCode::CREATED);

    for (verb, status) in [
        (
            "LIST",
            client.get(&collection).send().await.unwrap().status(),
        ),
        (
            "GET",
            client
                .get(format!("{collection}/cm"))
                .send()
                .await
                .unwrap()
                .status(),
        ),
        (
            "DELETE",
            client
                .delete(format!("{collection}/cm"))
                .send()
                .await
                .unwrap()
                .status(),
        ),
        (
            "DELETECOLLECTION",
            client.delete(&collection).send().await.unwrap().status(),
        ),
    ] {
        assert_eq!(
            status,
            reqwest::StatusCode::OK,
            "{verb} configmaps is served"
        );
    }

    server.shutdown().await.unwrap();
}
