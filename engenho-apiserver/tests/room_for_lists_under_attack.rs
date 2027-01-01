//! What a caller may try against the room for lists, and what it gets.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, Response, StatusCode};
use engenho_apiserver::authn::{Authenticator, AuthnError, ChainAuthenticator, RequestCreds};
use engenho_apiserver::authz::{Attributes, Authorizer, Decision};
use engenho_apiserver::room::{ListLimits, ListRoom};
use engenho_apiserver::{ResourceHandler, RouterState, StoreBackedHandler, build};
use engenho_store::{InProcessRouter, StoreMesh, default_config};
use engenho_types::auth::UserInfo;
use futures::FutureExt as _;
use futures::future::join_all;
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use tower::ServiceExt as _;

const ALL: &str = "/apis/lab.io/v1/templates";
const OBJECTS: usize = 120;
const MIB: u64 = 1024 * 1024;

struct Named;

impl Authenticator for Named {
    fn authenticate(&self, creds: &RequestCreds) -> Result<Option<UserInfo>, AuthnError> {
        Ok(creds.bearer.as_deref().map(|name| UserInfo {
            username: name.into(),
            groups: vec![if name.starts_with("admin") {
                "system:masters".into()
            } else {
                "system:authenticated".into()
            }],
            ..UserInfo::default()
        }))
    }
}

/// `outsider` may see nothing, `shop` its own namespace, others all.
struct Rights;

#[async_trait]
impl Authorizer for Rights {
    async fn authorize(&self, attrs: &Attributes) -> Decision {
        match attrs.user.username.as_str() {
            "outsider" => Decision::Deny,
            "shop" if attrs.namespace.as_deref() != Some("shop") => Decision::Deny,
            _ => Decision::Allow,
        }
    }
}

struct Lab {
    router: Router,
    room: Arc<ListRoom>,
}

fn roomy() -> ListLimits {
    ListLimits {
        made_at_once: 2,
        ..ListLimits::default()
    }
}

async fn lab(limits: ListLimits) -> Lab {
    let config = default_config("attack").unwrap();
    let mesh = StoreMesh::start(1, "in-process://1".into(), InProcessRouter::new(), config);
    let store = Arc::new(mesh.await.unwrap());
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(10)).await);
    let templates = StoreBackedHandler::new(store, "lab.io", "v1", "Template", "templates", true);
    let templates: Arc<dyn ResourceHandler> = Arc::new(templates);
    let state = RouterState::new(vec![templates])
        .with_authenticator(Arc::new(ChainAuthenticator::from_stages(vec![Box::new(
            Named,
        )])))
        .with_authorizer(Arc::new(Rights))
        .with_list_limits(limits);
    let room = state.lists.clone();
    let lab = Lab {
        router: build(state),
        room,
    };
    for at in 0..OBJECTS {
        lab.create(at, if at % 3 == 0 { "shop" } else { "default" })
            .await;
    }
    lab
}

impl Lab {
    async fn send(&self, request: Request<Body>) -> Response<Body> {
        self.router.clone().oneshot(request).await.unwrap()
    }

    async fn get(&self, who: &str, path: &str) -> Response<Body> {
        let request = Request::get(path).header("authorization", ["Bearer ", who].concat());
        self.send(request.body(Body::empty()).unwrap()).await
    }

    async fn create(&self, at: usize, namespace: &str) -> u64 {
        let object = json!({
            "apiVersion": "lab.io/v1", "kind": "Template",
            "metadata": {"name": format!("t-{at:05}"), "namespace": namespace,
                         "labels": {"part": format!("p{}", at % 4)}},
            "spec": {"note": "x".repeat(8 * 1024)},
        });
        let path = ["/apis/lab.io/v1/namespaces/", namespace, "/templates"].concat();
        let request = Request::post(path)
            .header("authorization", "Bearer admin")
            .header("content-type", "application/json")
            .body(Body::from(object.to_string()))
            .unwrap();
        let answer = self.send(request).await;
        assert_eq!(answer.status(), StatusCode::CREATED);
        revision(&read(answer).await)
    }
}

async fn bytes(answer: Response<Body>) -> Result<Vec<u8>, axum::Error> {
    let (mut body, mut read) = (answer.into_body(), Vec::new());
    while let Some(frame) = body.frame().await {
        read.extend_from_slice(frame?.data_ref().unwrap());
    }
    Ok(read)
}

async fn read(answer: Response<Body>) -> Value {
    serde_json::from_slice(&bytes(answer).await.unwrap()).unwrap()
}

fn revision(of: &Value) -> u64 {
    let said = of["metadata"]["resourceVersion"].as_str().unwrap();
    said.parse().unwrap()
}

fn names(list: &Value) -> BTreeSet<String> {
    let items = list["items"].as_array().unwrap();
    let name = |item: &Value| item["metadata"]["name"].as_str().unwrap().to_owned();
    items.iter().map(name).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_question_of_many_users_is_answered_a_few_times() {
    let lab = lab(roomy()).await;
    let before = lab.room.made();
    let users: Vec<String> = (0..300).map(|n| format!("user-{n}")).collect();
    let answers = join_all(users.iter().map(|user| lab.get(user, ALL))).await;
    for answer in answers {
        assert_eq!(answer.status(), StatusCode::OK);
        assert_eq!(names(&read(answer).await).len(), OBJECTS);
    }
    let made = lab.room.made() - before;
    assert!(made <= 10, "{made} made for 300 who asked at once");
    assert_eq!(lab.room.held(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_question_gets_its_own_answer() {
    let lab = lab(roomy()).await;
    let alone = {
        let mut off = roomy();
        off.made_at_once = 0;
        self::lab(off).await
    };
    let metadata = "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1";
    let table = "application/json;as=Table;g=meta.k8s.io;v=v1";
    let mut asked = Vec::new();
    for query in [
        "",
        "?labelSelector=part%3Dp1",
        "?labelSelector=part%21%3Dp1",
        "?labelSelector=part%3Dp1&limit=7",
        "?limit=7",
        "?limit=90",
        "?fieldSelector=metadata.name%3Dt-00005",
    ] {
        for accept in ["application/json", metadata, table] {
            for path in [ALL, "/apis/lab.io/v1/namespaces/shop/templates"] {
                asked.push((format!("{path}{query}"), accept));
            }
        }
    }
    let ask = |lab: &Lab, path: &str, accept: &str| {
        let request = Request::get(path)
            .header("authorization", "Bearer admin")
            .header("accept", accept)
            .body(Body::empty())
            .unwrap();
        let router = lab.router.clone();
        async move { strip(read(router.oneshot(request).await.unwrap()).await) }
    };
    let together = join_all(
        (0..4)
            .flat_map(|_| &asked)
            .map(|(path, accept)| ask(&lab, path, accept)),
    )
    .await;
    for (at, got) in together.iter().enumerate() {
        let (path, accept) = &asked[at % asked.len()];
        assert_eq!(*got, ask(&alone, path, accept).await, "{path} {accept}");
    }
}

/// Without what differs from one cluster to the next.
fn strip(mut of: Value) -> Value {
    match &mut of {
        Value::Object(fields) => {
            for name in ["uid", "creationTimestamp", "continue", "cells"] {
                fields.remove(name);
            }
            for field in fields.values_mut() {
                *field = strip(field.take());
            }
        }
        Value::Array(items) => {
            for item in items {
                *item = strip(item.take());
            }
        }
        _ => {}
    }
    of
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn who_may_not_see_gets_nothing_of_who_may() {
    let lab = lab(roomy()).await;
    let shop = "/apis/lab.io/v1/namespaces/shop/templates";
    let asked = (0..50).flat_map(|_| {
        [
            ("admin", ALL, StatusCode::OK, OBJECTS),
            ("somebody", ALL, StatusCode::OK, OBJECTS),
            ("outsider", ALL, StatusCode::FORBIDDEN, 0),
            ("outsider", shop, StatusCode::FORBIDDEN, 0),
            ("shop", ALL, StatusCode::FORBIDDEN, 0),
            ("shop", shop, StatusCode::OK, OBJECTS / 3),
        ]
    });
    join_all(asked.map(|(who, path, status, items)| {
        let lab = &lab;
        async move {
            let answer = lab.get(who, path).await;
            assert_eq!(answer.status(), status, "{who} {path}");
            let body = read(answer).await;
            let seen = body["items"].as_array().map_or(0, Vec::len);
            assert_eq!(seen, items, "{who} {path}");
        }
    }))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shared_list_shows_whatever_was_written_before_it_was_asked_for() {
    let lab = lab(roomy()).await;
    let crowd = async {
        for _ in 0..40 {
            join_all((0..20).map(|_| lab.get("crowd", ALL).map(drop))).await;
        }
    };
    let writer = async {
        for at in 0..40 {
            let at = 10_000 + at;
            let written = lab.create(at, "default").await;
            for path in [ALL.to_string(), format!("{ALL}?resourceVersion={written}")] {
                let list = read(lab.get("crowd", &path).await).await;
                assert!(revision(&list) >= written, "older than the write before it");
                assert!(names(&list).contains(&format!("t-{at:05}")));
            }
        }
        let ahead = format!("{ALL}?resourceVersion=99999999");
        let answer = lab.get("crowd", &ahead).await;
        assert_eq!(answer.status(), StatusCode::GATEWAY_TIMEOUT);
    };
    tokio::join!(crowd, writer);
}

/// As many different questions as wanted, each about everything.
fn different(n: usize) -> String {
    format!("{ALL}?labelSelector=part%21%3Dnone{n}")
}

fn narrow() -> ListLimits {
    ListLimits {
        made_at_once: 2,
        held_mib: 16,
        waits: Duration::from_secs(4),
        idle: Duration::from_millis(500),
        reads: Duration::from_secs(60),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn who_never_reads_gives_way_and_learns_it() {
    let lab = lab(narrow()).await;
    let unread = join_all((0..60).map(|n| {
        let lab = &lab;
        async move { lab.get(&format!("idler-{}", n % 7), &different(n)).await }
    }));
    let (unread, most) = tokio::join!(unread, async {
        let mut most = 0;
        for _ in 0..300 {
            most = lab.room.held().max(most);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        most
    });
    assert!(most <= 20 * MIB, "{most} bytes held");
    let answer = lab.get("honest", &different(1000)).await;
    assert_eq!(answer.status(), StatusCode::OK);
    assert_eq!(names(&read(answer).await).len(), OBJECTS);
    let mut cut = 0;
    for answer in unread {
        if answer.status() == StatusCode::OK {
            match bytes(answer).await {
                Ok(whole) => {
                    let list: Value = serde_json::from_slice(&whole).unwrap();
                    assert_eq!(names(&list).len(), OBJECTS);
                }
                Err(_) => cut += 1,
            }
        } else {
            assert_eq!(answer.status(), StatusCode::TOO_MANY_REQUESTS);
        }
    }
    assert!(cut > 0, "nobody had to give way");
    assert_eq!(lab.room.held(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_administrator_gets_in_when_the_others_fill_the_room() {
    let lab = lab(ListLimits {
        waits: Duration::from_millis(300),
        idle: Duration::from_secs(60),
        ..narrow()
    })
    .await;
    let mut kept = Vec::new();
    let mut away = 0;
    for n in 0..40 {
        let answer = lab.get(&format!("user-{n}"), &different(n)).await;
        if answer.status() == StatusCode::OK {
            kept.push(answer);
        } else {
            assert_eq!(answer.status(), StatusCode::TOO_MANY_REQUESTS);
            assert!(answer.headers().contains_key("retry-after"));
            away += 1;
        }
    }
    assert!(!kept.is_empty() && away > 0);
    let admin = lab.get("admin", ALL).await;
    assert_eq!(admin.status(), StatusCode::OK);
    assert_eq!(names(&read(admin).await).len(), OBJECTS);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_who_asks_for_much_does_not_starve_one_who_asks_for_little() {
    let lab = lab(ListLimits {
        waits: Duration::from_secs(60),
        ..roomy()
    })
    .await;
    for (hog, quiet) in [("admin", "quiet"), ("hog", "quiet"), ("hog", "admin")] {
        let began = Instant::now();
        let much = join_all((0..250).map(|n| {
            let lab = &lab;
            async move {
                let _ = bytes(lab.get(hog, &different(n)).await).await;
            }
        }));
        let little = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut worst = Duration::ZERO;
            for n in 0..5 {
                let asked = Instant::now();
                let answer = lab.get(quiet, &different(5000 + n)).await;
                assert_eq!(answer.status(), StatusCode::OK);
                worst = worst.max(asked.elapsed());
            }
            worst
        };
        let (_, worst) = tokio::join!(much, little);
        let all = began.elapsed();
        println!("{hog} took {all:?}, {quiet} waited at most {worst:?}");
        assert!(
            worst < all / 4,
            "{quiet} waited {worst:?} of {all:?} for {hog}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn who_leaves_is_not_worked_for() {
    let lab = lab(roomy()).await;
    let before = lab.room.made();
    for round in 0..5 {
        let all = join_all((0..200).map(|n| {
            lab.router.clone().oneshot(
                Request::get(different(round * 1000 + n))
                    .header("authorization", "Bearer admin")
                    .body(Body::empty())
                    .unwrap(),
            )
        }));
        assert!(
            tokio::time::timeout(Duration::from_millis(5), all)
                .await
                .is_err()
        );
    }
    tokio::time::timeout(Duration::from_secs(5), lab.room.rests())
        .await
        .unwrap();
    let made = lab.room.made() - before;
    assert!(made < 200, "{made} of 1000 were made for nobody");
    let given_back = async {
        while lab.room.held() > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), given_back)
        .await
        .expect("what was made for nobody is still held");
    let answer = lab.get("admin", ALL).await;
    assert_eq!(names(&read(answer).await).len(), OBJECTS);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watches_that_begin_with_everything_take_room_and_others_take_none() {
    let lab = lab(ListLimits {
        waits: Duration::from_millis(300),
        idle: Duration::from_secs(60),
        ..narrow()
    })
    .await;
    let now = revision(&read(lab.get("admin", ALL).await).await);
    let begin = |n: usize| format!("{}&watch=true", different(n));
    let kept = join_all((0..60).map(|n| {
        let lab = &lab;
        async move { lab.get(&format!("user-{n}"), &begin(n)).await }
    }))
    .await;
    assert!(lab.room.held() <= 20 * MIB, "{} held", lab.room.held());
    let away = kept
        .iter()
        .filter(|a| a.status() == StatusCode::TOO_MANY_REQUESTS);
    assert!(away.count() > 0, "the room is full");

    let follow = format!("{ALL}?watch=true&resourceVersion={now}");
    let followers = join_all((0..300).map(|_| lab.get("somebody", &follow))).await;
    lab.create(20_000, "default").await;
    for follower in followers {
        assert_eq!(follower.status(), StatusCode::OK);
        let mut body = follower.into_body();
        let line = tokio::time::timeout(Duration::from_secs(5), body.frame());
        let line = line.await.unwrap().unwrap().unwrap().into_data().unwrap();
        let event: Value = serde_json::from_slice(&line).unwrap();
        assert_eq!(event["object"]["metadata"]["name"], "t-20000");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_watch_that_shares_its_beginning_sees_all_of_it_and_what_follows() {
    let lab = lab(roomy()).await;
    let path = format!(
        "{ALL}?watch=true&sendInitialEvents=true&resourceVersionMatch=NotOlderThan&allowWatchBookmarks=true"
    );
    let watches = join_all((0..50).map(|_| lab.get("admin", &path))).await;
    lab.create(30_000, "default").await;
    for watch in watches {
        assert_eq!(watch.status(), StatusCode::OK);
        let (mut body, mut text) = (watch.into_body(), Vec::new());
        while !text.ends_with(b"\n") || !String::from_utf8_lossy(&text).contains("t-30000") {
            let frame = tokio::time::timeout(Duration::from_secs(5), body.frame());
            text.extend(frame.await.unwrap().unwrap().unwrap().into_data().unwrap());
        }
        let lines: Vec<Value> = text
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        let kinds: Vec<_> = lines
            .iter()
            .map(|line| line["type"].as_str().unwrap())
            .collect();
        assert_eq!(kinds[..OBJECTS], ["ADDED"; OBJECTS]);
        assert_eq!(kinds[OBJECTS], "BOOKMARK");
        assert_eq!(
            lines.last().unwrap()["object"]["metadata"]["name"],
            "t-30000"
        );
    }
}
