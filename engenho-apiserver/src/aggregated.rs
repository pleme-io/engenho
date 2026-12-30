//! Requests for an API group that another server serves are sent to it.
//!
//! An `APIService` names a version of a group and the Service behind it.
//! engenho authenticates and authorizes a request for it as any other, then
//! passes it on. The server is told who asked in `X-Remote-*` headers and
//! believes them because of the client certificate engenho shows: one from
//! the front-proxy authority, which signs nothing else
//! ([`crate::authority::front_proxy`]).
//!
//! What is passed on is the path that was judged, written out again. The
//! path as it was sent could be read differently there than it was here.
//!
//! A connection the caller takes over, as `kubectl exec` does, is taken over
//! there too, and from then on its bytes are carried both ways unread.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use engenho_controllers::aggregated::{AskRemote, Remote, name_of, served_here};
use engenho_controllers::outbound::{ServiceResolver, StoreServiceResolver};
use engenho_store::{ResourceKey, StoreMesh};
use engenho_types::auth::UserInfo;
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use serde_json::Value;

use crate::coords::{RequestInfo, RequestTarget};
use crate::discovery::{APIResource, Elsewhere};
use crate::error::ApiError;
use crate::outbound_client::{OutboundClient, Passed};

/// How long an answer may take, a watch's or a log's apart.
const WITHIN: Duration = Duration::from_secs(60);
/// How long a server has to say what it serves.
const SAYS_WITHIN: Duration = Duration::from_secs(5);
/// How long what it said is shown before it is asked again.
const SHOWN_FOR: Duration = Duration::from_secs(30);
/// The largest body passed on, upstream's limit for a request.
pub(crate) const LARGEST: usize = 3 * 1024 * 1024;

const REMOTE_USER: &str = "x-remote-user";
const REMOTE_GROUP: &str = "x-remote-group";
const REMOTE_EXTRA: &str = "x-remote-extra-";

/// The headers a server behind engenho reads the caller from, as it finds
/// them in `extension-apiserver-authentication`.
pub const REMOTE_HEADERS: [(&str, &str); 3] = [
    ("requestheader-username-headers", "X-Remote-User"),
    ("requestheader-group-headers", "X-Remote-Group"),
    ("requestheader-extra-headers-prefix", "X-Remote-Extra-"),
];

/// How a browser, which cannot set `Authorization` on a WebSocket, sends it.
const BEARER_PROTOCOL: &str = "base64url.bearer.authorization.k8s.io.";

/// Headers that belong to one connection, or that say who is calling.
const NOT_PASSED: [&str; 11] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    "authorization",
];

/// What each server said last, for as long as it is shown.
struct Lately<T>(Mutex<BTreeMap<(String, String), (Remote, Instant, Option<T>)>>);

impl<T: Clone> Lately<T> {
    fn new() -> Self {
        Self(Mutex::default())
    }

    async fn said(&self, remote: &Remote, ask: impl Future<Output = Option<T>>) -> Option<T> {
        let at = (remote.group.clone(), remote.version.clone());
        {
            let shown = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some((_, _, said)) = shown
                .get(&at)
                .filter(|(of, when, _)| of == remote && when.elapsed() < SHOWN_FOR)
            {
                return said.clone();
            }
        }
        let said = ask.await;
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(at, (remote.clone(), Instant::now(), said.clone()));
        said
    }
}

/// Sends requests on to the servers the cluster's `APIService`s name.
pub struct Aggregator {
    store: Arc<StoreMesh>,
    resolver: StoreServiceResolver,
    client: OutboundClient,
    resources: Lately<Vec<APIResource>>,
    documents: Lately<String>,
    definitions: Lately<BTreeMap<String, Value>>,
}

impl Aggregator {
    /// One that shows the servers the certificate and key in `pem`.
    ///
    /// # Errors
    /// They do not read.
    pub fn new(store: Arc<StoreMesh>, pem: &str) -> Result<Self, String> {
        Ok(Self {
            resolver: StoreServiceResolver::new(store.clone()),
            store,
            client: OutboundClient::known_by(pem)?,
            resources: Lately::new(),
            documents: Lately::new(),
            definitions: Lately::new(),
        })
    }

    async fn remote(&self, group: &str, version: &str) -> Option<Remote> {
        if served_here(group, version) {
            return None;
        }
        let key = ResourceKey::cluster_scoped(
            "apiregistration.k8s.io",
            "v1",
            "APIService",
            name_of(group, version),
        );
        Remote::of(&self.store.get(&key).await?)
    }

    async fn remotes(&self) -> Vec<Remote> {
        self.store
            .list("apiregistration.k8s.io", "v1", "APIService", None)
            .await
            .iter()
            .filter_map(|(_, object)| Remote::of(object))
            .collect()
    }

    /// The versions other servers serve, as `(group, version)`.
    pub(crate) async fn versions(&self) -> Vec<(String, String)> {
        self.remotes()
            .await
            .into_iter()
            .map(|r| (r.group, r.version))
            .collect()
    }

    /// What each of them says it serves.
    pub(crate) async fn served(&self) -> Vec<Elsewhere> {
        let asked = self.remotes().await.into_iter().map(|remote| async move {
            Elsewhere {
                resources: self.lately_said(&remote).await,
                group: remote.group,
                version: remote.version,
            }
        });
        futures::future::join_all(asked).await
    }

    async fn lately_said(&self, remote: &Remote) -> Option<Vec<APIResource>> {
        self.resources
            .said(remote, async {
                let mut list = self.resources(remote).await.ok()?;
                serde_json::from_value(list["resources"].take()).ok()
            })
            .await
    }

    /// The `OpenAPI` v3 documents of versions other servers serve: how the
    /// index names each, and the query it is asked for with.
    pub(crate) async fn documents(&self) -> Vec<(String, String)> {
        let asked = self.remotes().await.into_iter().map(|remote| async move {
            let key = ["apis/", &remote.group, "/", &remote.version].concat();
            let said = self.documents.said(&remote, async {
                let index = self.ask(&remote, "/openapi/v3").await.ok()?;
                let listed = index["paths"].get(&key)?["serverRelativeURL"].as_str()?;
                let query = listed.split_once('?').map_or("", |(_, query)| query);
                Some(query.to_string())
            });
            Some((key.clone(), said.await?))
        });
        let said = futures::future::join_all(asked).await;
        said.into_iter().flatten().collect()
    }

    /// The document of a version another server serves, as that server gives
    /// it; `None` when engenho serves the version.
    pub(crate) async fn document(
        &self,
        group: &str,
        version: &str,
        query: Option<&str>,
        sent: &HeaderMap,
    ) -> Option<Result<Response, ApiError>> {
        let remote = self.remote(group, version).await?;
        let mut headers = passed_headers(sent);
        let asks = Asks {
            method: Method::GET,
            path: &["/openapi/v3/apis/", group, "/", version].concat(),
            query,
        };
        let answer = match introduce(&mut headers, &ourselves()) {
            Ok(()) => {
                self.send(&remote, asks, headers, Vec::new(), Some(WITHIN))
                    .await
            }
            Err(why) => Err(why),
        };
        Some(
            answer
                .map(given_back)
                .map_err(|why| did_not_answer(&remote, &why)),
        )
    }

    /// The `OpenAPI` v2 definitions of the versions other servers serve.
    pub(crate) async fn definitions(&self) -> BTreeMap<String, Value> {
        let asked = self.remotes().await.into_iter().map(|remote| async move {
            self.definitions
                .said(&remote, async {
                    let mut document = self.ask(&remote, "/openapi/v2").await.ok()?;
                    serde_json::from_value(document["definitions"].take()).ok()
                })
                .await
        });
        let said = futures::future::join_all(asked).await;
        said.into_iter().flatten().flatten().collect()
    }

    /// Ask a server something for engenho itself.
    async fn ask(&self, remote: &Remote, path: &str) -> Result<Value, String> {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
        introduce(&mut headers, &ourselves())?;
        let asks = Asks {
            method: Method::GET,
            path,
            query: None,
        };
        let answer = self
            .send(remote, asks, headers, Vec::new(), Some(SAYS_WITHIN))
            .await?;
        if !answer.status().is_success() {
            return Err(["it answered HTTP ", answer.status().as_str()].concat());
        }
        answer.json().await.map_err(|e| e.to_string())
    }

    async fn send(
        &self,
        remote: &Remote,
        asks: Asks<'_>,
        headers: HeaderMap,
        body: Vec<u8>,
        within: Option<Duration>,
    ) -> Result<reqwest::Response, String> {
        let taken_over = headers.contains_key(header::UPGRADE);
        let dial = self.resolver.address(&remote.service).await?;
        self.client
            .pass(Passed {
                method: asks.method,
                url: url(&remote.service.host(), asks.path, asks.query)?,
                dial,
                ca_bundle: remote.ca_bundle.as_deref(),
                any_certificate: remote.any_certificate,
                headers,
                body,
                taken_over,
                within,
            })
            .await
    }

    async fn pass_on(&self, remote: &Remote, request: Request<Body>) -> Result<Response, ApiError> {
        let (mut parts, body) = request.into_parts();
        let taken = match parts.headers.get(header::UPGRADE).cloned() {
            Some(into) => {
                let ours = parts.extensions.remove::<OnUpgrade>().ok_or_else(|| {
                    ApiError::BadRequest("this connection cannot be taken over".into())
                })?;
                Some((into, ours))
            }
            None => None,
        };
        let info = RequestInfo::from_extensions(&parts.extensions)?;
        let user = parts
            .extensions
            .get::<UserInfo>()
            .cloned()
            .unwrap_or_else(UserInfo::anonymous);
        let mut headers = passed_headers(&parts.headers);
        introduce(&mut headers, &user).map_err(ApiError::BadRequest)?;
        if let Some((into, _)) = &taken {
            headers.insert(header::UPGRADE, into.clone());
            headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
        }
        let body = axum::body::to_bytes(body, LARGEST).await.map_err(|e| {
            ApiError::BadRequest(["the body was not read: ", &e.to_string()].concat())
        })?;
        let endless = taken.is_some() || has_no_end(info);
        let answer = self
            .send(
                remote,
                Asks {
                    method: parts.method,
                    path: &judged_path(info),
                    query: parts.uri.query(),
                },
                headers,
                body.to_vec(),
                (!endless).then_some(WITHIN),
            )
            .await
            .map_err(|why| did_not_answer(remote, &why))?;
        match taken {
            Some((_, ours)) if answer.status() == StatusCode::SWITCHING_PROTOCOLS => {
                Ok(carried(answer, ours))
            }
            _ => Ok(given_back(answer)),
        }
    }
}

struct Asks<'a> {
    method: Method,
    path: &'a str,
    query: Option<&'a str>,
}

#[async_trait::async_trait]
impl AskRemote for Aggregator {
    async fn resources(&self, remote: &Remote) -> Result<Value, String> {
        let path = ["/apis/", &remote.group, "/", &remote.version].concat();
        self.ask(remote, &path).await
    }
}

/// Who engenho is when it asks for itself.
fn ourselves() -> UserInfo {
    UserInfo {
        username: "system:kube-aggregator".into(),
        groups: vec!["system:masters".into()],
        ..UserInfo::default()
    }
}

fn did_not_answer(remote: &Remote, why: &str) -> ApiError {
    ApiError::ServiceUnavailable(
        [
            &name_of(&remote.group, &remote.version),
            " is served by ",
            &remote.service.host(),
            ", which did not answer: ",
            why,
        ]
        .concat(),
    )
}

/// The innermost layer: a request for a version another server serves goes to
/// that server, after it was authenticated and authorized here.
pub(crate) async fn aggregate(
    aggregator: Arc<Aggregator>,
    request: Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    let named = RequestInfo::from_extensions(request.extensions())
        .ok()
        .and_then(version_asked);
    let remote = match &named {
        Some((group, version)) => aggregator.remote(group, version).await,
        None => None,
    };
    match remote {
        Some(remote) => aggregator
            .pass_on(&remote, request)
            .await
            .unwrap_or_else(IntoResponse::into_response),
        None => next.run(request).await,
    }
}

/// The version of a group a request is for. A path under one that is not a
/// resource is authorized as discovery, which anybody may read, so none but
/// the version's own document is passed on.
fn version_asked(info: &RequestInfo) -> Option<(String, String)> {
    match info.target() {
        RequestTarget::Resource(c) => Some((c.group.clone()?, c.version_key().to_string())),
        RequestTarget::NonResource(path) => {
            let mut parts = path.split('/').filter(|s| !s.is_empty());
            let named = (parts.next()?, parts.next()?, parts.next()?);
            match (named, parts.next()) {
                (("apis", group, version), None) => Some((group.into(), version.into())),
                _ => None,
            }
        }
    }
}

/// The path that was authorized.
fn judged_path(info: &RequestInfo) -> String {
    match info.target() {
        RequestTarget::NonResource(path) => path.clone(),
        RequestTarget::Resource(c) => {
            let mut parts = vec!["", "apis", c.group_key(), c.version_key()];
            if let Some(namespace) = &c.namespace {
                parts.extend(["namespaces", namespace]);
            }
            parts.push(&c.plural);
            parts.extend(c.name.as_deref());
            parts.extend(c.subresource.as_deref());
            parts.join("/")
        }
    }
}

fn has_no_end(info: &RequestInfo) -> bool {
    info.is_watch()
        || matches!(
            info.target(),
            RequestTarget::Resource(c)
                if matches!(c.subresource.as_deref(), Some("log" | "proxy"))
        )
}

fn url(host: &str, path: &str, query: Option<&str>) -> Result<reqwest::Url, String> {
    let mut url = reqwest::Url::parse(&["https://", host].concat()).map_err(|e| e.to_string())?;
    let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if parts.iter().any(|p| matches!(*p, "." | "..")) {
        return Err("the path steps out of itself".into());
    }
    url.path_segments_mut()
        .map_err(|()| "the host is not one".to_string())?
        .clear()
        .extend(parts);
    url.set_query(query);
    Ok(url)
}

/// What a caller's headers become: who is calling is engenho's to say.
pub(crate) fn passed_headers(sent: &HeaderMap) -> HeaderMap {
    let named: Vec<String> = sent
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|v| v.trim().to_ascii_lowercase())
        .collect();
    let mut kept = HeaderMap::new();
    for (name, value) in sent {
        let known = name.as_str();
        if NOT_PASSED.contains(&known)
            || known.starts_with("x-remote-")
            || known.starts_with("impersonate-")
            || named.iter().any(|n| n == known)
        {
            continue;
        }
        if name == header::SEC_WEBSOCKET_PROTOCOL {
            if let Some(value) = without_credential(value) {
                kept.append(name, value);
            }
            continue;
        }
        kept.append(name, value.clone());
    }
    kept
}

/// The protocols a WebSocket offers, less the one that carries the caller's
/// token.
fn without_credential(offered: &HeaderValue) -> Option<HeaderValue> {
    let offered: Vec<&str> = offered
        .to_str()
        .ok()?
        .split(',')
        .map(str::trim)
        .filter(|one| !one.starts_with(BEARER_PROTOCOL))
        .collect();
    HeaderValue::from_str(&offered.join(", "))
        .ok()
        .filter(|left| !left.is_empty())
}

fn introduce(headers: &mut HeaderMap, user: &UserInfo) -> Result<(), String> {
    let value = |text: &str| {
        HeaderValue::from_str(text)
            .map_err(|_| "the caller's name cannot be said in a header".to_string())
    };
    headers.insert(REMOTE_USER, value(&user.username)?);
    for group in &user.groups {
        headers.append(REMOTE_GROUP, value(group)?);
    }
    for (key, values) in &user.extra {
        let key = percent_encoding::utf8_percent_encode(
            &key.to_lowercase(),
            percent_encoding::NON_ALPHANUMERIC,
        )
        .to_string();
        let name = HeaderName::from_bytes([REMOTE_EXTRA, &key].concat().as_bytes())
            .map_err(|e| e.to_string())?;
        for one in values {
            headers.append(name.clone(), value(one)?);
        }
    }
    Ok(())
}

/// A connection both ends agreed to take over: its bytes go both ways until
/// one of them is done.
pub(crate) fn carried(answer: reqwest::Response, ours: OnUpgrade) -> Response {
    let mut response = StatusCode::SWITCHING_PROTOCOLS.into_response();
    for (name, value) in answer.headers() {
        if name == header::UPGRADE || !NOT_PASSED.contains(&name.as_str()) {
            response.headers_mut().append(name, value.clone());
        }
    }
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    tokio::spawn(async move {
        let (ours, theirs) = tokio::join!(ours, answer.upgrade());
        match (ours, theirs) {
            (Ok(ours), Ok(mut theirs)) => {
                let _ = tokio::io::copy_bidirectional(&mut TokioIo::new(ours), &mut theirs).await;
            }
            (Err(e), _) => tracing::warn!(error = %e, "the caller did not take over"),
            (_, Err(e)) => tracing::warn!(error = %e, "the server did not take over"),
        }
    });
    response
}

/// The answer as it arrives, so that a watch is seen event by event.
pub(crate) fn given_back(answer: reqwest::Response) -> Response {
    let status = answer.status();
    let headers = answer.headers().clone();
    let body = Body::from_stream(futures::stream::try_unfold(
        answer,
        |mut answer| async move {
            let chunk = answer.chunk().await?;
            Ok::<_, reqwest::Error>(chunk.map(|chunk| (chunk, answer)))
        },
    ));
    let mut response = Response::new(body);
    *response.status_mut() = status;
    for (name, value) in &headers {
        if !NOT_PASSED[..8].contains(&name.as_str()) {
            response.headers_mut().append(name, value.clone());
        }
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(method: &str, path: &str) -> RequestInfo {
        RequestInfo::from_method_path(method, path, false)
    }

    #[test]
    fn only_what_was_judged_as_a_resource_or_a_version_is_passed_on() {
        let asked = |path: &str| version_asked(&info("GET", path));
        let example = Some(("m.example".to_string(), "v1".to_string()));
        for path in [
            "/apis/m.example/v1",
            "/apis/m.example/v1/pods",
            "/apis/m.example/v1/namespaces/a/pods/b/log",
        ] {
            assert_eq!(asked(path), example, "{path}");
        }
        for path in [
            "/apis",
            "/apis/m.example",
            "/api/v1/pods",
            "/apis/m.example/v1/namespaces/a/pods/b/log/deeper",
        ] {
            assert_eq!(asked(path), None, "{path}");
        }
    }

    #[test]
    fn the_path_that_was_judged_is_the_path_that_is_sent() {
        for path in [
            "/apis/m.example/v1",
            "/apis/m.example/v1/nodes/n",
            "/apis/m.example/v1/namespaces/a/pods/b/log",
        ] {
            assert_eq!(judged_path(&info("GET", path)), path);
        }
        let sent = url("s.a.svc", "/apis/m.example/v1/pods/a?b#c%2e", Some("x=1")).unwrap();
        assert_eq!(sent.path(), "/apis/m.example/v1/pods/a%3Fb%23c%252e");
        assert_eq!(sent.query(), Some("x=1"));
        assert!(url("s.a.svc", "/apis/m.example/v1/pods/..", None).is_err());
    }

    #[test]
    fn who_calls_is_said_by_engenho_and_by_nobody_else() {
        let mut sent = HeaderMap::new();
        for (name, value) in [
            ("authorization", "Bearer secret"),
            ("x-remote-user", "root"),
            ("x-remote-group", "system:masters"),
            ("x-remote-extra-scopes", "all"),
            ("impersonate-user", "root"),
            ("connection", "keep-alive, x-mine"),
            ("x-mine", "1"),
            ("accept", "application/json"),
            (
                "sec-websocket-protocol",
                "base64url.bearer.authorization.k8s.io.c2VjcmV0, v5.channel.k8s.io",
            ),
        ] {
            sent.insert(name, HeaderValue::from_static(value));
        }
        let mut passed = passed_headers(&sent);
        assert_eq!(passed.len(), 2, "{passed:?}");
        assert_eq!(passed["sec-websocket-protocol"], "v5.channel.k8s.io");
        introduce(
            &mut passed,
            &UserInfo {
                username: "ana".into(),
                groups: vec!["a".into(), "b".into()],
                extra: [("k/One".to_string(), vec!["v".to_string()])].into(),
                ..UserInfo::default()
            },
        )
        .unwrap();
        assert_eq!(passed[REMOTE_USER], "ana");
        assert_eq!(passed.get_all(REMOTE_GROUP).iter().count(), 2);
        assert_eq!(passed["x-remote-extra-k%2fone"], "v");
        let odd = UserInfo {
            username: "a\nb".into(),
            ..UserInfo::default()
        };
        assert!(introduce(&mut passed, &odd).is_err());
    }
}
