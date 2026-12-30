//! `pods/<name>/proxy` and `services/<name>/proxy`: a request that goes through
//! the API server to a pod, and the answer that comes back.
//!
//! The name may say more than a name: `[scheme:]name[:port]`. A Service leads
//! to one of its ready endpoints; a pod with no port said, to the first one it
//! declares. Links in an HTML answer are written again, so that following one
//! leads through the proxy too.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderValue, Method, Request, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use engenho_store::{ResourceKey, StoreMesh};
use hyper::upgrade::OnUpgrade;
use serde_json::Value;

use crate::aggregated::{LARGEST, carried, given_back, passed_headers};
use crate::coords::{RequestInfo, RequestTarget, ResourceCoords};
use crate::error::ApiError;
use crate::outbound_client::{OutboundClient, Passed};

/// The attributes of HTML that hold a link.
const LINKS: [&str; 10] = [
    "action",
    "background",
    "cite",
    "codebase",
    "data",
    "formaction",
    "href",
    "longdesc",
    "poster",
    "src",
];

/// Sends what is asked through a pod or a Service on to it.
pub struct ThroughProxy {
    store: Arc<StoreMesh>,
    client: OutboundClient,
}

/// What `[scheme:]name[:port]` says.
#[derive(Debug, PartialEq, Eq)]
struct Named<'a> {
    https: bool,
    name: &'a str,
    port: &'a str,
}

impl<'a> Named<'a> {
    fn read(said: &'a str) -> Option<Self> {
        let parts: Vec<&str> = said.split(':').collect();
        let (scheme, name, port) = match parts[..] {
            [name] => ("", name, ""),
            [name, port] => ("", name, port),
            [scheme, name, port] => (scheme, name, port),
            _ => return None,
        };
        (matches!(scheme, "" | "http" | "https") && !name.is_empty()).then_some(Self {
            https: scheme == "https",
            name,
            port,
        })
    }
}

fn rows(at: Option<&Value>) -> impl Iterator<Item = &Value> {
    at.and_then(Value::as_array).into_iter().flatten()
}

fn number(row: &Value, field: &str) -> Option<u16> {
    row[field].as_u64().and_then(|n| u16::try_from(n).ok())
}

/// Where a pod answers: the port that was asked for, else the first it
/// declares, else 80.
fn in_pod(pod: &Value, port: &str) -> Result<SocketAddr, String> {
    let ip = pod["status"]["podIP"]
        .as_str()
        .and_then(|ip| ip.parse().ok())
        .ok_or("address not allowed: the pod has none yet")?;
    let declared = rows(pod.pointer("/spec/containers"))
        .flat_map(|container| rows(container.get("ports")))
        .find_map(|one| number(one, "containerPort"));
    let port = if port.is_empty() {
        declared.unwrap_or(80)
    } else {
        port.parse().map_err(|_| ["invalid port ", port].concat())?
    };
    Ok(SocketAddr::new(ip, port))
}

/// Whether a request may be sent there. An address of this machine alone is
/// not one of a pod, whatever the pod says.
fn is_a_pods(at: SocketAddr) -> bool {
    let ip = at.ip();
    let link_local = match ip {
        std::net::IpAddr::V4(v4) => v4.is_link_local(),
        std::net::IpAddr::V6(v6) => v6.is_unicast_link_local(),
    };
    !(ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() || link_local)
}

/// Where one of the ready endpoints of a Service answers.
fn behind(service: &Value, endpoints: Option<&Value>, port: &str) -> Result<SocketAddr, String> {
    let mut ports = rows(service.pointer("/spec/ports"));
    let name = if port.is_empty() {
        ports.next()
    } else {
        ports.find(|one| {
            one["name"].as_str() == Some(port)
                || number(one, "port").is_some_and(|n| n.to_string() == port)
        })
    }
    .ok_or_else(|| ["no service port ", port, " found"].concat())?["name"]
        .as_str()
        .unwrap_or_default();
    let ready: Vec<SocketAddr> = rows(endpoints.and_then(|e| e.get("subsets")))
        .filter_map(|subset| {
            let port = rows(subset.get("ports"))
                .find(|one| one["name"].as_str().unwrap_or_default() == name)
                .and_then(|one| number(one, "port"))?;
            Some(
                rows(subset.get("addresses"))
                    .filter_map(|one| one["ip"].as_str()?.parse().ok())
                    .map(move |ip| SocketAddr::new(ip, port)),
            )
        })
        .flatten()
        .collect();
    let turn = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.subsec_nanos() as usize);
    ready
        .get(turn % ready.len().max(1))
        .copied()
        .ok_or_else(|| "no endpoints available for service".to_string())
}

/// The path at the other end, as it was sent: what follows `proxy`.
fn path_beyond(uri: &Uri, coords: &ResourceCoords) -> Option<String> {
    let before =
        4 + usize::from(coords.group.is_some()) + if coords.namespace.is_some() { 2 } else { 0 };
    let mut rest = uri.path().trim_start_matches('/');
    for _ in 0..=before {
        rest = match rest.split_once('/') {
            Some((_, rest)) => rest,
            None => return Some(String::new()),
        };
    }
    (!rest.split('/').any(|part| matches!(part, "." | ".."))).then(|| ["/", rest].concat())
}

/// An HTML page whose links lead through `prefix`.
fn rewritten(page: &str, prefix: &str) -> String {
    let mut out = String::with_capacity(page.len() + prefix.len());
    let mut rest = page;
    while let Some(at) = rest.find("=\"/").or_else(|| rest.find("='/")) {
        let (before, after) = rest.split_at(at);
        let named = before
            .rsplit(|c: char| c.is_ascii_whitespace())
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase();
        out.push_str(before);
        out.push_str(&after[..2]);
        if LINKS.contains(&named.as_str()) && !after[2..].starts_with("//") {
            out.push_str(prefix);
        }
        rest = &after[2..];
    }
    out.push_str(rest);
    out
}

impl ThroughProxy {
    #[allow(missing_docs)]
    #[must_use]
    pub fn new(store: Arc<StoreMesh>) -> Self {
        Self {
            store,
            client: OutboundClient::default(),
        }
    }

    async fn address(
        &self,
        coords: &ResourceCoords,
        named: &Named<'_>,
    ) -> Result<SocketAddr, ApiError> {
        let namespace = coords.namespace.as_deref().unwrap_or("default");
        let of = |kind| ResourceKey::namespaced("", "v1", kind, namespace, named.name);
        let missing =
            || ApiError::NotFound(format!("{} \"{}\" not found", coords.plural, named.name));
        if coords.plural == "pods" {
            let pod = self.store.get(&of("Pod")).await.ok_or_else(missing)?;
            in_pod(&pod, named.port).map_err(ApiError::BadRequest)
        } else {
            let service = self.store.get(&of("Service")).await.ok_or_else(missing)?;
            let endpoints = self.store.get(&of("Endpoints")).await;
            behind(&service, endpoints.as_ref(), named.port).map_err(ApiError::ServiceUnavailable)
        }
    }

    async fn pass_on(
        &self,
        coords: &ResourceCoords,
        request: Request<Body>,
    ) -> Result<Response, ApiError> {
        let said = coords.name.as_deref().unwrap_or_default();
        let named = Named::read(said).ok_or_else(|| {
            ApiError::BadRequest(format!("invalid {} request {said:?}", coords.plural))
        })?;
        let path = path_beyond(request.uri(), coords)
            .ok_or_else(|| ApiError::BadRequest("the path steps out of itself".into()))?;
        let query = request
            .uri()
            .query()
            .map(|q| ["?", q].concat())
            .unwrap_or_default();
        if path.is_empty() && matches!(*request.method(), Method::GET | Method::HEAD) {
            let to = [request.uri().path(), "/", &query].concat();
            let to = HeaderValue::from_str(&to).map_err(|e| ApiError::BadRequest(e.to_string()))?;
            return Ok((StatusCode::MOVED_PERMANENTLY, [(header::LOCATION, to)]).into_response());
        }
        let prefix = request
            .uri()
            .path()
            .strip_suffix(path.as_str())
            .unwrap_or_default()
            .to_string();
        let at = self.address(coords, &named).await?;
        if !is_a_pods(at) {
            return Err(ApiError::BadRequest(format!(
                "address not allowed: {}",
                at.ip()
            )));
        }
        let scheme = if named.https { "https" } else { "http" };
        let url = reqwest::Url::parse(&format!("{scheme}://{at}{path}{query}"))
            .map_err(|e| ApiError::BadRequest(e.to_string()))?;

        let (mut parts, body) = request.into_parts();
        let taken = parts.headers.get(header::UPGRADE).cloned();
        let ours = parts.extensions.remove::<OnUpgrade>();
        let mut headers = passed_headers(&parts.headers);
        headers.remove(header::ACCEPT_ENCODING);
        if let Some(into) = &taken {
            headers.insert(header::UPGRADE, into.clone());
            headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
        }
        let body = axum::body::to_bytes(body, LARGEST)
            .await
            .map_err(|e| ApiError::BadRequest(format!("the body was not read: {e}")))?;
        let answer = self
            .client
            .pass(Passed {
                method: parts.method,
                url,
                dial: at,
                ca_bundle: None,
                any_certificate: named.https,
                headers,
                body: body.to_vec(),
                taken_over: taken.is_some(),
                within: None,
            })
            .await
            .map_err(|why| {
                ApiError::ServiceUnavailable(format!("error trying to reach service: {why}"))
            })?;
        match (taken, ours) {
            (Some(_), Some(ours)) if answer.status() == StatusCode::SWITCHING_PROTOCOLS => {
                Ok(carried(answer, ours))
            }
            _ => through(answer, &prefix).await,
        }
    }
}

/// The answer, its links and its `Location` leading through the proxy.
async fn through(answer: reqwest::Response, prefix: &str) -> Result<Response, ApiError> {
    let is_page = answer
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim_start().starts_with("text/html"));
    let moved = answer
        .headers()
        .get(header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .filter(|to| to.starts_with('/') && !to.starts_with("//"))
        .and_then(|to| HeaderValue::from_str(&[prefix, to].concat()).ok());
    let mut response = if is_page {
        let status = answer.status();
        let headers = answer.headers().clone();
        let page = answer
            .bytes()
            .await
            .map_err(|e| ApiError::ServiceUnavailable(e.to_string()))?;
        let mut response = match std::str::from_utf8(&page) {
            Ok(text) => Response::new(Body::from(rewritten(text, prefix))),
            Err(_) => Response::new(Body::from(page)),
        };
        *response.status_mut() = status;
        for (name, value) in &headers {
            if name != header::CONTENT_LENGTH
                && name != header::TRANSFER_ENCODING
                && name != header::CONNECTION
            {
                response.headers_mut().append(name, value.clone());
            }
        }
        response
    } else {
        given_back(answer)
    };
    if let Some(moved) = moved {
        response.headers_mut().insert(header::LOCATION, moved);
    }
    Ok(response)
}

/// Beside the aggregation layer: after authentication and authorization, and
/// before any verb handler, since every method goes through.
pub(crate) async fn proxy(
    through: Arc<ThroughProxy>,
    request: Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    let asked = RequestInfo::from_extensions(request.extensions())
        .ok()
        .and_then(|info| match info.target() {
            RequestTarget::Resource(c)
                if c.group.is_none()
                    && c.subresource.as_deref() == Some("proxy")
                    && matches!(c.plural.as_str(), "pods" | "services") =>
            {
                Some(c.clone())
            }
            _ => None,
        });
    match asked {
        Some(coords) => through
            .pass_on(&coords, request)
            .await
            .unwrap_or_else(IntoResponse::into_response),
        None => next.run(request).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_name_may_say_a_scheme_and_a_port() {
        let read = |said| Named::read(said).map(|n| (n.https, n.name, n.port));
        assert_eq!(read("web"), Some((false, "web", "")));
        assert_eq!(read("web:80"), Some((false, "web", "80")));
        assert_eq!(read("https:web:443"), Some((true, "web", "443")));
        assert_eq!(read("http:web:"), Some((false, "web", "")));
        assert_eq!(read("ftp:web:21"), None);
        assert_eq!(read("a:b:c:d"), None);
    }

    #[test]
    fn a_pod_and_a_service_say_where_they_answer() {
        let pod = json!({ "status": { "podIP": "10.0.0.5" },
            "spec": { "containers": [{ "name": "a" }, { "ports": [{ "containerPort": 8080 }] }] } });
        assert_eq!(in_pod(&pod, ""), Ok("10.0.0.5:8080".parse().unwrap()));
        assert_eq!(in_pod(&pod, "81"), Ok("10.0.0.5:81".parse().unwrap()));
        assert!(in_pod(&json!({}), "").is_err());

        let service = json!({ "spec": { "ports": [
            { "name": "one", "port": 80 }, { "name": "two", "port": 81 }] } });
        let endpoints = json!({ "subsets": [{ "addresses": [{ "ip": "10.0.0.5" }],
            "ports": [{ "name": "one", "port": 160 }, { "name": "two", "port": 162 }] }] });
        let at = |port| behind(&service, Some(&endpoints), port);
        assert_eq!(at("one"), Ok("10.0.0.5:160".parse().unwrap()));
        assert_eq!(at("81"), Ok("10.0.0.5:162".parse().unwrap()));
        assert!(at("three").is_err());
        assert!(behind(&service, None, "one").is_err());
    }

    #[test]
    fn nothing_is_sent_to_the_machine_itself() {
        for (at, may) in [
            ("10.0.0.5:80", true),
            ("127.0.0.1:10250", false),
            ("169.254.169.254:80", false),
            ("0.0.0.0:80", false),
            ("[::1]:80", false),
        ] {
            assert_eq!(is_a_pods(at.parse().unwrap()), may, "{at}");
        }
    }

    #[test]
    fn the_path_beyond_is_kept_as_it_was_sent() {
        let beyond = |path: &str| {
            let uri: Uri = path.parse().unwrap();
            let info = RequestInfo::parse(&Method::GET, &uri).unwrap();
            path_beyond(&uri, &info.resource_coords().unwrap())
        };
        let pod = "/api/v1/namespaces/n/pods/p/proxy";
        assert_eq!(beyond(pod), Some(String::new()));
        assert_eq!(beyond(&[pod, "/"].concat()), Some("/".into()));
        assert_eq!(
            beyond(&[pod, "/a/b%2Fc/"].concat()),
            Some("/a/b%2Fc/".into())
        );
        assert_eq!(beyond(&[pod, "/a/../b"].concat()), None);
    }

    #[test]
    fn a_link_in_a_page_leads_through_the_proxy() {
        assert_eq!(
            rewritten(
                r#"<a href="/x">t</a> <a href="//e/y"> <p title="/z">"#,
                "/P"
            ),
            r#"<a href="/P/x">t</a> <a href="//e/y"> <p title="/z">"#
        );
    }
}
