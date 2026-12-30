//! The Pod streaming subresources (`exec`, `attach`, `portforward`): the
//! seam the apiserver relays a client's WebSocket through to the kubelet of
//! the pod's node, byte for byte.

use std::time::Duration;

use async_trait::async_trait;
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use engenho_types::generated_v1_34::Subresource;
use engenho_types::stream_protocol;
use futures::{Sink, SinkExt, Stream, StreamExt};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::tungstenite::{self, Message};

use crate::error::ApiError;

pub const KUBELET_DEFAULT_PORT: u16 = 10250;

const CLOSE_DRAIN: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PodStreamKind {
    Exec,
    Attach,
    PortForward,
}

impl PodStreamKind {
    #[must_use]
    pub const fn of(sub: Subresource) -> Option<Self> {
        match sub {
            Subresource::Exec => Some(Self::Exec),
            Subresource::Attach => Some(Self::Attach),
            Subresource::PortForward => Some(Self::PortForward),
            Subresource::Status
            | Subresource::Scale
            | Subresource::Log
            | Subresource::Token
            | Subresource::Eviction
            | Subresource::Proxy
            | Subresource::Approval
            | Subresource::Finalize
            | Subresource::EphemeralContainers => None,
        }
    }

    #[must_use]
    pub const fn subresource(self) -> &'static str {
        match self {
            Self::Exec => "exec",
            Self::Attach => "attach",
            Self::PortForward => "portforward",
        }
    }

    #[must_use]
    pub const fn options_kind(self) -> &'static str {
        match self {
            Self::Exec => "PodExecOptions",
            Self::Attach => "PodAttachOptions",
            Self::PortForward => "PodPortForwardOptions",
        }
    }

    /// The connection as the options object an admission webhook is shown.
    #[must_use]
    pub fn options(self, query: &[(String, String)]) -> Value {
        let mut options = json!({ "apiVersion": "v1", "kind": self.options_kind() });
        for (name, value) in query {
            let on = matches!(value.as_str(), "true" | "1");
            match (self, name.as_str()) {
                (Self::Exec | Self::Attach, "container") => options["container"] = json!(value),
                (Self::Exec | Self::Attach, "stdin" | "stdout" | "stderr" | "tty") => {
                    options[name.as_str()] = json!(on);
                }
                (Self::Exec, "command") => push(&mut options, "command", json!(value)),
                (Self::PortForward, "ports") => {
                    for port in value
                        .split(',')
                        .filter_map(|p| p.trim().parse::<u16>().ok())
                    {
                        push(&mut options, "ports", json!(port));
                    }
                }
                _ => {}
            }
        }
        options
    }

    /// The query that asks for `options`: [`Self::options`] turned back.
    #[must_use]
    pub fn asking(options: &Value) -> Vec<(String, String)> {
        let text = |value: &Value| match value {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        options
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(name, _)| !matches!(name.as_str(), "apiVersion" | "kind"))
            .flat_map(|(name, value)| match value {
                Value::Array(all) => all.iter().map(|v| (name.clone(), text(v))).collect(),
                one => vec![(name.clone(), text(one))],
            })
            .collect()
    }

    #[must_use]
    pub const fn kubelet_segment(self) -> &'static str {
        match self {
            Self::Exec => "exec",
            Self::Attach => "attach",
            Self::PortForward => "portForward",
        }
    }

    #[must_use]
    pub const fn targets_container(self) -> bool {
        !matches!(self, Self::PortForward)
    }

    #[must_use]
    pub fn is_streaming_subresource(segment: &str) -> bool {
        matches!(segment, "exec" | "attach" | "portforward")
    }
}

/// `pairs` as a query string.
#[must_use]
pub fn query_of(pairs: &[(String, String)]) -> String {
    let plain = |s: &str| {
        percent_encoding::utf8_percent_encode(s, percent_encoding::NON_ALPHANUMERIC).to_string()
    };
    pairs
        .iter()
        .map(|(name, value)| [plain(name), plain(value)].join("="))
        .collect::<Vec<_>>()
        .join("&")
}

fn push(options: &mut Value, name: &str, one: Value) {
    match options[name].as_array_mut() {
        Some(all) => all.push(one),
        None => options[name] = json!([one]),
    }
}

#[cfg(test)]
mod options_tests {
    use super::*;

    #[test]
    fn a_connection_is_shown_as_its_options_and_read_back() {
        let query: Vec<(String, String)> = [
            ("command", "sh"),
            ("command", "-c"),
            ("container", "main"),
            ("stdin", "1"),
            ("tty", "false"),
            ("unknown", "x"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .to_vec();
        let options = PodStreamKind::Exec.options(&query);
        assert_eq!(
            options,
            json!({
                "apiVersion": "v1", "kind": "PodExecOptions",
                "command": ["sh", "-c"], "container": "main", "stdin": true, "tty": false
            })
        );
        assert_eq!(
            PodStreamKind::Exec.options(&PodStreamKind::asking(&options)),
            options
        );
        assert_eq!(
            query_of(&[
                ("command".into(), "a b&c".into()),
                ("tty".into(), "true".into())
            ]),
            "command=a%20b%26c&tty=true"
        );
        let ports = PodStreamKind::PortForward.options(&[("ports".into(), "80,443".into())]);
        assert_eq!(ports["ports"], json!([80, 443]));
        assert_eq!(
            PodStreamKind::PortForward.options(&PodStreamKind::asking(&ports)),
            ports
        );
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PodStreamTarget {
    pub kind: PodStreamKind,
    pub namespace: String,
    pub pod: String,
    pub container: Option<String>,
    pub node_name: Option<String>,
    pub query: String,
    pub protocols: Vec<String>,
}

impl PodStreamTarget {
    #[must_use]
    pub fn kubelet_path(&self) -> String {
        let mut path = format!(
            "/{}/{}/{}",
            self.kind.kubelet_segment(),
            self.namespace,
            self.pod
        );
        if self.kind.targets_container()
            && let Some(c) = &self.container
        {
            path.push('/');
            path.push_str(c);
        }
        if !self.query.is_empty() {
            path.push('?');
            path.push_str(&self.query);
        }
        path
    }
}

pub trait FrameDuplex:
    Stream<Item = Result<Message, tungstenite::Error>>
    + Sink<Message, Error = tungstenite::Error>
    + Send
    + Unpin
{
}

impl<T> FrameDuplex for T where
    T: Stream<Item = Result<Message, tungstenite::Error>>
        + Sink<Message, Error = tungstenite::Error>
        + Send
        + Unpin
{
}

pub struct PodStreamUpstream {
    pub protocol: Option<String>,
    pub frames: Box<dyn FrameDuplex>,
}

impl std::fmt::Debug for PodStreamUpstream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PodStreamUpstream")
            .field("protocol", &self.protocol)
            .finish_non_exhaustive()
    }
}

#[async_trait]
pub trait PodStreamProxy: Send + Sync {
    /// Open the kubelet side of a streaming request.
    ///
    /// # Errors
    ///
    /// [`ApiError::NotFound`] when the pod's node is unknown,
    /// [`ApiError::ServiceUnavailable`] when its kubelet cannot be reached.
    async fn open(&self, target: &PodStreamTarget) -> Result<PodStreamUpstream, ApiError>;
}

/// Dial the kubelet at `authority` (`host:port`) over plain WebSocket,
/// offering the client's subprotocols unchanged.
///
/// # Errors
///
/// [`ApiError::NotFound`] / [`ApiError::BadRequest`] when the kubelet answers
/// 404 / 400, [`ApiError::ServiceUnavailable`] for anything else.
pub async fn dial_kubelet(
    authority: &str,
    target: &PodStreamTarget,
) -> Result<PodStreamUpstream, ApiError> {
    dial_kubelet_with(authority, target, None).await
}

/// [`dial_kubelet`] carrying the kubelet API's bearer token.
///
/// # Errors
///
/// As [`dial_kubelet`].
pub async fn dial_kubelet_with(
    authority: &str,
    target: &PodStreamTarget,
    bearer: Option<&str>,
) -> Result<PodStreamUpstream, ApiError> {
    let request = kubelet_request(authority, target, bearer)?;
    let (ws, response) = tokio_tungstenite::connect_async(request)
        .await
        .map_err(|e| upstream_error(authority, target, e))?;
    Ok(upstream_of(ws, &response))
}

/// [`dial_kubelet`] over a stream that is open already, to the kubelet of
/// `node`.
///
/// # Errors
///
/// As [`dial_kubelet`].
pub async fn dial_kubelet_over<S>(
    stream: S,
    node: &str,
    target: &PodStreamTarget,
) -> Result<PodStreamUpstream, ApiError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    let request = kubelet_request(node, target, None)?;
    let (ws, response) = tokio_tungstenite::client_async(request, stream)
        .await
        .map_err(|e| upstream_error(node, target, e))?;
    Ok(upstream_of(ws, &response))
}

fn upstream_of(
    frames: impl FrameDuplex + 'static,
    response: &tungstenite::handshake::client::Response,
) -> PodStreamUpstream {
    let protocol = response
        .headers()
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    PodStreamUpstream {
        protocol,
        frames: Box::new(frames),
    }
}

fn kubelet_request(
    authority: &str,
    target: &PodStreamTarget,
    bearer: Option<&str>,
) -> Result<tungstenite::handshake::client::Request, ApiError> {
    let url = format!("ws://{authority}{}", target.kubelet_path());
    let mut request = url
        .as_str()
        .into_client_request()
        .map_err(|e| ApiError::Internal(format!("kubelet stream URL {url}: {e}")))?;
    if !target.protocols.is_empty() {
        let offered = HeaderValue::from_str(&target.protocols.join(", "))
            .map_err(|e| ApiError::BadRequest(format!("unusable Sec-WebSocket-Protocol: {e}")))?;
        request
            .headers_mut()
            .insert(header::SEC_WEBSOCKET_PROTOCOL, offered);
    }
    if let Some(token) = bearer {
        let value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|e| ApiError::Internal(format!("kubelet bearer token: {e}")))?;
        request.headers_mut().insert(header::AUTHORIZATION, value);
    }
    Ok(request)
}

fn upstream_error(authority: &str, target: &PodStreamTarget, e: tungstenite::Error) -> ApiError {
    let what = format!(
        "pods/{} {}/{} via kubelet {authority}",
        target.kind.subresource(),
        target.namespace,
        target.pod
    );
    match e {
        tungstenite::Error::Http(resp) => {
            let body = resp
                .body()
                .as_deref()
                .map(String::from_utf8_lossy)
                .unwrap_or_default()
                .into_owned();
            match resp.status() {
                StatusCode::NOT_FOUND => ApiError::NotFound(format!("{what}: {body}")),
                StatusCode::BAD_REQUEST => ApiError::BadRequest(format!("{what}: {body}")),
                s => ApiError::ServiceUnavailable(format!("{what}: kubelet answered {s}: {body}")),
            }
        }
        other => ApiError::ServiceUnavailable(format!("{what}: kubelet unreachable: {other}")),
    }
}

/// The kubelet `host:port` a Node publishes: the first `InternalIP`, else
/// `ExternalIP`, else `Hostname` from `status.addresses`, at
/// `status.daemonEndpoints.kubeletEndpoint.Port` (default 10250).
#[must_use]
pub fn kubelet_authority_of_node(node: &serde_json::Value) -> Option<String> {
    let status = node.get("status")?;
    let addresses = status.get("addresses")?.as_array()?;
    let pick = |ty: &str| {
        addresses
            .iter()
            .filter(|a| a.get("type").and_then(|t| t.as_str()) == Some(ty))
            .find_map(|a| a.get("address").and_then(|x| x.as_str()))
            .filter(|s| !s.is_empty())
    };
    let host = pick("InternalIP")
        .or_else(|| pick("ExternalIP"))
        .or_else(|| pick("Hostname"))?;
    let port = status
        .pointer("/daemonEndpoints/kubeletEndpoint/Port")
        .and_then(serde_json::Value::as_u64)
        .and_then(|p| u16::try_from(p).ok())
        .filter(|p| *p != 0)
        .unwrap_or(KUBELET_DEFAULT_PORT);
    Some(if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    })
}

/// The container a request names, else the pod's
/// `kubectl.kubernetes.io/default-container`, else its first container in
/// spec order ([`engenho_types::pod::default_container`]).
///
/// # Errors
///
/// [`ApiError::BadRequest`] when the pod has no containers, or the named one
/// does not exist.
pub fn choose_container(
    pod: &serde_json::Value,
    requested: Option<&str>,
) -> Result<String, ApiError> {
    let names: Vec<&str> = pod
        .pointer("/spec/containers")
        .and_then(serde_json::Value::as_array)
        .map(|cs| {
            cs.iter()
                .filter_map(|c| c.get("name").and_then(|n| n.as_str()))
                .collect()
        })
        .unwrap_or_default();
    let pod_name = pod
        .pointer("/metadata/name")
        .and_then(|n| n.as_str())
        .unwrap_or_default();
    if let Some(c) = requested.filter(|c| !c.is_empty()) {
        let known = names.contains(&c)
            || ["initContainers", "ephemeralContainers"].iter().any(|k| {
                pod.pointer(&format!("/spec/{k}"))
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|cs| {
                        cs.iter()
                            .any(|x| x.get("name").and_then(|n| n.as_str()) == Some(c))
                    })
            });
        return if known {
            Ok(c.to_owned())
        } else {
            Err(ApiError::BadRequest(format!(
                "container {c} is not valid for pod {pod_name}"
            )))
        };
    }
    engenho_types::pod::default_container(pod)
        .map(str::to_owned)
        .ok_or_else(|| ApiError::BadRequest(format!("pod {pod_name} has no containers")))
}

/// A client's stream handshake, taken off the request before the handler
/// runs: a WebSocket upgrade, or — for port-forward — a plain SPDY/3.1
/// upgrade. Absent when the request upgrades to neither.
pub struct StreamUpgrade {
    on_upgrade: hyper::upgrade::OnUpgrade,
    transport: Transport,
    protocols: Vec<String>,
}

/// What the client upgraded to.
#[derive(Debug, Clone)]
enum Transport {
    /// RFC 6455, answered with the key's accept hash.
    WebSocket { key: HeaderValue },
    /// `Upgrade: SPDY/3.1` offering `portforward.k8s.io`. The kubelet side is
    /// the same SPDY session tunnelled in a WebSocket, so the relay only
    /// moves bytes between a raw stream and binary messages.
    Spdy,
}

impl std::fmt::Debug for StreamUpgrade {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamUpgrade")
            .field("transport", &self.transport)
            .field("protocols", &self.protocols)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpgradeRefusal {
    NotWebSocket,
    BadHandshake,
    /// A SPDY upgrade that does not offer `portforward.k8s.io`.
    SpdyStreamProtocol,
}

impl IntoResponse for UpgradeRefusal {
    fn into_response(self) -> Response {
        websocket_only(PodStreamKind::Exec, self).into_response()
    }
}

#[async_trait]
impl<S: Send + Sync> FromRequestParts<S> for StreamUpgrade {
    type Rejection = UpgradeRefusal;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        if is_spdy_upgrade(&parts.headers) {
            if !offers_port_forward(&parts.headers) {
                return Err(UpgradeRefusal::SpdyStreamProtocol);
            }
            let on_upgrade = parts
                .extensions
                .remove::<hyper::upgrade::OnUpgrade>()
                .ok_or(UpgradeRefusal::BadHandshake)?;
            return Ok(Self {
                on_upgrade,
                transport: Transport::Spdy,
                protocols: vec![stream_protocol::SPDY_PORT_FORWARD_TUNNEL.to_owned()],
            });
        }
        if !is_websocket_upgrade(&parts.headers) {
            return Err(UpgradeRefusal::NotWebSocket);
        }
        let key = parts
            .headers
            .get(header::SEC_WEBSOCKET_KEY)
            .cloned()
            .ok_or(UpgradeRefusal::BadHandshake)?;
        if parts
            .headers
            .get(header::SEC_WEBSOCKET_VERSION)
            .is_none_or(|v| v.as_bytes() != b"13")
        {
            return Err(UpgradeRefusal::BadHandshake);
        }
        let on_upgrade = parts
            .extensions
            .remove::<hyper::upgrade::OnUpgrade>()
            .ok_or(UpgradeRefusal::BadHandshake)?;
        Ok(Self {
            on_upgrade,
            transport: Transport::WebSocket { key },
            protocols: offered_protocols(&parts.headers),
        })
    }
}

impl StreamUpgrade {
    /// The subprotocols to offer the kubelet: the client's own, or for a SPDY
    /// upgrade the tunnel that carries the same session.
    #[must_use]
    pub fn protocols(&self) -> &[String] {
        &self.protocols
    }

    /// Whether the client upgraded to plain SPDY.
    #[must_use]
    pub const fn is_spdy(&self) -> bool {
        matches!(self.transport, Transport::Spdy)
    }

    /// Answer 101 and send `body` as binary messages, as upstream sends a log
    /// to a browser that asks for `binary.k8s.io` (or names nothing).
    ///
    /// # Errors
    /// The client upgraded to something a log is not sent over.
    pub fn send_body(self, body: Response) -> Result<Response, ApiError> {
        const BINARY: &str = "binary.k8s.io";
        let Transport::WebSocket { key } = &self.transport else {
            return Err(ApiError::BadRequest("a log is not sent over SPDY".into()));
        };
        let named = self.protocols.iter().any(|p| p == BINARY);
        if !named && !self.protocols.is_empty() {
            return Err(ApiError::BadRequest(format!(
                "a log is sent over {BINARY}, not {}",
                self.protocols.join(", ")
            )));
        }
        let response = switching(key, named.then_some(BINARY));
        let on_upgrade = self.on_upgrade;
        tokio::spawn(async move {
            let Ok(upgraded) = on_upgrade.await else {
                return;
            };
            let mut client =
                WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None).await;
            let mut chunks = body.into_body().into_data_stream();
            while let Some(Ok(chunk)) = chunks.next().await {
                if client.send(Message::Binary(chunk.to_vec())).await.is_err() {
                    return;
                }
            }
            let _ = client.close(None).await;
        });
        Ok(response)
    }

    /// Answer 101 with what the kubelet chose, then relay between the client
    /// and `upstream` until either side closes.
    #[must_use]
    pub fn relay(self, upstream: PodStreamUpstream) -> Response {
        match self.transport {
            Transport::WebSocket { key } => relay_websocket(self.on_upgrade, &key, upstream),
            Transport::Spdy => relay_spdy(self.on_upgrade, upstream),
        }
    }
}

/// The 101 of a WebSocket handshake.
fn switching(key: &HeaderValue, protocol: Option<&str>) -> Response {
    let mut response = StatusCode::SWITCHING_PROTOCOLS.into_response();
    let headers = response.headers_mut();
    headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    if let Ok(accept) = HeaderValue::from_str(&derive_accept_key(key.as_bytes())) {
        headers.insert(header::SEC_WEBSOCKET_ACCEPT, accept);
    }
    if let Some(p) = protocol.and_then(|p| HeaderValue::from_str(p).ok()) {
        headers.insert(header::SEC_WEBSOCKET_PROTOCOL, p);
    }
    response
}

fn relay_websocket(
    on_upgrade: hyper::upgrade::OnUpgrade,
    key: &HeaderValue,
    upstream: PodStreamUpstream,
) -> Response {
    let response = switching(key, upstream.protocol.as_deref());
    tokio::spawn(async move {
        match on_upgrade.await {
            Ok(upgraded) => {
                let client =
                    WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None)
                        .await;
                pump(client, upstream.frames).await;
            }
            Err(e) => tracing::warn!(error = %e, "pod stream upgrade failed"),
        }
    });
    response
}

/// A plain SPDY client against a kubelet that answered the tunnel: 101 with
/// upstream's SPDY headers, then the client's bytes become binary messages
/// and the kubelet's binary messages become bytes.
fn relay_spdy(on_upgrade: hyper::upgrade::OnUpgrade, upstream: PodStreamUpstream) -> Response {
    if upstream.protocol.as_deref() != Some(stream_protocol::SPDY_PORT_FORWARD_TUNNEL) {
        return ApiError::ServiceUnavailable(format!(
            "pods/portforward over SPDY: the kubelet negotiated {:?}, not {}",
            upstream.protocol,
            stream_protocol::SPDY_PORT_FORWARD_TUNNEL
        ))
        .into_response();
    }
    let mut response = StatusCode::SWITCHING_PROTOCOLS.into_response();
    let headers = response.headers_mut();
    headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    headers.insert(
        header::UPGRADE,
        HeaderValue::from_static(stream_protocol::SPDY_31),
    );
    headers.insert(
        header::HeaderName::from_static(stream_protocol::STREAM_PROTOCOL_HEADER),
        HeaderValue::from_static(stream_protocol::PORT_FORWARD),
    );
    tokio::spawn(async move {
        match on_upgrade.await {
            Ok(upgraded) => pump_bytes(TokioIo::new(upgraded), upstream.frames).await,
            Err(e) => tracing::warn!(error = %e, "pod stream SPDY upgrade failed"),
        }
    });
    response
}

/// Move bytes between a raw client stream and the kubelet's binary messages
/// until either side ends.
async fn pump_bytes<T, U>(client: T, upstream: U)
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin,
    U: FrameDuplex,
{
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let (mut client_rx, mut client_tx) = tokio::io::split(client);
    let (mut up_tx, mut up_rx) = upstream.split();
    let mut buf = vec![0u8; 32 * 1024];
    loop {
        tokio::select! {
            n = client_rx.read(&mut buf) => match n {
                Ok(0) | Err(_) => {
                    let _ = up_tx.close().await;
                    drain(&mut up_rx).await;
                    return;
                }
                Ok(n) => {
                    if up_tx.send(Message::Binary(buf[..n].to_vec())).await.is_err() {
                        return;
                    }
                }
            },
            m = up_rx.next() => match m {
                Some(Ok(Message::Binary(b))) => {
                    if client_tx.write_all(&b).await.is_err() || client_tx.flush().await.is_err() {
                        let _ = up_tx.close().await;
                        return;
                    }
                }
                Some(Ok(Message::Close(_)) | Err(_)) | None => {
                    let _ = client_tx.shutdown().await;
                    return;
                }
                Some(Ok(_)) => {}
            },
        }
    }
}

/// Whether a request asks for a plain SPDY/3.1 upgrade.
#[must_use]
pub fn is_spdy_upgrade(headers: &HeaderMap) -> bool {
    has_token(headers, header::UPGRADE, stream_protocol::SPDY_31)
        && has_token(headers, header::CONNECTION, "upgrade")
}

fn offers_port_forward(headers: &HeaderMap) -> bool {
    headers
        .get_all(stream_protocol::STREAM_PROTOCOL_HEADER)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .any(|p| p.trim() == stream_protocol::PORT_FORWARD)
}

fn has_token(headers: &HeaderMap, name: header::HeaderName, token: &str) -> bool {
    headers.get_all(name).iter().any(|v| {
        v.to_str()
            .is_ok_and(|s| s.split(',').any(|t| t.trim().eq_ignore_ascii_case(token)))
    })
}

#[must_use]
pub fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
    has_token(headers, header::UPGRADE, "websocket")
        && has_token(headers, header::CONNECTION, "upgrade")
}

fn offered_protocols(headers: &HeaderMap) -> Vec<String> {
    headers
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

/// The refusal for a streaming request that upgrades to nothing this
/// apiserver relays.
#[must_use]
pub fn websocket_only(kind: PodStreamKind, refusal: UpgradeRefusal) -> ApiError {
    let sub = kind.subresource();
    match refusal {
        UpgradeRefusal::NotWebSocket => ApiError::BadRequest(format!(
            "pods/{sub} is served over WebSocket (Upgrade: websocket, v5.channel.k8s.io / \
             v4.channel.k8s.io / portforward.k8s.io / SPDY/3.1+portforward.k8s.io), and \
             pods/portforward also over Upgrade: SPDY/3.1. kubectl >= 1.31 uses WebSocket by \
             default"
        )),
        UpgradeRefusal::BadHandshake => ApiError::BadRequest(format!(
            "pods/{sub}: malformed WebSocket handshake (Sec-WebSocket-Key and \
             Sec-WebSocket-Version: 13 are required)"
        )),
        UpgradeRefusal::SpdyStreamProtocol => ApiError::Forbidden(format!(
            "pods/{sub}: unable to upgrade: unable to negotiate protocol: a SPDY upgrade must \
             offer {} in X-Stream-Protocol-Version; exec and attach are served over WebSocket \
             only (kubectl >= 1.31 uses it by default)",
            stream_protocol::PORT_FORWARD
        )),
    }
}

async fn pump<C, U>(client: C, upstream: U)
where
    C: FrameDuplex,
    U: FrameDuplex,
{
    let (mut client_tx, mut client_rx) = client.split();
    let (mut up_tx, mut up_rx) = upstream.split();
    loop {
        tokio::select! {
            m = client_rx.next() => match forward(m, &mut up_tx).await {
                Step::Continue => {}
                Step::Closed => {
                    drain(&mut up_rx).await;
                    let _ = client_tx.close().await;
                    return;
                }
            },
            m = up_rx.next() => match forward(m, &mut client_tx).await {
                Step::Continue => {}
                Step::Closed => {
                    drain(&mut client_rx).await;
                    let _ = up_tx.close().await;
                    return;
                }
            },
        }
    }
}

enum Step {
    Continue,
    Closed,
}

async fn forward<T>(m: Option<Result<Message, tungstenite::Error>>, to: &mut T) -> Step
where
    T: Sink<Message, Error = tungstenite::Error> + Unpin,
{
    match m {
        Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => Step::Continue,
        Some(Ok(close @ Message::Close(_))) => {
            let _ = to.send(close).await;
            Step::Closed
        }
        Some(Ok(msg)) => {
            if to.send(msg).await.is_err() {
                Step::Closed
            } else {
                Step::Continue
            }
        }
        Some(Err(_)) | None => {
            let _ = to.close().await;
            Step::Closed
        }
    }
}

async fn drain<S>(rx: &mut S)
where
    S: Stream<Item = Result<Message, tungstenite::Error>> + Unpin,
{
    let _ = tokio::time::timeout(CLOSE_DRAIN, async {
        while let Some(Ok(m)) = rx.next().await {
            if m.is_close() {
                break;
            }
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn target(kind: PodStreamKind, container: Option<&str>, query: &str) -> PodStreamTarget {
        PodStreamTarget {
            kind,
            namespace: "ns".into(),
            pod: "p".into(),
            container: container.map(str::to_owned),
            node_name: None,
            query: query.into(),
            protocols: vec![],
        }
    }

    #[test]
    fn kind_maps_from_catalog_subresource_only_for_streams() {
        assert_eq!(
            PodStreamKind::of(Subresource::Exec),
            Some(PodStreamKind::Exec)
        );
        assert_eq!(
            PodStreamKind::of(Subresource::Attach),
            Some(PodStreamKind::Attach)
        );
        assert_eq!(
            PodStreamKind::of(Subresource::PortForward),
            Some(PodStreamKind::PortForward)
        );
        assert_eq!(PodStreamKind::of(Subresource::Log), None);
        for k in [
            PodStreamKind::Exec,
            PodStreamKind::Attach,
            PodStreamKind::PortForward,
        ] {
            assert!(PodStreamKind::is_streaming_subresource(k.subresource()));
        }
        assert!(!PodStreamKind::is_streaming_subresource("log"));
    }

    #[test]
    fn kubelet_paths_follow_the_kubelet_routes() {
        assert_eq!(
            target(PodStreamKind::Exec, Some("c"), "command=sh&stdin=true").kubelet_path(),
            "/exec/ns/p/c?command=sh&stdin=true"
        );
        assert_eq!(
            target(PodStreamKind::Attach, Some("c"), "").kubelet_path(),
            "/attach/ns/p/c"
        );
        assert_eq!(
            target(PodStreamKind::PortForward, Some("ignored"), "ports=80").kubelet_path(),
            "/portForward/ns/p?ports=80"
        );
    }

    #[test]
    fn node_authority_prefers_internal_ip_and_daemon_port() {
        let node = json!({"status": {
            "addresses": [
                {"type": "Hostname", "address": "rio"},
                {"type": "InternalIP", "address": "10.0.0.7"}
            ],
            "daemonEndpoints": {"kubeletEndpoint": {"Port": 10251}}
        }});
        assert_eq!(
            kubelet_authority_of_node(&node).as_deref(),
            Some("10.0.0.7:10251")
        );
        let v6 = json!({"status": {"addresses": [{"type": "InternalIP", "address": "fd00::1"}]}});
        assert_eq!(
            kubelet_authority_of_node(&v6).as_deref(),
            Some("[fd00::1]:10250")
        );
        assert_eq!(kubelet_authority_of_node(&json!({"status": {}})), None);
    }

    #[test]
    fn container_choice_matches_upstream_defaulting() {
        let one = json!({"metadata": {"name": "p"}, "spec": {"containers": [{"name": "a"}]}});
        assert_eq!(choose_container(&one, None).unwrap(), "a");
        assert!(choose_container(&one, Some("zz")).is_err());
        let two = json!({"metadata": {"name": "p", "annotations": {
            "kubectl.kubernetes.io/default-container": "b"}},
            "spec": {"containers": [{"name": "a"}, {"name": "b"}]}});
        assert_eq!(choose_container(&two, None).unwrap(), "b");
        assert_eq!(choose_container(&two, Some("a")).unwrap(), "a");
        let unannotated = json!({"metadata": {"name": "p"},
            "spec": {"containers": [{"name": "zz"}, {"name": "a"}]}});
        assert_eq!(choose_container(&unannotated, None).unwrap(), "zz");
        let empty = json!({"metadata": {"name": "p"}, "spec": {"containers": []}});
        assert!(matches!(
            choose_container(&empty, None),
            Err(ApiError::BadRequest(_))
        ));
    }

    #[test]
    fn upgrade_detection_needs_both_headers() {
        let mut h = HeaderMap::new();
        h.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        assert!(!is_websocket_upgrade(&h));
        h.insert(
            header::CONNECTION,
            HeaderValue::from_static("keep-alive, Upgrade"),
        );
        assert!(is_websocket_upgrade(&h));
        h.insert(header::UPGRADE, HeaderValue::from_static("SPDY/3.1"));
        assert!(!is_websocket_upgrade(&h));
    }

    #[test]
    fn offered_protocols_split_and_keep_order() {
        let mut h = HeaderMap::new();
        h.append(
            header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("v5.channel.k8s.io, v4.channel.k8s.io"),
        );
        h.append(
            header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static("channel.k8s.io"),
        );
        assert_eq!(
            offered_protocols(&h),
            ["v5.channel.k8s.io", "v4.channel.k8s.io", "channel.k8s.io"]
        );
    }
}
