//! THE KUBELET HTTP API (:10250) — the node's own surface.
//!
//! ★ WHY ITS ABSENCE WAS LOAD-BEARING. Container logs work today only
//! because the kubelet happens to live in the SAME PROCESS as the
//! apiserver: `KubeletLogReader` calls straight into it. That is an
//! accident of the single-binary layout, not a design — the moment there
//! is a second node, `kubectl logs` against a pod on it has no path at
//! all. Every operator's first three commands are `get`, `describe` and
//! `logs`, and the third one silently only works on one node.
//!
//! Measured on cid 2026-08-29: an MCP log read returned zero lines for a
//! pod that was producing output, which is this gap seen from the outside.
//!
//! ★ THE URL SHAPE IS A CONTRACT, NOT A CHOICE. `kubectl logs` builds
//! `/containerLogs/{namespace}/{pod}/{container}` and passes `tailLines`,
//! `timestamps`, `follow`, `previous` and `sinceSeconds` as query
//! parameters. A server that answers a *tidier* path answers nothing that
//! exists: kubectl does not discover the route, it hardcodes it.
//!
//! ★ WHAT IS AND IS NOT SERVED, stated plainly rather than discovered.
//! `/containerLogs`, `/pods`, `/runningpods` and `/healthz` are served.
//! `/healthz` answers from NAMED CHECKS over what was OBSERVED, not from a
//! constant and not from one number: `ping`, `syncloop` and `pleg`. It is
//! 200 only when EVERY check passes, 500 otherwise, and `?verbose` renders
//! one `[+]<name> ok` / `[-]<name> failed` line per check so an operator
//! learns WHICH one said so. A live sync loop over a container runtime that
//! has stopped answering is a broken node, and folding only the kubelet's
//! own liveness reported it as healthy. See [`HealthChecks`],
//! [`KubeletApi::healthz`] and [`KubeletApi::pleg`].
//! `/exec` is served over the `v5.channel.k8s.io` WebSocket subprotocol
//! for NON-interactive commands — `kubectl exec <pod> -- <cmd>` — which is
//! the overwhelming majority of real exec traffic. `-i` and `-t` are
//! REFUSED with a reason rather than accepted and served with batch
//! semantics; see [`crate::exec_session`] for why a refusal beats a hang.
//! `/attach` and `/portForward` remain a typed 501: both are inherently
//! interactive and there is nothing honest to serve them with yet.

use std::fmt;
use std::sync::Arc;

use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, RawQuery, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use engenho_substrate::Liveness;
use serde::Deserialize;

use crate::backend::{ExecOutcome, LogOptions};
use crate::exec_channel::SUBPROTOCOL_V5;
use crate::exec_session::{ExecQuery, ExecRefusal, backend_failure_frame, plan, session_frames};

/// What the HTTP surface needs from the running kubelet.
///
/// A trait rather than the concrete `Kubelet` so the server is testable
/// against `FakeBackend` without a container runtime — the same seam the
/// rest of this crate already uses.
#[async_trait::async_trait]
pub trait KubeletApi: Send + Sync + 'static {
    /// Logs for one container of one pod.
    async fn container_logs(
        &self,
        namespace: &str,
        pod: &str,
        container: &str,
        opts: &LogOptions,
    ) -> Result<String, String>;

    /// Every pod this kubelet is managing, as a `v1.PodList`.
    async fn pods(&self) -> serde_json::Value;

    /// Only the pods with at least one running container.
    async fn running_pods(&self) -> serde_json::Value;

    /// Run `argv` inside one container of one pod.
    ///
    /// Mirrors [`crate::backend::ContainerRuntime::exec`]'s split
    /// deliberately: `Ok` with a non-zero `exit_code` is a command that RAN
    /// and failed, `Err` is a command that could not be run at all. The
    /// exec stream renders those as two different objects, and collapsing
    /// them here would make "no such container" indistinguishable from
    /// "your program returned 1".
    async fn exec(
        &self,
        namespace: &str,
        pod: &str,
        container: &str,
        argv: &[String],
    ) -> Result<ExecOutcome, String>;

    /// This kubelet's own liveness, as someone OBSERVED it.
    ///
    /// ★ THE ANSWER IS READ, NOT ASSERTED. `/healthz` used to be the
    /// constant `"ok"` with a test pinning that constant, so the endpoint
    /// reported health for a kubelet whose controller had been retired for
    /// twelve hours (ryn, 2026-09-18) and for a process whose retry loop had
    /// pegged a core and hung every API read (plo, 2026-09-06). Both were
    /// visible in data the process already held and invisible in what it
    /// said. Returning a [`Liveness`] is what forces the endpoint to read
    /// it; see [`engenho_substrate::freshness`] for the judge.
    ///
    /// The default is [`Liveness::Unknown`] because that is the TRUTHFUL
    /// answer for an implementor nobody observes — not a convenience and
    /// not a fallback. An implementor that holds a supervisor's rows
    /// overrides this and answers from them; one that holds none is already
    /// correct, and renders a 500 rather than a false ok.
    fn healthz(&self) -> Liveness {
        Liveness::Unknown
    }

    /// The container runtime's health, as a relister OBSERVED it — the
    /// `pleg` check of `/healthz`.
    ///
    /// ★ A LIVE SYNC LOOP OVER A DEAD RUNTIME IS STILL A BROKEN NODE. The
    /// loop can tick on schedule against a container socket that answers
    /// nothing: every tick finishes, the supervisor's heartbeat stays
    /// fresh, [`Self::healthz`] reads [`Liveness::Alive`] — and no
    /// container on the node can be started, stopped or seen. That is the
    /// gap upstream's PLEG closes (`relistThreshold`, "PLEG is not
    /// healthy"), and an endpoint that reads only the kubelet's own
    /// liveness leaves it open while looking like it was closed.
    ///
    /// The value is a [`Liveness`] rather than engenho-runtime's
    /// `RuntimeHealth` for two reasons, and only the first is layering:
    /// that type lives ABOVE this crate (engenho-runtime depends on
    /// engenho-kubelet, never the reverse), and both are the SAME
    /// judgement — `RuntimeHealth` is [`engenho_substrate::Freshness`] over
    /// when the last successful relist began, which is exactly what a
    /// `Liveness` carries. An implementor holding a relist ledger converts
    /// its three states; one holding none returns the default.
    ///
    /// The default is [`Liveness::Unknown`] because that is the TRUTHFUL
    /// answer for a runtime nobody relists — which is every implementor
    /// today (`pending-runtime-relist` in engenho-runtime's
    /// `runtime_health`). `/healthz` renders it as a 500, never as ok: a
    /// check nobody wired must not be the one that votes yes.
    fn pleg(&self) -> Liveness {
        Liveness::Unknown
    }
}

/// Query parameters `kubectl logs` sends.
///
/// Field names are upstream's camelCase wire spelling. Renaming them to
/// snake_case would silently ignore every parameter kubectl sends — the
/// server would answer, and answer wrongly, which is worse than a 400.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogQuery {
    pub tail_lines: Option<u32>,
    #[serde(default)]
    pub timestamps: bool,
    #[serde(default)]
    pub follow: bool,
    #[serde(default)]
    pub previous: bool,
    pub since_seconds: Option<u64>,
}

impl LogQuery {
    /// The backend options this query maps to.
    ///
    /// `follow`, `previous` and `sinceSeconds` are accepted and IGNORED
    /// rather than rejected, deliberately: `kubectl logs -f` should return
    /// the log it can rather than fail outright, and every one of these is
    /// additive — ignoring them yields a SUBSET of the right answer, never
    /// a wrong one. That asymmetry is what makes ignoring safe here and
    /// unsafe for a field selector.
    #[must_use]
    pub fn to_options(&self) -> LogOptions {
        LogOptions {
            tail: self.tail_lines,
            timestamps: self.timestamps,
        }
    }
}

/// Router state.
#[derive(Clone)]
pub struct KubeletServer {
    api: Arc<dyn KubeletApi>,
}

impl KubeletServer {
    #[must_use]
    pub fn new(api: Arc<dyn KubeletApi>) -> Self {
        Self { api }
    }

    /// The kubelet's HTTP routes.
    ///
    /// Paths are upstream's exactly, because kubectl hardcodes them.
    #[must_use]
    pub fn routes(self) -> Router {
        Router::new()
            .route(
                "/containerLogs/:namespace/:pod/:container",
                get(container_logs),
            )
            .route("/pods", get(pods))
            .route("/runningpods/", get(running_pods))
            .route("/healthz", get(healthz))
            // Stream-multiplexed endpoints. A typed 501 rather than a
            // missing route: a 404 would read as "wrong kubelet", sending
            // an operator to debug their URL instead of learning the
            // capability is absent.
            // Upstream's own segment shapes: exec/attach take
            // {namespace}/{pod}/{container}, portForward takes
            // {namespace}/{pod}.
            .route("/exec/:namespace/:pod/:container", get(exec))
            .route(
                "/attach/:namespace/:pod/:container",
                get(stream_unsupported),
            )
            .route("/portForward/:namespace/:pod", get(stream_unsupported))
            .with_state(self)
    }
}

async fn container_logs(
    State(s): State<KubeletServer>,
    Path((namespace, pod, container)): Path<(String, String, String)>,
    Query(q): Query<LogQuery>,
) -> impl IntoResponse {
    match s
        .api
        .container_logs(&namespace, &pod, &container, &q.to_options())
        .await
    {
        Ok(body) => (StatusCode::OK, body).into_response(),
        // The reason travels in the body: kubectl prints it verbatim, and
        // it is the only thing an operator sees.
        Err(e) => (StatusCode::BAD_REQUEST, e).into_response(),
    }
}

async fn pods(State(s): State<KubeletServer>) -> impl IntoResponse {
    axum::Json(s.api.pods().await)
}

async fn running_pods(State(s): State<KubeletServer>) -> impl IntoResponse {
    axum::Json(s.api.running_pods().await)
}

/// `kubectl exec` — upgrade to v5 channel framing and run the command.
async fn exec(
    State(s): State<KubeletServer>,
    Path((namespace, pod, container)): Path<(String, String, String)>,
    RawQuery(raw): RawQuery,
    headers: axum::http::HeaderMap,
    // ★ OPTIONAL ON PURPOSE. As a bare extractor, `WebSocketUpgrade`
    // rejects any non-upgrade request BEFORE this handler runs — which
    // makes every refusal below unreachable and answers a plain `curl` to
    // this path with a generic 400 that names nothing. Optional keeps the
    // typed reason as the thing a client actually receives.
    ws: Option<WebSocketUpgrade>,
) -> axum::response::Response {
    let offered = headers
        .get("sec-websocket-protocol")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let query = ExecQuery::parse(raw.as_deref().unwrap_or(""));

    // ★ REFUSE BEFORE UPGRADING. A refusal after the upgrade is a socket
    // that opens and immediately closes, which kubectl reports as a
    // connection error with no reason attached. Answering with a plain
    // HTTP status keeps the explanation attached to the request.
    let plan = match plan(&query, offered) {
        Ok(p) => p,
        Err(e) => {
            let code = match e {
                ExecRefusal::NoCommand => StatusCode::BAD_REQUEST,
                ExecRefusal::StdinUnsupported
                | ExecRefusal::TtyUnsupported
                | ExecRefusal::SubprotocolUnsupported => StatusCode::NOT_IMPLEMENTED,
            };
            return (code, e.to_string()).into_response();
        }
    };

    let Some(ws) = ws else {
        return (
            StatusCode::BAD_REQUEST,
            format!("exec requires a WebSocket upgrade offering {SUBPROTOCOL_V5}"),
        )
            .into_response();
    };

    // ★ THE PATH'S CONTAINER WINS over any `?container=`. On the kubelet's
    // own surface the path IS the contract — the apiserver resolves which
    // container and puts it there. The query field exists because the
    // apiserver-side subresource reuses this parser, where it is the only
    // place the name appears.
    let _ = &plan.container;
    ws.protocols([SUBPROTOCOL_V5])
        .on_upgrade(move |socket| async move {
            run_exec(socket, s, namespace, pod, container, plan).await;
        })
}

async fn run_exec(
    mut socket: WebSocket,
    s: KubeletServer,
    namespace: String,
    pod: String,
    container: String,
    plan: crate::exec_session::ExecPlan,
) {
    let frames = match s.api.exec(&namespace, &pod, &container, &plan.argv).await {
        Ok(outcome) => session_frames(&plan, &outcome),
        Err(reason) => vec![backend_failure_frame(&reason)],
    };
    for frame in frames {
        if socket.send(Message::Binary(frame)).await.is_err() {
            // The client hung up mid-stream. Nothing to report to and
            // nothing to clean up: the command already ran to completion.
            return;
        }
    }
    let _ = socket.close().await;
}

/// One named check in the kubelet's `/healthz` report.
///
/// A check is a NAMED OBSERVATION, never a bare verdict: the name is what
/// an operator reads in `[-]pleg failed`, and the [`Liveness`] is what
/// decided it. Both faces come off the one value, so a check that renders
/// `ok` while holding a stall is not a value anyone can build.
///
/// The name is a `&'static str`: it comes from [`HealthChecks::of`]'s
/// closed list in this module, never from a request or an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamedCheck {
    name: &'static str,
    observed: Liveness,
}

impl NamedCheck {
    /// The check's name — the `<name>` in `[+]<name> ok`.
    #[must_use]
    pub const fn name(self) -> &'static str {
        self.name
    }

    /// What was observed of the thing this check names.
    #[must_use]
    pub const fn observed(self) -> Liveness {
        self.observed
    }

    /// Whether it passed. Only [`Liveness::Alive`] does: unknown, stalled
    /// and dead all fail, because never-observed is not health.
    #[must_use]
    pub const fn passed(self) -> bool {
        self.observed.is_alive()
    }
}

impl fmt::Display for NamedCheck {
    /// Upstream's line shape, with ONE deliberate divergence: the failing
    /// line names the reason where `k8s.io/apiserver/pkg/server/healthz`
    /// prints `reason withheld`. Upstream withholds because `/healthz` is
    /// served pre-authz on the apiserver and a check's error can carry
    /// cluster detail; this body carries a [`Liveness`], which is a closed
    /// enum of four states with no request data in it, and naming it is the
    /// whole reason the endpoint stopped being a constant.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.passed() {
            write!(f, "[+]{} ok", self.name)
        } else {
            write!(f, "[-]{} failed: {}", self.name, self.observed)
        }
    }
}

/// Every check `/healthz` folds, in the order it renders them.
///
/// ★ THE LIST IS DERIVED, NOT ASSEMBLED. [`Self::of`] is the only
/// constructor and it takes one observation per check, so answering
/// `/healthz` with a SUBSET of the checks is not something a caller can
/// express — dropping `pleg` is an edit to this function, not a value. That
/// is the defect being closed: the endpoint read one number, so the thing
/// nobody folded in was free to be the broken one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthChecks([NamedCheck; Self::COUNT]);

impl HealthChecks {
    /// How many checks `/healthz` folds.
    ///
    /// A fixed-size array rather than a `Vec`: a fourth check changes
    /// [`Self::of`]'s signature, so every caller is MADE to supply an
    /// observation for it. A `Vec` would let a new check be forgotten at a
    /// call site and the endpoint would go on answering 200.
    pub const COUNT: usize = 3;

    /// The report for a kubelet whose sync loop was observed `syncloop` and
    /// whose container runtime was observed `pleg`.
    ///
    /// `ping` is [`Liveness::Alive`] by construction, and it is the only
    /// check here that may be: it asks "is this HTTP surface serving", and
    /// the handler having been reached IS that observation. Upstream ships
    /// the same check under the same name for the same reason.
    #[must_use]
    pub const fn of(syncloop: Liveness, pleg: Liveness) -> Self {
        Self([
            NamedCheck {
                name: "ping",
                observed: Liveness::Alive,
            },
            NamedCheck {
                name: "syncloop",
                observed: syncloop,
            },
            NamedCheck {
                name: "pleg",
                observed: pleg,
            },
        ])
    }

    /// The checks, in rendered order.
    #[must_use]
    pub const fn checks(&self) -> &[NamedCheck] {
        &self.0
    }

    /// Whether every check passed.
    #[must_use]
    pub fn passed(&self) -> bool {
        self.0.iter().all(|c| c.passed())
    }
}

/// Whether `/healthz` renders every check or only the verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verbosity {
    /// `ok` for a pass. Upstream's default, and what a container probe
    /// matches on.
    Terse,
    /// One line per check, then the verdict. Asked for with `?verbose`.
    Verbose,
}

impl Verbosity {
    /// What a raw query string asks for.
    ///
    /// `verbose` is a BARE FLAG: upstream tests for the key's presence and
    /// never reads its value, so `?verbose`, `?verbose=` and `?verbose=0`
    /// all mean verbose. Decoded with `form_urlencoded` rather than matched
    /// as a substring, so `?notverbose=1` is not mistaken for it — the same
    /// decoder the exec query already goes through.
    #[must_use]
    pub fn of(query: Option<&str>) -> Self {
        match query {
            Some(q) if form_urlencoded::parse(q.as_bytes()).any(|(k, _)| k == "verbose") => {
                Self::Verbose
            }
            _ => Self::Terse,
        }
    }
}

/// What `/healthz` answers for one [`HealthChecks`] report.
///
/// ★ ONE VALUE DECIDES BOTH FACES. The status code and the body are both
/// derived from the same report, so a 200 carrying a body that says
/// `[-]pleg failed` cannot be written: the handler never picks a status,
/// and there is no constructor that takes one.
#[derive(Debug, Clone, Copy)]
pub struct Healthz {
    checks: HealthChecks,
    verbosity: Verbosity,
}

impl Healthz {
    /// Render a report at `verbosity`.
    #[must_use]
    pub const fn of(checks: HealthChecks, verbosity: Verbosity) -> Self {
        Self { checks, verbosity }
    }

    /// 200 when every check passed, 500 when any did not.
    ///
    /// `Unknown` fails deliberately: never-observed is its own state, and
    /// folding it into ok would be the constant answer again, just computed.
    #[must_use]
    pub fn status(&self) -> StatusCode {
        if self.checks.passed() {
            StatusCode::OK
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

impl fmt::Display for Healthz {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Upstream's body for the ordinary pass, and what every probe
        // already matches on.
        if self.checks.passed() && matches!(self.verbosity, Verbosity::Terse) {
            return f.write_str("ok");
        }
        // A FAILURE IS ALWAYS VERBOSE, whatever the query said. A bare 500
        // tells an operator the node is unhealthy and withholds the one
        // fact they opened `/healthz` to get: which check said so.
        for check in self.checks.checks() {
            writeln!(f, "{check}")?;
        }
        if self.checks.passed() {
            f.write_str("healthz check passed\n")
        } else {
            f.write_str("healthz check failed\n")
        }
    }
}

impl IntoResponse for Healthz {
    fn into_response(self) -> axum::response::Response {
        (self.status(), self.to_string()).into_response()
    }
}

async fn healthz(State(s): State<KubeletServer>, RawQuery(q): RawQuery) -> impl IntoResponse {
    Healthz::of(
        HealthChecks::of(s.api.healthz(), s.api.pleg()),
        Verbosity::of(q.as_deref()),
    )
}

async fn stream_unsupported() -> impl IntoResponse {
    (
        StatusCode::NOT_IMPLEMENTED,
        "this kubelet does not serve exec/attach/portForward: they require SPDY or WebSocket \
         stream multiplexing, and a half-implemented stream protocol hangs a client rather than \
         failing it. Use the container runtime directly on the node.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use engenho_substrate::Instant;
    use tower::ServiceExt as _;

    /// The fake reports whatever liveness a test hands it, because
    /// `/healthz` now has four distinguishable answers per check and a
    /// fixture that can only produce one of them cannot tell them apart.
    /// The runtime is a SECOND observation, not a copy of the first: the
    /// case worth pinning is the one where they disagree.
    struct FakeApi {
        liveness: Liveness,
        pleg: Liveness,
    }

    #[async_trait::async_trait]
    impl KubeletApi for FakeApi {
        fn healthz(&self) -> Liveness {
            self.liveness
        }

        fn pleg(&self) -> Liveness {
            self.pleg
        }

        async fn container_logs(
            &self,
            namespace: &str,
            pod: &str,
            container: &str,
            opts: &LogOptions,
        ) -> Result<String, String> {
            if pod == "missing" {
                return Err("pod not found".to_string());
            }
            Ok(format!(
                "{namespace}/{pod}/{container} tail={:?} ts={}",
                opts.tail, opts.timestamps
            ))
        }
        async fn pods(&self) -> serde_json::Value {
            serde_json::json!({ "kind": "PodList", "items": [{ "metadata": { "name": "a" } }] })
        }
        async fn exec(
            &self,
            _ns: &str,
            _pod: &str,
            _container: &str,
            argv: &[String],
        ) -> Result<crate::backend::ExecOutcome, String> {
            if argv.first().map(String::as_str) == Some("missing") {
                return Err("no such container".into());
            }
            Ok(crate::backend::ExecOutcome {
                exit_code: 0,
                stdout: argv.join(" "),
                stderr: String::new(),
            })
        }

        async fn running_pods(&self) -> serde_json::Value {
            serde_json::json!({ "kind": "PodList", "items": [] })
        }
    }

    fn app_observing(liveness: Liveness, pleg: Liveness) -> Router {
        KubeletServer::new(Arc::new(FakeApi { liveness, pleg })).routes()
    }

    fn app_reporting(liveness: Liveness) -> Router {
        app_observing(liveness, Liveness::Alive)
    }

    fn app() -> Router {
        app_reporting(Liveness::Alive)
    }

    /// `GET uri` against a kubelet observed in `liveness` whose container
    /// runtime was observed in `pleg`.
    async fn healthz_observing(
        liveness: Liveness,
        pleg: Liveness,
        uri: &str,
    ) -> (StatusCode, String) {
        let res = app_observing(liveness, pleg)
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .expect("routes");
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    /// `/healthz` against a kubelet observed in `liveness`, over a runtime
    /// that IS answering — so the answer is about the kubelet alone.
    async fn healthz_of(liveness: Liveness) -> (StatusCode, String) {
        healthz_observing(liveness, Liveness::Alive, "/healthz").await
    }

    /// A GET carrying the v5 subprotocol offer but NO upgrade — enough to
    /// reach every refusal, which is the point of them being reachable.
    async fn get_v5(uri: &str) -> (StatusCode, String) {
        let res = app()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header(
                        "sec-websocket-protocol",
                        crate::exec_channel::SUBPROTOCOL_V5,
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("routes");
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    async fn get_body(uri: &str) -> (StatusCode, String) {
        let res = app()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .expect("routes");
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    #[tokio::test]
    async fn the_log_path_is_the_one_kubectl_hardcodes() {
        // kubectl does not DISCOVER this route, it builds it. A tidier
        // path would answer nothing that exists.
        let (status, body) = get_body("/containerLogs/default/nginx/app").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.starts_with("default/nginx/app"), "got: {body}");
    }

    #[tokio::test]
    async fn query_parameters_use_upstreams_camel_case_spelling() {
        // Renaming these to snake_case would silently ignore everything
        // kubectl sends — the server would answer, and answer WRONGLY.
        let (_, body) =
            get_body("/containerLogs/default/nginx/app?tailLines=5&timestamps=true").await;
        assert!(body.contains("tail=Some(5)"), "got: {body}");
        assert!(body.contains("ts=true"), "got: {body}");
    }

    #[tokio::test]
    async fn unsupported_log_options_are_ignored_not_rejected() {
        // follow/previous/sinceSeconds are ADDITIVE: ignoring them yields a
        // SUBSET of the right answer, never a wrong one. `kubectl logs -f`
        // should return what it can rather than fail outright.
        let (status, _) =
            get_body("/containerLogs/default/nginx/app?follow=true&previous=true&sinceSeconds=60")
                .await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn a_failure_reason_reaches_the_operator_verbatim() {
        // kubectl prints the body, and it is the only thing they see.
        let (status, body) = get_body("/containerLogs/default/missing/app").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, "pod not found");
    }

    #[tokio::test]
    async fn pods_and_runningpods_are_distinct_endpoints() {
        let (s1, b1) = get_body("/pods").await;
        assert_eq!(s1, StatusCode::OK);
        assert!(b1.contains("PodList"));
        assert!(b1.contains("\"name\":\"a\""), "got: {b1}");

        // Upstream's path has a TRAILING SLASH. Without it kubectl's
        // request 404s against a server that clearly implements it.
        let (s2, b2) = get_body("/runningpods/").await;
        assert_eq!(s2, StatusCode::OK);
        assert!(b2.contains("PodList"));
    }

    #[tokio::test]
    async fn healthz_is_ok_only_for_a_kubelet_observed_alive() {
        let (status, body) = healthz_of(Liveness::Alive).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "ok");
    }

    #[tokio::test]
    async fn healthz_refuses_every_state_that_is_not_alive_and_names_it() {
        // The defect this pins: a constant "ok" reported health for a
        // kubelet that had not ticked in twelve hours, and a test pinned
        // the constant. Unknown is NOT folded into ok — never-observed is
        // its own answer, and an operator reading the body learns WHICH of
        // the three it got.
        for (liveness, state) in [
            (Liveness::Unknown, "unknown"),
            (
                Liveness::Stalled {
                    since: Instant::from_ms(1_000),
                },
                "stalled",
            ),
            (Liveness::Dead, "dead"),
        ] {
            let (status, body) = healthz_of(liveness).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{state}");
            assert!(body.contains(state), "{state}: got {body}");
        }
    }

    #[tokio::test]
    async fn healthz_fails_on_a_runtime_nobody_has_seen_under_a_live_sync_loop() {
        // THE DEFECT THIS PINS: `/healthz` folded the kubelet's own
        // liveness and nothing else, so a kubelet whose ticks all finish
        // against a container socket that has stopped answering reported
        // `ok` — the node read healthy while no container on it could be
        // started, stopped or seen. Upstream's PLEG check is what closes
        // that, and an endpoint reading one number cannot have it.
        //
        // Behaviour, not shape: a SECOND failing observation must be able
        // to turn the answer red on its own.
        let (status, body) =
            healthz_observing(Liveness::Alive, Liveness::Unknown, "/healthz?verbose").await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "got:\n{body}");
        assert!(body.contains("[-]pleg"), "got:\n{body}");
        assert!(body.contains("healthz check failed"), "got:\n{body}");
        // And the operator learns WHICH check said so: the sync loop is
        // separately reported as fine, so they go look at the runtime.
        assert!(body.contains("[+]syncloop ok"), "got:\n{body}");
    }

    #[tokio::test]
    async fn a_failing_check_is_named_even_without_asking_for_verbose() {
        // A bare 500 answers "unhealthy" and withholds the one fact the
        // operator opened `/healthz` to get. Upstream renders every line on
        // a failure whatever the query said; so does this.
        let (status, body) = healthz_observing(Liveness::Alive, Liveness::Dead, "/healthz").await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("[-]pleg failed: dead"), "got:\n{body}");
    }

    #[tokio::test]
    async fn verbose_names_every_check_even_when_all_of_them_pass() {
        // The pass case is where a missing check hides: a report that folds
        // two of three still says `ok`. Pinning the whole rendered list is
        // what makes dropping one visible.
        let (status, body) =
            healthz_observing(Liveness::Alive, Liveness::Alive, "/healthz?verbose").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            "[+]ping ok\n[+]syncloop ok\n[+]pleg ok\nhealthz check passed\n"
        );
    }

    #[tokio::test]
    async fn verbose_is_a_bare_flag_and_a_lookalike_key_is_not_one() {
        // Upstream tests for the KEY's presence and never reads its value.
        // Decoding rather than substring-matching is what keeps
        // `?notverbose=1` from turning every probe's body into a report.
        let (_, terse) =
            healthz_observing(Liveness::Alive, Liveness::Alive, "/healthz?notverbose=1").await;
        assert_eq!(terse, "ok");
        for uri in [
            "/healthz?verbose",
            "/healthz?verbose=",
            "/healthz?verbose=0",
        ] {
            let (_, body) = healthz_observing(Liveness::Alive, Liveness::Alive, uri).await;
            assert!(body.contains("[+]ping ok"), "{uri}: got:\n{body}");
        }
    }

    #[tokio::test]
    async fn exec_refuses_interactive_before_upgrading() {
        // The load-bearing shape: a plain HTTP status carrying the reason,
        // NOT an upgrade that opens and immediately closes.
        let (status, body) = get_v5("/exec/default/p/c?command=sh&stdin=true&tty=true").await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert!(body.contains("stdin"), "{body}");
    }

    #[tokio::test]
    async fn exec_without_a_command_is_a_400_not_a_501() {
        // A missing parameter is the client's error; a missing capability
        // is ours. Reporting both the same way sends an operator to file a
        // bug about their own typo.
        let (status, _) = get_v5("/exec/default/p/c?command=").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn a_plain_get_to_exec_says_it_needs_an_upgrade() {
        // Without `Option<WebSocketUpgrade>` this is axum's own generic
        // rejection, naming nothing, and every refusal above is
        // unreachable. This test is what pins that choice.
        let (status, body) = get_v5("/exec/default/p/c?command=ls").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("WebSocket upgrade"), "got: {body}");
    }

    #[tokio::test]
    async fn a_client_without_v5_is_refused_by_capability_not_by_axum() {
        let (status, body) = get_body("/exec/default/p/c?command=ls").await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert!(body.contains("v5.channel.k8s.io"), "got: {body}");
    }

    #[tokio::test]
    async fn attach_and_port_forward_are_still_501_with_a_reason() {
        // A 404 reads as "wrong kubelet" and sends an operator to debug
        // their URL instead of learning the capability is absent.
        for p in ["/attach/default/nginx/app", "/portForward/default/nginx"] {
            let (s, body) = get_body(p).await;
            assert_eq!(s, StatusCode::NOT_IMPLEMENTED, "{p}");
            assert!(body.contains("multiplexing"), "{p}: {body}");
        }
    }
}
