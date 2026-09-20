//! `ApiServer` — the public lifecycle wrapper. Boots an Axum server on a
//! TCP listener, serves the K8s API surface, terminates gracefully.
//!
//! Two serve paths, selected by whether [`TlsMaterial`] is supplied:
//!
//!   * **TLS (the production default).** `axum_server::bind_rustls` over
//!     a rustls `ServerConfig` built from the issued server-cert chain +
//!     key. Real kubectl negotiates HTTPS against a `server: https://…`
//!     cluster and validates the presented cert against its SANs, so this
//!     is the load-bearing half of local-kubectl compatibility.
//!   * **Plaintext (tests + explicit dev opt-out).** The original
//!     `axum::serve` path, kept for `tls.enabled = false`.
//!
//! Both paths shut down the same way, in three ordered moves:
//!
//!   1. **Flip the stop signal.** A long-poll WATCH body has no reason of
//!      its own to end, so asking connections to drain around one waits
//!      forever. [`StopSignal`] reaches every streaming body through
//!      [`RouterState`], and each ends CLEANLY on it — the same close
//!      `?timeoutSeconds=N` produces, which client-go and kube-rs answer by
//!      re-LISTing and re-WATCHing. A real kube-apiserver severs watches on
//!      shutdown for exactly this reason.
//!   2. **Ask the serve path to drain**, bounded by [`SHUTDOWN_GRACE`].
//!   3. **Join the serve task**, bounded by [`SHUTDOWN_JOIN_BOUND`] — which
//!      is deliberately LONGER than the grace, so the join never races the
//!      drain it is waiting on. If the join times out anyway the task is
//!      aborted AND AWAITED: `abort()` only *schedules* cancellation, so
//!      returning on it left the listener bound (the next bind got
//!      `EADDRINUSE`) and left the whole `RouterState` — every handler, and
//!      through them every `Arc` the store is shared by — alive.
//!
//! What that buys: when `shutdown()` returns, the serve task is joined, so
//! nothing it owned is still running, and a serve `io::Error` that used to
//! be discarded is returned as [`ServerError::Serve`].

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum_server::Handle;
use tokio::task::JoinHandle;

use crate::handler::ResourceHandler;
use crate::pki::{PkiError, TlsMaterial};
use crate::router::{RouterState, build};

mod tls_acceptor;

/// How long graceful shutdown waits for in-flight requests to drain
/// before severing open long-poll watches.
pub const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(2);

/// The outer bound on joining the serve task, and the whole cost of
/// [`ApiServer::shutdown`].
///
/// STRICTLY LONGER than [`SHUTDOWN_GRACE`], and that is the point: the join
/// is waiting for a drain that is itself allowed a full grace, so an equal
/// bound races it and loses more often than not — which is how the old code
/// reached its abort path on a server that was about to finish cleanly.
pub const SHUTDOWN_JOIN_BOUND: std::time::Duration =
    SHUTDOWN_GRACE.saturating_add(std::time::Duration::from_secs(1));

/// The server-wide stop signal a streaming response ends on.
///
/// A body that streams until its client goes away — a long-poll WATCH — has
/// no reason of its own to finish, so a shutdown that only asks connections
/// to drain waits on it forever, and the whole [`RouterState`] behind it
/// stays alive with it. Every such body races its next item against this
/// signal and ends CLEANLY when it fires: the same close `?timeoutSeconds=N`
/// produces, which client-go and kube-rs both answer by re-LISTing and
/// re-WATCHing from their last resourceVersion.
#[derive(Clone, Debug)]
pub enum StopSignal {
    /// Nothing in this process can stop these streams: a [`RouterState`]
    /// built outside [`ApiServer`] — every direct [`build`] caller, every
    /// unit test. Named, rather than modelled as a channel whose sender was
    /// dropped: "there is no server to stop" and "the server stopped" are
    /// different observations and must not render as the same one.
    Never,
    /// The receiving end of one [`ApiServer`]'s stop channel.
    Watching(tokio::sync::watch::Receiver<bool>),
}

impl StopSignal {
    /// Resolves once the server has been told to stop — never, for
    /// [`Self::Never`], so a `select!` arm over it simply keeps whichever
    /// other arm the stream was already waiting on.
    pub async fn stopped(&mut self) {
        let Self::Watching(rx) = self else {
            std::future::pending::<()>().await;
            return;
        };
        loop {
            if *rx.borrow_and_update() {
                return;
            }
            // The sender is the `ApiServer` itself. Gone without ever
            // sending means the server was DROPPED rather than shut down —
            // still a server that is no longer there, so the stream ends
            // rather than outliving it.
            if rx.changed().await.is_err() {
                return;
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("bind failed: {0}")]
    Bind(#[source] std::io::Error),
    #[error("serve failed: {0}")]
    Serve(#[source] std::io::Error),
    #[error("tls setup failed: {0}")]
    Tls(#[source] std::io::Error),
    #[error("pki error: {0}")]
    Pki(#[from] PkiError),
}

engenho_substrate::impl_error_kind! {
    ServerError {
        (Bind(_)) => "bind",
        (Serve(_)) => "serve",
        (Tls(_)) => "tls",
        (Pki(_)) => "pki",
    }
}

/// How the server severs its background task on shutdown — one variant
/// per serve path so the two stay symmetric (signal-then-grace) without
/// duplicating the lifecycle logic.
enum ShutdownGate {
    /// Plaintext path: the `axum::serve` graceful-shutdown oneshot.
    Plain(tokio::sync::oneshot::Sender<()>),
    /// TLS path: `axum_server::Handle::graceful_shutdown`.
    Tls(Handle),
}

pub struct ApiServer {
    addr: SocketAddr,
    task: JoinHandle<Result<(), std::io::Error>>,
    gate: ShutdownGate,
    /// The sending half of the [`StopSignal`] every streaming body in this
    /// server's [`RouterState`] is waiting on. Held here, never cloned, so
    /// the only thing that can end those streams is this server's own
    /// [`Self::shutdown`] — or this server being dropped.
    stop: tokio::sync::watch::Sender<bool>,
}

impl ApiServer {
    /// Spawn the server on `addr` with the given handlers. When `tls` is
    /// `Some`, serve over HTTPS using the supplied cert chain + key;
    /// otherwise serve plaintext. Returns after the listener is bound;
    /// the server runs in a background tokio task.
    ///
    /// This is the STANDALONE path — a server that is the only gate owner in
    /// its process — so the ledger it records into is a fresh one, named
    /// HERE rather than defaulted inside [`RouterState`]. A caller that has
    /// a daemon-wide ledger (the runtime does) shares it by building its own
    /// `RouterState` around that ledger and calling [`Self::start_with_state`];
    /// this entry point never shares, and says so instead of appearing to.
    ///
    /// # Errors
    ///
    /// [`ServerError::Bind`] if the listener can't bind; [`ServerError::Tls`]
    /// if the rustls config can't be built from the supplied PEM.
    pub async fn start(
        addr: SocketAddr,
        handlers: Vec<Arc<dyn ResourceHandler>>,
        tls: Option<TlsMaterial>,
    ) -> Result<Self, ServerError> {
        let state = RouterState::new(
            handlers,
            Arc::new(engenho_substrate::WouldRejectLedger::new(
                crate::metrics::log_would_reject,
            )),
        );
        Self::start_with_state(addr, state, tls).await
    }

    /// Spawn the server over a pre-built [`RouterState`]. Identical to
    /// [`Self::start`] except the caller owns the `RouterState` + can RETAIN
    /// a clone of it — the load-bearing seam for CRD serving: the runtime
    /// builds ONE RouterState, hands a clone here AND a clone to the
    /// `CrdController`'s [`crate::handler::RouterHandlerSink`], so a
    /// controller-driven `register()` mutates the SAME live `ArcSwap` table
    /// this server dispatches on (the swap is visible to in-flight requests).
    ///
    /// # Errors
    ///
    /// [`ServerError::Bind`] if the listener can't bind; [`ServerError::Tls`]
    /// if the rustls config can't be built from the supplied PEM.
    pub async fn start_with_state(
        addr: SocketAddr,
        state: RouterState,
        tls: Option<TlsMaterial>,
    ) -> Result<Self, ServerError> {
        // Installed BEFORE `build`, so every per-request clone of the state
        // this router dispatches on carries the receiver. A state the caller
        // retains a clone of keeps its own `StopSignal::Never`; that clone
        // registers handlers, it does not serve requests.
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        let router: Router = build(state.with_stop_signal(StopSignal::Watching(stop_rx)));

        match tls {
            Some(material) => Self::start_tls(addr, router, material, stop).await,
            None => Self::start_plain(addr, router, stop).await,
        }
    }

    /// Plaintext serve path (tls.enabled = false). The original
    /// `axum::serve` lifecycle.
    async fn start_plain(
        addr: SocketAddr,
        router: Router,
        stop: tokio::sync::watch::Sender<bool>,
    ) -> Result<Self, ServerError> {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(ServerError::Bind)?;
        let bound_addr = listener.local_addr().map_err(ServerError::Bind)?;

        let (tx, rx) = tokio::sync::oneshot::channel();
        // Detached from this function, not from the process: the handle goes
        // straight into `Server::task`, and `shutdown()` joins it.
        #[expect(
            clippy::disallowed_methods,
            reason = "server-lifetime task: the plaintext serve pump, owned by Server::task and joined by Server::shutdown"
        )]
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = rx.await;
                })
                .await
        });

        Ok(Self {
            addr: bound_addr,
            task,
            gate: ShutdownGate::Plain(tx),
            stop,
        })
    }

    /// TLS serve path (the production default). Builds the rustls
    /// `ServerConfig` OURSELVES (so the OPTIONAL client-cert verifier can be
    /// injected — `RustlsConfig::from_pem` builds a no-client-auth config and
    /// can't), then serves through a custom acceptor that threads the verified
    /// peer cert into request extensions.
    ///
    /// When `material.client_verifier` is `Some`, the server REQUESTS a client
    /// cert (verified against the cluster CA) but `allow_unauthenticated` keeps
    /// the handshake completing for a no-cert client — so existing
    /// token/anonymous kubectl keeps connecting. The custom acceptor reads
    /// `peer_certificates()` post-handshake, parses the leaf into a
    /// [`crate::pki::VerifiedClientCert`], and injects it as a request
    /// extension; the authn middleware's X509 stage reads it. When `None`, the
    /// server runs with no client auth (the pre-authn behavior).
    async fn start_tls(
        addr: SocketAddr,
        router: Router,
        material: TlsMaterial,
        stop: tokio::sync::watch::Sender<bool>,
    ) -> Result<Self, ServerError> {
        // A single rustls crypto provider must be installed before any
        // `ServerConfig::builder()` runs. Both `ring` (via reqwest's
        // rustls-tls) and `aws-lc-rs` can be linked in the closure, so
        // pick `ring` explicitly + install it idempotently — without
        // this, `ServerConfig::builder()` panics with "no process-level
        // CryptoProvider" / "multiple providers". Ignoring the Err means
        // a provider is already installed (another component won the
        // race), which is fine.
        let _ = rustls::crypto::ring::default_provider().install_default();

        // Bind a std listener first so we can resolve the `:0` ephemeral
        // port BEFORE handing the socket to axum-server (which otherwise
        // hides the bound port behind its own accept loop).
        let std_listener = std::net::TcpListener::bind(addr).map_err(ServerError::Bind)?;
        std_listener
            .set_nonblocking(true)
            .map_err(ServerError::Bind)?;
        let bound_addr = std_listener.local_addr().map_err(ServerError::Bind)?;

        // Build the ServerConfig ourselves so we can inject the OPTIONAL client
        // verifier. The leaf chain + key are identical to the `from_pem` path
        // (same DER, same single-cert call) — the only change is the client
        // auth posture.
        let server_config = build_server_config(&material)?;
        let rustls_config =
            axum_server::tls_rustls::RustlsConfig::from_config(Arc::new(server_config));

        // Wrap the standard RustlsAcceptor so the verified peer cert is read
        // post-handshake + injected into each request's extensions.
        let acceptor = tls_acceptor::PeerCertAcceptor::new(rustls_config.clone());

        let handle = Handle::new();
        let serve_handle = handle.clone();
        // Same ownership as the plaintext pump: `Server::task` holds this
        // handle and `shutdown()` joins it after signalling `Handle`.
        #[expect(
            clippy::disallowed_methods,
            reason = "server-lifetime task: the TLS serve pump, owned by Server::task and joined by Server::shutdown"
        )]
        let task = tokio::spawn(async move {
            axum_server::from_tcp(std_listener)
                .acceptor(acceptor)
                .handle(serve_handle)
                .serve(router.into_make_service())
                .await
        });

        Ok(Self {
            addr: bound_addr,
            task,
            gate: ShutdownGate::Tls(handle),
            stop,
        })
    }

    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Initiate graceful shutdown and JOIN the server task.
    ///
    /// The three moves this module's header names, in order:
    ///
    ///   1. Flip the [`StopSignal`], so every streaming body in the router
    ///      ends cleanly. A long-poll WATCH has no other reason to end, and
    ///      until this existed the drain below had nothing to drain to.
    ///   2. Signal the serve path's own graceful shutdown, bounded by
    ///      [`SHUTDOWN_GRACE`].
    ///   3. Join the serve task within [`SHUTDOWN_JOIN_BOUND`] — longer than
    ///      the grace on purpose, so step 3 does not race step 2. If it
    ///      times out regardless, the task is aborted AND AWAITED, because
    ///      `abort()` alone only schedules cancellation: returning on it
    ///      left the listener bound (`EADDRINUSE` on the next bind) and the
    ///      router, its handlers and their store clones alive.
    ///
    /// When this returns, the serve task is joined. Nothing it owned is
    /// still running.
    ///
    /// # Errors
    ///
    /// [`ServerError::Serve`] when the serve task finished with an
    /// `io::Error` (it used to be dropped on the floor), or ended without
    /// producing one at all — a panic, or an abort from outside.
    pub async fn shutdown(self) -> Result<(), ServerError> {
        // 1. Every streaming body ends. Before the drain, not after: the
        //    drain is what waits for them.
        let _ = self.stop.send(true);

        // 2. Stop accepting, and let in-flight requests finish.
        match self.gate {
            ShutdownGate::Plain(tx) => {
                let _ = tx.send(());
            }
            ShutdownGate::Tls(handle) => {
                // axum-server drains for the grace, then drops the rest.
                handle.graceful_shutdown(Some(SHUTDOWN_GRACE));
            }
        }

        // 3. Join.
        let mut task = self.task;
        match tokio::time::timeout(SHUTDOWN_JOIN_BOUND, &mut task).await {
            Ok(Ok(served)) => served.map_err(ServerError::Serve),
            // The task ended without returning its `io::Result`: it panicked,
            // or something outside aborted it. Both are real failures of the
            // serve path and are said as such.
            Ok(Err(joined)) => Err(ServerError::Serve(std::io::Error::other(joined))),
            Err(_) => {
                // The grace expired with the connection still open. Sever it
                // — and AWAIT the cancellation, so the listener and the
                // router are actually gone by the time this returns.
                task.abort();
                let _ = task.await;
                Ok(())
            }
        }
    }
}

/// Build the rustls [`rustls::ServerConfig`] from the issued cert chain + key,
/// installing the OPTIONAL client-cert verifier when present.
///
/// This is the minimal hand-built equivalent of `RustlsConfig::from_pem` — it
/// parses the SAME leaf chain + key DER, calls the SAME `with_single_cert`, and
/// sets the SAME ALPN protocols — diverging only in the client-auth posture:
///   * `Some(verifier)` → `with_client_cert_verifier` (OPTIONAL mTLS: requests
///     a cert, verifies it against the cluster CA, but `allow_unauthenticated`
///     keeps a no-cert client connecting).
///   * `None`           → `with_no_client_auth` (the pre-authn behavior).
fn build_server_config(material: &TlsMaterial) -> Result<rustls::ServerConfig, ServerError> {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    let cert_chain: Vec<CertificateDer<'static>> = {
        let mut pem = material.cert_chain_pem.as_bytes();
        rustls_pemfile::certs(&mut pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| {
                ServerError::Tls(std::io::Error::other(format!("parse cert chain PEM: {e}")))
            })?
    };
    if cert_chain.is_empty() {
        return Err(ServerError::Tls(std::io::Error::other(
            "no certificate found in cert_chain_pem",
        )));
    }

    let key: PrivateKeyDer<'static> = {
        let mut pem = material.key_pem.as_bytes();
        rustls_pemfile::private_key(&mut pem)
            .map_err(|e| {
                ServerError::Tls(std::io::Error::other(format!("parse server key PEM: {e}")))
            })?
            .ok_or_else(|| {
                ServerError::Tls(std::io::Error::other("no private key found in key_pem"))
            })?
    };

    let builder = rustls::ServerConfig::builder();
    let mut config = match &material.client_verifier {
        // OPTIONAL mTLS — requests a client cert, verifies against the CA,
        // allow_unauthenticated keeps no-cert clients connecting.
        Some(verifier) => builder.with_client_cert_verifier(verifier.clone()),
        // No client auth (the pre-authn floor).
        None => builder.with_no_client_auth(),
    }
    .with_single_cert(cert_chain, key)
    .map_err(|e| ServerError::Tls(std::io::Error::other(format!("with_single_cert: {e}"))))?;

    // Same ALPN as `RustlsConfig::from_pem` so HTTP/2 + HTTP/1.1 both work.
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(config)
}
#[cfg(test)]
mod tests {
    use super::StopSignal;

    /// A tick long enough to let a flipped signal be observed, short
    /// enough that a signal that never fires is not merely slow here.
    const TICK: std::time::Duration = std::time::Duration::from_millis(200);

    #[tokio::test]
    async fn a_never_signal_does_not_end_a_stream() {
        let mut never = StopSignal::Never;
        assert!(
            tokio::time::timeout(TICK, never.stopped()).await.is_err(),
            "`Never` is a router with no server to stop it; it must not resolve"
        );
    }

    #[tokio::test]
    async fn a_flipped_signal_ends_a_stream() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let mut signal = StopSignal::Watching(rx);
        let _ = tx.send(true);
        assert!(
            tokio::time::timeout(TICK, signal.stopped()).await.is_ok(),
            "a stop already sent is observed, not missed"
        );
    }

    #[tokio::test]
    async fn a_dropped_sender_ends_a_stream_too() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let mut signal = StopSignal::Watching(rx);
        drop(tx);
        assert!(
            tokio::time::timeout(TICK, signal.stopped()).await.is_ok(),
            "an `ApiServer` dropped rather than shut down is still a server \
             that is gone: the stream must not outlive it"
        );
    }
}
