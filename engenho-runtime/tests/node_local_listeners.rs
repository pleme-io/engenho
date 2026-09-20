//! rt-07 — a node-local listener binds the address the CONFIG JUDGED, and a
//! listener the operator left no address for is not spawned at all.
//!
//! ## What this is a regression for
//!
//! `runtime.kubelet_listen_addr` and `runtime.etcd_listen_addr` are the two
//! fields `RuntimeConfig::validate` parses into a `LoopbackAddr` — the type
//! whose whole job is to prove an address is on loopback before anything
//! binds it. The runtime read neither. It cloned the raw `String` out of
//! `BootConfig` and handed it to `TcpListener::bind`, and the catalog's
//! `Listener::enabled` answered a bare `true` for :10250 beside it.
//!
//! So the gate and the binder disagreed, in both directions:
//!
//! * an EMPTY `kubelet_listen_addr` — which the config reads as "this
//!   listener does not bind", and which `node_local_addr` returns as `None`
//!   — still spawned a kubelet-HTTP child, which called `bind("")`, failed,
//!   and rebound on a backoff for the life of the node. A supervised child
//!   that can never succeed, reported Halted forever, for a field whose
//!   documented meaning is "off".
//! * the proven `LoopbackAddr` the validator built was thrown away, so
//!   whatever the runtime actually bound was the unparsed text.
//!
//! ## What these two tests pin
//!
//! Behaviour at the runtime's edge, not the shape of the code:
//!
//! 1. with both node-local fields empty, NEITHER listener appears among the
//!    children the runtime spawned — and the node still boots, because
//!    "does not bind" is a configuration, not a failure;
//! 2. with a loopback address written, the kubelet-HTTP listener is spawned
//!    AND something answers a TCP connection at exactly that address, which
//!    is what "it bound the address the config named" means from outside.
//!
//! ## Tier
//!
//! Mixed, and worth naming. That a listener cannot be BUILT without an
//! address is a type: `listener_task` takes a `LoopbackAddr`, so there is
//! nothing to hand it for a field that is empty (and nothing off loopback to
//! hand it either). That the supervisor does not try is the same single
//! reading — `Listener::enabled` IS `Listener::addr(..).is_some()` — so the
//! spawn decision and the bound value cannot drift apart. What is only
//! CAUGHT here is that the walk keeps consulting that one reading at all.

use std::time::{Duration, Instant};

use engenho_config::{EngenhoConfig, KubeletBackendKind};
use engenho_runtime::{Child, Listener, Runtime};
use shikumi::TieredConfig as _;

/// How long the kubelet-HTTP listener may take to bind after boot returns.
/// It is spawned during `start`; this is CI slack, not an expected wait.
const BOUND_WITHIN: Duration = Duration::from_secs(20);

/// An ephemeral single-node config: no durable store, fake kubelet backend,
/// plaintext apiserver on an ephemeral port so this binary runs beside the
/// other test binaries. The two node-local addresses are left to the caller,
/// which is the whole subject here.
fn config(data_dir: &std::path::Path) -> EngenhoConfig {
    let mut cfg = EngenhoConfig::prescribed_default();
    cfg.runtime.listen_addr = "127.0.0.1:0".into();
    cfg.runtime.durable = false;
    cfg.runtime.node_name = "node-rt07".into();
    cfg.runtime.kubelet_backend = KubeletBackendKind::Fake;
    cfg.runtime.leadership_timeout_seconds = 5;
    cfg.runtime.tls.enabled = false;
    cfg.runtime.data_dir = data_dir.to_path_buf();
    cfg
}

/// A loopback address nothing is listening on: bound to learn a free port,
/// then released. What the runtime does with it is the test.
fn a_free_loopback_address() -> std::net::SocketAddr {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("a free loopback port");
    probe.local_addr().expect("the probe's own address")
}

/// **An empty node-local address spawns no listener — for either of them.**
///
/// The empty string is the documented way to say a node-local listener does
/// not bind, and `RuntimeConfig::node_local_addr` returns `None` for it. The
/// catalog used to disagree for :10250: it spawned the child unconditionally
/// and let it fail `bind("")` forever.
///
/// Both listeners are asserted, not just the kubelet: they share one
/// reading, and a fix that reached only the arm that was reported would pass
/// a one-listener test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_node_local_address_spawns_no_listener() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut cfg = config(tmp.path());
    cfg.runtime.kubelet_listen_addr = "".into();
    cfg.runtime.etcd_listen_addr = "".into();

    let rt = Runtime::start(cfg).await.expect("the node boots");

    for listener in [Listener::KubeletHttp, Listener::EtcdFacade] {
        assert!(
            rt.children().get(Child::Listener(listener)).is_none(),
            "{listener:?} has no address to bind and must not be spawned; \
             a spawned child would rebind an unbindable address forever"
        );
    }
    // The node is otherwise alive: an unbound node-local listener is a
    // configuration, not a boot failure.
    assert!(
        rt.children().get(Child::NodeLease).is_some(),
        "the rest of the catalog still runs with both node-local listeners off"
    );

    rt.shutdown().await.expect("the node stops cleanly");
}

/// **A written loopback address is the one the kubelet listener binds.**
///
/// Proven from outside the process: a TCP connection to exactly the address
/// the config named is accepted. That is the half the old code lost — the
/// validator parsed the field into a `LoopbackAddr` and the binder ignored
/// it — so it is asserted against the address, not against a field.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_written_loopback_address_is_the_one_the_kubelet_listener_binds() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let addr = a_free_loopback_address();
    let mut cfg = config(tmp.path());
    cfg.runtime.kubelet_listen_addr = addr.to_string().into();
    cfg.runtime.etcd_listen_addr = "".into();

    let rt = Runtime::start(cfg).await.expect("the node boots");

    assert!(
        rt.children()
            .get(Child::Listener(Listener::KubeletHttp))
            .is_some(),
        "a kubelet address was written, so the listener is spawned"
    );
    assert!(
        addr.ip().is_loopback(),
        "the address under test is the loopback one the config would accept"
    );

    let deadline = Instant::now() + BOUND_WITHIN;
    loop {
        if tokio::net::TcpStream::connect(addr).await.is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "nothing answers at {addr}, the address runtime.kubelet_listen_addr named"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    rt.shutdown().await.expect("the node stops cleanly");
}
