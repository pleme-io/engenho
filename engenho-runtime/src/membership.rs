use std::path::{Path, PathBuf};
use std::sync::Arc;

use engenho_apiserver::{
    Authority, ClusterCa, PkiError, PkiFile, load_or_generate_ca, load_shared_ca,
};
use engenho_control_types::pin::KeyMaterial;
use engenho_store::{RaftNodeId, StoreMesh};

use crate::boot_config::{BootConfig, Membership, SystemKey};
use crate::error::RuntimeError;
use crate::vouch::{Holder, OpenClaims, Vouched};

pub(crate) const SINGLETON: RaftNodeId = 1;

pub(crate) struct NodeIdentity {
    key: KeyMaterial,
    id: RaftNodeId,
}

impl NodeIdentity {
    pub(crate) fn load_or_mint(path: &Path) -> Result<Self, RuntimeError> {
        let refused = |reason: String| RuntimeError::Identity {
            path: path.to_path_buf(),
            reason,
        };
        let key = match std::fs::read_to_string(path) {
            Ok(pem) => KeyMaterial::from_pem(&pem).map_err(|e| refused(e.to_string()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let key = KeyMaterial::generate().map_err(|e| refused(e.to_string()))?;
                if let Some(dir) = path.parent() {
                    crate::runtime::create_pki_dir(dir)?;
                }
                crate::runtime::write_at_mode(path, &key.to_pem(), 0o600)?;
                key
            }
            Err(e) => return Err(refused(e.to_string())),
        };
        Ok(Self {
            id: key.spki().mesh_node_id(),
            key,
        })
    }

    pub(crate) const fn id(&self) -> RaftNodeId {
        self.id
    }

    pub(crate) fn into_key(self) -> KeyMaterial {
        self.key
    }
}

pub(crate) fn identity(boot: &BootConfig) -> Result<Option<NodeIdentity>, RuntimeError> {
    boot.membership
        .shared()
        .map(|shared| {
            crate::belongs::may_take_part(boot, shared)?;
            NodeIdentity::load_or_mint(&shared.identity_key)
        })
        .transpose()
}

/// The system's CA, where this node holds its key.
fn held_ca(boot: &BootConfig) -> Result<Option<ClusterCa>, PkiError> {
    match &boot.membership {
        Membership::Own => load_or_generate_ca(&boot.data_dir).map(Some),
        Membership::Shared(shared) => match &shared.key {
            SystemKey::Held { ca_cert, ca_key } => {
                load_shared_ca(ca_cert, ca_key, &boot.data_dir).map(Some)
            }
            SystemKey::Elsewhere { .. } => Ok(None),
        },
    }
}

/// The certificate every member serves under.
pub(crate) fn ca_cert_pem(boot: &BootConfig) -> Result<String, PkiError> {
    if let Some(ca) = held_ca(boot)? {
        return Ok(ca.cert_pem().to_string());
    }
    let path = PkiFile::CaCert.path(&boot.data_dir);
    std::fs::read_to_string(&path).map_err(|source| PkiError::Io { path, source })
}

/// Who signs this node's certificates.
pub(crate) fn authority(
    boot: &BootConfig,
    store: &Arc<StoreMesh>,
) -> Result<Arc<dyn Authority>, PkiError> {
    Ok(match held_ca(boot)? {
        Some(ca) if boot.membership.shared().is_some() => Arc::new(ca.held_by(store.node_id())),
        Some(ca) => Arc::new(ca),
        None => Arc::new(Vouched::load(&boot.data_dir, store)?),
    })
}

/// Take over what every member shares, then serve it to the ones that follow.
pub(crate) async fn settle(
    boot: &BootConfig,
    store: &Arc<StoreMesh>,
    router: &engenho_store::QuicRouter,
    joined: bool,
    gossip: &Arc<crate::gossip::Gossip>,
) -> Result<(), RuntimeError> {
    let pki = |e: PkiError| RuntimeError::Server(e.into());
    let ca = held_ca(boot).map_err(pki)?;
    let told = boot.membership.joins()
        && (joined || crate::vouch::knows_too_little(&boot.data_dir, ca.is_none()));
    if told {
        crate::vouch::take_over(store, &boot.data_dir, ca.is_none(), within(boot)).await?;
    } else {
        engenho_apiserver::sa_token::load_or_generate_sa_key(&boot.data_dir).map_err(|e| {
            RuntimeError::Mesh {
                reason: format!("the key service account tokens are signed with: {e}"),
            }
        })?;
    }
    store.answered_by(Arc::new(Holder {
        ca_cert_pem: ca_cert_pem(boot).map_err(pki)?,
        data_dir: boot.data_dir.clone(),
        ca,
        store: Arc::downgrade(store),
        gossip: Arc::clone(gossip),
    }));
    router.kept_by(Arc::new(OpenClaims(Arc::downgrade(store))));
    crate::belongs::it_is_in(boot)
}

fn within(boot: &BootConfig) -> std::time::Duration {
    std::time::Duration::from_secs(u64::from(boot.leadership_timeout_seconds))
}

pub(crate) fn ca_dir(boot: &BootConfig) -> PathBuf {
    match &boot.membership {
        Membership::Own => engenho_apiserver::PkiFile::dir(&boot.data_dir),
        Membership::Shared(shared) => match &shared.key {
            SystemKey::Held { ca_key, .. } => ca_key
                .parent()
                .map_or_else(|| ca_key.clone(), Path::to_path_buf),
            SystemKey::Elsewhere { .. } => PkiFile::dir(&boot.data_dir),
        },
    }
}

pub(crate) struct BoundMesh {
    pub(crate) router: engenho_store::QuicRouter,
    pub(crate) listen: String,
    pub(crate) socket: std::net::SocketAddr,
}

pub(crate) fn bind_mesh(
    boot: &BootConfig,
    bind: std::net::SocketAddr,
    identity: NodeIdentity,
) -> Result<BoundMesh, RuntimeError> {
    use engenho_store::{MeshAddr, PeerTable, QuicRouter};

    let mesh = |reason: String| RuntimeError::Mesh { reason };
    let shared = boot
        .membership
        .shared()
        .ok_or(crate::Unhonoured::MeshWithoutIdentity)?;
    let gate = gate(boot, &shared.key).map_err(mesh)?;
    let table = PeerTable::open(shared.identity_key.with_file_name(PeerTable::FILE))
        .map_err(|e| mesh(e.to_string()))?;
    let router = QuicRouter::bind_joinable(bind, identity.into_key(), Arc::new(table), gate)
        .map_err(|e| mesh(e.to_string()))?;
    let bound = router.local_addr().map_err(|e| mesh(e.to_string()))?;
    let socket = advertised(bound, &boot.advertise_address).ok_or_else(|| {
        mesh(format!(
            "the mesh binds {bound}, which peers cannot dial; bind a concrete address or set \
             runtime.advertise_address"
        ))
    })?;
    let listen = MeshAddr::pinned(socket, router.spki()).to_string();
    Ok(BoundMesh {
        router,
        listen,
        socket,
    })
}

/// What this node shows at the door, and by what it lets others in.
fn gate(boot: &BootConfig, key: &SystemKey) -> Result<engenho_store::JoinGate, String> {
    use engenho_store::JoinGate;

    let cluster = boot.cluster_name.clone();
    match key {
        SystemKey::Held { ca_key, .. } => std::fs::read(ca_key)
            .map(|pem| JoinGate::of_system(cluster, &pem))
            .map_err(|e| format!("read the cluster CA key {}: {e}", ca_key.display())),
        SystemKey::Elsewhere { claim } => match std::fs::read_to_string(claim) {
            Ok(said) => said
                .parse()
                .map(|claim| JoinGate::of_claim(cluster, claim))
                .map_err(|e| format!("the claim in {}: {e}", claim.display())),
            // It was shown once. A machine that is in needs it no more.
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    && PkiFile::CaCert.path(&boot.data_dir).exists() =>
            {
                Ok(JoinGate::of_member(cluster))
            }
            Err(e) => Err(format!("read the claim {}: {e}", claim.display())),
        },
    }
}

/// Ask to be let in, again if a start before this one was not let in in time.
pub(crate) async fn come_in(
    boot: &BootConfig,
    store: &engenho_store::StoreMesh,
    router: &engenho_store::QuicRouter,
    seeds: &[std::net::SocketAddr],
    me: std::net::SocketAddr,
) -> Result<(), RuntimeError> {
    crate::belongs::it_comes_in(boot)?;
    join(boot, store, router, seeds, me).await
}

/// A start that failed gives its socket back a moment after it ended.
pub(crate) async fn socket_is_free(boot: &BootConfig, bind: std::net::SocketAddr) {
    let deadline = tokio::time::Instant::now() + within(boot);
    while std::net::UdpSocket::bind(bind).is_err_and(|e| e.kind() == std::io::ErrorKind::AddrInUse)
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

async fn join(
    boot: &BootConfig,
    store: &engenho_store::StoreMesh,
    router: &engenho_store::QuicRouter,
    seeds: &[std::net::SocketAddr],
    me: std::net::SocketAddr,
) -> Result<(), RuntimeError> {
    let within = within(boot);
    let peers = router
        .join(seeds, me, within)
        .await
        .map_err(|e| RuntimeError::Mesh {
            reason: e.to_string(),
        })?;
    tracing::info!(
        node_id = store.node_id(),
        members = peers.len(),
        "admitted as a learner"
    );
    let deadline = tokio::time::Instant::now() + within;
    let mut metrics = store.metrics();
    while !store.is_member(store.node_id()).await {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero()
            || !matches!(
                tokio::time::timeout(left, metrics.changed()).await,
                Ok(Ok(()))
            )
        {
            return Err(RuntimeError::Mesh {
                reason: format!(
                    "admitted, and no membership naming node {} replicated within {within:?}",
                    store.node_id()
                ),
            });
        }
    }
    Ok(())
}

pub(crate) fn advertised(
    bound: std::net::SocketAddr,
    advertise: &str,
) -> Option<std::net::SocketAddr> {
    if !bound.ip().is_unspecified() {
        return Some(bound);
    }
    let host = advertise
        .parse::<std::net::SocketAddr>()
        .map(|s| s.ip())
        .or_else(|_| advertise.parse::<std::net::IpAddr>())
        .ok()?;
    Some(std::net::SocketAddr::new(host, bound.port()))
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use engenho_config::{EngenhoConfig, Fabric, SharedCluster, TieredConfig as _};
    use engenho_store::{MeshAddr, Reason, ResourceCommand, ResourceKey};

    use crate::boot::BootKind;
    use crate::boot_config::BootConfig;

    fn boot(data_dir: &Path, ca: &Path, seeds: Vec<std::net::SocketAddr>) -> BootConfig {
        let mut config = EngenhoConfig::prescribed_default();
        let pki = engenho_apiserver::PkiFile::dir(ca);
        config.cluster.shared = Some(SharedCluster {
            name: "aldeia-join".into(),
            ca_cert_path: Some(pki.join("ca.crt")),
            ca_key_path: Some(pki.join("ca.key")),
            claim_path: None,
            identity_key_path: data_dir.join("mesh").join("node.key"),
            seeds,
            seats: 3,
            replaces: None,
        });
        config.fabric = Fabric::Quic {
            bind: "127.0.0.1:0".parse().unwrap(),
        };
        config.runtime.data_dir = data_dir.to_path_buf();
        config.runtime.durable = true;
        config.runtime.leadership_timeout_seconds = 10;
        BootConfig::read(&config).unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_booted_with_seeds_joins_the_formed_store_as_a_learner_and_replicates() {
        let (ca, one, two) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        engenho_apiserver::load_or_generate_ca(ca.path()).unwrap();
        let (first, kind, _) = crate::runtime::boot_store(&boot(one.path(), ca.path(), Vec::new()))
            .await
            .unwrap();
        assert_eq!(kind, BootKind::FirstBoot);
        assert!(first.wait_for_leadership(Duration::from_secs(10)).await);
        let seed: MeshAddr = first.listen_addr().parse().unwrap();

        let (second, kind, _) =
            crate::runtime::boot_store(&boot(two.path(), ca.path(), vec![seed.socket]))
                .await
                .unwrap();
        assert_eq!(kind, BootKind::FirstBoot);
        let members = first.members().await;
        assert!(
            members.contains(&(second.node_id(), second.listen_addr().to_owned(), false)),
            "{members:?}"
        );

        let key = ResourceKey::namespaced("", "v1", "ConfigMap", "default", "joined");
        first
            .propose(ResourceCommand::put(
                key.clone(),
                serde_json::json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "joined", "namespace": "default"}}),
                Reason::Operator,
            ))
            .await
            .unwrap();
        let at = first.current_revision().await;
        assert!(second.wait_for_revision(at, Duration::from_secs(10)).await);
        assert!(second.get(&key).await.is_some());
        assert!(!second.is_leader().await);

        for store in [second, first] {
            std::sync::Arc::try_unwrap(store)
                .ok()
                .unwrap()
                .terminate()
                .await
                .unwrap();
        }
    }

    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let (from, to) = {
                let entry = entry.unwrap();
                (entry.path(), to.join(entry.file_name()))
            };
            if from.is_dir() {
                copy(&from, &to);
            } else {
                std::fs::copy(&from, &to).unwrap();
            }
        }
    }

    async fn end(store: std::sync::Arc<engenho_store::StoreMesh>) {
        let store = std::sync::Arc::try_unwrap(store).ok().unwrap();
        store.terminate().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_machine_that_was_not_let_in_in_time_asks_again_and_goes_on_from_what_it_holds() {
        let (ca, one, two) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        engenho_apiserver::load_or_generate_ca(ca.path()).unwrap();
        let mut forms = boot(one.path(), ca.path(), Vec::new());
        let bind = std::net::UdpSocket::bind("127.0.0.1:0")
            .and_then(|free| free.local_addr())
            .unwrap();
        forms.fabric = crate::boot_config::MeshFabric::Quic { bind };
        let (first, _, _) = crate::runtime::boot_store(&forms).await.unwrap();
        assert!(first.wait_for_leadership(Duration::from_secs(10)).await);
        end(first).await;
        copy(
            &one.path().join(crate::runtime::STORE_DIR),
            &two.path().join(crate::runtime::STORE_DIR),
        );

        let (first, _, _) = crate::runtime::boot_store(&forms).await.unwrap();
        assert!(first.wait_for_leadership(Duration::from_secs(10)).await);
        let seed: MeshAddr = first.listen_addr().parse().unwrap();
        let comes = boot(two.path(), ca.path(), vec![seed.socket]);
        assert!(
            matches!(
                crate::runtime::boot_store(&comes).await,
                Err(crate::RuntimeError::NotAMember { .. })
            ),
            "a store it never asked for is not its own"
        );

        crate::belongs::it_comes_in(&comes).unwrap();
        let (second, kind, _) = crate::runtime::boot_store(&comes).await.unwrap();
        assert_eq!(kind, BootKind::FirstBoot);
        assert!(second.is_member(second.node_id()).await);
        assert!(!crate::belongs::still_comes_in(&comes).unwrap());
        end(second).await;
        end(first).await;
    }

    #[tokio::test]
    async fn a_start_waits_for_the_socket_of_the_one_before_it() {
        let (ca, one) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let boot = boot(one.path(), ca.path(), Vec::new());
        let before = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let bind = before.local_addr().unwrap();
        let ends = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            drop(before);
        };
        tokio::join!(super::socket_is_free(&boot, bind), ends);
        std::net::UdpSocket::bind(bind).unwrap();
    }

    #[tokio::test]
    async fn seeds_without_the_quic_fabric_are_refused() {
        let mut config = EngenhoConfig::prescribed_default();
        config.cluster.shared = Some(SharedCluster {
            name: "aldeia-join".into(),
            ca_cert_path: Some("/ca.crt".into()),
            ca_key_path: Some("/ca.key".into()),
            claim_path: None,
            identity_key_path: "/node.key".into(),
            seeds: vec!["127.0.0.1:7946".parse().unwrap()],
            seats: 3,
            replaces: None,
        });
        assert_eq!(
            BootConfig::read(&config).map(|_| ()).unwrap_err(),
            crate::Unhonoured::SeedsWithoutMesh
        );
    }
}
