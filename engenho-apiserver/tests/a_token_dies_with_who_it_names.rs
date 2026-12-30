//! A ServiceAccount token over HTTP: it is taken while its account and pod are
//! there, and refused once either has gone or was made again.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::sa_token::{NamedUid, issue, load_or_generate_sa_key};
use engenho_apiserver::token_holders::{HolderCheck, Holders, StoreTokenHolders};
use engenho_apiserver::{ChainAuthenticator, RequestCreds};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};
use serde_json::json;

const ISSUER: &str = "https://kubernetes.default.svc";

struct World {
    store: Arc<StoreMesh>,
    chain: ChainAuthenticator,
    signing: ed25519_dalek::SigningKey,
    _dir: tempfile::TempDir,
}

fn key(kind: &str, name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", kind, "ns", name)
}

impl World {
    async fn new(check: HolderCheck) -> Self {
        let store = Arc::new(
            StoreMesh::start(
                1,
                "in-process://1".into(),
                InProcessRouter::new(),
                default_config("token-holders").unwrap(),
            )
            .await
            .unwrap(),
        );
        store.initialize_singleton().await.unwrap();
        assert!(store.wait_for_leadership(Duration::from_secs(3)).await);
        let dir = tempfile::tempdir().unwrap();
        let pair = load_or_generate_sa_key(dir.path()).unwrap();
        let chain = ChainAuthenticator::bootstrap_with_sa(
            None,
            pair.verifying,
            ISSUER.into(),
            ISSUER.into(),
        )
        .with_holders(Holders::new(
            Arc::new(StoreTokenHolders(store.clone())),
            check,
        ));
        Self {
            store,
            chain,
            signing: pair.signing,
            _dir: dir,
        }
    }

    async fn make(&self, kind: &str, name: &str) -> String {
        let object = json!({
            "apiVersion": "v1",
            "kind": kind,
            "metadata": { "name": name, "namespace": "ns" },
        });
        self.store
            .propose(ResourceCommand::put(
                key(kind, name),
                object,
                Reason::Operator,
            ))
            .await
            .unwrap();
        self.store.get(&key(kind, name)).await.unwrap()["metadata"]["uid"]
            .as_str()
            .unwrap()
            .to_string()
    }

    async fn remove(&self, kind: &str, name: &str) {
        self.store
            .propose(ResourceCommand::delete(key(kind, name), Reason::Operator))
            .await
            .unwrap();
        assert!(self.store.get(&key(kind, name)).await.is_none());
    }

    fn token(&self, account: &str, pod: Option<&str>) -> RequestCreds {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let pod = pod.map(|uid| NamedUid {
            name: "app-0".into(),
            uid: uid.into(),
        });
        let token = issue(
            &self.signing,
            ISSUER,
            "ns",
            "app",
            account,
            &[ISSUER.to_string()],
            pod,
            i64::try_from(now).unwrap(),
            3600,
        )
        .unwrap();
        RequestCreds {
            client_cert: None,
            bearer: Some(token),
        }
    }

    async fn takes(&self, creds: &RequestCreds) -> bool {
        self.chain.admit(creds).await.is_ok()
    }
}

#[tokio::test]
async fn a_token_dies_with_the_account_or_pod_it_names() {
    let w = World::new(HolderCheck::Enforce).await;
    let account = w.make("ServiceAccount", "app").await;
    let pod = w.make("Pod", "app-0").await;
    let bound = w.token(&account, Some(&pod));
    let free = w.token(&account, None);

    let user = w.chain.admit(&bound).await.unwrap();
    assert_eq!(user.username, "system:serviceaccount:ns:app");
    let mut extra = user.extra;
    let named = extra
        .remove("authentication.kubernetes.io/credential-id")
        .expect("a token names itself");
    assert!(named[0].starts_with("JTI="), "{named:?}");
    assert_eq!(
        extra,
        BTreeMap::from([
            (
                "authentication.kubernetes.io/pod-name".to_string(),
                vec!["app-0".to_string()]
            ),
            (
                "authentication.kubernetes.io/pod-uid".to_string(),
                vec![pod.clone()]
            ),
        ])
    );
    assert!(w.takes(&free).await);

    w.remove("Pod", "app-0").await;
    assert!(!w.takes(&bound).await, "its pod is gone");
    assert!(w.takes(&free).await, "a token of the account alone stays");
    w.make("Pod", "app-0").await;
    assert!(
        !w.takes(&bound).await,
        "the next pod of that name is another"
    );

    w.remove("ServiceAccount", "app").await;
    assert!(!w.takes(&free).await, "its account is gone");
    w.make("ServiceAccount", "app").await;
    assert!(
        !w.takes(&free).await,
        "an account of that name made again does not wake old tokens"
    );
}

#[tokio::test]
async fn an_audit_and_a_switched_off_check_take_what_enforce_refuses() {
    for check in [HolderCheck::Audit, HolderCheck::Off] {
        let w = World::new(check).await;
        assert!(w.takes(&w.token("nobody", None)).await, "{check:?}");
    }
}

#[tokio::test]
async fn a_check_of_holders_leaves_everyone_else_as_they_were() {
    let w = World::new(HolderCheck::Enforce).await;
    let nobody = w.chain.admit(&RequestCreds::default()).await.unwrap();
    assert_eq!(nobody.username, "system:anonymous");
    let opaque = RequestCreds {
        client_cert: None,
        bearer: Some("opaque".into()),
    };
    assert!(w.takes(&opaque).await);
}
