//! Who a `ServiceAccount` token speaks for, and whether they are still there.
//!
//! A signature says who a token was made for; only the store says whether that
//! account and that pod still exist. Upstream asks on every request, so a token
//! dies with either. [`gone`] is the judgment, [`TokenHolders`] the one read it
//! needs.
//!
//! This member may be behind. An answer that somebody is gone is asked again
//! of the newest state before it refuses anyone; an answer that they are there
//! stands.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use engenho_store::read::ReadConsistency;
use engenho_store::{ResourceKey, StoreMesh};
use serde_json::Value;

use crate::sa_token::{KubeClaims, NamedUid};

/// How long after its deletion time a holder still counts, as upstream allows.
const LEEWAY: Duration = Duration::from_secs(60);

/// How long a second look at the newest state may take.
const SECOND_LOOK: Duration = Duration::from_secs(2);

/// How many different findings an audit names before it falls silent.
const SAID_AT_MOST: usize = 1024;

/// What a token's holder being gone does to a request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HolderCheck {
    /// The request is refused.
    #[default]
    Enforce,
    /// The request goes on, and each finding is logged once.
    Audit,
    /// Nobody looks.
    Off,
}

/// Why a token no longer speaks for anyone.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, thiserror::Error)]
pub enum Gone {
    /// Its account is not there, or its deletion time has passed.
    #[error("the service account it names is gone")]
    Account,
    /// An account of that name was made after it.
    #[error("the service account it names was made again since")]
    AccountReplaced,
    /// The pod it is bound to is not there, or its deletion time has passed.
    #[error("the pod it is bound to is gone")]
    Pod,
    /// A pod of that name was made after it.
    #[error("the pod it is bound to was made again since")]
    PodReplaced,
}

/// The one read a check needs.
#[async_trait::async_trait]
pub trait TokenHolders: Send + Sync {
    /// The object of `kind` at this name; `newest` asks for the newest state
    /// and not only what this member has seen.
    async fn holder(&self, kind: &str, namespace: &str, name: &str, newest: bool) -> Option<Value>;
}

/// [`TokenHolders`] over the store.
pub struct StoreTokenHolders(pub Arc<StoreMesh>);

#[async_trait::async_trait]
impl TokenHolders for StoreTokenHolders {
    async fn holder(&self, kind: &str, namespace: &str, name: &str, newest: bool) -> Option<Value> {
        let key = ResourceKey::namespaced("", "v1", kind, namespace, name);
        if newest {
            match self
                .0
                .get_consistent(&key, ReadConsistency::Latest, SECOND_LOOK)
                .await
            {
                Ok(found) => return found,
                Err(e) => {
                    tracing::warn!(error = %e, "a token's holder could not be asked for in the newest state");
                }
            }
        }
        self.0.get(&key).await
    }
}

fn uid(object: &Value) -> Option<&str> {
    object.pointer("/metadata/uid").and_then(Value::as_str)
}

fn left(object: &Value, now: SystemTime) -> bool {
    object
        .pointer("/metadata/deletionTimestamp")
        .and_then(Value::as_str)
        .and_then(engenho_types::time::parse_rfc3339_system_time)
        .is_some_and(|at| at + LEEWAY < now)
}

/// Why `claims` speak for nobody any more, or `None` where they still do.
///
/// A token made before the kubelet named the account carries its pod's uid in
/// the account's place. That pod's own check holds it as well, so it is not
/// refused for the mistake.
#[must_use]
pub fn gone(
    claims: &KubeClaims,
    account: Option<&Value>,
    pod: Option<&Value>,
    now: SystemTime,
) -> Option<Gone> {
    let Some(account) = account.filter(|a| !left(a, now)) else {
        return Some(Gone::Account);
    };
    let named_its_pod = claims
        .pod
        .as_ref()
        .is_some_and(|p| p.uid == claims.serviceaccount.uid);
    if !named_its_pod && uid(account) != Some(claims.serviceaccount.uid.as_str()) {
        return Some(Gone::AccountReplaced);
    }
    let bound = claims.pod.as_ref()?;
    match pod.filter(|p| !left(p, now)) {
        None => Some(Gone::Pod),
        Some(pod) if uid(pod) != Some(bound.uid.as_str()) => Some(Gone::PodReplaced),
        Some(_) => None,
    }
}

/// The check, as the authenticator asks it.
pub struct Holders {
    store: Arc<dyn TokenHolders>,
    check: HolderCheck,
    said: Mutex<BTreeSet<(String, Gone)>>,
}

impl Holders {
    /// Ask `store`, and do what `check` says with the answer.
    #[must_use]
    pub fn new(store: Arc<dyn TokenHolders>, check: HolderCheck) -> Self {
        Self {
            store,
            check,
            said: Mutex::new(BTreeSet::new()),
        }
    }

    async fn look(&self, claims: &KubeClaims, newest: bool) -> Option<Gone> {
        let ns = &claims.namespace;
        let account = self
            .store
            .holder("ServiceAccount", ns, &claims.serviceaccount.name, newest)
            .await;
        let pod = match &claims.pod {
            Some(NamedUid { name, .. }) => self.store.holder("Pod", ns, name, newest).await,
            None => None,
        };
        gone(claims, account.as_ref(), pod.as_ref(), SystemTime::now())
    }

    /// Whether these claims may still be used.
    ///
    /// # Errors
    /// Who is gone, under [`HolderCheck::Enforce`].
    pub async fn admit(&self, claims: &KubeClaims) -> Result<(), Gone> {
        if self.check == HolderCheck::Off || self.look(claims, false).await.is_none() {
            return Ok(());
        }
        let Some(gone) = self.look(claims, true).await else {
            return Ok(());
        };
        if self.check == HolderCheck::Enforce {
            return Err(gone);
        }
        let who = [
            claims.namespace.as_str(),
            "/",
            claims.serviceaccount.name.as_str(),
            claims.pod.as_ref().map_or("", |_| " in pod "),
            claims.pod.as_ref().map_or("", |p| p.name.as_str()),
        ]
        .concat();
        let mut said = self.said.lock().unwrap_or_else(PoisonError::into_inner);
        if said.len() < SAID_AT_MOST && said.insert((who.clone(), gone.clone())) {
            tracing::warn!(account = %who, why = %gone, "a token would be refused under runtime.token_holders: enforce");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn named(name: &str, uid: &str) -> NamedUid {
        NamedUid {
            name: name.to_string(),
            uid: uid.to_string(),
        }
    }

    fn claims(account: &str, pod: Option<&str>) -> KubeClaims {
        KubeClaims {
            namespace: "ns".to_string(),
            serviceaccount: named("app", account),
            pod: pod.map(|uid| named("app-0", uid)),
            node: None,
        }
    }

    fn object(uid: &str) -> Value {
        json!({ "metadata": { "uid": uid } })
    }

    fn deleted(uid: &str, ago: u64, now: SystemTime) -> Value {
        let at = now - Duration::from_secs(ago);
        let at = engenho_types::time::system_time_to_rfc3339_nano(at).unwrap();
        json!({ "metadata": { "uid": uid, "deletionTimestamp": at } })
    }

    #[test]
    fn a_token_speaks_only_for_the_account_and_pod_it_was_made_for() {
        let now = SystemTime::now();
        let (a, p, other) = (object("a"), object("p"), object("x"));
        let free = claims("a", None);
        let bound = claims("a", Some("p"));
        assert_eq!(gone(&free, Some(&a), None, now), None);
        assert_eq!(gone(&free, None, None, now), Some(Gone::Account));
        assert_eq!(
            gone(&free, Some(&other), None, now),
            Some(Gone::AccountReplaced)
        );
        assert_eq!(gone(&bound, Some(&a), Some(&p), now), None);
        assert_eq!(gone(&bound, Some(&a), None, now), Some(Gone::Pod));
        assert_eq!(
            gone(&bound, Some(&a), Some(&other), now),
            Some(Gone::PodReplaced)
        );
    }

    #[test]
    fn a_holder_being_deleted_counts_for_a_minute_after_its_time() {
        let now = SystemTime::now();
        let bound = claims("a", Some("p"));
        let a = object("a");
        let going = deleted("p", 30, now);
        let left = deleted("p", 90, now);
        assert_eq!(gone(&bound, Some(&a), Some(&going), now), None);
        assert_eq!(gone(&bound, Some(&a), Some(&left), now), Some(Gone::Pod));
        let account_left = deleted("a", 90, now);
        assert_eq!(
            gone(&claims("a", None), Some(&account_left), None, now),
            Some(Gone::Account)
        );
    }

    #[test]
    fn a_token_that_named_its_pod_for_its_account_is_held_by_the_pod() {
        let now = SystemTime::now();
        let old = claims("p", Some("p"));
        let a = object("a");
        assert_eq!(gone(&old, Some(&a), Some(&object("p")), now), None);
        assert_eq!(gone(&old, Some(&a), None, now), Some(Gone::Pod));
        assert_eq!(
            gone(&old, None, Some(&object("p")), now),
            Some(Gone::Account)
        );
    }

    struct Behind;

    #[async_trait::async_trait]
    impl TokenHolders for Behind {
        async fn holder(&self, _: &str, _: &str, _: &str, newest: bool) -> Option<Value> {
            newest.then(|| object("a"))
        }
    }

    struct Empty;

    #[async_trait::async_trait]
    impl TokenHolders for Empty {
        async fn holder(&self, _: &str, _: &str, _: &str, _: bool) -> Option<Value> {
            None
        }
    }

    #[tokio::test]
    async fn a_member_that_is_behind_refuses_nobody_the_newest_state_knows() {
        let holders = Holders::new(Arc::new(Behind), HolderCheck::Enforce);
        assert_eq!(holders.admit(&claims("a", None)).await, Ok(()));
        let holders = Holders::new(Arc::new(Empty), HolderCheck::Enforce);
        assert_eq!(holders.admit(&claims("a", None)).await, Err(Gone::Account));
    }

    #[tokio::test]
    async fn an_audit_refuses_nobody_and_says_each_thing_once() {
        let holders = Holders::new(Arc::new(Empty), HolderCheck::Audit);
        for _ in 0..3 {
            assert_eq!(holders.admit(&claims("a", None)).await, Ok(()));
        }
        assert_eq!(holders.said.lock().unwrap().len(), 1);
        let holders = Holders::new(Arc::new(Empty), HolderCheck::Off);
        assert_eq!(holders.admit(&claims("a", None)).await, Ok(()));
        assert!(holders.said.lock().unwrap().is_empty());
    }
}
