//! Who may come through the etcd door.
//!
//! What `Range` answers is the whole system, every Secret included, so the
//! door is opened to whoever may read all of it and to nobody else. A caller
//! is known by the client certificate the system's own CA signed, as on the
//! apiserver, and RBAC says what it may read: the question put to it is `get`,
//! `list` and `watch` of every resource, which only a rule that names `*`
//! grants. There is no second list of users to keep.

use std::sync::{Arc, Weak};

use axum::Router;
use axum::extract::{Request, State};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::Response;
use engenho_apiserver::still_good::{Members as _, StoreMembers, while_good};
use engenho_apiserver::{Attributes, Authorizer, RbacAuthorizer, StoreRbacEnv, VerifiedClientCert};
use engenho_etcd::server::StoreGone;
use engenho_store::StoreMesh;
use engenho_types::auth::UserInfo;
use tonic::Status;

const READS: [&str; 3] = ["get", "list", "watch"];

/// The keeper of the door. It holds the store weakly, as the façade does.
#[derive(Clone)]
pub(crate) struct Doorkeeper {
    store: Weak<StoreMesh>,
}

impl Doorkeeper {
    pub(crate) fn of(store: &Arc<StoreMesh>) -> Self {
        Self {
            store: Arc::downgrade(store),
        }
    }

    /// `door`, with every call put to this keeper first.
    pub(crate) fn before(self, door: Router) -> Router {
        door.layer(from_fn_with_state(self, ask))
    }

    async fn admit(&self, cert: Option<&VerifiedClientCert>) -> Result<(), Status> {
        let cert = cert.ok_or_else(|| {
            Status::unauthenticated(
                "this door asks for a client certificate signed by the system's CA",
            )
        })?;
        if let Some(member) = cert.member
            && !StoreMembers(self.store.clone()).has(member).await
        {
            return Err(Status::unauthenticated(format!(
                "the machine this certificate was given to, member {member}, left the system"
            )));
        }
        let store = self.store.upgrade().ok_or(StoreGone)?;
        let rbac = RbacAuthorizer::new(StoreRbacEnv::new(store));
        let user = UserInfo::from_client_cert(&cert.common_name, &cert.organizations);
        for verb in READS {
            if !rbac.authorize(&everything(&user, verb)).await.is_allow() {
                return Err(Status::permission_denied(format!(
                    "{} may not {verb} every object of the system, and this door shows all of them",
                    user.username
                )));
            }
        }
        Ok(())
    }
}

fn everything(user: &UserInfo, verb: &str) -> Attributes {
    Attributes {
        user: user.clone(),
        verb: verb.to_string(),
        group: "*".to_string(),
        version: "*".to_string(),
        resource: "*".to_string(),
        subresource: None,
        namespace: None,
        name: None,
        non_resource_url: None,
    }
}

async fn ask(State(keeper): State<Doorkeeper>, request: Request, next: Next) -> Response {
    let cert = request.extensions().get::<VerifiedClientCert>().cloned();
    match keeper.admit(cert.as_ref()).await {
        Ok(()) => next.run(request).await.map(|body| {
            while_good(body, move || {
                let (keeper, cert) = (keeper.clone(), cert.clone());
                async move { keeper.admit(cert.as_ref()).await.is_ok() }
            })
        }),
        Err(refused) => refused.into_http(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::etcd_facade::tests::{boot, stop};
    use engenho_store::command::{Reason, ResourceCommand};
    use engenho_store::resource::ResourceKey;
    use serde_json::json;
    use tonic::Code;

    fn cert(name: &str, groups: &[&str]) -> VerifiedClientCert {
        VerifiedClientCert {
            member: None,
            common_name: name.to_string(),
            organizations: groups.iter().map(|g| (*g).to_string()).collect(),
        }
    }

    async fn grant(store: &StoreMesh, who: &str, resources: &[&str]) {
        const GROUP: &str = "rbac.authorization.k8s.io";
        let role = json!({
            "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole",
            "metadata": { "name": who },
            "rules": [{ "apiGroups": ["*"], "resources": resources, "verbs": READS }]
        });
        let binding = json!({
            "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
            "metadata": { "name": who },
            "roleRef": { "apiGroup": GROUP, "kind": "ClusterRole", "name": who },
            "subjects": [{ "apiGroup": GROUP, "kind": "User", "name": who }]
        });
        for (kind, value) in [("ClusterRole", role), ("ClusterRoleBinding", binding)] {
            let key = ResourceKey::cluster_scoped(GROUP, "v1", kind, who);
            let put = ResourceCommand::put(key, value, Reason::Operator);
            store.propose(put).await.unwrap();
        }
    }

    #[tokio::test]
    async fn who_may_read_everything_is_let_in_and_nobody_else() {
        let store = boot("etcd-door").await;
        grant(&store, "reader", &["*"]).await;
        grant(&store, "pods-only", &["pods"]).await;
        let keeper = Doorkeeper::of(&store);
        let code = async |cert: Option<VerifiedClientCert>| {
            keeper.admit(cert.as_ref()).await.map_err(|s| s.code())
        };
        assert_eq!(code(None).await, Err(Code::Unauthenticated));
        assert_eq!(code(Some(cert("boss", &["system:masters"]))).await, Ok(()));
        assert_eq!(code(Some(cert("reader", &[]))).await, Ok(()));
        for who in ["pods-only", "stranger"] {
            let refused = code(Some(cert(who, &[]))).await;
            assert_eq!(refused, Err(Code::PermissionDenied), "{who}");
        }
        stop(store).await;
        let gone = code(Some(cert("boss", &["system:masters"]))).await;
        assert_eq!(gone, Err(Code::Unavailable));
    }
}
