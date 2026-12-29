//! A delete that lands between the read and the write of a controller stands.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::json;

use engenho_controllers::controller::Controller;
use engenho_controllers::network_policy::{
    NetworkPolicyEnforcer, NetworkPolicyError, NetworkPolicyRule,
};
use engenho_controllers::network_policy_controller::NetworkPolicyController;
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};

/// Deletes the policy while its rules are being installed.
struct DeletesMeanwhile {
    store: Arc<StoreMesh>,
    key: ResourceKey,
}

#[async_trait]
impl NetworkPolicyEnforcer for DeletesMeanwhile {
    fn name(&self) -> &'static str {
        "deletes-meanwhile"
    }

    async fn upsert(&self, _: &NetworkPolicyRule) -> Result<(), NetworkPolicyError> {
        let delete = ResourceCommand::delete(self.key.clone(), Reason::Operator);
        self.store.propose(delete).await.unwrap();
        Ok(())
    }

    async fn remove(&self, _: &str) -> Result<(), NetworkPolicyError> {
        Ok(())
    }

    async fn list(&self) -> Result<Vec<NetworkPolicyRule>, NetworkPolicyError> {
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn a_controller_that_read_an_object_before_its_delete_does_not_undo_it() {
    let config = default_config("a-delete-stands").unwrap();
    let store = StoreMesh::start(1, "n1".into(), InProcessRouter::new(), config);
    let store = Arc::new(store.await.unwrap());
    store.initialize_singleton().await.unwrap();
    assert!(store.wait_for_leadership(Duration::from_secs(20)).await);

    for held in [true, false] {
        let name = if held { "held" } else { "free" };
        let key = ResourceKey::namespaced("networking.k8s.io", "v1", "NetworkPolicy", "ns", name);
        let finalizers = if held { json!(["a.b/c"]) } else { json!([]) };
        let policy = json!({
            "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
            "metadata": { "name": name, "namespace": "ns", "finalizers": finalizers },
            "spec": { "podSelector": {}, "policyTypes": ["Ingress"] }
        });
        let put = ResourceCommand::put(key.clone(), policy, Reason::Operator);
        store.propose(put).await.unwrap();

        let enforcer = DeletesMeanwhile {
            store: store.clone(),
            key: key.clone(),
        };
        let controller = NetworkPolicyController::new(store.clone(), Arc::new(enforcer));
        controller.tick().await.unwrap();

        let now = store.get(&key).await;
        let leaving = now.map(|now| now["metadata"]["deletionTimestamp"].is_string());
        assert_eq!(leaving, held.then_some(true), "{name}");
    }
}
