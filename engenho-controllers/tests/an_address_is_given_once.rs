use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use engenho_controllers::admission::{
    AdmissionAction, AdmissionDecision, AdmissionRequest, AdmissionWebhook as _,
};
use engenho_controllers::cluster_ip::{
    ClusterIpDefaultingWebhook, ServiceIpSource as _, StoreServiceIpSource,
};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{InProcessRouter, ResourceKey, StoreMesh, default_config};
use serde_json::{Value, json};

const BOUND: Duration = Duration::from_secs(20);
const RANGE: &str = "10.97.0.0/24";

fn addr(id: u64) -> String {
    ["in-process://", &id.to_string()].concat()
}

async fn members(count: u64) -> Vec<Arc<StoreMesh>> {
    let router = InProcessRouter::new();
    let mut members = Vec::new();
    for id in 1..=count {
        let config = default_config("one-address").unwrap();
        let member = StoreMesh::start(id, addr(id), router.clone(), config).await;
        members.push(Arc::new(member.unwrap()));
    }
    let voters = (1..=count).map(|id| (id, addr(id))).collect();
    members[0].initialize_with_voters(voters).await.unwrap();
    for member in &members {
        member.wait_for_a_known_leader(BOUND).await;
    }
    members
}

async fn stop(members: Vec<Arc<StoreMesh>>) {
    for member in members {
        let member = Arc::try_unwrap(member).ok().expect("nobody else has it");
        member.terminate().await.unwrap();
    }
}

fn service(name: &str) -> ResourceKey {
    ResourceKey::namespaced("", "v1", "Service", "default", name)
}

async fn ask(store: Arc<StoreMesh>, name: String, spec: Value) -> AdmissionDecision {
    let source = StoreServiceIpSource::new(store);
    ClusterIpDefaultingWebhook::new(RANGE, Arc::new(source))
        .review(&AdmissionRequest {
            under: None,
            dry_run: false,
            action: AdmissionAction::Put,
            key: service(&name),
            value: Some(json!({ "spec": spec })),
            current: None,
            user_info: engenho_types::auth::UserInfo::default(),
        })
        .await
        .unwrap()
}

fn given(decision: &AdmissionDecision) -> String {
    let AdmissionDecision::Mutate(service) = decision else {
        panic!("no address was given: {decision:?}");
    };
    service["spec"]["clusterIP"].as_str().unwrap().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_address_is_given_once_whichever_member_is_asked() {
    const ASKED: usize = 12;
    let members = members(3).await;
    let asked: Vec<_> = (0..ASKED)
        .map(|i| {
            let store = members[i % members.len()].clone();
            let name = ["svc-", &i.to_string()].concat();
            tokio::spawn(ask(store, name, json!({})))
        })
        .collect();
    let mut addresses = BTreeSet::new();
    for one in asked {
        addresses.insert(given(&one.await.unwrap()));
    }
    assert_eq!(addresses.len(), ASKED, "{addresses:?}");

    let taken = addresses.first().unwrap().clone();
    for member in &members {
        let pinned = json!({ "clusterIP": taken });
        let refused = ask(member.clone(), "late".into(), pinned).await;
        assert!(
            matches!(refused, AdmissionDecision::Refused(..)),
            "{refused:?}"
        );
    }
    stop(members).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_address_whose_service_never_came_is_let_go() {
    let members = members(1).await;
    let store = members[0].clone();
    let ip = given(&ask(store.clone(), "came".into(), json!({})).await);
    let other = given(&ask(store.clone(), "never-came".into(), json!({})).await);
    let made = ResourceCommand::put(
        service("came"),
        json!({ "spec": { "clusterIP": ip } }),
        Reason::Operator,
    );
    store.propose(made).await.unwrap();

    let held = StoreServiceIpSource::new(store.clone());
    assert_eq!(held.held_cluster_ips().await, [ip.clone(), other]);
    let held = held.with_grant_ttl(Duration::ZERO);
    assert_eq!(held.held_cluster_ips().await, [ip]);
    drop(held);
    drop(store);
    stop(members).await;
}
