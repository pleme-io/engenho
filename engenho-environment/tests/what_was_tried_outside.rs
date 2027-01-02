#![allow(missing_docs, clippy::unwrap_used)]

use std::time::{Duration, UNIX_EPOCH};

use engenho_environment::{Environment, Maker, Pod, Rules, Thing, Tries};
use engenho_kube_client::mock::MockKubeClient;
use engenho_types::client::{KubeClient, ListOptions};
use engenho_types::kind::KubeResource;
use engenho_types::patch::Patch;
use serde_json::{Value, json};

/// Every pod is ready, the one that tried found every road shut, and a kernel
/// holds the edge.
async fn go_on(api: &MockKubeClient) {
    let all = ListOptions::default();
    let pods = api.list::<Thing<Pod>>(None, &all).await.unwrap();
    for pod in pods.items {
        let mut status = json!({ "hostIP": "127.0.0.1", "podIP": "127.0.0.1",
            "conditions": [{ "type": "Ready", "status": "True" }] });
        if pod.name() == "roads" {
            status["containerStatuses"] = json!([{ "state": { "terminated": {
                "exitCode": 0, "finishedAt": "2026-12-29T12:00:01Z"
            } } }]);
        }
        let now = Patch::Merge(json!({ "status": status }));
        let space = pod.namespace();
        api.patch::<Thing<Pod>>(space.as_deref(), &pod.name(), &now)
            .await
            .unwrap();
    }
    let held = json!({ "metadata": { "annotations": {
        "engenho.io/network-policy-enforcement": "Installed"
    } } });
    let _ = api
        .patch::<Thing<engenho_environment::NetworkPolicy>>(
            Some("env-try"),
            "edge",
            &Patch::Merge(held),
        )
        .await;
}

#[tokio::test]
async fn the_maker_tries_the_same_roads_where_they_are_open_and_says_what_it_found() {
    let door = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let open = ["world=", &door.local_addr().unwrap().to_string()].concat();
    let shut = "names=nobody.invalid";
    let api = MockKubeClient::new();
    api.insert(Thing::<Environment>::from(json!({
        "metadata": { "name": "try", "uid": "u-1", "creationTimestamp": "2026-12-29T12:00:00Z" },
        "spec": { "ends": "1h", "airgap": true, "contents": { "closures": [
            { "name": "web", "path": "/nix/store/x-web" }
        ] } }
    })));
    let tries = Tries {
        image: "nix:/nix/store/m-maker".into(),
        roads: vec![open.parse().unwrap(), shut.parse().unwrap()],
        ..Tries::default()
    };
    let maker = Maker::new(api.clone(), Rules::load().unwrap()).with_tries(tries);
    let now = UNIX_EPOCH + Duration::from_secs(1_798_545_601);
    let mut said = Value::Null;
    for _ in 0..30 {
        for (name, step) in maker.pass(now).await.unwrap() {
            step.unwrap_or_else(|why| panic!("{name}: {why}"));
        }
        go_on(&api).await;
        let environment = api.get::<Thing<Environment>>(None, "try").await.unwrap();
        said = environment.value()["status"].clone();
        if said["step"]
            .as_str()
            .is_some_and(|step| step.starts_with("it is reached"))
        {
            break;
        }
    }
    assert_eq!(
        said["airgap"]["tried"],
        json!([{ "road": open, "outside": "open" }, { "road": shut, "outside": "shut" }]),
        "{said}"
    );
    assert_eq!(said["airgap"]["at"], "2026-12-29T12:00:01Z", "{said}");
    assert_eq!(said["airgap"]["reached"], json!(["answers"]), "{said}");
    assert_eq!(said["step"], "it is reached from outside: answers");
}
