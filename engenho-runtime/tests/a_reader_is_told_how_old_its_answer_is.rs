#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use engenho_apiserver::{ApiServer, NewestReads, RouterState, StoreBackedHandler, build};
use engenho_store::testing::Cluster;
use engenho_store::{Reason, ResourceCommand, ResourceKey, StoreMesh};
use serde_json::{Value, json};

const ELECT: Duration = Duration::from_secs(20);
const PATH: &str = "/api/v1/namespaces/default/configmaps";

async fn door(store: Arc<StoreMesh>, newest: NewestReads) -> (ApiServer, String) {
    let handler = StoreBackedHandler::new(store, "", "v1", "ConfigMap", "configmaps", true);
    let state = RouterState::new(vec![Arc::new(handler)]).with_newest_reads(newest);
    let server = ApiServer::serve_plain("127.0.0.1:0".parse().unwrap(), build(state))
        .await
        .unwrap();
    let url = ["http://", &server.local_addr().to_string(), PATH].concat();
    (server, url)
}

fn put(turn: &str) -> ResourceCommand {
    let key = ResourceKey::namespaced("", "v1", "ConfigMap", "default", "a");
    let value = json!({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": { "name": "a", "namespace": "default" },
        "data": { "turn": turn }
    });
    ResourceCommand::put(key, value, Reason::Operator)
}

struct Answer {
    code: u16,
    age: Option<u64>,
    warned: bool,
    body: Value,
}

async fn ask(url: &str) -> Answer {
    let answer = reqwest::get(url).await.unwrap();
    let said = |name| {
        let value = answer.headers().get(name)?;
        Some(value.to_str().unwrap().to_owned())
    };
    Answer {
        code: answer.status().as_u16(),
        age: said("age").map(|age| age.parse().unwrap()),
        warned: said("warning").is_some(),
        body: answer.json().await.unwrap(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_is_told_how_old_its_answer_is() {
    let cluster = Cluster::start("how-old", 3).await.unwrap();
    let leader = cluster.leader(ELECT).await.unwrap();
    let away = cluster.others(leader)[0];
    let (server, list) = door(cluster.share(away), NewestReads::Majority).await;
    let (lax, own) = door(cluster.share(away), NewestReads::Member).await;
    let one = [&list, "/a"].concat();
    let any = [&one, "?resourceVersion=0"].concat();
    let any_list = [&list, "?resourceVersion=0"].concat();

    for turn in 0..20 {
        let turn = turn.to_string();
        cluster.node(leader).propose(put(&turn)).await.unwrap();
        let newest = ask(&one).await;
        assert_eq!(newest.code, 200);
        assert_eq!(newest.body["data"]["turn"], turn.as_str());
        let newest = ask(&list).await;
        assert_eq!(newest.body["items"][0]["data"]["turn"], turn.as_str());
    }
    let held = ask(&any).await;
    assert!(held.age.is_some_and(|age| age < 5) && !held.warned);

    cluster.isolate(away);
    let elsewhere = cluster.others(away);
    let leader = cluster.leader_among(&elsewhere, ELECT).await.unwrap();
    cluster.node(leader).propose(put("after")).await.unwrap();
    tokio::time::sleep(engenho_apiserver::SAID_AFTER).await;

    for url in [&one, &list] {
        assert_eq!(ask(url).await.code, 503, "it cannot know the newest");
    }
    for url in [&any, &any_list, &own] {
        let old = ask(url).await;
        assert_eq!(old.code, 200, "{url}");
        assert!(old.age.is_some_and(|age| age >= 5) && old.warned, "{url}");
    }

    cluster.heal();
    let mut last = ask(&one).await;
    for _ in 0..100 {
        if last.code == 200 {
            break;
        }
        last = ask(&one).await;
    }
    assert_eq!(last.body["data"]["turn"], "after");
    let held = ask(&any).await;
    assert!(held.age.is_some_and(|age| age < 5) && !held.warned);

    server.shutdown().await.unwrap();
    lax.shutdown().await.unwrap();
    cluster.terminate().await.unwrap();
}
