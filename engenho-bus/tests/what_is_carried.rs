#![allow(missing_docs, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use engenho_bus::{BusError, Carrier, Hello, Neighbour, Road, Rules};
use engenho_kube_client::Thing;
use engenho_kube_client::mock::MockKubeClient;
use engenho_types::client::KubeClient;
use futures::StreamExt as _;
use futures::channel::mpsc;
use futures::stream::BoxStream;
use serde_json::{Value, json};

/// A road that loses the first word said at each place and repeats the rest.
#[derive(Clone, Default)]
struct Bad {
    said: Arc<Mutex<BTreeMap<String, usize>>>,
    hear: Arc<Mutex<Vec<(String, mpsc::UnboundedSender<Vec<u8>>)>>>,
}

#[async_trait::async_trait]
impl Road for Bad {
    async fn say(&self, at: &str, word: Vec<u8>) -> Result<(), BusError> {
        let times = {
            let mut said = self.said.lock().unwrap();
            let times = said.entry(at.to_owned()).or_default();
            *times += 1;
            *times
        };
        if times > 1 {
            for (place, ear) in &*self.hear.lock().unwrap() {
                if at.starts_with(place.trim_end_matches('*')) {
                    ear.unbounded_send(word.clone()).unwrap();
                    ear.unbounded_send(word.clone()).unwrap();
                }
            }
        }
        Ok(())
    }

    async fn listen(&self, at: &str) -> Result<BoxStream<'static, Vec<u8>>, BusError> {
        let (ear, words) = mpsc::unbounded();
        self.hear.lock().unwrap().push((at.to_owned(), ear));
        Ok(words.boxed())
    }
}

fn word(from: &str, to: &str) -> Value {
    json!({ "from": from, "to": to, "word": "{}", "proof": "p" })
}

/// A system that named these others, and has a word for each.
fn system(id: &str, others: &[&str]) -> MockKubeClient {
    let api = MockKubeClient::new();
    for other in others {
        api.insert(Thing::<Neighbour>::from(json!({
            "metadata": { "name": (["my-", other].concat()) },
            "status": { "id": other, "hello": (word(id, other)) }
        })));
    }
    api
}

async fn heard(api: &MockKubeClient, from: &str) -> Option<Value> {
    let hello = api.get::<Thing<Hello>>(None, from).await.ok()?;
    Some(hello.value()["spec"].clone())
}

#[tokio::test]
async fn words_come_over_a_road_that_loses_and_repeats_and_strangers_are_not_heard() {
    let road = Bad::default();
    let rules = Rules::load().unwrap();
    let (a, b, stranger) = (
        system("a", &["b"]),
        system("b", &["a"]),
        system("c", &["a"]),
    );
    let carry = |api: &MockKubeClient| {
        let every = Duration::from_millis(50);
        let mut carrier = Carrier::new(api.clone(), road.clone(), rules.clone(), every);
        async move { carrier.carry().await }
    };
    let told = async {
        for _ in 0..200 {
            if heard(&a, "b").await.is_some() && heard(&b, "a").await.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    };
    tokio::select! {
        why = carry(&a) => panic!("{why:?}"),
        why = carry(&b) => panic!("{why:?}"),
        why = carry(&stranger) => panic!("{why:?}"),
        () = told => {}
    }
    assert_eq!(heard(&a, "b").await, Some(word("b", "a")));
    assert_eq!(heard(&b, "a").await, Some(word("a", "b")));
    let said = road.said.lock().unwrap().clone();
    assert!(said["engenho.hello.a.c"] > 1, "it was said: {said:?}");
    assert_eq!(heard(&a, "c").await, None, "nobody here named it");
}
