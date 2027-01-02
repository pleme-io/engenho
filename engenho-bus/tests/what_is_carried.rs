#![allow(missing_docs, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use engenho_bus::{BusError, Carrier, Hello, Neighbour, Road, Rules};
use engenho_kube_client::Thing;
use engenho_kube_client::mock::MockKubeClient;
use engenho_types::client::{KubeClient, ListOptions};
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

/// What one system listens to, hears, says and holds.
#[derive(Debug, Default, PartialEq, Eq)]
struct Costs {
    listens: BTreeSet<String>,
    hears: BTreeSet<String>,
    says: BTreeSet<String>,
    holds: BTreeSet<String>,
}

/// A road that remembers who was given what.
#[derive(Clone, Default)]
struct Counted {
    who: String,
    all: Arc<Mutex<BTreeMap<String, Costs>>>,
    hear: Arc<Mutex<Vec<(String, String, mpsc::UnboundedSender<Vec<u8>>)>>>,
}

#[async_trait::async_trait]
impl Road for Counted {
    async fn say(&self, at: &str, word: Vec<u8>) -> Result<(), BusError> {
        let mut all = self.all.lock().unwrap();
        all.entry(self.who.clone())
            .or_default()
            .says
            .insert(at.into());
        for (who, place, ear) in &*self.hear.lock().unwrap() {
            if at.starts_with(place.trim_end_matches('*')) {
                all.entry(who.clone()).or_default().hears.insert(at.into());
                ear.unbounded_send(word.clone()).unwrap();
            }
        }
        Ok(())
    }

    async fn listen(&self, at: &str) -> Result<BoxStream<'static, Vec<u8>>, BusError> {
        let (ear, words) = mpsc::unbounded();
        let mut all = self.all.lock().unwrap();
        all.entry(self.who.clone())
            .or_default()
            .listens
            .insert(at.into());
        self.hear
            .lock()
            .unwrap()
            .push((self.who.clone(), at.to_owned(), ear));
        Ok(words.boxed())
    }
}

/// A ring of `many` systems, each of which named the next and the one before.
/// Says what the first of them costs once all have heard both.
async fn first_of(many: usize, rules: &Rules) -> Costs {
    let name = |n: usize| ["s", &n.to_string()].concat();
    let road = Counted::default();
    let mut ring = Vec::new();
    let mut carriers = tokio::task::JoinSet::new();
    for n in 0..many {
        let (before, after) = (name((n + many - 1) % many), name((n + 1) % many));
        let api = system(&name(n), &[&before, &after]);
        let own = Counted {
            who: name(n),
            ..road.clone()
        };
        let every = Duration::from_millis(200);
        let mut carrier = Carrier::new(api.clone(), own, rules.clone(), every);
        carriers.spawn(async move { carrier.carry().await.map(drop) });
        ring.push((api, before, after));
    }
    let heard_both = async {
        for (api, before, after) in &ring {
            while heard(api, before).await.is_none() || heard(api, after).await.is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    tokio::time::timeout(Duration::from_secs(60), heard_both)
        .await
        .expect("each hears both of its neighbours");
    let all = ListOptions::default();
    let holds = ring[0].0.list::<Thing<Hello>>(None, &all).await.unwrap();
    let mut costs = road.all.lock().unwrap().remove("s0").unwrap();
    costs.holds = holds
        .items
        .iter()
        .map(|hello| hello.text("/metadata/name").to_owned())
        .collect();
    costs
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_a_neighbour_costs_does_not_grow_with_how_many_systems_there_are() {
    let rules = Rules::load().unwrap();
    for many in [5, 60] {
        let costs = first_of(many, &rules).await;
        let last = ["s", &(many - 1).to_string()].concat();
        let place = |to: &str, from: &str| ["engenho.hello.", to, ".", from].concat();
        assert_eq!(
            costs,
            Costs {
                listens: BTreeSet::from([place("s0", "*")]),
                hears: BTreeSet::from([place("s0", "s1"), place("s0", &last)]),
                says: BTreeSet::from([place("s1", "s0"), place(&last, "s0")]),
                holds: BTreeSet::from(["s1".into(), last.clone()]),
            },
            "in a world of {many}"
        );
    }
}
