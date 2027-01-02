//! What carries news between systems.
//!
//! engenho makes and signs a word for each neighbour and keeps it in the
//! `Neighbour`; the word of the other side is read from a `Hello` named by its
//! id. Here they are only carried, by a client that has an account like any
//! other. engenho does not know it, and is whole without it.

use std::collections::BTreeMap;
use std::time::Duration;

use engenho_blue::BlueWorker;
use engenho_kube_client::thing::Known;
use engenho_kube_client::{Thing, known_kind};
use engenho_types::client::{KubeClient, ListOptions};
use engenho_types::error::KubeError;
use engenho_types::patch::Patch;
use futures::StreamExt as _;
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub mod nats;

const FILES: &[(&str, &str)] = &[("bus/bus.b", include_str!("../blue/bus/bus.b"))];
const ENTRY: &str = "use(\"bus\")\n";

known_kind!(
    /// A system that this one knows, with our word for it.
    Neighbour "engenho.io" "neighbours" Cluster
);
known_kind!(
    /// The word of another system, named by its id.
    Hello "engenho.io" "hellos" Cluster
);

known_kind!(
    /// What another system offers, named by its id.
    News "engenho.io" "news" Cluster
);

/// Why something was not carried.
#[derive(Debug, thiserror::Error)]
pub enum BusError {
    /// The API could not be asked, or refused.
    #[error(transparent)]
    Api(#[from] KubeError),
    /// The program that decides did not answer.
    #[error("the rules: {0}")]
    Rules(String),
    /// The road does not take or bring anything now.
    #[error("the road: {0}")]
    Road(String),
}

/// What takes words from one system to another. It may lose them, repeat them
/// and mix them up.
#[async_trait::async_trait]
pub trait Road: Send + Sync {
    /// Say `word` at `at`.
    async fn say(&self, at: &str, word: Vec<u8>) -> Result<(), BusError>;

    /// All that is said at `at` from now on; `*` stands for any one name.
    async fn listen(&self, at: &str) -> Result<BoxStream<'static, Vec<u8>>, BusError>;
}

/// The program that decides. It is loaded with nothing it may reach.
#[derive(Clone)]
pub struct Rules(BlueWorker);

/// What is known when it is decided.
#[derive(Debug, Serialize)]
struct Facts<'a> {
    neighbours: Vec<&'a Value>,
    heard: Vec<Value>,
}

/// What is done next.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct Next {
    /// Where the words for this system are said, once it knows who it is.
    pub listens: Option<String>,
    /// What this system says.
    pub says: Vec<Say>,
    /// What it heard and hands on.
    pub keeps: Vec<Value>,
}

/// One word and where it is said.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct Say {
    /// Where.
    pub at: String,
    /// The word, as engenho made it.
    pub word: Value,
}

impl Rules {
    /// Load the program.
    ///
    /// # Errors
    /// When it does not load.
    pub fn load() -> Result<Self, BusError> {
        BlueWorker::start("bus", ENTRY, FILES)
            .map(Self)
            .map_err(BusError::Rules)
    }

    async fn next(&self, facts: &Facts<'_>) -> Result<Next, BusError> {
        let facts = serde_json::to_string(facts).map_err(|e| BusError::Rules(e.to_string()))?;
        self.0
            .ask("bus::decide", facts)
            .await
            .map_err(BusError::Rules)
    }
}

/// Carries the words of one system.
pub struct Carrier<C, R> {
    client: C,
    road: R,
    rules: Rules,
    every: Duration,
    /// What was said last, where and as which kind.
    said: BTreeMap<(String, String), Value>,
}

fn kind_of(word: &Value) -> &str {
    word["kind"].as_str().unwrap_or_default()
}

type Said = BoxStream<'static, Vec<u8>>;

impl<C: KubeClient, R: Road> Carrier<C, R> {
    /// A carrier between `client`, which is this system, and `road`. Every
    /// word is said again after `every`, since the road may lose it.
    pub fn new(client: C, road: R, rules: Rules, every: Duration) -> Self {
        Self {
            client,
            road,
            rules,
            every,
            said: BTreeMap::new(),
        }
    }

    /// Carry until something fails. What was said and heard is known again
    /// after the next start, so nothing is kept here.
    ///
    /// # Errors
    /// When the API or the road fails.
    pub async fn carry(&mut self) -> Result<std::convert::Infallible, BusError> {
        let mut listened: Option<(String, Said)> = None;
        let mut beat = tokio::time::interval(self.every);
        loop {
            let held = self
                .client
                .list::<Thing<Neighbour>>(None, &ListOptions::default())
                .await?;
            let mut changes = self
                .client
                .watcher::<Thing<Neighbour>>()
                .watch(None, &held.resource_version)
                .await?;
            let now = self.step(&held.items, Vec::new()).await?;
            if let Some(at) = now.listens
                && listened.as_ref().is_none_or(|(was, _)| *was != at)
            {
                let words = self.road.listen(&at).await?;
                listened = Some((at, words));
            }
            loop {
                let heard = async {
                    match &mut listened {
                        Some((_, words)) => words.next().await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    word = heard => {
                        let word = word.ok_or_else(|| BusError::Road("it ended".into()))?;
                        if let Ok(word) = serde_json::from_slice(&word) {
                            self.step(&held.items, vec![word]).await?;
                        }
                    }
                    _ = beat.tick() => {
                        self.said.clear();
                        break;
                    }
                    Some(_) = changes.next() => break,
                }
            }
        }
    }

    /// Say what is new and hand on what was heard.
    async fn step(
        &mut self,
        neighbours: &[Thing<Neighbour>],
        heard: Vec<Value>,
    ) -> Result<Next, BusError> {
        let facts = Facts {
            neighbours: neighbours.iter().map(Thing::value).collect(),
            heard,
        };
        let next = self.rules.next(&facts).await?;
        for Say { at, word } in &next.says {
            let place = (at.clone(), kind_of(word).to_owned());
            if self.said.get(&place) != Some(word) {
                self.road.say(at, word.to_string().into_bytes()).await?;
                self.said.insert(place, word.clone());
            }
        }
        for word in &next.keeps {
            match kind_of(word) {
                "News" => self.keep::<News>(word).await?,
                _ => self.keep::<Hello>(word).await?,
            }
        }
        Ok(next)
    }

    async fn keep<K: Known>(&self, word: &Value) -> Result<(), KubeError> {
        let from = word["spec"]["from"].as_str().unwrap_or_default();
        let whole = json!({
            "apiVersion": "engenho.io/v1", "kind": K::GVK.kind,
            "metadata": { "name": from }, "spec": word["spec"],
        });
        let new = Patch::Merge(json!({ "spec": word["spec"] }));
        match self.client.patch::<Thing<K>>(None, from, &new).await {
            Err(KubeError::NotFound(_)) => {
                self.client.create(&Thing::<K>::from(whole)).await.map(drop)
            }
            done => done.map(drop),
        }
    }
}
