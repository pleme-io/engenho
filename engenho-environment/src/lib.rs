//! The maker of environments.
//!
//! One `Environment` is one declaration. What it needs next is decided by the
//! embedded `environment` blue program from what was declared and what was
//! seen; the hands here only do it. Everything made carries the environment's
//! mark, so all of it is found from the environment and from nothing else.
//!
//! The maker is a client of the API like any other. engenho does not know it.

mod kinds;
pub mod roads;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use engenho_blue::BlueWorker;
use engenho_types::client::{KubeClient, ListOptions};
use engenho_types::error::KubeError;
use engenho_types::patch::Patch;
use engenho_types::time::{epoch_to_rfc3339_utc, parse_rfc3339_system_time};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub use engenho_kube_client::Thing;
pub use kinds::{Environment, Found, NetworkPolicy, Pod};
pub use roads::{Road, Tried};

const FILES: &[(&str, &str)] = &[(
    "environment/environment.b",
    include_str!("../blue/environment/environment.b"),
)];
const ENTRY: &str = "use(\"environment\")\n";

/// The label on all that is made for an environment; its value is the uid.
pub const MARK: &str = "engenho.io/environment";

/// Why a pass over an environment could not end.
#[derive(Debug, thiserror::Error)]
pub enum MakerError {
    /// The API could not be asked, or refused what is asked of every pass.
    #[error(transparent)]
    Api(#[from] KubeError),
    /// The program that decides did not answer.
    #[error("the rules: {0}")]
    Rules(String),
    /// The environment lacks what the API gives every object it stores.
    #[error("the environment has no {0}")]
    Lacks(&'static str),
    /// A road could not be tried from outside.
    #[error(transparent)]
    Untried(#[from] roads::Untried),
}

/// One thing a hand does.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "does", rename_all = "lowercase")]
pub enum Hand {
    /// Make this object, which carries the mark.
    Make {
        /// The object, whole.
        object: Value,
    },
    /// End one thing that was found.
    Remove {
        /// Its kind.
        kind: String,
        /// Where it is, unless it is in no namespace.
        namespace: Option<String>,
        /// What it is called there.
        name: String,
    },
    /// Try these roads from where this maker runs, which nothing closes.
    Try {
        /// The roads, as they were tried inside.
        roads: Vec<String>,
        /// The machine on which they were tried.
        host: Option<String>,
        /// What is inside, which nobody may reach from here.
        inward: Vec<Inward>,
        /// When they were tried inside, in seconds.
        ended: Option<u64>,
    },
}

/// A pod of an environment, as it is asked for from outside.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Inward {
    /// What it is called.
    pub name: String,
    /// Its address and a port. Nothing has to listen there: a refusal is an
    /// answer too.
    pub at: std::net::SocketAddr,
}

/// What an environment needs next.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Next {
    /// Where in its life it is.
    pub state: String,
    /// The one thing it waits for, or why it ends.
    pub step: String,
    /// What is done now.
    pub hands: Vec<Hand>,
}

/// All that is known when the next step is decided. The program reads no
/// clock, so the time is in here too.
#[derive(Clone, Debug, Serialize)]
pub struct Facts {
    /// The declaration, as the API holds it.
    pub environment: Value,
    /// Where it was when it was last seen.
    pub state: String,
    /// What it waited for then.
    pub step: String,
    /// How many seconds it has been there.
    #[serde(rename = "for")]
    pub in_state: u64,
    /// The time, in seconds.
    pub now: u64,
    /// When it ends, in seconds.
    pub until: u64,
    /// When it ends, as it is written on what is made.
    pub until_text: String,
    /// All that carries its mark.
    pub found: Vec<Found>,
    /// Whether an environment is closed to all that is not in it.
    pub edge: Edge,
    /// How the roads out of an airgapped one are tried.
    pub tries: Tries,
    /// When the last try of its roads ended that was counted, in seconds.
    pub counted: Option<u64>,
}

/// How the roads out of an environment are tried.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Tries {
    /// The image of this program, which tries them from inside. A maker that
    /// was not told it raises no environment with an airgap.
    pub image: String,
    /// How many seconds an answer may take.
    pub within: u64,
    /// The roads. With none, an airgap is closed and nobody tried it.
    pub roads: Vec<Road>,
    /// The port at which something inside answers before a road is tried.
    pub inside: u16,
    /// What follows when a road is shut even where nothing closes it.
    pub unshown: Unshown,
    /// How many seconds after a try the roads are tried again. Zero: once.
    pub again: u64,
}

/// What follows when a road that is shut inside was shut outside too, so the
/// try of it proves nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Unshown {
    /// The environment goes on, and says which road that is.
    #[default]
    Tell,
    /// Nothing starts until every road was seen open from outside.
    Wait,
}

impl std::str::FromStr for Unshown {
    type Err = &'static str;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "tell" => Ok(Self::Tell),
            "wait" => Ok(Self::Wait),
            _ => Err("--unshown is tell or wait"),
        }
    }
}

impl Default for Tries {
    fn default() -> Self {
        Self {
            image: String::new(),
            within: 3,
            roads: Vec::new(),
            inside: 8099,
            unshown: Unshown::default(),
            again: 300,
        }
    }
}

/// Whether an environment is closed to all that is not in it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Edge {
    /// Its pods reach each other, and learn no name but their own.
    #[default]
    Closed,
    /// Its pods are as any other pod of the system.
    Open,
}

impl std::str::FromStr for Edge {
    type Err = &'static str;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "closed" => Ok(Self::Closed),
            "open" => Ok(Self::Open),
            _ => Err("--edge is closed or open"),
        }
    }
}

/// The program that decides. It is loaded with nothing it may reach.
#[derive(Clone)]
pub struct Rules(BlueWorker);

impl Rules {
    /// Load the program.
    ///
    /// # Errors
    /// When it does not load.
    pub fn load() -> Result<Self, MakerError> {
        BlueWorker::start("environment", ENTRY, FILES)
            .map(Self)
            .map_err(MakerError::Rules)
    }

    /// What comes next.
    ///
    /// # Errors
    /// When the program does not answer, or not with a step.
    pub async fn next(&self, facts: &Facts) -> Result<Next, MakerError> {
        let facts = serde_json::to_string(facts).map_err(|e| MakerError::Rules(e.to_string()))?;
        self.0
            .ask("environment::decide", facts)
            .await
            .map_err(MakerError::Rules)
    }

    /// The definition of the kind `Environment`.
    ///
    /// # Errors
    /// When the program does not answer.
    pub async fn definition(&self) -> Result<Value, MakerError> {
        self.0
            .ask("environment::definition", String::new())
            .await
            .map_err(MakerError::Rules)
    }
}

/// Raises environments through one API.
pub struct Maker<C> {
    client: C,
    rules: Rules,
    edge: Edge,
    tries: Tries,
}

impl<C: KubeClient> Maker<C> {
    /// A maker that asks `rules` and works through `client`.
    pub fn new(client: C, rules: Rules) -> Self {
        Self {
            client,
            rules,
            edge: Edge::Closed,
            tries: Tries::default(),
        }
    }

    /// The same maker, which tries the roads out like this.
    #[must_use]
    pub fn with_tries(mut self, tries: Tries) -> Self {
        self.tries = tries;
        self
    }

    /// The same maker, whose environments have this edge.
    #[must_use]
    pub const fn with_edge(mut self, edge: Edge) -> Self {
        self.edge = edge;
        self
    }

    /// Take every environment one step further. One that can not go on does
    /// not hold up the others.
    ///
    /// # Errors
    /// When the environments can not be listed.
    pub async fn pass(
        &self,
        now: SystemTime,
    ) -> Result<Vec<(String, Result<Next, MakerError>)>, MakerError> {
        let all = self
            .client
            .list::<Thing<Environment>>(None, &ListOptions::default())
            .await?;
        let mut steps = Vec::with_capacity(all.items.len());
        for environment in all.items {
            let name = environment.text("/metadata/name").to_owned();
            steps.push((name, self.step(environment, now).await));
        }
        Ok(steps)
    }

    async fn step(
        &self,
        environment: Thing<Environment>,
        now: SystemTime,
    ) -> Result<Next, MakerError> {
        let uid = environment.text("/metadata/uid").to_owned();
        if uid.is_empty() {
            return Err(MakerError::Lacks("uid"));
        }
        let now = seconds(now);
        let until = ends_at(&environment)?;
        let was = environment.text("/status/state");
        let since = at(environment.text("/status/since"));
        let facts = Facts {
            state: if was.is_empty() { "wanted" } else { was }.to_owned(),
            step: environment.text("/status/step").to_owned(),
            in_state: since.map_or(0, |since| now.saturating_sub(since)),
            now,
            until,
            until_text: stamp(until),
            found: kinds::look(&self.client, &uid).await?,
            environment: environment.value().clone(),
            edge: self.edge,
            tries: self.tries.clone(),
            counted: at(environment.text("/status/airgap/at")),
        };
        let next = self.rules.next(&facts).await?;
        let mut did = Did::default();
        for hand in &next.hands {
            if let Err(why) = self.act(hand, &facts.found, &mut did).await {
                did.trouble = Some(why.to_string());
                break;
            }
        }
        self.tell(&environment, &facts, &next, did).await?;
        Ok(next)
    }

    async fn act(&self, hand: &Hand, found: &[Found], did: &mut Did) -> Result<(), MakerError> {
        match hand {
            Hand::Make { object } => Ok(kinds::make(&self.client, object).await?),
            Hand::Try {
                roads,
                host,
                inward,
                ended,
            } => {
                let roads = roads
                    .iter()
                    .map(|road| road.parse())
                    .collect::<Result<Vec<Road>, _>>()?;
                let within = Duration::from_secs(self.tries.within);
                let outside = roads::tried(&roads, within, host.as_deref()).await?;
                let mut reached = Vec::new();
                for one in inward {
                    if roads::reached(one.at, within).await {
                        reached.push(one.name.clone());
                    }
                }
                did.tried = Some(Counted {
                    outside,
                    reached,
                    at: ended.unwrap_or_default(),
                });
                Ok(())
            }
            Hand::Remove {
                kind,
                namespace,
                name,
            } => {
                let thing = found.iter().find(|thing| {
                    (&thing.kind, &thing.namespace, &thing.name) == (kind, namespace, name)
                });
                match thing {
                    Some(thing) => Ok(kinds::remove(&self.client, thing).await?),
                    None => Ok(()),
                }
            }
        }
    }

    /// Say what was seen and what comes next, when that is news.
    async fn tell(
        &self,
        environment: &Thing<Environment>,
        facts: &Facts,
        next: &Next,
        did: Did,
    ) -> Result<(), KubeError> {
        let since = match environment.text("/status/since") {
            since if !since.is_empty() && facts.state == next.state => since.to_owned(),
            _ => stamp(facts.now),
        };
        let made: Vec<Value> = facts
            .found
            .iter()
            .map(|thing| json!({"kind": thing.kind, "namespace": thing.namespace, "name": thing.name}))
            .map(without_nulls)
            .collect();
        let ending = ["removing", "gone"].contains(&next.state.as_str());
        let looked = ending.then(|| {
            json!({
                "mark": ([MARK, "=", environment.text("/metadata/uid")].concat()),
                "kinds": kinds::MADE,
                "left": made.len(),
            })
        });
        let mut status = json!({
            "state": next.state,
            "since": since,
            "step": next.step,
            "trouble": did.trouble,
            "until": facts.until_text,
            "made": made,
            "looked": looked,
        });
        if let Some(tried) = did.tried {
            let roads: Vec<Value> = tried
                .outside
                .iter()
                .map(|one| json!({"road": one.road, "outside": one.word()}))
                .collect();
            status["airgap"] = json!({
                "tried": roads,
                "reached": tried.reached,
                "at": stamp(tried.at),
            });
        }
        let held = &environment.value()["status"];
        let news = status
            .as_object()
            .is_some_and(|said| said.iter().any(|(part, value)| held[part] != *value));
        if news {
            self.client
                .patch_status::<Thing<Environment>>(
                    None,
                    environment.text("/metadata/name"),
                    &Patch::Merge(json!({ "status": status })),
                )
                .await?;
        }
        Ok(())
    }
}

/// What came of the hands of one step.
#[derive(Default)]
struct Did {
    trouble: Option<String>,
    tried: Option<Counted>,
}

/// A try of the roads, from both sides.
struct Counted {
    outside: Vec<Tried>,
    reached: Vec<String>,
    at: u64,
}

fn without_nulls(mut object: Value) -> Value {
    if let Some(parts) = object.as_object_mut() {
        parts.retain(|_, part| !part.is_null());
    }
    object
}

fn seconds(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs()
}

fn at(text: &str) -> Option<u64> {
    parse_rfc3339_system_time(text).map(seconds)
}

fn stamp(at: u64) -> String {
    i64::try_from(at)
        .ok()
        .and_then(epoch_to_rfc3339_utc)
        .unwrap_or_default()
}

fn ends_at(environment: &Thing<Environment>) -> Result<u64, MakerError> {
    let asked_for = parse_rfc3339_system_time(environment.text("/metadata/creationTimestamp"))
        .ok_or(MakerError::Lacks("time at which it was asked for"))?;
    let lasts = length(environment.text("/spec/ends")).ok_or(MakerError::Lacks("end"))?;
    Ok(seconds(asked_for).saturating_add(lasts))
}

fn length(text: &str) -> Option<u64> {
    let unit = match text.chars().last()? {
        'm' => 60,
        'h' => 3_600,
        'd' => 86_400,
        _ => return None,
    };
    let count: u64 = text[..text.len() - 1].parse().ok()?;
    count.checked_mul(unit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_length_of_time_is_a_number_and_a_unit() {
        assert_eq!(length("30m"), Some(1_800));
        assert_eq!(length("2h"), Some(7_200));
        assert_eq!(length("1d"), Some(86_400));
        for not in ["", "h", "2", "2w", "-1h", "2é"] {
            assert_eq!(length(not), None, "{not}");
        }
    }
}
