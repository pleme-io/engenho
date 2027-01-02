//! What one system offers another.
//!
//! News is always the whole list of what is offered to one neighbour, with a
//! number that only rises, signed under the key the neighbour proved. So
//! nothing depends on the road: a list that was lost is told again, one told
//! twice changes nothing, and one that comes late has an old number.
//!
//! An object is offered when it is marked so, when its kind is one that can be
//! offered, and when the terms of the tie give that kind. What is told of it is
//! made here field by field, so a field nobody thought of stays at home.

use std::collections::{BTreeMap, BTreeSet};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chrono::{DateTime, Utc};
use ed25519_dalek::{Signature, Signer as _, VerifyingKey};
use engenho_controllers::{ControllerError, Effect, ReconcileReport, owner_ref_for};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{ResourceKey, StoreMesh};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::neighbours::Us;
use crate::own_kinds::{OWN_API, OWN_GROUP, OwnKind, VERSION};
use crate::signing_key::{Grant, read_line, stands};
use crate::tie::{State, Terms};

pub(crate) const NEWS: &str = "News";
pub(crate) const OFFER: &str = "Offer";

/// The label by which an object is offered.
const OFFERED: &str = "engenho.io/offered";

/// The most that is told at once. An object has a size, and so has a road.
const NEWS_BYTES: usize = 262_144;

/// A kind that can be offered, and what is told of one.
struct Offerable {
    /// As `lets` names it.
    plural: &'static str,
    group: &'static str,
    kind: &'static str,
    says: fn(&Value) -> Value,
}

const OFFERABLE: &[Offerable] = &[Offerable {
    plural: "services",
    group: "",
    kind: "Service",
    says: of_a_service,
}];

fn of_a_service(service: &Value) -> Value {
    let ports = service["spec"]["ports"].as_array();
    let port = |port: &Value| {
        json!({
            "name": port["name"].as_str().unwrap_or_default(),
            "port": port["port"],
            "protocol": port["protocol"].as_str().unwrap_or("TCP"),
        })
    };
    json!({"ports": ports.into_iter().flatten().map(port).collect::<Vec<_>>()})
}

/// One thing that is offered.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Place {
    kind: String,
    namespace: String,
    name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Told {
    #[serde(flatten)]
    place: Place,
    says: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct List {
    from: String,
    to: String,
    signer: Grant,
    /// Later than every list before it.
    number: u64,
    offers: Vec<Told>,
}

/// A list as it is carried. What is signed is the text, byte for byte.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct News {
    from: String,
    to: String,
    word: String,
    proof: String,
}

fn statement(word: &str) -> String {
    ["engenho.io/v1 news\n", word].concat()
}

impl News {
    fn say(us: &Us, list: &List) -> Result<Self, serde_json::Error> {
        let word = serde_json::to_string(list)?;
        Ok(Self {
            from: list.from.clone(),
            to: list.to.clone(),
            proof: B64.encode(us.key.sign(statement(&word).as_bytes()).to_bytes()),
            word,
        })
    }

    fn list(&self) -> Option<List> {
        serde_json::from_str(&self.word).ok()
    }

    /// The list of the system `from` with this founding key, for `us`.
    fn fits(
        &self,
        (founding, from): &(VerifyingKey, String),
        us: &str,
        now: DateTime<Utc>,
    ) -> Result<List, String> {
        let list = self.list().ok_or("its news can not be read")?;
        if [&self.from, &list.from] != [from; 2] || self.to != us || list.to != us {
            return Err("its news is between two other systems".into());
        }
        stands(from, founding, &list.signer, now)
            .map_err(|why| ["the key it signs news with: ", why].concat())?;
        let proof = B64
            .decode(&self.proof)
            .ok()
            .and_then(|bytes| Signature::from_slice(&bytes).ok())
            .ok_or("its news is not signed")?;
        read_line(&list.signer.key)?
            .verify_strict(statement(&self.word).as_bytes(), &proof)
            .map_err(|_| "its news was changed on the way")?;
        Ok(list)
    }
}

/// What may be offered here now, by the kind that `lets` names.
pub(crate) async fn offered(store: &StoreMesh) -> BTreeMap<&'static str, Vec<Value>> {
    let mut all = BTreeMap::new();
    for one in OFFERABLE {
        let held = store.list(one.group, "v1", one.kind, None).await;
        let marked = held
            .into_iter()
            .map(|(_, object)| object)
            .filter(|object| object["metadata"]["labels"][OFFERED] == "true")
            .collect();
        all.insert(one.plural, marked);
    }
    all
}

fn told(all: &BTreeMap<&'static str, Vec<Value>>, gives: &BTreeSet<String>) -> Vec<Told> {
    let given = OFFERABLE.iter().filter(|one| gives.contains(one.plural));
    let mut told: Vec<Told> = given
        .flat_map(|one| {
            let text = |object: &Value, field: &str| {
                object["metadata"][field]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            };
            let held = all.get(one.plural).into_iter().flatten();
            held.map(move |object| Told {
                place: Place {
                    kind: one.plural.into(),
                    namespace: text(object, "namespace"),
                    name: text(object, "name"),
                },
                says: (one.says)(object),
            })
        })
        .collect();
    told.sort_by(|a, b| a.place.cmp(&b.place));
    told
}

/// Our news for one neighbour, and why it is not told. What was said before is
/// said again as it was while nothing changed, so it keeps its number.
pub(crate) fn says(
    us: Result<&Us, &str>,
    to: &str,
    terms: Option<&Terms>,
    state: State,
    all: &BTreeMap<&'static str, Vec<Value>>,
    before: Option<News>,
    now: DateTime<Utc>,
) -> Result<(Option<News>, Option<String>), serde_json::Error> {
    let (Ok(us), Some(terms), State::Open) = (us, terms, state) else {
        return Ok((None, None));
    };
    let offers = told(all, &terms.gives);
    let last = before.as_ref().and_then(News::list);
    if let (Some(before), Some(last)) = (&before, &last)
        && last.offers == offers
        && last.signer == us.grant
    {
        return Ok((Some(before.clone()), None));
    }
    let clock = u64::try_from(now.timestamp_millis()).unwrap_or_default();
    let list = List {
        from: us.id.clone(),
        to: to.to_owned(),
        signer: us.grant.clone(),
        number: last.map_or(clock, |last| clock.max(last.number + 1)),
        offers,
    };
    let news = News::say(us, &list)?;
    if news.word.len() > NEWS_BYTES {
        let why = [
            "what is offered is longer than ",
            &NEWS_BYTES.to_string(),
            " bytes: it is not told",
        ];
        return Ok((before, Some(why.concat())));
    }
    Ok((Some(news), None))
}

/// What is shown of the offers of one neighbour.
pub(crate) struct Hears<'a> {
    /// The neighbour, as it is held here.
    pub neighbour: &'a Value,
    pub named: &'a str,
    pub founded: &'a (VerifyingKey, String),
    pub us: Option<&'a str>,
    pub terms: Option<&'a Terms>,
    pub state: State,
}

/// What came of hearing it, for the status of the neighbour.
#[derive(Debug, Default)]
pub(crate) struct Heard {
    /// The number of the list that is shown.
    pub number: Option<u64>,
    /// Why the newest word is not.
    pub refused: Option<String>,
}

fn name_of(neighbour: &str, place: &Place) -> String {
    [neighbour, &place.kind, &place.namespace, &place.name].join(".")
}

/// Show what a neighbour offers, and nothing that it no longer does. While the
/// tie is quiet it stays and says that it is old; when it closes it goes.
pub(crate) async fn hear(
    store: &StoreMesh,
    hears: Hears<'_>,
    now: DateTime<Utc>,
    report: &mut ReconcileReport,
) -> Result<Heard, ControllerError> {
    let Hears {
        neighbour,
        named,
        founded,
        us,
        terms,
        state,
    } = hears;
    let mut heard = Heard {
        number: neighbour["status"]["news"]["heard"].as_u64(),
        refused: None,
    };
    let at = ResourceKey::cluster_scoped(OWN_GROUP, VERSION, NEWS, &founded.1);
    let came = store.get(&at).await;
    let news: Option<News> = came
        .as_ref()
        .and_then(|news| serde_json::from_value(news["spec"].clone()).ok());
    let mut list = None;
    if let (Some(us), Some(news)) = (us, news) {
        match news.fits(founded, us, now) {
            Err(why) => heard.refused = Some(why),
            Ok(said) if heard.number.is_some_and(|last| said.number < last) => {
                heard.refused = Some("its news is older than what it told before".into());
            }
            Ok(said) => {
                heard.number = Some(said.number);
                list = Some(said);
            }
        }
    }
    let held: Vec<(ResourceKey, Value)> = store
        .list(OWN_GROUP, VERSION, OFFER, None)
        .await
        .into_iter()
        .filter(|(_, offer)| offer["spec"]["neighbour"] == named)
        .collect();
    let stays = matches!(state, State::Open | State::Quiet);
    if stays && list.is_none() {
        // What was believed before is still what it offers.
        mark(store, &held, state, report).await?;
        return Ok(heard);
    }
    let takes = terms.map(|terms| &terms.takes);
    let offers = list.filter(|_| stays).map(|list| list.offers);
    let shown: BTreeMap<String, Told> = offers
        .into_iter()
        .flatten()
        .filter(|told| takes.is_some_and(|takes| takes.contains(&told.place.kind)))
        .map(|told| (name_of(named, &told.place), told))
        .collect();
    for (key, _) in &held {
        if !shown.contains_key(&key.name) {
            let gone = ResourceCommand::delete_now(key.clone(), None, Reason::Controller);
            report.record(Effect::of(store.propose(gone).await?.op));
        }
    }
    let owner = owner_ref_for(neighbour, OWN_API, "Neighbour").map(|owner| owner.to_value());
    for (name, told) in shown {
        let before = held.iter().find(|(key, _)| key.name == name);
        let spec = json!({
            "neighbour": named,
            "from": founded.1,
            "kind": told.place.kind,
            "namespace": told.place.namespace,
            "name": told.place.name,
            "says": told.says,
        });
        if before.is_some_and(|(_, offer)| offer["spec"] == spec) {
            continue;
        }
        let key = ResourceKey::cluster_scoped(OWN_GROUP, VERSION, OFFER, &name);
        let offer = json!({
            "apiVersion": OWN_API, "kind": OFFER,
            "metadata": {"name": name, "ownerReferences": owner.iter().collect::<Vec<_>>()},
            "spec": spec,
            "status": {"state": age(state)},
        });
        let put = ResourceCommand::put(key, offer, Reason::Controller);
        report.record(Effect::of(store.propose(put).await?.op));
    }
    let same: Vec<(ResourceKey, Value)> = store
        .list(OWN_GROUP, VERSION, OFFER, None)
        .await
        .into_iter()
        .filter(|(_, offer)| offer["spec"]["neighbour"] == named)
        .collect();
    mark(store, &same, state, report).await?;
    Ok(heard)
}

const fn age(state: State) -> &'static str {
    match state {
        State::Open => "fresh",
        _ => "old",
    }
}

/// Say of each offer whether its maker is still heard.
async fn mark(
    store: &StoreMesh,
    held: &[(ResourceKey, Value)],
    state: State,
    report: &mut ReconcileReport,
) -> Result<(), ControllerError> {
    for (key, offer) in held {
        if offer["status"]["state"] != age(state) {
            let status = json!({"status": {"state": age(state)}});
            let patch = ResourceCommand::patch(key.clone(), status, Reason::Controller);
            report.record(Effect::of(store.propose(patch).await?.op));
        }
    }
    Ok(())
}

pub(crate) fn kinds() -> [OwnKind; 2] {
    let word = |most: usize| json!({"type": "string", "maxLength": most});
    [
        OwnKind {
            kind: NEWS,
            plural: "news",
            shape: 1,
            columns: &[("To", ".spec.to")],
            spec: news_schema(),
            status: json!({"type": "object"}),
            rules: json!([{
                "rule": "self.metadata.name == self.spec.from",
                "message": "news is named by the id of the system it is from"
            }]),
        },
        OwnKind {
            kind: OFFER,
            plural: "offers",
            shape: 1,
            columns: &[
                ("From", ".spec.neighbour"),
                ("Kind", ".spec.kind"),
                ("Namespace", ".spec.namespace"),
                ("Name", ".spec.name"),
                ("State", ".status.state"),
            ],
            spec: json!({
                "type": "object",
                "description": "What a neighbour offers, in its own words. It is the neighbour's and never ours: nothing here follows from it until somebody uses it.",
                "required": ["neighbour", "from", "kind", "name"],
                "properties": {
                    "neighbour": {"type": "string", "description": "Our name for whose it is."},
                    "from": {"type": "string", "description": "The id of that system."},
                    "kind": (word(128)),
                    "namespace": (word(253)),
                    "name": (word(253)),
                    "says": {
                        "type": "object",
                        "description": "What it says of it.",
                        "x-kubernetes-preserve-unknown-fields": true
                    }
                }
            }),
            status: json!({
                "type": "object",
                "properties": {
                    "state": {
                        "type": "string", "enum": ["fresh", "old"],
                        "description": "Old: its maker is not heard now. It goes when the tie closes."
                    }
                }
            }),
            rules: json!([]),
        },
    ]
}

/// News as it is carried.
pub(crate) fn news_schema() -> Value {
    let word = |most: usize| json!({"type": "string", "maxLength": most});
    json!({
        "type": "object",
        "required": ["from", "to", "word", "proof"],
        "properties": {
            "from": (word(64)),
            "to": (word(64)),
            "word": {
                "type": "string", "maxLength": NEWS_BYTES,
                "description": "All that is offered, as JSON. The proof is over this text, byte for byte."
            },
            "proof": (word(100))
        }
    })
}

#[cfg(test)]
mod tests {
    use engenho_types::state_class::{STORED_KINDS, StateClass};

    use super::*;

    #[test]
    fn no_kind_that_holds_secrets_can_be_offered() {
        for one in OFFERABLE {
            let class = STORED_KINDS
                .iter()
                .find(|known| (known.group, known.kind) == (one.group, one.kind))
                .map(|known| known.class);
            assert!(class.is_some(), "{} has no class", one.kind);
            assert_ne!(class, Some(StateClass::IdentityAndSecrets), "{}", one.kind);
        }
    }

    #[test]
    fn what_is_told_of_a_service_is_its_ports_and_nothing_else() {
        let service = json!({
            "metadata": {
                "name": "web", "namespace": "shop",
                "labels": {"engenho.io/offered": "true", "team": "x"},
                "annotations": {"note": "a password"}
            },
            "spec": {
                "selector": {"app": "web"}, "clusterIP": "10.96.0.9",
                "ports": [{"port": 80, "targetPort": 8080, "nodePort": 30080}]
            }
        });
        let all = BTreeMap::from([("services", vec![service])]);
        let list = told(&all, &BTreeSet::from(["services".into(), "secrets".into()]));
        assert_eq!(
            serde_json::to_value(&list).unwrap(),
            json!([{
                "kind": "services", "namespace": "shop", "name": "web",
                "says": {"ports": [{"name": "", "port": 80, "protocol": "TCP"}]}
            }])
        );
        assert!(told(&all, &BTreeSet::from(["pods".into()])).is_empty());
    }
}
