//! Two systems are neighbours only when both say so.
//!
//! Each names the other by its founding key, in a `Neighbour`. Each then has
//! a word for the other in `status.hello`: what it can read, what it lets out
//! and in, a question, and the answer to the question the other asked last,
//! signed with the key its founding key granted. Whoever carries it puts it in the other system as a
//! `Hello` named by the id it is from. No road is trusted: a word is believed
//! for its signature, and a tie for an answer to our own question (`tie.rs`).

use std::collections::BTreeSet;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chrono::{DateTime, TimeDelta, Utc};
use ed25519_dalek::{Signature, Signer as _, SigningKey, VerifyingKey};
use engenho_apiserver::{ProofSeen, TieSeen};
use engenho_controllers::{
    ConditionStatus, ConditionUpsert, ControllerError, DesiredCondition, Effect, ReconcileReport,
    owner_ref_for, upsert_condition,
};
use engenho_store::command::{Reason, ResourceCommand};
use engenho_store::{ResourceKey, StoreMesh};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::known_as::{KEY_LINE, founded_by};
use crate::own_kinds::{OWN_API, OWN_GROUP, OwnKind, VERSION, say};
use crate::signing_key::{Grant, read_line, stands};
use crate::tie::{Brings, Lets, Life, Said, State, Terms, Tie};

const NEIGHBOUR: &str = "Neighbour";
const HELLO: &str = "Hello";

/// The shapes of what one system tells another that this engenho can read.
pub(crate) const READS: [u32; 1] = [1];

/// This system, once it can speak.
pub(crate) struct Us {
    pub id: String,
    pub grant: Grant,
    pub key: SigningKey,
    /// What kind of system it is.
    pub kind: String,
    pub reads: BTreeSet<u32>,
}

/// What one system says to one other. A part that is not known is passed
/// over, so an older engenho reads the word of a newer one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Word {
    from: String,
    to: String,
    signer: Grant,
    question: String,
    /// The last question of the other. Empty while none was heard.
    answers: String,
    /// Why the word of the other does not fit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refuses: Option<String>,
    #[serde(flatten)]
    brings: Brings,
}

/// A word as it is carried. What is signed is the text, byte for byte, so
/// also a part the reader does not know is held by the proof.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Hello {
    from: String,
    to: String,
    word: String,
    proof: String,
}

/// The longest question that is answered, since it is said back.
const QUESTION: usize = 64;
const HELLO_BYTES: usize = 32_768;

fn statement(word: &str) -> String {
    ["engenho.io/v1 hello\n", word].concat()
}

impl Hello {
    fn say(key: &SigningKey, word: &Word) -> Result<Self, serde_json::Error> {
        let text = serde_json::to_string(word)?;
        Ok(Self {
            from: word.from.clone(),
            to: word.to.clone(),
            proof: B64.encode(key.sign(statement(&text).as_bytes()).to_bytes()),
            word: text,
        })
    }

    /// The word of the system `from` with this founding key, for us, or why
    /// it does not fit.
    fn fits(
        &self,
        (founding, from): &(VerifyingKey, String),
        us: &Us,
        now: DateTime<Utc>,
    ) -> Result<Word, String> {
        let word: Word =
            serde_json::from_str(&self.word).map_err(|_| "its hello can not be read")?;
        if [&self.from, &word.from] != [from; 2] || [&self.to, &word.to] != [&us.id; 2] {
            return Err("its hello is between two other systems".into());
        }
        stands(from, founding, &word.signer, now)
            .map_err(|why| ["the key it signs with: ", why].concat())?;
        let proof = B64
            .decode(&self.proof)
            .ok()
            .and_then(|bytes| Signature::from_slice(&bytes).ok())
            .ok_or("its hello is not signed")?;
        read_line(&word.signer.key)?
            .verify_strict(statement(&self.word).as_bytes(), &proof)
            .map_err(|_| "its hello was changed on the way")?;
        if word.question.len() > QUESTION {
            return Err("its question is too long".into());
        }
        if us.reads.is_disjoint(&word.brings.reads) {
            return Err([
                "there is no shape that both can read: it reads ",
                &list(&word.brings.reads),
                ", and this system ",
                &list(&us.reads),
            ]
            .concat());
        }
        Ok(word)
    }
}

fn list<T: ToString>(of: &BTreeSet<T>) -> String {
    let words: Vec<String> = of.iter().map(T::to_string).collect();
    if words.is_empty() {
        "nothing".into()
    } else {
        words.join(", ")
    }
}

/// What systems of one type may be told and may tell. Without a type it is
/// for all that no other names.
#[derive(Clone, Debug, Default, Deserialize)]
struct ForType {
    #[serde(rename = "type")]
    kind: Option<String>,
    #[serde(flatten)]
    lets: Lets,
}

/// What may be told, as we declared it.
#[derive(Clone, Debug, Default)]
struct Policy {
    /// For this neighbour alone. It goes before every type.
    own: Option<Lets>,
    types: Vec<ForType>,
}

impl Policy {
    fn of(system: &Value, neighbour: &Value) -> Self {
        Self {
            own: serde_json::from_value(neighbour["spec"]["lets"].clone()).unwrap_or_default(),
            types: read(&system["spec"]["lets"]),
        }
    }

    fn with(&self, kind: Option<&str>) -> Lets {
        let said = |one: &&ForType| one.kind.is_some() && one.kind.as_deref() == kind;
        let default = || self.types.iter().find(|one| one.kind.is_none());
        let by_type = || self.types.iter().find(said).or_else(default);
        let own = self.own.as_ref();
        own.or_else(|| by_type().map(|one| &one.lets))
            .cloned()
            .unwrap_or_default()
    }
}

/// What we declared of one neighbour.
#[derive(Clone, Debug)]
struct Declared {
    founded: (VerifyingKey, String),
    lets: Policy,
    life: Life,
}

/// Whether two systems can work together, by the last word of the other.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Fits {
    /// There is no word to go by.
    Unheard(String),
    Refused(String),
    /// It says that ours does not fit.
    RefusedThere(String),
    Yes,
}

impl Fits {
    fn why(&self) -> Option<&str> {
        match self {
            Self::Unheard(why) | Self::Refused(why) | Self::RefusedThere(why) => Some(why),
            Self::Yes => None,
        }
    }
}

/// One look at one neighbour.
struct Look {
    tie: Tie,
    fits: Fits,
    terms: Option<Terms>,
    /// Our word for it.
    says: Option<Hello>,
}

fn look(
    us: Result<&Us, &str>,
    declared: &Declared,
    before: &Tie,
    heard: Option<&Hello>,
    now: DateTime<Utc>,
    question: impl FnOnce() -> String,
) -> Result<Look, serde_json::Error> {
    let id = &declared.founded.1;
    let us = us.and_then(|us| {
        if us.id == *id {
            Err("that is this system")
        } else {
            Ok(us)
        }
    });
    let (word, fits) = match (us, heard) {
        (Err(why), _) => (None, Fits::Unheard(why.into())),
        (Ok(_), None) => (None, Fits::Unheard("it said nothing here yet".into())),
        (Ok(us), Some(hello)) => match hello.fits(&declared.founded, us, now) {
            Err(why) => (None, Fits::Refused(why)),
            Ok(word) => {
                let fits = word.refuses.as_ref().map_or(Fits::Yes, |why| {
                    let why: String = why.chars().take(200).collect();
                    Fits::RefusedThere(["it refuses this system: ", &why].concat())
                });
                (Some(word), fits)
            }
        },
    };
    // A refusal is about their word and never about their refusal, or two
    // that once refused each other would do so for ever.
    let refuses = match &fits {
        Fits::Refused(why) => Some(why.clone()),
        _ => None,
    };
    let said = match (&word, fits.why()) {
        (Some(word), None) => Ok(Said {
            answers: word.answers.clone(),
            brings: word.brings.clone(),
        }),
        (_, why) => Err(why.unwrap_or_default().to_owned()),
    };
    let tie = before.at(said, declared.life, now, question);
    let ours = |theirs: Option<&Brings>| {
        us.ok().map(|us| Brings {
            kind: Some(us.kind.clone()),
            reads: us.reads.clone(),
            lets: declared
                .lets
                .with(theirs.and_then(|theirs| theirs.kind.as_deref())),
        })
    };
    let proven = tie.brought.as_ref();
    let now = word.as_ref().map(|word| &word.brings).or(proven);
    let says = match (us, ours(now), &tie.asked) {
        (Ok(us), Some(brings), Some(asked)) => Some(Hello::say(
            &us.key,
            &Word {
                from: us.id.clone(),
                to: id.clone(),
                signer: us.grant.clone(),
                question: asked.question.clone(),
                answers: word.map(|word| word.question).unwrap_or_default(),
                refuses,
                brings,
            },
        )?),
        _ => None,
    };
    Ok(Look {
        terms: ours(proven).and_then(|ours| tie.terms(&ours)),
        tie,
        fits,
        says,
    })
}

fn hello_schema() -> Value {
    let word = |most: usize| json!({"type": "string", "maxLength": most});
    json!({
        "type": "object",
        "required": ["from", "to", "word", "proof"],
        "properties": {
            "from": (word(64)),
            "to": (word(64)),
            "word": {
                "type": "string", "maxLength": HELLO_BYTES,
                "description": "What it says, as JSON. The proof is over this text, byte for byte."
            },
            "proof": (word(100))
        }
    })
}

fn names(says: &str) -> Value {
    json!({
        "type": "array", "maxItems": 64, "default": [],
        "x-kubernetes-list-type": "set",
        "items": {
            "type": "string", "maxLength": 128,
            "pattern": "^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$"
        },
        "description": says
    })
}

fn lets_schema(says: &str, more: Value) -> Value {
    let mut parts = json!({
        "out": (names("What this system may tell, each by its name as in services or deployments.apps.")),
        "in": (names("What this system will hear."))
    });
    for (name, part) in more.as_object().into_iter().flatten() {
        parts[name] = part.clone();
    }
    json!({"type": "object", "description": says, "properties": parts})
}

/// What a system lets systems of each type.
pub(crate) fn types_schema() -> Value {
    json!({
        "type": "array",
        "maxItems": 64,
        "description": "What may be told to a neighbour that has no lets of its own, by the type it says it is. The first entry that names the type counts; the one without a type is for every type that no entry names, also one nobody here ever heard of. Anyone may say any type, so let a type have no more than any neighbour may.",
        "items": (lets_schema("What systems of one type may be told and may tell.", json!({
            "type": {
                "type": "string", "maxLength": 63,
                "pattern": "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"
            }
        })))
    })
}

pub(crate) fn kinds() -> [OwnKind; 2] {
    let life = Life::default();
    let seconds = |given: u32, says: &str| {
        json!({
            "type": "integer", "format": "int64", "minimum": 1, "maximum": 31_536_000,
            "default": given, "description": says
        })
    };
    [
        OwnKind {
            kind: NEIGHBOUR,
            plural: "neighbours",
            shape: 4,
            columns: &[
                ("State", ".status.tie.state"),
                ("Id", ".status.id"),
                ("Type", ".status.tie.brought.type"),
                ("Proven", ".status.tie.provenAt"),
                ("Wears", ".status.conditions[?(@.type=='Wears')].status"),
                ("Fits", ".status.conditions[?(@.type=='Fits')].reason"),
                ("Why", ".status.tie.why"),
            ],
            spec: json!({
                "type": "object",
                "required": ["foundingKey"],
                "properties": {
                    "foundingKey": {
                        "type": "string",
                        "pattern": KEY_LINE,
                        "description": "The public half of its founding key, told by whoever runs it. The name of this object is ours to choose.",
                        "x-kubernetes-validations": [{
                            "rule": "self == oldSelf",
                            "message": "a system with another founding key is another system"
                        }]
                    },
                    "lets": (lets_schema("What may be told. Without it, what the System says for the type of this neighbour. Only what one side lets out and the other lets in is told.", json!({}))),
                    "life": {
                        "type": "object",
                        "default": {},
                        "description": "How long a proof counts, in seconds. A tie that is not proven again wears away.",
                        "properties": {
                            "proveEvery": (seconds(life.prove_every, "A new question is asked this long after the last one.")),
                            "warn": {
                                "type": "integer", "format": "int64", "minimum": 1, "maximum": 31_536_000,
                                "description": "A proof this old is told as worn. Without it, half way between proveEvery and open."
                            },
                            "open": (seconds(life.open, "One proof keeps the tie open for this long.")),
                            "quiet": (seconds(life.quiet, "Then it is quiet for this long: what was given stays, marked old.")),
                            "closing": (seconds(life.closing, "Then it closes for this long: what was given is taken back.")),
                            "proving": (seconds(life.proving, "How long the first answer is waited for."))
                        },
                        "x-kubernetes-validations": [{
                            "rule": "self.open >= 2 * self.proveEvery",
                            "message": "open must be at least twice proveEvery, or one late answer closes the tie"
                        }, {
                            "rule": "!has(self.warn) || (self.warn > self.proveEvery && self.warn < self.open)",
                            "message": "warn must be between proveEvery and open, or it is told always or too late"
                        }]
                    }
                }
            }),
            status: json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Made from its founding key."},
                    "refused": {"type": "string", "description": "Why there is no id."},
                    "hello": (hello_schema()),
                    "news": {
                        "type": "object",
                        "properties": {
                            "says": (crate::news::news_schema()),
                            "heard": {
                                "type": "integer", "format": "int64",
                                "description": "The number of its list that is shown here. An older one is refused."
                            },
                            "refused": {"type": "string", "description": "Why its newest word is not shown."},
                            "untold": {"type": "string", "description": "Why it is not told the newest of ours."}
                        }
                    },
                    "conditions": {
                        "type": "array",
                        "x-kubernetes-list-type": "map",
                        "x-kubernetes-list-map-keys": ["type"],
                        "items": {
                            "type": "object",
                            "required": ["type", "status"],
                            "properties": {
                                "type": {"type": "string"},
                                "status": {"type": "string", "enum": ["True", "False", "Unknown"]},
                                "reason": {"type": "string"},
                                "message": {"type": "string"},
                                "lastTransitionTime": {"type": "string", "format": "date-time"}
                            }
                        }
                    },
                    "terms": {
                        "type": "object",
                        "description": "What the two agreed, worked out again with every proof.",
                        "properties": {
                            "shape": {
                                "type": "integer", "format": "int64",
                                "description": "The newest shape that both can read."
                            },
                            "gives": {"type": "array", "items": {"type": "string"}},
                            "takes": {"type": "array", "items": {"type": "string"}}
                        }
                    },
                    "tie": {
                        "type": "object",
                        "properties": {
                            "state": {
                                "type": "string",
                                "enum": ["apart", "proving", "open", "quiet", "closing"]
                            },
                            "since": {"type": "string"},
                            "why": {"type": "string", "description": "Why it is not open."},
                            "brought": {
                                "type": "object",
                                "description": "What it said with its last proof.",
                                "properties": {
                                    "type": {"type": "string"},
                                    "reads": {"type": "array", "items": {"type": "integer", "format": "int64"}},
                                    "out": {"type": "array", "items": {"type": "string"}},
                                    "in": {"type": "array", "items": {"type": "string"}}
                                }
                            },
                            "asked": {
                                "type": "object",
                                "properties": {
                                    "question": {"type": "string"},
                                    "at": {"type": "string"}
                                }
                            },
                            "provenAt": {
                                "type": "string",
                                "description": "When the newest question it answered had been asked."
                            },
                            "provingSince": {"type": "string"}
                        }
                    }
                }
            }),
            rules: json!([]),
        },
        OwnKind {
            kind: HELLO,
            plural: "hellos",
            shape: 2,
            columns: &[("To", ".spec.to")],
            spec: hello_schema(),
            status: json!({"type": "object"}),
            rules: json!([{
                "rule": "self.metadata.name == self.spec.from",
                "message": "a hello is named by the id of the system it is from"
            }]),
        },
    ]
}

/// Whether the two can work together, and on what.
fn fit(fits: &Fits, terms: Option<&Terms>) -> DesiredCondition {
    use ConditionStatus::{False, True, Unknown};
    let (status, reason) = match (fits, terms) {
        (Fits::Unheard(_), _) => (Unknown, "NotHeard"),
        (Fits::Refused(_), _) => (False, "Refused"),
        (Fits::RefusedThere(_), _) => (False, "RefusedThere"),
        (Fits::Yes, None) => (True, "NotProven"),
        (Fits::Yes, Some(terms)) if terms.gives.is_empty() && terms.takes.is_empty() => {
            (True, "NothingToTell")
        }
        (Fits::Yes, Some(_)) => (True, "Agreed"),
    };
    let message = match (fits.why(), terms) {
        (Some(why), _) => why.to_owned(),
        (None, Some(terms)) => [
            "gives ",
            &list(&terms.gives),
            "; takes ",
            &list(&terms.takes),
        ]
        .concat(),
        (None, None) => String::new(),
    };
    DesiredCondition {
        condition_type: "Fits",
        status,
        reason,
        message,
    }
}

/// What anyone may wait for: that it is `Open`, that it `Wears`, and that
/// it `Fits`.
fn conditions(
    neighbour: &Value,
    Look {
        tie, fits, terms, ..
    }: &Look,
    life: Life,
    now: DateTime<Utc>,
) -> Result<Value, ControllerError> {
    let wears = tie.wears(life, now);
    let open = tie.state == State::Open;
    let is = |yes: bool| [ConditionStatus::False, ConditionStatus::True][usize::from(yes)];
    let why = tie.why.clone().unwrap_or_default();
    let told = [
        DesiredCondition {
            condition_type: "Open",
            status: is(open),
            reason: match tie.state {
                State::Apart => "Apart",
                State::Proving => "Proving",
                State::Open => "Proven",
                State::Quiet => "Quiet",
                State::Closing => "Closing",
            },
            message: why,
        },
        DesiredCondition {
            condition_type: "Wears",
            status: is(wears),
            reason: match (wears, tie.proven_at) {
                (true, _) => "NoFreshProof",
                (false, Some(_)) => "ProvenInTime",
                (false, None) => "NothingProven",
            },
            message: match tie.proven_at.filter(|_| wears) {
                Some(at) => [
                    "the last proof is of ",
                    &at.to_rfc3339(),
                    ", and without another it closes at ",
                    &(at + life.closes_after()).to_rfc3339(),
                ]
                .concat(),
                None => String::new(),
            },
        },
        fit(fits, terms.as_ref()),
    ];
    let mut seen = json!({"status": {
        "conditions": neighbour["status"].get("conditions").cloned().unwrap_or(json!([]))
    }});
    for condition in told {
        let set = upsert_condition(&seen, &condition, &now.to_rfc3339())
            .map_err(|e| ControllerError::Internal(e.to_string()))?;
        if let ConditionUpsert::Changed(conditions) = set {
            seen["status"]["conditions"] = conditions.into();
        }
    }
    Ok(seen["status"]["conditions"].take())
}

fn read<T: serde::de::DeserializeOwned + Default>(at: &Value) -> T {
    serde_json::from_value(at.clone()).unwrap_or_default()
}

/// Every tie as it is held, for whoever counts.
pub(crate) async fn seen(store: &StoreMesh) -> Vec<TieSeen> {
    let held = store.list(OWN_GROUP, VERSION, NEIGHBOUR, None).await;
    let one = |(key, neighbour): (ResourceKey, Value)| {
        let tie: Tie = read(&neighbour["status"]["tie"]);
        let life: Life = read(&neighbour["spec"]["life"]);
        TieSeen {
            neighbour: key.name,
            state: tie.state.name(),
            proof: tie.proven_at.map(|at| ProofSeen {
                at: at.timestamp(),
                warns: (at + life.warns_after()).timestamp(),
                closes: (at + life.closes_after()).timestamp(),
            }),
        }
    };
    held.into_iter().map(one).collect()
}

/// How long the word of a system that nobody here named is kept, in seconds.
const UNNAMED: i64 = 1800;

/// Take away the words of systems that nobody here names. Says when to look
/// again.
async fn forget(
    store: &StoreMesh,
    named: &BTreeSet<String>,
    report: &mut ReconcileReport,
) -> Result<Option<TimeDelta>, ControllerError> {
    let mut soonest = None;
    let mut words = store.list(OWN_GROUP, VERSION, HELLO, None).await;
    words.extend(
        store
            .list(OWN_GROUP, VERSION, crate::news::NEWS, None)
            .await,
    );
    for (key, hello) in words {
        if named.contains(&key.name) {
            continue;
        }
        let left = keeps(&hello, Utc::now());
        if left > TimeDelta::zero() {
            soonest = Some(soonest.map_or(left, |soonest: TimeDelta| soonest.min(left)));
            continue;
        }
        let command = ResourceCommand::delete_now(key, None, Reason::Controller);
        report.record(Effect::of(store.propose(command).await?.op));
    }
    Ok(soonest)
}

/// How long the word of a system without a name here still stays. One that
/// had a name goes with it.
fn keeps(hello: &Value, now: DateTime<Utc>) -> TimeDelta {
    let meta = &hello["metadata"];
    let owned = meta["ownerReferences"]
        .as_array()
        .is_some_and(|owners| !owners.is_empty());
    let made = meta["creationTimestamp"]
        .as_str()
        .and_then(|at| DateTime::parse_from_rfc3339(at).ok());
    match made {
        Some(made) if !owned => made.to_utc() + TimeDelta::seconds(UNNAMED) - now,
        _ => TimeDelta::zero(),
    }
}

/// Look at every neighbour once. Says when to look again.
pub(crate) async fn tend(
    store: &StoreMesh,
    us: Option<&Us>,
    report: &mut ReconcileReport,
) -> Result<Option<TimeDelta>, ControllerError> {
    let system = store.get(&crate::known_as::place()).await;
    let system = system.unwrap_or_default();
    let mut named = BTreeSet::new();
    let mut soonest = None;
    let mut held = store.list(OWN_GROUP, VERSION, NEIGHBOUR, None).await;
    let made = |of: &Value| {
        of["metadata"]["creationTimestamp"]
            .as_str()
            .map(String::from)
    };
    let offered = crate::news::offered(store).await;
    held.sort_by_cached_key(|(key, neighbour)| (made(neighbour), key.name.clone()));
    for (key, neighbour) in held {
        report.objects_examined += 1;
        let declared = neighbour["spec"]["foundingKey"]
            .as_str()
            .unwrap_or_default();
        let founded = founded_by(declared).and_then(|founded| {
            if named.insert(founded.1.clone()) {
                Ok(founded)
            } else {
                Err("another neighbour here has this founding key already".into())
            }
        });
        let founded = match founded {
            Ok(founded) => founded,
            Err(why) => {
                let status = json!({"id": null, "refused": why, "hello": null, "news": null, "tie": null, "terms": null, "conditions": null});
                say(store, key, &neighbour, &status, report).await?;
                continue;
            }
        };
        let declared = Declared {
            founded,
            lets: Policy::of(&system, &neighbour),
            life: read(&neighbour["spec"]["life"]),
        };
        let (id, life) = (&declared.founded.1, declared.life);
        let before: Tie = read(&neighbour["status"]["tie"]);
        let list = ResourceKey::cluster_scoped(OWN_GROUP, VERSION, crate::news::NEWS, id);
        if let Some(news) = store.get(&list).await {
            belongs_to(store, list, &news, &neighbour, report).await?;
        }
        let told = ResourceKey::cluster_scoped(OWN_GROUP, VERSION, HELLO, id);
        let hello = store.get(&told).await;
        if let Some(hello) = &hello {
            belongs_to(store, told, hello, &neighbour, report).await?;
        }
        let heard: Option<Hello> =
            hello.and_then(|hello| serde_json::from_value(hello["spec"].clone()).ok());
        let question =
            crate::entropy::random::<16>().map_err(|e| ControllerError::Internal(e.to_string()))?;
        let now = Utc::now();
        let us = us.ok_or("this system has no signer yet");
        let ask = || B64.encode(question);
        let seen = look(us, &declared, &before, heard.as_ref(), now, ask)
            .map_err(|e| ControllerError::Internal(e.to_string()))?;
        let conditions = conditions(&neighbour, &seen, life, now)?;
        let Look {
            tie, terms, says, ..
        } = seen;
        if tie.state != before.state {
            tracing::info!(
                neighbour = %key.name, id = %id, from = ?before.state, to = ?tie.state,
                why = tie.why.as_deref().unwrap_or_default(), "a tie to another system"
            );
        }
        if tie.state == State::Open && tie.wears(life, now) {
            tracing::warn!(neighbour = %key.name, id = %id, "a tie wears: no fresh proof");
        }
        let next = tie.next_look(life, now);
        soonest = Some(soonest.map_or(next, |soonest: TimeDelta| soonest.min(next)));
        let before = serde_json::from_value(neighbour["status"]["news"]["says"].clone()).ok();
        let (tells, untold) =
            crate::news::says(us, id, terms.as_ref(), tie.state, &offered, before, now)
                .map_err(|e| ControllerError::Internal(e.to_string()))?;
        let hears = crate::news::Hears {
            neighbour: &neighbour,
            named: &key.name,
            founded: &declared.founded,
            us: us.ok().map(|us| us.id.as_str()),
            terms: terms.as_ref(),
            state: tie.state,
        };
        let heard = crate::news::hear(store, hears, now, report).await?;
        let news = json!({
            "says": tells, "untold": untold, "heard": heard.number, "refused": heard.refused
        });
        let status = json!({"id": id, "refused": null, "hello": says, "news": news, "tie": tie, "terms": terms, "conditions": conditions});
        say(store, key, &neighbour, &status, report).await?;
    }
    let forgets = forget(store, &named, report).await?;
    Ok(soonest.into_iter().chain(forgets).min())
}

/// What a system said goes when its name here goes.
async fn belongs_to(
    store: &StoreMesh,
    at: ResourceKey,
    hello: &Value,
    neighbour: &Value,
    report: &mut ReconcileReport,
) -> Result<(), ControllerError> {
    let Some(owner) = owner_ref_for(neighbour, OWN_API, NEIGHBOUR) else {
        return Ok(());
    };
    let owners = json!([owner.to_value()]);
    if hello["metadata"]["ownerReferences"] != owners {
        let patch = json!({"metadata": {"ownerReferences": owners}});
        let command = ResourceCommand::patch(at, patch, Reason::Controller);
        report.record(Effect::of(store.propose(command).await?.op));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tie::State;

    const LIFE: Life = Life {
        prove_every: 10,
        warn: None,
        open: 30,
        quiet: 20,
        closing: 40,
        proving: 100,
    };

    /// One system, what it names, and what was carried to it.
    struct Side {
        us: Us,
        founding: SigningKey,
        names: Option<Declared>,
        tie: Tie,
        fits: Fits,
        terms: Option<Terms>,
        heard: Option<Hello>,
        says: Option<Hello>,
    }

    fn line(key: &SigningKey) -> String {
        use ed25519_dalek::pkcs8::EncodePublicKey as _;
        B64.encode(key.verifying_key().to_public_key_der().unwrap().as_bytes())
    }

    fn at(second: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + second, 0).unwrap()
    }

    impl Side {
        fn new(seed: u8) -> Self {
            let (founding, key) = (
                SigningKey::from_bytes(&[seed; 32]),
                SigningKey::from_bytes(&[seed + 100; 32]),
            );
            let id = founded_by(&line(&founding)).unwrap().1;
            let grant = Grant::signed(&founding, &id, &line(&key), "2900-01-01T00:00:00Z");
            Self {
                us: Us {
                    id,
                    grant,
                    key,
                    kind: "site".into(),
                    reads: READS.into(),
                },
                founding,
                names: None,
                tie: Tie::default(),
                fits: Fits::Yes,
                terms: None,
                heard: None,
                says: None,
            }
        }

        fn name(&mut self, other: &Self) {
            self.names = Some(Declared {
                founded: founded_by(&line(&other.founding)).unwrap(),
                lets: Policy::default(),
                life: LIFE,
            });
        }

        fn look(&mut self, second: i64) {
            self.says = None;
            let Some(names) = &self.names else { return };
            let ask = || [&self.us.id, "/", &second.to_string()].concat();
            let (us, heard) = (Ok(&self.us), self.heard.as_ref());
            let seen = look(us, names, &self.tie, heard, at(second), ask).unwrap();
            (self.tie, self.fits) = (seen.tie, seen.fits);
            (self.terms, self.says) = (seen.terms, seen.says);
        }

        fn lets(&mut self, out: &[&str], into: &[&str]) {
            let words = |given: &[&str]| given.iter().map(|&word| word.to_owned()).collect();
            self.names.as_mut().unwrap().lets.own = Some(Lets {
                out: words(out),
                into: words(into),
            });
        }
    }

    fn carry(a: &mut Side, b: &mut Side, seconds: std::ops::Range<i64>) {
        for second in seconds {
            a.look(second);
            b.look(second);
            a.heard = b.says.clone().or(a.heard.take());
            b.heard = a.says.clone().or(b.heard.take());
        }
    }

    #[test]
    fn only_when_both_name_each_other_and_only_while_both_do() {
        let (mut a, mut b) = (Side::new(1), Side::new(2));
        a.name(&b);
        carry(&mut a, &mut b, 0..50);
        assert_eq!(a.tie.state, State::Apart, "nobody there names it");
        b.name(&a);
        carry(&mut a, &mut b, 50..60);
        assert_eq!((a.tie.state, b.tie.state), (State::Open, State::Open));
        assert_eq!(a.terms.as_ref().unwrap().shape, 1);
        assert_eq!(fit(&a.fits, a.terms.as_ref()).reason, "NothingToTell");
        carry(&mut a, &mut b, 60..500);
        assert_eq!((a.tie.state, b.tie.state), (State::Open, State::Open));

        b.names = None;
        carry(&mut a, &mut b, 500..700);
        assert!(!matches!(a.tie.state, State::Open | State::Quiet));
    }

    #[test]
    fn a_word_that_does_not_fit_opens_nothing() {
        let (mut a, mut b, mut c) = (Side::new(1), Side::new(2), Side::new(3));
        a.name(&b);
        b.name(&a);
        c.name(&a);
        for side in [&mut a, &mut b, &mut c] {
            side.look(0);
        }
        let good = b.says.clone().unwrap();
        let names = a.names.clone().unwrap().founded;
        let again = |change: &dyn Fn(&mut Word)| {
            let mut word: Word = serde_json::from_str(&good.word).unwrap();
            change(&mut word);
            Hello::say(&b.us.key, &word).unwrap()
        };
        let why = |hello: &Hello| hello.fits(&names, &a.us, at(0)).unwrap_err();
        assert!(good.fits(&names, &a.us, at(0)).is_ok());
        assert!(good.fits(&names, &c.us, at(0)).is_err(), "it is not for c");

        let mut from_another = c.says.clone().unwrap();
        assert!(why(&from_another).contains("two other systems"));
        from_another.from.clone_from(&good.from);
        assert!(why(&from_another).contains("two other systems"));
        let mut changed = again(&|word| word.answers = "something else".into());
        assert!(changed.fits(&names, &a.us, at(0)).is_ok());
        changed.proof.clone_from(&good.proof);
        assert!(why(&changed).contains("changed on the way"));
        let granted = c.us.grant.clone();
        assert!(why(&again(&|word| word.signer = granted.clone())).contains("founding key"));
        assert!(why(&again(&|word| word.brings.reads = [7].into())).contains("it reads 7"));
        assert!(why(&again(&|word| word.question = "?".repeat(65))).contains("too long"));
        let mut newer: Value = serde_json::from_str(&good.word).unwrap();
        newer["never-heard-of"] = json!({"a": 1});
        let word = newer.to_string();
        let proof = B64.encode(b.us.key.sign(statement(&word).as_bytes()).to_bytes());
        let newer = Hello {
            word,
            proof,
            ..good.clone()
        };
        assert!(newer.fits(&names, &a.us, at(0)).is_ok(), "it is newer");
        let late = at(40_000_000_000);
        assert!(good.fits(&names, &a.us, late).is_err(), "its grant ended");
    }

    #[test]
    fn two_that_fit_no_more_both_say_why_and_meet_again_when_they_fit() {
        let (mut a, mut b) = (Side::new(1), Side::new(2));
        a.name(&b);
        b.name(&a);
        a.lets(&["services", "nodes"], &["events"]);
        b.lets(&["events"], &["services"]);
        carry(&mut a, &mut b, 0..50);
        let (here, there) = (a.terms.clone().unwrap(), b.terms.clone().unwrap());
        assert_eq!(
            (list(&here.gives), list(&here.takes)),
            ("services".into(), "events".into())
        );
        assert_eq!((&here.gives, &here.takes), (&there.takes, &there.gives));

        a.lets(&[], &["events"]);
        a.look(50);
        assert!(
            a.terms.as_ref().unwrap().gives.is_empty(),
            "no longer let out"
        );
        carry(&mut a, &mut b, 50..100);
        assert_eq!((a.tie.state, b.tie.state), (State::Open, State::Open));
        assert_eq!(list(&b.terms.as_ref().unwrap().takes), "nothing");

        b.us.reads = [7].into();
        carry(&mut a, &mut b, 100..103);
        assert_eq!((a.tie.state, b.tie.state), (State::Open, State::Open));
        for side in [&a, &b] {
            assert!(matches!(side.fits, Fits::Refused(_)), "{:?}", side.fits);
        }
        carry(&mut a, &mut b, 103..300);
        for side in [&a, &b] {
            assert_eq!((side.tie.state, &side.terms), (State::Apart, &None));
            assert!(side.tie.why.as_ref().unwrap().contains("no shape"));
        }
        b.us.reads = [1, 7].into();
        carry(&mut a, &mut b, 300..320);
        assert_eq!((a.tie.state, b.tie.state), (State::Open, State::Open));
    }

    #[test]
    fn a_refusal_is_told_to_the_one_refused_and_not_said_back() {
        let (mut a, mut b) = (Side::new(1), Side::new(2));
        a.name(&b);
        b.name(&a);
        a.look(0);
        b.look(0);
        let mut broken = b.says.clone().unwrap();
        broken.proof = String::new();
        a.heard = Some(broken);
        a.look(1);
        b.heard = a.says.clone();
        b.look(1);
        assert!(matches!(&b.fits, Fits::RefusedThere(why) if why.contains("not signed")));
        assert_eq!(b.tie.state, State::Apart);
        carry(&mut a, &mut b, 2..10);
        assert_eq!((a.tie.state, b.tie.state), (State::Open, State::Open));
    }

    #[test]
    fn a_type_nobody_knows_gets_the_default_and_a_name_goes_before_its_type() {
        let system = json!({"spec": {"lets": [
            {"out": ["services"]}, {"type": "lab", "out": ["nodes"]}
        ]}});
        let gives = |neighbour: Value, kind: Option<&str>| {
            list(&Policy::of(&system, &neighbour).with(kind).out)
        };
        assert_eq!(gives(json!({}), Some("lab")), "nodes");
        assert_eq!(gives(json!({}), Some("never-heard-of")), "services");
        assert_eq!(gives(json!({}), None), "services");
        let own = json!({"spec": {"lets": {"out": []}}});
        assert_eq!(gives(own, Some("lab")), "nothing");
        let nothing = Policy::of(&Value::Null, &json!({}));
        assert_eq!(nothing.with(Some("lab")), Lets::default());
    }

    #[test]
    fn a_word_nobody_named_stays_a_while_and_one_that_lost_its_name_goes() {
        let made = at(0).to_rfc3339();
        let hello = json!({"metadata": {"creationTimestamp": made}});
        assert_eq!(keeps(&hello, at(0)), TimeDelta::seconds(UNNAMED));
        assert!(keeps(&hello, at(UNNAMED)) <= TimeDelta::zero());
        let named = json!({"metadata": {"creationTimestamp": made, "ownerReferences": [{}]}});
        assert_eq!(keeps(&named, at(0)), TimeDelta::zero());
    }

    #[test]
    fn a_system_is_no_neighbour_of_itself() {
        let mut a = Side::new(1);
        a.names = Some(Declared {
            founded: founded_by(&line(&a.founding)).unwrap(),
            lets: Policy::default(),
            life: LIFE,
        });
        for second in 0..5 {
            a.look(second);
            a.heard = a.says.clone();
        }
        assert_eq!(a.tie.state, State::Apart);
        assert!(a.says.is_none() && a.tie.why.unwrap().contains("this system"));
    }
}
