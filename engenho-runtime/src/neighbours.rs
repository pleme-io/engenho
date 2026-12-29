//! Two systems are neighbours only when both say so.
//!
//! Each names the other by its founding key, in a `Neighbour`. Each then has
//! a word for the other in `status.hello`: what it can read, a question, and
//! the answer to the question the other asked last, signed with the key its
//! founding key granted. Whoever carries it puts it in the other system as a
//! `Hello` named by the id it is from. No road is trusted: a word is believed
//! for its signature, and a tie for an answer to our own question (`tie.rs`).

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chrono::{DateTime, TimeDelta, Utc};
use ed25519_dalek::{Signature, Signer as _, SigningKey, VerifyingKey};
use engenho_apiserver::{ProofSeen, TieSeen};
use engenho_controllers::{
    ConditionStatus, ConditionUpsert, ControllerError, DesiredCondition, ReconcileReport,
    upsert_condition,
};
use engenho_store::{ResourceKey, StoreMesh};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::known_as::{KEY_LINE, founded_by};
use crate::own_kinds::{OWN_GROUP, OwnKind, VERSION, say};
use crate::signing_key::{Grant, read_line, stands};
use crate::tie::{Life, Said, State, Tie};

const NEIGHBOUR: &str = "Neighbour";
const HELLO: &str = "Hello";

/// The shapes of what one system tells another that this engenho can read.
const READS: &[u32] = &[1];

/// This system, once it can speak.
pub(crate) struct Us {
    pub id: String,
    pub grant: Grant,
    pub key: SigningKey,
}

/// What one system says to one other.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Hello {
    from: String,
    to: String,
    reads: Vec<u32>,
    question: String,
    /// The last question of the other. Empty while none was heard.
    answers: String,
    signer: Grant,
    proof: String,
}

impl Hello {
    fn statement(&self) -> String {
        let reads: Vec<String> = self.reads.iter().map(u32::to_string).collect();
        [
            "engenho.io/v1 hello",
            &self.from,
            &self.to,
            &reads.join(","),
            &self.question,
            &self.answers,
            &self.signer.key,
            "",
        ]
        .join("\n")
    }

    fn say(us: &Us, to: &str, question: &str, answers: &str) -> Self {
        let mut hello = Self {
            from: us.id.clone(),
            to: to.into(),
            reads: READS.to_vec(),
            question: question.into(),
            answers: answers.into(),
            signer: us.grant.clone(),
            proof: String::new(),
        };
        let proof = us.key.sign(hello.statement().as_bytes());
        hello.proof = B64.encode(proof.to_bytes());
        hello
    }

    /// The word of the system `from` with this founding key, for us.
    fn fits(
        &self,
        (founding, from): &(VerifyingKey, String),
        us: &Us,
        now: DateTime<Utc>,
    ) -> Result<Said, String> {
        if self.from != *from || self.to != us.id {
            return Err("its hello is between two other systems".into());
        }
        stands(from, founding, &self.signer, now)
            .map_err(|why| ["the key it signs with: ", why].concat())?;
        let proof = B64
            .decode(&self.proof)
            .ok()
            .and_then(|bytes| Signature::from_slice(&bytes).ok())
            .ok_or("its hello is not signed")?;
        read_line(&self.signer.key)?
            .verify_strict(self.statement().as_bytes(), &proof)
            .map_err(|_| "its hello was changed on the way")?;
        let both = self.reads.iter().filter(|shape| READS.contains(shape));
        let shape = *both.max().ok_or("there is no shape that both can read")?;
        Ok(Said {
            answers: self.answers.clone(),
            shape,
        })
    }
}

/// One look at one neighbour: the tie, and our word for it.
fn look(
    us: Result<&Us, &str>,
    founded: &(VerifyingKey, String),
    before: &Tie,
    heard: Option<&Hello>,
    life: Life,
    now: DateTime<Utc>,
    question: impl FnOnce() -> String,
) -> (Tie, Option<Hello>) {
    let word = us.map_err(ToOwned::to_owned).and_then(|us| {
        if us.id == founded.1 {
            return Err("that is this system".to_owned());
        }
        let hello = heard.ok_or("it said nothing here yet")?;
        hello.fits(founded, us, now)
    });
    let answers = match (&word, heard) {
        (Ok(_), Some(hello)) => hello.question.as_str(),
        _ => "",
    };
    let tie = before.at(word, life, now, question);
    let ours = us
        .ok()
        .filter(|us| us.id != founded.1)
        .zip(tie.asked.as_ref());
    let hello = ours.map(|(us, asked)| Hello::say(us, &founded.1, &asked.question, answers));
    (tie, hello)
}

fn hello_schema() -> Value {
    let word = |most: u32| json!({"type": "string", "maxLength": most});
    json!({
        "type": "object",
        "required": ["from", "to", "reads", "question", "answers", "signer", "proof"],
        "properties": {
            "from": (word(64)),
            "to": (word(64)),
            "reads": {
                "type": "array", "maxItems": 64,
                "items": {"type": "integer", "format": "int64", "minimum": 0, "maximum": u32::MAX}
            },
            "question": (word(64)),
            "answers": (word(64)),
            "signer": {
                "type": "object",
                "required": ["key", "until", "proof"],
                "properties": {"key": (word(80)), "until": (word(40)), "proof": (word(100))}
            },
            "proof": (word(100))
        }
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
            shape: 1,
            columns: &[
                ("State", ".status.tie.state"),
                ("Id", ".status.id"),
                ("Proven", ".status.tie.provenAt"),
                ("Wears", ".status.conditions[?(@.type=='Wears')].status"),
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
                    "tie": {
                        "type": "object",
                        "properties": {
                            "state": {
                                "type": "string",
                                "enum": ["apart", "proving", "open", "quiet", "closing"]
                            },
                            "since": {"type": "string"},
                            "why": {"type": "string", "description": "Why it is not open."},
                            "shape": {
                                "type": "integer", "format": "int64",
                                "description": "The newest shape that both can read."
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
            shape: 1,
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

/// The two things anyone may wait for: that it is `Open`, and that it `Wears`.
fn conditions(
    neighbour: &Value,
    tie: &Tie,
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

/// Look at every neighbour once. Says when to look again.
pub(crate) async fn tend(
    store: &StoreMesh,
    us: Option<&Us>,
    report: &mut ReconcileReport,
) -> Result<Option<TimeDelta>, ControllerError> {
    let mut soonest = None;
    for (key, neighbour) in store.list(OWN_GROUP, VERSION, NEIGHBOUR, None).await {
        report.objects_examined += 1;
        let declared = neighbour["spec"]["foundingKey"]
            .as_str()
            .unwrap_or_default();
        let founded = match founded_by(declared) {
            Ok(founded) => founded,
            Err(why) => {
                let status = json!({"id": null, "refused": why, "hello": null, "tie": null, "conditions": null});
                say(store, key, &neighbour, &status, report).await?;
                continue;
            }
        };
        let life: Life = read(&neighbour["spec"]["life"]);
        let before: Tie = read(&neighbour["status"]["tie"]);
        let told = ResourceKey::cluster_scoped(OWN_GROUP, VERSION, HELLO, &founded.1);
        let heard: Option<Hello> = store
            .get(&told)
            .await
            .and_then(|hello| serde_json::from_value(hello["spec"].clone()).ok());
        let question =
            crate::entropy::random::<16>().map_err(|e| ControllerError::Internal(e.to_string()))?;
        let now = Utc::now();
        let (tie, hello) = look(
            us.ok_or("this system has no signer yet"),
            &founded,
            &before,
            heard.as_ref(),
            life,
            now,
            || B64.encode(question),
        );
        if tie.state != before.state {
            tracing::info!(
                neighbour = %key.name, id = %founded.1, from = ?before.state, to = ?tie.state,
                why = tie.why.as_deref().unwrap_or_default(), "a tie to another system"
            );
        }
        if tie.state == State::Open && tie.wears(life, now) {
            tracing::warn!(neighbour = %key.name, id = %founded.1, "a tie wears: no fresh proof");
        }
        let conditions = conditions(&neighbour, &tie, life, now)?;
        let next = tie.next_look(life, now);
        soonest = Some(soonest.map_or(next, |soonest: TimeDelta| soonest.min(next)));
        let status = json!({"id": founded.1, "refused": null, "hello": hello, "tie": tie, "conditions": conditions});
        say(store, key, &neighbour, &status, report).await?;
    }
    Ok(soonest)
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
        names: Option<(VerifyingKey, String)>,
        tie: Tie,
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
                us: Us { id, grant, key },
                founding,
                names: None,
                tie: Tie::default(),
                heard: None,
                says: None,
            }
        }

        fn name(&mut self, other: &Self) {
            self.names = Some(founded_by(&line(&other.founding)).unwrap());
        }

        fn look(&mut self, second: i64) {
            self.says = None;
            let Some(names) = &self.names else { return };
            let ask = || [&self.us.id, "/", &second.to_string()].concat();
            let (tie, says) = look(
                Ok(&self.us),
                names,
                &self.tie,
                self.heard.as_ref(),
                LIFE,
                at(second),
                ask,
            );
            (self.tie, self.says) = (tie, says);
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
        assert_eq!(a.tie.shape, Some(1));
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
        let names = a.names.clone().unwrap();
        let why = |hello: &Hello| hello.fits(&names, &a.us, at(0)).unwrap_err();
        assert!(good.fits(&names, &a.us, at(0)).is_ok());
        assert!(good.fits(&names, &c.us, at(0)).is_err(), "it is not for c");

        let mut from_another = c.says.clone().unwrap();
        assert!(why(&from_another).contains("two other systems"));
        from_another.from.clone_from(&good.from);
        assert!(why(&from_another).contains("founding key"));
        let mut changed = good.clone();
        changed.answers = "something else".into();
        assert!(why(&changed).contains("changed on the way"));
        let mut newer = Hello {
            reads: vec![7],
            ..good.clone()
        };
        assert!(why(&newer).contains("changed on the way"));
        let signed = b.us.key.sign(newer.statement().as_bytes());
        newer.proof = B64.encode(signed.to_bytes());
        assert!(why(&newer).contains("no shape that both"));
        let late = at(40_000_000_000);
        assert!(good.fits(&names, &a.us, late).is_err(), "its grant ended");
    }

    #[test]
    fn a_system_is_no_neighbour_of_itself() {
        let mut a = Side::new(1);
        a.names = Some(founded_by(&line(&a.founding)).unwrap());
        for second in 0..5 {
            a.look(second);
            a.heard = a.says.clone();
        }
        assert_eq!(a.tie.state, State::Apart);
        assert!(a.says.is_none() && a.tie.why.unwrap().contains("this system"));
    }
}
