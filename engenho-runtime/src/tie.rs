//! One tie between two that do not share a history. It is opened by a proof
//! and lasts only as long as proofs keep coming: its state is read from the
//! age of the last one, so it wears away by itself and nobody has to notice.
//!
//! A proof is an answer to our own question, signed by the other. The time
//! that counts is when we asked, on our clock, so an old answer told again
//! proves nothing and no two clocks have to agree.

use std::collections::BTreeSet;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

type Instant = DateTime<Utc>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum State {
    /// Nothing is shared.
    #[default]
    Apart,
    /// What the other says fits, and it has not answered yet.
    Proving,
    /// Proven, and proven again since.
    Open,
    /// No proof for a while. What was given stays, marked old.
    Quiet,
    /// What was given is taken back. It ends, and only then begins anew.
    Closing,
}

/// How long each part lasts, in seconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub(crate) struct Life {
    /// A new question is asked this long after the last one.
    pub prove_every: u32,
    /// A proof this old is told as worn. Without it, half way between a
    /// beat and the end of `open`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warn: Option<u32>,
    /// A proof keeps the tie open for this long.
    pub open: u32,
    pub quiet: u32,
    pub closing: u32,
    /// How long an answer to the first question is waited for.
    pub proving: u32,
}

impl Life {
    /// A tie is said to wear once its proof is this old: a proof that comes
    /// on the beat is never so old, and there is still time to act.
    pub(crate) fn warns_after(&self) -> TimeDelta {
        let between = u64::from(self.prove_every).midpoint(self.open.into());
        self.warn.map_or_else(
            || TimeDelta::seconds(i64::try_from(between).unwrap_or(i64::MAX)),
            long,
        )
    }

    pub(crate) fn closes_after(&self) -> TimeDelta {
        long(self.open) + long(self.quiet)
    }
}

impl Default for Life {
    fn default() -> Self {
        Self {
            prove_every: 60,
            warn: None,
            open: 180,
            quiet: 300,
            closing: 900,
            proving: 1800,
        }
    }
}

fn long(seconds: u32) -> TimeDelta {
    TimeDelta::seconds(seconds.into())
}

/// What a side is willing to tell the other, and to hear from it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Lets {
    pub out: BTreeSet<String>,
    #[serde(rename = "in")]
    pub into: BTreeSet<String>,
}

/// What a side brings to the terms.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Brings {
    /// What kind of system it says it is.
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The shapes it can read.
    pub reads: BTreeSet<u32>,
    #[serde(flatten)]
    pub lets: Lets,
}

/// What two sides agreed, as one of them sees it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Terms {
    /// The newest shape both can read.
    pub shape: u32,
    pub gives: BTreeSet<String>,
    pub takes: BTreeSet<String>,
}

impl Brings {
    /// Both sides use this one rule on the same two words, so what one
    /// gives is what the other takes, and nobody decides for the other.
    pub(crate) fn with(&self, other: &Self) -> Option<Terms> {
        let both = |one: &BTreeSet<String>, two: &BTreeSet<String>| one & two;
        Some(Terms {
            shape: *(&self.reads & &other.reads).last()?,
            gives: both(&self.lets.out, &other.lets.into),
            takes: both(&self.lets.into, &other.lets.out),
        })
    }
}

/// What the other said, once it is known to be its word.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Said {
    /// The question of ours that it answers.
    pub answers: String,
    pub brings: Brings,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Asked {
    pub question: String,
    pub at: Instant,
}

/// All that is remembered of a tie.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub(crate) struct Tie {
    pub state: State,
    /// Since when it is in this state.
    pub since: Option<Instant>,
    /// Why it is not open.
    pub why: Option<String>,
    /// What it brought with its last proof. A word that proves nothing
    /// changes nothing here, so an old one brings no old terms back.
    pub brought: Option<Brings>,
    pub asked: Option<Asked>,
    /// When the newest question that was answered had been asked.
    pub proven_at: Option<Instant>,
    /// Since when what the other says fits, without a proof.
    pub proving_since: Option<Instant>,
}

impl State {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Apart => "apart",
            Self::Proving => "proving",
            Self::Open => "open",
            Self::Quiet => "quiet",
            Self::Closing => "closing",
        }
    }
}

impl Tie {
    /// Whether it was proven and is not proven in time any more.
    pub(crate) fn wears(&self, life: Life, now: Instant) -> bool {
        self.proven_at
            .is_some_and(|at| now >= at + life.warns_after())
    }

    fn by_age(&self, life: Life, now: Instant) -> Option<State> {
        let age = now - self.proven_at?;
        let (quiet, closing) = (long(life.open), life.closes_after());
        Some(if age < quiet {
            State::Open
        } else if age < closing {
            State::Quiet
        } else if age < closing + long(life.closing) {
            State::Closing
        } else {
            State::Apart
        })
    }

    /// The tie at `now`. `heard` is the word of the other, or why there is
    /// none to go by.
    pub(crate) fn at(
        &self,
        heard: Result<Said, String>,
        life: Life,
        now: Instant,
        question: impl FnOnce() -> String,
    ) -> Self {
        let mut tie = self.clone();
        // What is closing ends first, whatever is said.
        let ends = self.state == State::Closing;
        if tie.by_age(life, now) == Some(State::Apart) {
            tie = Self {
                state: tie.state,
                since: tie.since,
                ..Self::default()
            };
        }
        let answer = |asked: &Asked| {
            let said = heard.as_ref().ok().filter(|_| !ends)?;
            (said.answers == asked.question).then(|| said.brings.clone())
        };
        let brought = tie.asked.as_ref().and_then(answer);
        let due = match &tie.asked {
            None => true,
            Some(asked) if brought.is_some() => {
                tie.brought = brought;
                tie.proven_at = tie.proven_at.max(Some(asked.at));
                now >= asked.at + long(life.prove_every)
            }
            // An answer to it would prove nothing any more.
            Some(asked) => now >= asked.at + long(life.open),
        };
        if due {
            tie.asked = Some(Asked {
                question: question(),
                at: now,
            });
        }
        let (state, why) = if let Some(state) = tie.by_age(life, now) {
            tie.proving_since = None;
            let silent = || heard.err().unwrap_or_else(|| "it does not answer".into());
            (state, (state != State::Open).then(silent))
        } else {
            match heard {
                Err(why) => {
                    tie.proving_since = None;
                    (State::Apart, Some(why))
                }
                Ok(_) if now - *tie.proving_since.get_or_insert(now) < long(life.proving) => {
                    (State::Proving, Some("it has not answered yet".into()))
                }
                Ok(_) => (
                    State::Apart,
                    Some("it never answered: it may not name this system".into()),
                ),
            }
        };
        let state = match (self.state, state) {
            (State::Apart, State::Open) => State::Proving,
            (State::Apart, State::Quiet | State::Closing) => State::Apart,
            (State::Proving, State::Quiet | State::Closing) => State::Proving,
            (State::Open | State::Quiet, State::Apart | State::Proving) => State::Closing,
            (State::Open, State::Closing) => State::Quiet,
            (State::Closing, State::Open | State::Quiet) => State::Closing,
            (State::Closing, State::Proving) => State::Apart,
            (_, state) => state,
        };
        if state != self.state || tie.since.is_none() {
            tie.since = Some(now);
        }
        tie.state = state;
        tie.why = why;
        tie
    }

    /// What it may be held to: only what was proven, and only until it is
    /// taken back.
    pub(crate) fn terms(&self, ours: &Brings) -> Option<Terms> {
        let holds = matches!(self.state, State::Open | State::Quiet);
        ours.with(self.brought.as_ref().filter(|_| holds)?)
    }

    /// When to look again, if nothing is heard before.
    pub(crate) fn next_look(&self, life: Life, now: Instant) -> TimeDelta {
        let asked = self.asked.as_ref().map(|asked| asked.at);
        let spent = [life.open, life.quiet, life.closing].into_iter().scan(
            TimeDelta::zero(),
            |spent, part| {
                *spent += long(part);
                Some(*spent)
            },
        );
        spent
            .filter_map(|spent| Some(self.proven_at? + spent))
            .chain(self.proven_at.map(|at| at + life.warns_after()))
            .chain(asked.map(|at| at + long(life.prove_every)))
            .chain(asked.map(|at| at + long(life.open)))
            .chain(self.proving_since.map(|at| at + long(life.proving)))
            .map(|at| at - now)
            .filter(|left| *left > TimeDelta::zero())
            .min()
            .unwrap_or_else(|| TimeDelta::seconds(1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// `tie` in spec/shiyou/system/system.b, and staying.
    fn may_follow(from: State, to: State) -> bool {
        use State::{Apart, Closing, Open, Proving, Quiet};
        from == to
            || matches!(
                (from, to),
                (Apart, Proving)
                    | (Proving, Open | Apart)
                    | (Open, Quiet | Closing)
                    | (Quiet, Open | Closing)
                    | (Closing, Apart)
            )
    }

    const LIFE: Life = Life {
        prove_every: 10,
        warn: None,
        open: 30,
        quiet: 20,
        closing: 40,
        proving: 100,
    };

    fn at(second: i64) -> Instant {
        DateTime::from_timestamp(1_000_000 + second, 0).unwrap()
    }

    fn says(answers: &str) -> Result<Said, String> {
        Ok(Said {
            answers: answers.into(),
            brings: brings(&[1], &[], &[]),
        })
    }

    fn brings(reads: &[u32], out: &[&str], into: &[&str]) -> Brings {
        let words = |given: &[&str]| given.iter().map(|&word| word.to_owned()).collect();
        Brings {
            kind: None,
            reads: reads.iter().copied().collect(),
            lets: Lets {
                out: words(out),
                into: words(into),
            },
        }
    }

    #[test]
    fn terms_change_with_a_proof_and_an_old_word_brings_none_back() {
        let ours = brings(&[1, 2], &["nodes"], &["services"]);
        let wide = brings(&[1], &["services"], &["nodes"]);
        let narrow = brings(&[1, 2], &[], &["nodes"]);
        let say = |answers: &str, brings: &Brings| {
            Ok(Said {
                answers: answers.into(),
                brings: brings.clone(),
            })
        };
        let look =
            |tie: &Tie, said, second: i64| tie.at(said, LIFE, at(second), || second.to_string());
        let tie = look(&Tie::default(), say("", &wide), 0);
        assert_eq!(tie.terms(&ours), None, "nothing is proven");
        let tie = look(&look(&tie, say("0", &wide), 1), say("0", &wide), 2);
        assert_eq!(tie.state, State::Open);
        assert_eq!(tie.terms(&ours), ours.with(&wide));
        let tie = look(&tie, say("0", &wide), 11);
        let tie = look(&tie, say("11", &narrow), 12);
        assert_eq!(
            (tie.state, tie.terms(&ours)),
            (State::Open, ours.with(&narrow))
        );
        let tie = look(&tie, say("0", &wide), 13);
        assert_eq!(
            tie.terms(&ours),
            ours.with(&narrow),
            "an old word is told again"
        );
        assert_eq!(tie.terms(&brings(&[1], &[], &[])).unwrap().gives.len(), 0);
        let tie = look(&tie, say("", &wide), 70);
        assert_eq!(look(&tie, say("", &wide), 70).terms(&ours), None, "{tie:?}");
    }

    fn question_of(tie: &Tie) -> String {
        tie.asked.as_ref().unwrap().question.clone()
    }

    #[test]
    fn a_tie_that_is_proven_no_more_wears_away_and_begins_anew() {
        use State::{Apart, Closing, Open, Proving, Quiet};
        let mut tie = Tie::default();
        let mut seen = Vec::new();
        let mut look = |tie: &mut Tie, second: i64, answer: bool| {
            let said = if answer {
                question_of(tie)
            } else {
                String::new()
            };
            *tie = tie.at(says(&said), LIFE, at(second), || second.to_string());
            if seen.last() != Some(&tie.state) {
                seen.push(tie.state);
            }
        };
        look(&mut tie, 0, false);
        for second in 1..60 {
            look(&mut tie, second, true);
        }
        assert_eq!(tie.state, State::Open);
        let old = question_of(&tie);
        for second in 60..160 {
            look(&mut tie, second, false);
        }
        assert_ne!(question_of(&tie), old, "an old answer is worth nothing");
        for second in 160..170 {
            look(&mut tie, second, true);
        }
        assert_eq!(seen, [Proving, Open, Quiet, Closing, Apart, Proving, Open]);
    }

    #[test]
    fn a_tie_that_wears_is_told_while_it_is_open_and_one_on_the_beat_never() {
        let mut tie = Tie::default();
        for second in 0..100 {
            let answer = tie.asked.as_ref().map(|asked| asked.question.clone());
            let said = says(&answer.unwrap_or_default());
            tie = tie.at(said, LIFE, at(second), || second.to_string());
            assert!(!tie.wears(LIFE, at(second)), "{second}");
        }
        let proven = tie.proven_at.unwrap();
        let mut told_open = 0;
        for second in 100..150 {
            tie = tie.at(says(""), LIFE, at(second), || second.to_string());
            let wears = tie.wears(LIFE, at(second));
            assert_eq!(wears, at(second) >= proven + TimeDelta::seconds(20));
            told_open += i32::from(wears && tie.state == State::Open);
        }
        assert_eq!(told_open, 10);
    }

    #[test]
    fn who_never_answers_is_waited_for_and_then_let_be() {
        let mut tie = Tie::default();
        for second in 0..99 {
            tie = tie.at(says(""), LIFE, at(second), || second.to_string());
            assert_eq!(tie.state, State::Proving, "{second}");
        }
        for second in 100..300 {
            tie = tie.at(says(""), LIFE, at(second), || second.to_string());
            assert_eq!(tie.state, State::Apart, "{second}");
        }
    }

    fn any_brings() -> impl Strategy<Value = Brings> {
        let words = || prop::collection::btree_set("[a-e]", 0..5);
        (
            prop::collection::btree_set(0_u32..5, 0..4),
            words(),
            words(),
        )
            .prop_map(|(reads, out, into)| Brings {
                kind: None,
                reads,
                lets: Lets { out, into },
            })
    }

    proptest! {
        #[test]
        fn what_one_gives_is_what_the_other_takes_and_both_let_it(
            one in any_brings(), two in any_brings()
        ) {
            let (here, there) = (one.with(&two), two.with(&one));
            prop_assert_eq!(here.is_some(), !one.reads.is_disjoint(&two.reads));
            prop_assert_eq!(here.is_some(), there.is_some());
            if let (Some(here), Some(there)) = (here, there) {
                prop_assert_eq!(here.shape, there.shape);
                prop_assert_eq!(&here.gives, &there.takes);
                prop_assert_eq!(&here.takes, &there.gives);
                prop_assert!(here.gives.is_subset(&one.lets.out) && here.gives.is_subset(&two.lets.into));
            }
        }

        /// Whatever is heard and whenever it is looked at.
        #[test]
        fn a_tie_goes_only_where_the_spec_lets_it_and_is_open_only_while_proven(
            steps in prop::collection::vec((1_i64..60, 0_u8..4), 1..120)
        ) {
            let (mut tie, mut second, mut old) = (Tie::default(), 0, String::new());
            let mut asked_at = std::collections::HashMap::new();
            let mut proven = None;
            for (wait, what) in steps {
                second += wait;
                let heard = match (what, &tie.asked) {
                    (0, _) => Err("gone".to_owned()),
                    (1, _) => says(""),
                    (2, _) => says(&old),
                    (_, Some(asked)) => says(&asked.question),
                    (_, None) => says(""),
                };
                if let (Ok(said), Some(asked)) = (&heard, &tie.asked) {
                    if said.answers == asked.question {
                        proven = asked_at.get(&said.answers).copied();
                    }
                }
                let next = tie.at(heard, LIFE, at(second), || second.to_string());
                prop_assert!(may_follow(tie.state, next.state), "{:?} to {:?}", tie.state, next.state);
                if next.state == State::Open {
                    let when: i64 = proven.expect("open without a proof");
                    prop_assert!(second - when < 30, "open on an old proof");
                }
                if next.asked != tie.asked {
                    old = tie.asked.as_ref().map(|asked| asked.question.clone()).unwrap_or_default();
                    asked_at.insert(question_of(&next), second);
                }
                prop_assert!(next.next_look(LIFE, at(second)) > TimeDelta::zero());
                tie = next;
            }
        }
    }

    /// Both sides of one tie, by the code that runs. Each beat each side hears
    /// something or nothing, and looks.
    mod in_every_order {
        use super::*;
        use engenho_store::testing::walk::{Walk, every_state};

        const BEAT: i64 = 10;
        /// No part of a tie remembers anything for so long.
        const PAST: i64 = 80;
        /// An answer is two beats on its way and the next question one more, so
        /// what is open for fewer than five wears out between two proofs.
        const SHORT: Life = Life {
            prove_every: 10,
            warn: None,
            open: 50,
            quiet: 10,
            closing: 10,
            proving: 30,
        };

        /// A word of one side to the other.
        #[derive(Clone, Debug)]
        struct Told {
            question: String,
            answers: String,
        }

        #[derive(Clone, Debug, Default)]
        struct Side {
            tie: Tie,
            heard: Option<Told>,
            /// It went where the spec lets no tie go.
            astray: bool,
            /// When the other said the last thing that was new.
            spoke: Option<i64>,
        }

        #[derive(Clone, Debug, Default)]
        struct Pair {
            now: i64,
            sides: [Side; 2],
        }

        #[derive(Clone, Copy, Debug)]
        enum Comes {
            Nothing,
            Fresh,
            /// A word of long ago, which its carrier tells again.
            Old,
            /// The word is taken away.
            Gone,
        }

        /// A question says when it was asked, unless they are all the same.
        fn asks(all_alike: bool, now: i64) -> String {
            if all_alike {
                "the same".to_owned()
            } else {
                now.to_string()
            }
        }

        fn beat(pair: &Pair, comes: [Comes; 2], all_alike: bool) -> Pair {
            let now = pair.now + BEAT;
            let sides = [0, 1].map(|us| {
                let (own, other) = (&pair.sides[us], &pair.sides[1 - us]);
                let heard = match comes[us] {
                    Comes::Nothing => own.heard.clone(),
                    Comes::Gone => None,
                    Comes::Fresh => other.tie.asked.as_ref().map(|asked| Told {
                        question: asked.question.clone(),
                        answers: other
                            .heard
                            .as_ref()
                            .map(|told| told.question.clone())
                            .unwrap_or_default(),
                    }),
                    Comes::Old => Some(Told {
                        question: asks(all_alike, -1),
                        answers: asks(all_alike, -1),
                    }),
                };
                let said = heard.as_ref().map_or_else(
                    || Err("it said nothing".to_owned()),
                    |told| says(&told.answers),
                );
                let tie = own.tie.at(said, SHORT, at(now), || asks(all_alike, now));
                let new = matches!(comes[us], Comes::Fresh) && heard.is_some();
                let spoke = if new { Some(pair.now) } else { own.spoke };
                Side {
                    astray: !may_follow(own.tie.state, tie.state),
                    tie,
                    heard,
                    spoke,
                }
            });
            Pair { now, sides }
        }

        fn after_one(pair: &Pair, all_alike: bool) -> Vec<Pair> {
            let any = [Comes::Nothing, Comes::Fresh, Comes::Old, Comes::Gone];
            any.iter()
                .flat_map(|one| any.iter().map(move |two| [*one, *two]))
                .map(|comes| beat(pair, comes, all_alike))
                .collect()
        }

        /// What of a side decides what follows: its state, ages in beats, and
        /// whether what it heard still asks or answers the newest question.
        type Seen = (u8, [Option<i64>; 4], Option<(bool, bool)>, bool);

        /// Both sides, whichever is first: they follow one rule.
        fn seen(pair: &Pair) -> [Seen; 2] {
            let age = |second: i64| (pair.now - second).min(PAST) / BEAT;
            let since = |when: Option<Instant>| when.map(|when| age((when - at(0)).num_seconds()));
            let asks = |side: &Side| side.tie.asked.as_ref().map(|asked| asked.question.clone());
            let mut both = [0, 1].map(|us| {
                let side = &pair.sides[us];
                let other = asks(&pair.sides[1 - us]);
                let told = side.heard.as_ref().map(|told| {
                    let (question, answers) = (Some(&told.question), Some(&told.answers));
                    (question == other.as_ref(), answers == asks(side).as_ref())
                });
                let tie = &side.tie;
                let spoke = side.spoke.filter(|_| tie.proven_at.is_some()).map(age);
                let ages = [
                    since(tie.asked.as_ref().map(|asked| asked.at)),
                    since(tie.proven_at),
                    since(tie.proving_since),
                    spoke,
                ];
                (tie.state as u8, ages, told, side.astray)
            });
            both.sort_unstable();
            both
        }

        fn walk() -> Walk<Pair> {
            every_state(
                Pair::default(),
                300_000,
                seen,
                |pair| after_one(pair, false),
                |_| false,
            )
        }

        /// A side that is open though the other said nothing new for too long.
        fn open_on_an_old_word(pair: &Pair) -> bool {
            let fresh = |side: &Side| {
                side.spoke
                    .is_some_and(|said| pair.now - said <= i64::from(SHORT.open))
            };
            pair.sides
                .iter()
                .any(|side| side.tie.state == State::Open && !fresh(side))
        }

        #[test]
        fn a_tie_holds_in_every_order_of_what_both_sides_hear() {
            let walk = walk();
            let astray = walk.way_to(|pair| pair.sides.iter().any(|side| side.astray));
            assert!(astray.is_none(), "{astray:#?}");
            let stale = walk.way_to(open_on_an_old_word);
            assert!(stale.is_none(), "{stale:#?}");
            for state in [
                State::Apart,
                State::Proving,
                State::Open,
                State::Quiet,
                State::Closing,
            ] {
                let there =
                    walk.way_to(|pair| pair.sides.iter().any(|side| side.tie.state == state));
                assert!(there.is_some(), "HARNESS: never {state:?}");
            }
            for pair in walk.states() {
                let mut both = pair.clone();
                let mut beats = 0;
                while both.sides.iter().any(|side| side.tie.state != State::Open) {
                    both = beat(&both, [Comes::Fresh; 2], false);
                    beats += 1;
                    assert!(
                        beats <= 20,
                        "they hear each other and stay apart: {pair:#?}"
                    );
                }
                let mut alone = pair.clone();
                for _ in 0..20 {
                    alone = beat(&alone, [Comes::Old; 2], false);
                }
                assert!(
                    alone
                        .sides
                        .iter()
                        .all(|side| side.tie.state != State::Open && side.tie.proven_at.is_none()),
                    "only old words came, and they still hold: {pair:#?}"
                );
            }
        }

        #[test]
        fn a_tie_whose_questions_are_all_alike_is_held_by_an_old_word() {
            let mut pair = Pair::default();
            for _ in 0..40 {
                pair = beat(&pair, [Comes::Old; 2], true);
            }
            assert!(pair.sides.iter().all(|side| side.tie.state == State::Open));
        }
    }
}
