//! One tie between two that do not share a history. It is opened by a proof
//! and lasts only as long as proofs keep coming: its state is read from the
//! age of the last one, so it wears away by itself and nobody has to notice.
//!
//! A proof is an answer to our own question, signed by the other. The time
//! that counts is when we asked, on our clock, so an old answer told again
//! proves nothing and no two clocks have to agree.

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

/// What the other said, once it is known to be its word.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Said {
    /// The question of ours that it answers.
    pub answers: String,
    /// The newest shape both can read.
    pub shape: u32,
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
    pub shape: Option<u32>,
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
        let answered = |asked: &Asked| {
            !ends
                && heard
                    .as_ref()
                    .is_ok_and(|said| said.answers == asked.question)
        };
        let due = match &tie.asked {
            None => true,
            Some(asked) if answered(asked) => {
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
        let shape = heard.as_ref().ok().map(|said| said.shape);
        let (state, why) = if let Some(state) = tie.by_age(life, now) {
            tie.proving_since = None;
            tie.shape = shape.or(tie.shape);
            let silent = || heard.err().unwrap_or_else(|| "it does not answer".into());
            (state, (state != State::Open).then(silent))
        } else {
            tie.shape = shape;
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
            shape: 1,
        })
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

    proptest! {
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
}
