use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::{ApplyOutcome, ResourceCatalog, Rules};
use crate::command::{LoggedCommand, ResourceCommand, ResourceOp};
use crate::resource::ResourceKey;
use crate::revision::{Change, ChangeKind, Revision};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct News {
    pub term: u64,
    pub since: Option<Revision>,
    pub upto: Revision,
    pub through: u64,
    pub changes: Vec<Change>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Heard {
    Taken,
    TellAll,
    NotYet,
    Superseded,
}

#[derive(Debug, PartialEq)]
pub(crate) struct Hearing {
    pub(crate) answer: Heard,
    pub(crate) told: Told,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Told {
    pub(crate) changes: Vec<Arc<Change>>,
    pub(crate) lost: bool,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Ear {
    waiting: BTreeMap<Revision, Change>,
    heard: Option<(u64, Revision)>,
}

pub(crate) fn told_again(key: &ResourceKey) -> bool {
    engenho_types::written::told_again(&key.group, &key.kind, key.namespace.as_deref())
}

impl ResourceCatalog {
    pub(crate) fn room(&self) -> u64 {
        self.history.numbers().room
    }

    pub(crate) fn light_floor(&self) -> Revision {
        self.history.light_floor()
    }

    pub(crate) fn numbered_in(&self, term: u64, room: u64) -> bool {
        let numbers = self.history.numbers();
        numbers.term == term && numbers.room == room
    }

    pub(crate) fn has_light_number(&self, term: u64) -> bool {
        self.last_applied_term <= term && self.history.light_revision(term).is_some()
    }

    pub(crate) fn is_light(&self, key: &ResourceKey) -> bool {
        self.room() > 0 && told_again(key)
    }

    pub(super) fn raise_ceiling(&mut self, room: u64, term: u64) -> ApplyOutcome {
        let mut told = self.drain_waiting();
        let before = self.room();
        told.lost |= self.history.raise(room, term);
        if room == 0 && before > 0 {
            self.resources.retain(|key, _| !told_again(key));
        }
        ApplyOutcome {
            told,
            reshaped: (room == 0) != (before == 0),
            ..ApplyOutcome::no_change(ResourceOp::NoOp)
        }
    }

    pub(super) fn light_key_of<'c>(&self, cmd: &'c ResourceCommand) -> Option<&'c ResourceKey> {
        if self.room() == 0 {
            return None;
        }
        cmd.keys().into_iter().find(|key| told_again(key))
    }

    pub(crate) fn apply_light(&mut self, entry: &LoggedCommand, term: u64) -> Option<ApplyOutcome> {
        if !self.has_light_number(term) {
            return None;
        }
        let rev = self.history.light_revision(term)?;
        let outcome = self.decide(
            entry.command(),
            Rules::under(entry.semantics()),
            entry.deletion_generation(),
            rev,
        );
        if let Some(change) = &outcome.change {
            self.history.commit_light(change, &outcome.extra_changes);
        }
        Some(outcome)
    }

    pub(crate) fn news(&self, cursor: Option<Revision>, term: u64) -> Option<News> {
        if self.room() == 0 || self.history.numbers().term != term {
            return None;
        }
        let since = cursor.filter(|at| *at >= self.history.floor() && *at >= self.light_floor());
        let changes = match since.and_then(|at| self.history.since(at).ok()) {
            Some(after) => after
                .filter(|change| told_again(&change.key))
                .map(|change| Change {
                    prior: None,
                    ..Change::clone(change)
                })
                .collect(),
            None => {
                let mut all: Vec<Change> = self
                    .resources
                    .iter()
                    .filter(|(key, _)| told_again(key))
                    .map(|(key, (value, meta))| Change {
                        revision: meta.mod_revision,
                        key: key.clone(),
                        kind: ChangeKind::Put,
                        value: value.clone(),
                        prior: None,
                        version_meta: *meta,
                    })
                    .collect();
                all.sort_by_key(|change| change.revision);
                all
            }
        };
        Some(News {
            term,
            since,
            upto: self.history.head(),
            through: self.last_applied_index,
            changes,
        })
    }

    pub(crate) fn hear(&mut self, news: News) -> Hearing {
        let numbers = self.history.numbers();
        let answered = |answer| Hearing {
            answer,
            told: Told::default(),
        };
        if news.term < numbers.term {
            return answered(Heard::Superseded);
        }
        let Some(since) = news.since else {
            if numbers.room == 0 || news.term != numbers.term || news.upto > numbers.top {
                return answered(Heard::NotYet);
            }
            return Hearing {
                answer: Heard::Taken,
                told: self.hear_all(news),
            };
        };
        if self.ear.heard != Some((news.term, since)) {
            return answered(Heard::TellAll);
        }
        self.ear.heard = Some((news.term, news.upto));
        self.ear
            .waiting
            .extend(news.changes.into_iter().map(|c| (c.revision, c)));
        Hearing {
            answer: Heard::Taken,
            told: self.drain_waiting(),
        }
    }

    fn hear_all(&mut self, news: News) -> Told {
        self.ear.waiting.clear();
        self.ear.heard = Some((news.term, news.upto));
        let named: BTreeSet<&ResourceKey> = news.changes.iter().map(|c| &c.key).collect();
        let held = self.resources.len();
        self.resources
            .retain(|key, _| !told_again(key) || named.contains(key));
        let mut told = Told {
            lost: self.resources.len() != held,
            ..Told::default()
        };
        for change in news.changes {
            let known = self.resources.get(&change.key).map(|(value, _)| value);
            if known != Some(&change.value) {
                self.take(change, &mut told);
            }
        }
        self.history.forget_light(news.upto);
        told
    }

    pub(super) fn drain_waiting(&mut self) -> Told {
        let mut told = Told::default();
        while let Some(first) = self.ear.waiting.first_entry() {
            if *first.key() > self.history.numbers().top {
                break;
            }
            let change = first.remove();
            self.take(change, &mut told);
        }
        if told.lost {
            self.history.forget_light(self.history.head());
        }
        told
    }

    fn take(&mut self, mut change: Change, told: &mut Told) {
        change.prior = match change.kind {
            ChangeKind::Put => self
                .resources
                .insert(
                    change.key.clone(),
                    (change.value.clone(), change.version_meta),
                )
                .map(|(value, _)| value),
            ChangeKind::Delete => self.resources.remove(&change.key).map(|(value, _)| value),
        };
        if change.revision <= self.history.head() {
            told.lost = true;
            return;
        }
        let change = Arc::new(change);
        self.history.commit_light(&change, &[]);
        told.changes.push(change);
    }
}
