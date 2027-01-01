use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use engenho_types::state_class::StateClass;
use engenho_types::written::{LightClass, custom_facts};

use super::{ApplyOutcome, ResourceCatalog, Rules};
use crate::command::{Held, LoggedCommand, ResourceOp, Upon, may_be_told};
use crate::resource::{ResourceKey, ResourceValue};
use crate::revision::{Change, ChangeKind, Revision, VersionMeta};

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

type Stored = (ResourceValue, VersionMeta);

/// What stands between the objects a reader sees and the ones the log made.
#[derive(Clone, Debug, Default)]
pub(crate) struct Light {
    /// For each object whose newest write is light, what the log holds of it.
    under: BTreeMap<ResourceKey, Option<Stored>>,
    /// Objects with a kept write on its way to the log: the leader gives them
    /// no light write until it lands.
    on_the_way: BTreeMap<ResourceKey, usize>,
    /// The last entry that touched an object no log need ever hold.
    touched: u64,
    /// The custom kinds whose owner says their status is seen again, each with
    /// the fields that are not. Read from the definitions when it is empty.
    custom: Option<CustomKinds>,
}

type CustomKinds = BTreeMap<(String, String), BTreeSet<String>>;

const DEFINITION: (&str, &str) = ("apiextensions.k8s.io", "CustomResourceDefinition");

pub(crate) enum Road<T> {
    Light(T),
    Kept(LoggedCommand),
    NoNumber(LoggedCommand),
}

impl<T> Road<T> {
    pub(crate) fn told<U>(self, tell: impl FnOnce(T) -> U) -> Road<U> {
        match self {
            Self::Light(outcome) => Road::Light(tell(outcome)),
            Self::Kept(command) => Road::Kept(command),
            Self::NoNumber(command) => Road::NoNumber(command),
        }
    }
}

#[derive(Default)]
pub(super) struct Laid {
    pub(super) keys: Vec<ResourceKey>,
    pub(super) lost: bool,
}

fn class_of(key: &ResourceKey) -> Option<LightClass> {
    LightClass::of(&key.group, &key.kind, key.namespace.as_deref())
}

fn needs_no_log(key: &ResourceKey) -> bool {
    class_of(key).is_some_and(LightClass::needs_no_log)
}

fn custom_kinds(resources: &BTreeMap<ResourceKey, Stored>) -> CustomKinds {
    resources
        .iter()
        .filter(|(key, _)| (key.group.as_str(), key.kind.as_str()) == DEFINITION)
        .filter_map(|(_, (definition, _))| {
            let spec = &definition["spec"];
            let kind = (
                spec["group"].as_str()?.to_string(),
                spec["names"]["kind"].as_str()?.to_string(),
            );
            Some((kind, custom_facts(definition)?))
        })
        .collect()
}

impl ResourceCatalog {
    /// Whether the history holds entries only a light-reading member reads.
    pub(crate) fn had_light(&self) -> bool {
        self.history.numbers().term > 0
    }

    pub(crate) fn room(&self) -> u64 {
        self.history.numbers().room
    }

    pub(crate) fn light_floor(&self) -> Revision {
        self.history.light_floor()
    }

    /// Whether the log never held this object, though readers see it.
    pub(crate) fn is_never_kept(&self, key: &ResourceKey) -> bool {
        matches!(self.light.under.get(key), Some(None))
    }

    fn is_seen_again(&mut self, change: &Change) -> bool {
        let parts = change.written();
        if class_of(&change.key) != Some(LightClass::CustomStatus) {
            return parts.iter().all(|part| part.class == StateClass::Observed);
        }
        let kind = (change.key.group.clone(), change.key.kind.clone());
        let resources = &self.resources;
        let custom = self
            .light
            .custom
            .get_or_insert_with(|| custom_kinds(resources));
        custom.get(&kind).is_some_and(|facts| {
            parts.iter().all(|part| {
                part.path
                    .strip_prefix("/status/")
                    .is_some_and(|field| !facts.contains(field))
            })
        })
    }

    pub(crate) fn numbered_in(&self, term: u64, room: u64) -> bool {
        let numbers = self.history.numbers();
        numbers.term == term && numbers.room == room
    }

    pub(crate) fn has_light_number(&self, term: u64) -> bool {
        self.last_applied_term <= term && self.history.light_revision(term).is_some()
    }

    /// The object as the log made it, whatever light writes lie on it.
    pub(super) fn kept(&self, key: &ResourceKey) -> Option<&Stored> {
        match self.light.under.get(key) {
            Some(under) => under.as_ref(),
            None => self.resources.get(key),
        }
    }

    fn uncover(&mut self, key: &ResourceKey) -> bool {
        let Some(under) = self.light.under.remove(key) else {
            return false;
        };
        match under {
            Some(kept) => self.resources.insert(key.clone(), kept),
            None => self.resources.remove(key),
        };
        true
    }

    pub(super) fn raise_ceiling(&mut self, room: u64, term: u64) -> ApplyOutcome {
        let numbers = self.history.numbers();
        self.history.raise(room, term);
        if term != numbers.term || room == 0 {
            self.light.on_the_way.clear();
        }
        let mut told = Told::default();
        if room == 0 {
            for key in self.light.under.keys().cloned().collect::<Vec<_>>() {
                told.lost |= self.uncover(&key);
            }
        }
        ApplyOutcome {
            told,
            reshaped: (room == 0) != (numbers.room == 0),
            ..ApplyOutcome::no_change(ResourceOp::NoOp)
        }
    }

    /// Lay down what a kept write stands on, before it is applied.
    pub(super) fn lay(
        &mut self,
        entry: &LoggedCommand,
        term: u64,
        index: u64,
    ) -> Result<Laid, ApplyOutcome> {
        let mut laid = Laid::default();
        if entry
            .command()
            .keys()
            .iter()
            .any(|key| (key.group.as_str(), key.kind.as_str()) == DEFINITION)
        {
            self.light.custom = None;
        }
        if self.light.under.is_empty() && self.room() == 0 && entry.upon().is_none() {
            return Ok(laid);
        }
        for key in entry.command().keys() {
            if let Some(waits) = self.light.on_the_way.get_mut(key) {
                *waits -= 1;
                if *waits == 0 {
                    self.light.on_the_way.remove(key);
                }
            }
            if needs_no_log(key) {
                self.light.touched = index;
            }
        }
        if entry.upon().is_some_and(|upon| upon.term != term) {
            return Err(ApplyOutcome::no_change(ResourceOp::Conflict));
        }
        for held in entry.upon().iter().flat_map(|upon| &upon.held) {
            if self.kept(&held.key).map(|(_, meta)| meta.mod_revision) != held.over {
                continue;
            }
            self.light.under.remove(&held.key);
            self.resources
                .insert(held.key.clone(), (held.value.clone(), held.meta));
            laid.keys.push(held.key.clone());
        }
        if !self.light.under.is_empty() {
            for key in entry.command().keys() {
                laid.lost |= self.uncover(key);
            }
        }
        if laid.lost {
            self.history.forget_light(self.history.head());
        }
        Ok(laid)
    }

    /// Which road the leader of `term` sends a write down: told now, or kept
    /// by the log together with the light writes it stands on.
    /// A write of a class in `always_kept` is told to nobody before it is kept.
    pub(crate) fn choose_road(
        &mut self,
        entry: LoggedCommand,
        term: u64,
        always_kept: &BTreeSet<LightClass>,
    ) -> Road<ApplyOutcome> {
        if self.unreadable_touched_by(entry.command()).is_some() {
            return Road::Kept(entry);
        }
        if let [key] = entry.command().keys()[..]
            && entry.under().is_none_or(|hold| hold.stands(self, term))
            && !self.light.on_the_way.contains_key(key)
            && class_of(key).is_some_and(|class| !always_kept.contains(&class))
            && (needs_no_log(key) || self.resources.contains_key(key))
        {
            let Some(rev) = self
                .has_light_number(term)
                .then(|| self.history.light_revision(term))
                .flatten()
            else {
                return Road::NoNumber(entry);
            };
            let key = key.clone();
            if let Some(outcome) = self.try_light(&entry, &key, rev) {
                return Road::Light(outcome);
            }
        }
        let mut held = Vec::new();
        for key in entry.command().keys() {
            if !may_be_told(key) {
                continue;
            }
            *self.light.on_the_way.entry(key.clone()).or_default() += 1;
            if let Some(under) = self.light.under.get(key)
                && let Some((value, meta)) = self.resources.get(key)
            {
                held.push(Held {
                    key: key.clone(),
                    value: value.clone(),
                    meta: *meta,
                    over: under.as_ref().map(|(_, meta)| meta.mod_revision),
                });
            }
        }
        Road::Kept(entry.stands_upon(Upon { term, held }))
    }

    fn try_light(
        &mut self,
        entry: &LoggedCommand,
        key: &ResourceKey,
        rev: Revision,
    ) -> Option<ApplyOutcome> {
        let before = self.resources.get(key).cloned();
        let outcome = self.decide(
            entry.command(),
            Rules::under(entry.semantics(), entry.named()),
            entry.deletion_generation(),
            rev,
        );
        let never_kept = before.is_none() || self.is_never_kept(key);
        let Some(change) = &outcome.change else {
            return (needs_no_log(key) && never_kept).then_some(outcome);
        };
        let light = outcome.extra_changes.is_empty()
            && match change.kind {
                ChangeKind::Put => self.is_seen_again(change),
                ChangeKind::Delete => needs_no_log(key) && never_kept,
            };
        if !light {
            match before {
                Some(stored) => self.resources.insert(key.clone(), stored),
                None => self.resources.remove(key),
            };
            return None;
        }
        self.cover(key, change.kind, before);
        self.history.commit_light(change, &[]);
        Some(outcome)
    }

    fn cover(&mut self, key: &ResourceKey, kind: ChangeKind, before: Option<Stored>) {
        match kind {
            ChangeKind::Put => {
                self.light.under.entry(key.clone()).or_insert(before);
            }
            ChangeKind::Delete => {
                self.light.under.remove(key);
            }
        }
    }

    pub(crate) fn news(&self, cursor: Option<Revision>, term: u64) -> Option<News> {
        if self.room() == 0 || self.history.numbers().term != term {
            return None;
        }
        let since = cursor.filter(|at| *at >= self.history.floor() && *at >= self.light_floor());
        let changes = match since.and_then(|at| self.history.since(at).ok()) {
            Some(after) => after
                .filter(|change| self.history.was_light(change.revision))
                .map(|change| Change {
                    prior: None,
                    ..Change::clone(change)
                })
                .collect(),
            None => {
                let mut all: Vec<Change> = self
                    .light
                    .under
                    .keys()
                    .filter_map(|key| self.resources.get_key_value(key))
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
        if self.light.touched > news.through {
            return answered(Heard::NotYet);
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
        let unnamed: Vec<ResourceKey> = self
            .light
            .under
            .keys()
            .filter(|key| !named.contains(key))
            .cloned()
            .collect();
        let mut told = Told::default();
        for key in &unnamed {
            told.lost |= self.uncover(key);
        }
        for change in news.changes {
            self.replace(change, &mut told);
        }
        self.history.forget_light(news.upto);
        told
    }

    fn replace(&mut self, change: Change, told: &mut Told) {
        let live = self.resources.get(&change.key);
        if live.is_some_and(|(value, _)| *value == change.value) {
            return;
        }
        let from_another_leader = self.light.under.contains_key(&change.key)
            && live.is_some_and(|(_, meta)| meta.mod_revision >= change.revision);
        if from_another_leader {
            told.lost |= self.uncover(&change.key);
        }
        self.take(change, told);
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
        let before = self.resources.get(&change.key).cloned();
        let settled = match &before {
            Some((_, meta)) => meta.mod_revision >= change.revision,
            None => change.kind == ChangeKind::Delete || !needs_no_log(&change.key),
        };
        if settled {
            return;
        }
        match change.kind {
            ChangeKind::Put => self.resources.insert(
                change.key.clone(),
                (change.value.clone(), change.version_meta),
            ),
            ChangeKind::Delete => self.resources.remove(&change.key),
        };
        change.prior = before.as_ref().map(|(value, _)| value.clone());
        self.cover(&change.key, change.kind, before);
        if change.revision <= self.history.head() {
            told.lost = true;
            return;
        }
        let change = Arc::new(change);
        self.history.commit_light(&change, &[]);
        told.changes.push(change);
    }
}
