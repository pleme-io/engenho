//! A judge of what clients saw.
//!
//! Clients write, read and watch while links are cut and members stop. The
//! judge is given all that they were told, and the one order the members ended
//! with, and names every promise that was broken. Each write puts a number of
//! its own into one register of one object, so each version seen has one maker.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

pub type Registers = BTreeMap<&'static str, u64>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Write {
    pub object: String,
    pub register: &'static str,
    pub value: u64,
    pub expected: Option<u64>,
    /// Whether it may be lost with the leader that took it.
    pub light: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Did {
    Wrote {
        write: Write,
        revision: u64,
    },
    Refused(Write),
    Unsure(Write),
    Read {
        object: String,
        found: Option<Version>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Act {
    pub began: Duration,
    pub ended: Duration,
    pub did: Did,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    pub revision: u64,
    pub registers: Registers,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub object: String,
    pub version: Version,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Watched {
    pub from: u64,
    pub events: Vec<Event>,
}

#[derive(Clone, Debug, Default)]
pub struct History {
    pub acts: Vec<Act>,
    pub watches: Vec<Watched>,
    /// Every change, oldest first, as one member holds them at the end.
    pub order: Vec<Event>,
    /// What each member holds at the end.
    pub members: Vec<BTreeMap<String, Version>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Broken {
    OneNumberTwoVersions(u64),
    AWriteWasLost(Write),
    ARefusedWriteWasDone(Write),
    ALaterWriteHasAnEarlierNumber(u64, u64),
    AWriteWasMadeOnAnOldVersion(Write),
    AReadWasOld {
        object: String,
        needed: u64,
        found: u64,
    },
    AReadIsOfNoWrite {
        object: String,
        found: u64,
    },
    ARegisterWentBack {
        object: String,
        at: u64,
    },
    AWatchWentBack(u64, u64),
    AWatchMissed(u64),
    MembersDiffer(String),
}

impl History {
    #[must_use]
    pub fn judge(&self) -> Vec<Broken> {
        let mut broken = Vec::new();
        self.numbers(&mut broken);
        self.writes(&mut broken);
        self.real_time(&mut broken);
        self.reads(&mut broken);
        self.registers(&mut broken);
        self.watches(&mut broken);
        self.members(&mut broken);
        broken
    }

    fn written(&self) -> impl Iterator<Item = (&Act, &Write, u64)> {
        self.acts.iter().filter_map(|act| match &act.did {
            Did::Wrote { write, revision } => Some((act, write, *revision)),
            _ => None,
        })
    }

    fn events(&self) -> impl Iterator<Item = &Event> {
        self.order
            .iter()
            .chain(self.watches.iter().flat_map(|watch| &watch.events))
    }

    fn numbers(&self, broken: &mut Vec<Broken>) {
        let mut known: BTreeMap<u64, (&str, &Registers)> = BTreeMap::new();
        let mut twice = BTreeSet::new();
        let reads = self.acts.iter().filter_map(|act| match &act.did {
            Did::Read {
                object,
                found: Some(version),
            } => Some((object.as_str(), version)),
            _ => None,
        });
        for (object, version) in self
            .events()
            .map(|event| (event.object.as_str(), &event.version))
            .chain(reads)
        {
            let this = (object, &version.registers);
            if *known.entry(version.revision).or_insert(this) != this {
                twice.insert(version.revision);
            }
        }
        for (_, write, revision) in self.written() {
            if known.get(&revision).is_some_and(|(object, registers)| {
                *object != write.object || registers.get(write.register) != Some(&write.value)
            }) {
                twice.insert(revision);
            }
        }
        broken.extend(twice.into_iter().map(Broken::OneNumberTwoVersions));
    }

    fn writes(&self, broken: &mut Vec<Broken>) {
        let order: BTreeSet<u64> = self.order.iter().map(|e| e.version.revision).collect();
        for (_, write, revision) in self.written() {
            if !write.light && !order.contains(&revision) {
                broken.push(Broken::AWriteWasLost(write.clone()));
            }
            let stood_on = self
                .order
                .iter()
                .rev()
                .find(|e| e.object == write.object && e.version.revision < revision)
                .map(|e| e.version.revision);
            if order.contains(&revision)
                && write
                    .expected
                    .is_some_and(|expected| Some(expected) != stood_on)
            {
                broken.push(Broken::AWriteWasMadeOnAnOldVersion(write.clone()));
            }
        }
        let made: BTreeSet<(&str, u64)> = self
            .events()
            .flat_map(|e| e.version.registers.iter().map(|(r, v)| (*r, *v)))
            .collect();
        broken.extend(self.acts.iter().filter_map(|act| match &act.did {
            Did::Refused(write) if made.contains(&(write.register, write.value)) => {
                Some(Broken::ARefusedWriteWasDone(write.clone()))
            }
            _ => None,
        }));
    }

    fn real_time(&self, broken: &mut Vec<Broken>) {
        let mut by_start: Vec<(Duration, u64)> = self
            .written()
            .map(|(act, _, rev)| (act.began, rev))
            .collect();
        by_start.sort_unstable();
        let mut by_end: Vec<(Duration, u64)> = self
            .written()
            .map(|(act, _, rev)| (act.ended, rev))
            .collect();
        by_end.sort_unstable();
        let mut done = by_end.into_iter().peekable();
        let mut newest = 0;
        for (began, revision) in by_start {
            while let Some((_, ended)) = done.next_if(|(ended, _)| *ended < began) {
                newest = newest.max(ended);
            }
            if revision <= newest {
                broken.push(Broken::ALaterWriteHasAnEarlierNumber(newest, revision));
            }
        }
    }

    fn reads(&self, broken: &mut Vec<Broken>) {
        let begun: BTreeMap<(&str, u64), Duration> = self
            .acts
            .iter()
            .filter_map(|act| match &act.did {
                Did::Wrote { write, .. } | Did::Unsure(write) | Did::Refused(write) => {
                    Some(((write.register, write.value), act.began))
                }
                Did::Read { .. } => None,
            })
            .collect();
        for act in &self.acts {
            let Did::Read { object, found } = &act.did else {
                continue;
            };
            let known = self.acts.iter().filter(|before| before.ended < act.began);
            let needed = known
                .filter_map(|before| match &before.did {
                    Did::Wrote { write, revision } if !write.light && write.object == *object => {
                        Some(*revision)
                    }
                    _ => None,
                })
                .max()
                .unwrap_or(0);
            let revision = found.as_ref().map_or(0, |version| version.revision);
            if revision < needed {
                broken.push(Broken::AReadWasOld {
                    object: object.clone(),
                    needed,
                    found: revision,
                });
            }
            let of_no_write = found.iter().flat_map(|v| &v.registers).any(|(r, v)| {
                *v != 0 && begun.get(&(*r, *v)).is_none_or(|began| *began > act.ended)
            });
            if of_no_write {
                broken.push(Broken::AReadIsOfNoWrite {
                    object: object.clone(),
                    found: revision,
                });
            }
        }
    }

    fn registers(&self, broken: &mut Vec<Broken>) {
        let light: BTreeSet<&str> = self
            .acts
            .iter()
            .filter_map(|act| match &act.did {
                Did::Wrote { write, .. } | Did::Unsure(write) if write.light => {
                    Some(write.register)
                }
                _ => None,
            })
            .collect();
        let mut had: BTreeMap<(&str, &str), Vec<u64>> = BTreeMap::new();
        for event in &self.order {
            for (register, value) in &event.version.registers {
                if light.contains(register) {
                    continue;
                }
                let values = had.entry((&event.object, register)).or_default();
                if values.last() == Some(value) {
                    continue;
                }
                if values.contains(value) {
                    broken.push(Broken::ARegisterWentBack {
                        object: event.object.clone(),
                        at: event.version.revision,
                    });
                }
                values.push(*value);
            }
        }
    }

    /// The changes made by light writes whose client was given no answer. A
    /// client that was told nothing cannot name the number its write had, so
    /// each is known by what it put in: a change of nothing else.
    fn unanswered_light_writes(&self) -> Vec<u64> {
        let unanswered: BTreeSet<(&str, &str, u64)> = self
            .acts
            .iter()
            .filter_map(|act| match &act.did {
                Did::Unsure(write) if write.light => {
                    Some((write.object.as_str(), write.register, write.value))
                }
                _ => None,
            })
            .collect();
        let mut before: BTreeMap<&str, &Registers> = BTreeMap::new();
        let mut light = Vec::new();
        for event in &self.order {
            let object = event.object.as_str();
            let old = before.insert(object, &event.version.registers);
            let only_light = event
                .version
                .registers
                .iter()
                .filter(|(register, value)| old.and_then(|o| o.get(*register)) != Some(value))
                .all(|(register, value)| unanswered.contains(&(object, *register, *value)));
            if only_light {
                light.push(event.version.revision);
            }
        }
        light
    }

    fn watches(&self, broken: &mut Vec<Broken>) {
        let lossy: BTreeSet<u64> = self
            .written()
            .filter(|(_, write, _)| write.light)
            .map(|(_, _, revision)| revision)
            .chain(self.unanswered_light_writes())
            .collect();
        for watch in &self.watches {
            let mut last = watch.from;
            for event in &watch.events {
                if event.version.revision <= last {
                    broken.push(Broken::AWatchWentBack(last, event.version.revision));
                }
                last = last.max(event.version.revision);
            }
            let seen: BTreeSet<u64> = watch.events.iter().map(|e| e.version.revision).collect();
            broken.extend(
                self.order
                    .iter()
                    .map(|e| e.version.revision)
                    .filter(|r| *r > watch.from && *r <= last)
                    .filter(|r| !seen.contains(r) && !lossy.contains(r))
                    .map(Broken::AWatchMissed),
            );
        }
    }

    fn members(&self, broken: &mut Vec<Broken>) {
        let Some((first, rest)) = self.members.split_first() else {
            return;
        };
        let objects: BTreeSet<&String> = self.members.iter().flat_map(BTreeMap::keys).collect();
        broken.extend(
            objects
                .into_iter()
                .filter(|object| rest.iter().any(|m| m.get(*object) != first.get(*object)))
                .map(|object| Broken::MembersDiffer(object.clone())),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn version(revision: u64, value: u64) -> Version {
        Version {
            revision,
            registers: BTreeMap::from([("r", value)]),
        }
    }

    fn event(revision: u64, value: u64) -> Event {
        Event {
            object: "a".into(),
            version: version(revision, value),
        }
    }

    fn write(value: u64, expected: Option<u64>) -> Write {
        Write {
            object: "a".into(),
            register: "r",
            value,
            expected,
            light: false,
        }
    }

    fn act(began: u64, ended: u64, did: Did) -> Act {
        Act {
            began: at(began),
            ended: at(ended),
            did,
        }
    }

    fn wrote(began: u64, ended: u64, value: u64, expected: Option<u64>, revision: u64) -> Act {
        let write = write(value, expected);
        act(began, ended, Did::Wrote { write, revision })
    }

    fn read(began: u64, ended: u64, found: Option<Version>) -> Act {
        let object = "a".into();
        act(began, ended, Did::Read { object, found })
    }

    fn sound() -> History {
        History {
            acts: vec![
                wrote(0, 1, 10, None, 1),
                wrote(2, 3, 11, Some(1), 2),
                read(4, 5, Some(version(2, 11))),
                act(4, 6, Did::Refused(write(12, Some(1)))),
                wrote(6, 9, 13, None, 3),
                read(6, 9, Some(version(2, 11))),
            ],
            watches: vec![Watched {
                from: 1,
                events: vec![event(2, 11), event(3, 13)],
            }],
            order: vec![event(1, 10), event(2, 11), event(3, 13)],
            members: vec![BTreeMap::from([("a".into(), version(3, 13))]); 3],
        }
    }

    #[test]
    fn a_sound_history_is_let_go() {
        assert_eq!(sound().judge(), []);
    }

    #[test]
    fn every_broken_promise_is_named() {
        let broken = |change: fn(&mut History)| {
            let mut history = sound();
            change(&mut history);
            history.judge()
        };
        let has = |broken: Vec<Broken>, what: Broken| {
            assert!(broken.contains(&what), "{what:?} is not in {broken:?}");
        };
        has(
            broken(|h| h.watches[0].events[0] = event(2, 99)),
            Broken::OneNumberTwoVersions(2),
        );
        has(
            broken(|h| {
                h.order.remove(2);
            }),
            Broken::AWriteWasLost(write(13, None)),
        );
        has(
            broken(|h| h.order.push(event(4, 12))),
            Broken::ARefusedWriteWasDone(write(12, Some(1))),
        );
        has(
            broken(|h| h.acts.push(wrote(20, 21, 14, None, 1))),
            Broken::ALaterWriteHasAnEarlierNumber(3, 1),
        );
        has(
            broken(|h| {
                h.acts.push(wrote(20, 21, 14, Some(2), 4));
                h.order.push(event(4, 14));
            }),
            Broken::AWriteWasMadeOnAnOldVersion(write(14, Some(2))),
        );
        has(
            broken(|h| h.acts.push(read(20, 21, Some(version(2, 11))))),
            Broken::AReadWasOld {
                object: "a".into(),
                needed: 3,
                found: 2,
            },
        );
        has(
            broken(|h| h.acts.push(read(20, 21, None))),
            Broken::AReadWasOld {
                object: "a".into(),
                needed: 3,
                found: 0,
            },
        );
        has(
            broken(|h| h.acts.push(read(20, 21, Some(version(9, 77))))),
            Broken::AReadIsOfNoWrite {
                object: "a".into(),
                found: 9,
            },
        );
        has(
            broken(|h| h.order.push(event(4, 10))),
            Broken::ARegisterWentBack {
                object: "a".into(),
                at: 4,
            },
        );
        has(
            broken(|h| h.watches[0].events.reverse()),
            Broken::AWatchWentBack(3, 2),
        );
        has(
            broken(|h| {
                h.watches[0].events.remove(0);
            }),
            Broken::AWatchMissed(2),
        );
        has(
            broken(|h| {
                h.members[2].clear();
            }),
            Broken::MembersDiffer("a".into()),
        );
    }

    #[test]
    fn a_watch_may_miss_a_light_write_nobody_was_told_of_and_no_other() {
        let seen = |revision, value, seen| {
            let mut event = event(revision, value);
            event.version.registers.insert("seen", seen);
            event
        };
        let missed = |light: bool| {
            let mut history = sound();
            let write = Write {
                register: "seen",
                light,
                ..write(20, None)
            };
            history.acts.push(act(20, 30, Did::Unsure(write)));
            history.order.push(seen(4, 13, 20));
            history.order.push(seen(5, 14, 20));
            history
        };
        let watched = |history: &mut History, events: &[Event]| {
            history.watches[0].events.extend_from_slice(events);
            history.judge()
        };
        assert_eq!(watched(&mut missed(true), &[seen(5, 14, 20)]), []);
        assert_eq!(
            watched(&mut missed(false), &[seen(5, 14, 20)]),
            [Broken::AWatchMissed(4)]
        );
        let mut later = missed(true);
        later.order.push(seen(6, 15, 20));
        assert_eq!(
            watched(&mut later, &[seen(4, 13, 20), seen(6, 15, 20)]),
            [Broken::AWatchMissed(5)]
        );
    }

    #[test]
    fn a_light_write_may_be_lost_but_never_shares_its_number() {
        let mut history = sound();
        let mut light = write(20, None);
        light.light = true;
        light.register = "seen";
        let did = Did::Wrote {
            write: light,
            revision: 4,
        };
        history.acts.push(act(20, 21, did));
        assert_eq!(history.judge(), []);
        history.order.push(event(4, 13));
        assert_eq!(history.judge(), [Broken::OneNumberTwoVersions(4)]);
    }
}
