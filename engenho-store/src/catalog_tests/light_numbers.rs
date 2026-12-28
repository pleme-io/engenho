use std::collections::BTreeMap;

use proptest::prelude::*;
use serde_json::json;

use crate::command::{LoggedCommand, Reason, ResourceCommand};
use crate::resource::ResourceKey;
use crate::revision::Revision;
use crate::state::{Heard, News, ResourceCatalog};

const NODES: usize = 3;

#[derive(Clone, Debug)]
enum Step {
    Elect(usize),
    Raise(u64),
    Keep(u8),
    Light(usize, u8),
    Catch(usize, usize),
    Crash(usize),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        1 => (0..NODES).prop_map(Step::Elect),
        2 => (1u64..5).prop_map(Step::Raise),
        3 => any::<u8>().prop_map(Step::Keep),
        6 => (0..NODES, any::<u8>()).prop_map(|(node, n)| Step::Light(node, n)),
        4 => (0..NODES, 1usize..6).prop_map(|(node, n)| Step::Catch(node, n)),
        1 => (0..NODES).prop_map(Step::Crash),
    ]
}

fn heartbeat(n: u8, at: usize) -> LoggedCommand {
    let name = format!("n{}", n % 3);
    LoggedCommand::proposed(ResourceCommand::put(
        ResourceKey::namespaced(
            "coordination.k8s.io",
            "v1",
            "Lease",
            "kube-node-lease",
            name,
        ),
        json!({"spec": {"renewTime": at}}),
        Reason::Controller,
    ))
}

fn decision(n: u8, at: usize) -> LoggedCommand {
    let name = format!("c{}", n % 3);
    LoggedCommand::proposed(ResourceCommand::put(
        ResourceKey::namespaced("", "v1", "ConfigMap", "default", name),
        json!({"data": {"at": at.to_string()}}),
        Reason::Operator,
    ))
}

#[derive(Default)]
struct Cluster {
    log: Vec<(u64, LoggedCommand)>,
    nodes: [ResourceCatalog; NODES],
    applied: [usize; NODES],
    leads: [u64; NODES],
    term: u64,
    kept: BTreeMap<usize, Revision>,
    light: Vec<(u64, Revision)>,
}

impl Cluster {
    fn catch_up(&mut self, node: usize, by: usize) {
        for _ in 0..by {
            let at = self.applied[node];
            let Some((term, entry)) = self.log.get(at) else {
                return;
            };
            let outcome = self.nodes[node].apply_logged(entry, *term, at as u64 + 1);
            self.applied[node] += 1;
            if let Some(change) = outcome.change {
                let told = *self.kept.entry(at).or_insert(change.revision);
                assert_eq!(told, change.revision, "two nodes number entry {at} apart");
            }
        }
    }

    fn leader(&self) -> Option<usize> {
        (0..NODES).find(|n| self.term > 0 && self.leads[*n] == self.term)
    }

    fn lead(&mut self, entry: LoggedCommand) {
        if let Some(leader) = self.leader() {
            self.log.push((self.term, entry));
            self.catch_up(leader, usize::MAX);
        }
    }

    fn check(&self) {
        let kept: Vec<(u64, Revision)> = self
            .kept
            .iter()
            .map(|(at, rev)| (self.log[*at].0, *rev))
            .collect();
        assert!(kept.windows(2).all(|w| w[0].1 < w[1].1), "{kept:?}");
        for (at, (term, number)) in self.light.iter().enumerate() {
            for (later, next) in &self.light[at + 1..] {
                assert!(later != term || next > number, "{number} then {next}");
            }
            for (other, next) in self.light.iter().chain(&kept) {
                assert!(other <= term || next > number, "{number} then {next}");
            }
            assert!(kept.iter().all(|(_, rev)| rev != number), "{number} twice");
        }
    }
}

proptest! {
    #[test]
    fn a_version_number_never_goes_back_though_light_writes_are_lost(
        steps in proptest::collection::vec(step(), 1..80),
    ) {
        let mut c = Cluster::default();
        for (at, step) in steps.into_iter().enumerate() {
            match step {
                Step::Elect(node) => {
                    c.catch_up(node, usize::MAX);
                    c.term += 1;
                    c.leads[node] = c.term;
                }
                Step::Raise(room) => {
                    c.lead(LoggedCommand::proposed(ResourceCommand::Ceiling { room }));
                }
                Step::Keep(n) => c.lead(decision(n, at)),
                Step::Light(node, n) => {
                    let term = c.leads[node];
                    if let Some(outcome) = c.nodes[node].apply_light(&heartbeat(n, at), term) {
                        let number = outcome.change.expect("every heartbeat differs").revision;
                        if c.leader() == Some(node) {
                            let newest = c.kept.values().max().copied().unwrap_or_default();
                            prop_assert!(number > newest);
                        }
                        c.light.push((term, number));
                    }
                }
                Step::Catch(node, by) => c.catch_up(node, by),
                Step::Crash(node) => {
                    let disk = serde_json::to_vec(&c.nodes[node]).unwrap();
                    c.nodes[node] = serde_json::from_slice(&disk).unwrap();
                    c.leads[node] = 0;
                }
            }
            c.check();
        }
    }
}

fn kept(catalog: &mut ResourceCatalog, entry: &LoggedCommand, term: u64) -> Option<Revision> {
    let index = catalog.last_applied_index + 1;
    let outcome = catalog.apply_logged(entry, term, index);
    outcome.change.map(|change| change.revision)
}

#[test]
fn a_store_that_never_raised_a_ceiling_is_written_as_it_was() {
    let mut catalog = ResourceCatalog::default();
    for at in 1..=3 {
        assert_eq!(
            kept(&mut catalog, &decision(0, at), 1),
            Some(Revision(at as u64))
        );
    }
    let written = serde_json::to_value(&catalog).unwrap();
    assert_eq!(written.get("shape"), None);
    assert_eq!(written.get("numbers"), None);
}

#[test]
fn a_raised_ceiling_leaves_room_and_a_lowered_one_takes_it_back() {
    let ceiling = |room| LoggedCommand::proposed(ResourceCommand::Ceiling { room });
    let mut catalog = ResourceCatalog::default();
    kept(&mut catalog, &decision(0, 1), 1);
    kept(&mut catalog, &ceiling(2), 1);
    assert_eq!(catalog.revision(), Revision(1));
    let light = |catalog: &mut ResourceCatalog, at| {
        catalog
            .apply_light(&heartbeat(0, at), 1)
            .and_then(|o| o.change)
            .map(|c| c.revision)
    };
    assert_eq!(light(&mut catalog, 1), Some(Revision(2)));
    assert_eq!(kept(&mut catalog, &decision(0, 2), 1), Some(Revision(4)));
    assert_eq!(light(&mut catalog, 2), Some(Revision(5)));
    assert_eq!(light(&mut catalog, 3), Some(Revision(6)));
    assert_eq!(light(&mut catalog, 4), None);
    let written = serde_json::to_string(&catalog).unwrap();
    assert!(!written.contains("kube-node-lease"), "{written}");
    assert!(
        written.starts_with(r#"{"shape":"numbered image""#),
        "{written}"
    );
    assert!(
        crate::records::RecordsHead::read(written.as_bytes())
            .unwrap()
            .is_none()
    );

    kept(&mut catalog, &ceiling(0), 1);
    assert_eq!(catalog.len(), 1, "the heartbeat left with the room");
    assert_eq!(light(&mut catalog, 5), None);
    assert_eq!(kept(&mut catalog, &heartbeat(0, 6), 1), Some(Revision(7)));
}

#[derive(Clone, Debug)]
enum Talk {
    Keep(u8),
    Light(u8),
    Forget(u8),
    Raise(u64),
    Catch(usize),
    Tell,
    TellAndLoseTheAnswer,
    Late,
    Reload,
}

fn talk() -> impl Strategy<Value = Talk> {
    prop_oneof![
        3 => any::<u8>().prop_map(Talk::Keep),
        6 => any::<u8>().prop_map(Talk::Light),
        1 => any::<u8>().prop_map(Talk::Forget),
        1 => (1u64..5).prop_map(Talk::Raise),
        4 => (1usize..4).prop_map(Talk::Catch),
        5 => Just(Talk::Tell),
        1 => Just(Talk::TellAndLoseTheAnswer),
        1 => Just(Talk::Late),
        1 => Just(Talk::Reload),
    ]
}

struct Pair {
    log: Vec<LoggedCommand>,
    leader: ResourceCatalog,
    member: ResourceCatalog,
    applied: usize,
    cursor: Option<Revision>,
    sent: Option<News>,
    seen: BTreeMap<ResourceKey, serde_json::Value>,
    last: Revision,
}

impl Pair {
    fn lead(&mut self, entry: LoggedCommand) {
        self.log.push(entry);
        let at = self.log.len();
        self.leader.apply_logged(&self.log[at - 1], 1, at as u64);
    }

    fn see(&mut self, told: &crate::state::Told) {
        if told.lost {
            self.seen.clear();
            for (key, (value, _)) in &self.member.resources {
                self.seen.insert(key.clone(), value.clone());
            }
            self.last = self.member.revision();
        }
        for change in &told.changes {
            self.see_one(change, told.lost);
        }
    }

    fn see_one(&mut self, change: &crate::revision::Change, listed: bool) {
        if listed {
            return;
        }
        assert!(
            change.revision > self.last,
            "{} after {}",
            change.revision,
            self.last
        );
        self.last = change.revision;
        match change.kind {
            crate::revision::ChangeKind::Put => {
                self.seen.insert(change.key.clone(), change.value.clone());
            }
            crate::revision::ChangeKind::Delete => {
                self.seen.remove(&change.key);
            }
        }
    }

    fn catch_up(&mut self, by: usize) {
        for _ in 0..by {
            let Some(entry) = self.log.get(self.applied) else {
                return;
            };
            self.applied += 1;
            let outcome = self.member.apply_logged(entry, 1, self.applied as u64);
            self.see(&outcome.told);
            for change in outcome.changes() {
                self.see_one(change, false);
            }
        }
    }

    fn hear(&mut self, news: News) -> Heard {
        let hearing = self.member.hear(news);
        self.see(&hearing.told);
        hearing.answer
    }

    fn tell(&mut self, answered: bool) {
        let Some(news) = self.leader.news(self.cursor, 1) else {
            return;
        };
        let upto = news.upto;
        self.sent = Some(news.clone());
        match self.hear(news) {
            _ if !answered => {}
            Heard::Taken => self.cursor = Some(upto),
            Heard::TellAll => self.cursor = None,
            Heard::NotYet | Heard::Superseded => {}
        }
    }

    fn check(&self) {
        let held: BTreeMap<_, _> = self
            .member
            .resources
            .iter()
            .map(|(key, (value, _))| (key.clone(), value.clone()))
            .collect();
        assert_eq!(self.seen, held, "a watcher holds what its member holds");
    }
}

proptest! {
    #[test]
    fn whatever_is_lost_or_late_a_watcher_ends_with_what_the_leader_holds(
        talks in proptest::collection::vec(talk(), 1..80),
    ) {
        let mut p = Pair {
            log: Vec::new(),
            leader: ResourceCatalog::default(),
            member: ResourceCatalog::default(),
            applied: 0,
            cursor: None,
            sent: None,
            seen: BTreeMap::new(),
            last: Revision::ZERO,
        };
        p.lead(LoggedCommand::proposed(ResourceCommand::Ceiling { room: 3 }));
        for (at, talk) in talks.into_iter().enumerate() {
            match talk {
                Talk::Keep(n) => p.lead(decision(n, at)),
                Talk::Raise(room) => {
                    p.lead(LoggedCommand::proposed(ResourceCommand::Ceiling { room }));
                }
                Talk::Light(n) => {
                    p.leader.apply_light(&heartbeat(n, at), 1);
                }
                Talk::Forget(n) => {
                    let key = heartbeat(n, at).command().keys()[0].clone();
                    let gone = ResourceCommand::delete(key, Reason::Controller);
                    p.leader.apply_light(&LoggedCommand::proposed(gone), 1);
                }
                Talk::Catch(by) => p.catch_up(by),
                Talk::Tell => p.tell(true),
                Talk::TellAndLoseTheAnswer => p.tell(false),
                Talk::Late => {
                    if let Some(news) = p.sent.clone() {
                        p.hear(news);
                    }
                }
                Talk::Reload => {
                    let disk = serde_json::to_vec(&p.member).unwrap();
                    p.member = serde_json::from_slice(&disk).unwrap();
                    p.see(&crate::state::Told { changes: vec![], lost: true });
                }
            }
            p.check();
        }
        p.catch_up(usize::MAX);
        for _ in 0..3 {
            p.tell(true);
        }
        p.check();
        prop_assert_eq!(&p.member.resources, &p.leader.resources);
        prop_assert_eq!(p.member.revision(), p.leader.revision());
    }
}
