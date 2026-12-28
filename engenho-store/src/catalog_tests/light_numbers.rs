use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use serde_json::json;

use crate::command::{LoggedCommand, Reason, ResourceCommand};
use crate::resource::ResourceKey;
use crate::revision::Revision;
use crate::state::{ApplyOutcome, Heard, News, ResourceCatalog, Road};

const NODES: usize = 3;

fn deployment() -> ResourceKey {
    ResourceKey::namespaced("apps", "v1", "Deployment", "default", "d")
}

fn seen(at: usize) -> LoggedCommand {
    let patch = json!({"status": {"readyReplicas": at}});
    LoggedCommand::proposed(ResourceCommand::patch(
        deployment(),
        patch,
        Reason::Controller,
    ))
}

fn asked(at: usize) -> LoggedCommand {
    let patch = json!({"spec": {"replicas": at}});
    LoggedCommand::proposed(ResourceCommand::patch(
        deployment(),
        patch,
        Reason::Operator,
    ))
}

fn born() -> LoggedCommand {
    let value = json!({"spec": {"replicas": 0}, "status": {"readyReplicas": 0}});
    LoggedCommand::proposed(ResourceCommand::put(deployment(), value, Reason::Operator))
}

fn light(node: &mut ResourceCatalog, entry: LoggedCommand, term: u64) -> Option<ApplyOutcome> {
    match node.choose_road(entry, term, &BTreeSet::new()) {
        Road::Light(outcome) => Some(outcome),
        Road::Kept(_) | Road::NoNumber(_) => None,
    }
}

fn kept_state(node: &ResourceCatalog) -> serde_json::Value {
    serde_json::to_value(node).unwrap()["resources"].take()
}

#[derive(Clone, Debug)]
enum Step {
    Elect(usize),
    Raise(u64),
    Keep(u8),
    Light(usize, u8),
    Seen(usize),
    Asked(usize),
    Catch(usize, usize),
    Crash(usize),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        1 => (0..NODES).prop_map(Step::Elect),
        2 => (1u64..5).prop_map(Step::Raise),
        3 => any::<u8>().prop_map(Step::Keep),
        6 => (0..NODES, any::<u8>()).prop_map(|(node, n)| Step::Light(node, n)),
        4 => (0..NODES).prop_map(Step::Seen),
        3 => (0..NODES).prop_map(Step::Asked),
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
    states: BTreeMap<usize, serde_json::Value>,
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
            let state = kept_state(&self.nodes[node]);
            let first = self.states.entry(at).or_insert_with(|| state.clone());
            assert_eq!(*first, state, "two nodes keep entry {at} apart");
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

    fn send(&mut self, node: usize, entry: LoggedCommand) {
        let term = self.leads[node];
        if term == 0 {
            return;
        }
        match self.nodes[node].choose_road(entry, term, &BTreeSet::new()) {
            Road::Light(outcome) => {
                if let Some(change) = outcome.change {
                    if self.leader() == Some(node) {
                        let newest = self.kept.values().max().copied().unwrap_or_default();
                        assert!(change.revision > newest);
                    }
                    self.light.push((term, change.revision));
                }
            }
            Road::Kept(entry) if term == self.term => {
                self.log.push((term, entry));
                self.catch_up(node, usize::MAX);
            }
            Road::Kept(_) | Road::NoNumber(_) => {}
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
        c.log.push((0, born()));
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
                Step::Light(node, n) => c.send(node, heartbeat(n, at)),
                Step::Seen(node) => c.send(node, seen(at)),
                Step::Asked(node) => c.send(node, asked(at)),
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
    let beat = |catalog: &mut ResourceCatalog, at| {
        light(catalog, heartbeat(0, at), 1)
            .and_then(|o| o.change)
            .map(|c| c.revision)
    };
    assert_eq!(beat(&mut catalog, 1), Some(Revision(2)));
    assert_eq!(kept(&mut catalog, &decision(0, 2), 1), Some(Revision(4)));
    assert_eq!(beat(&mut catalog, 2), Some(Revision(5)));
    assert_eq!(beat(&mut catalog, 3), Some(Revision(6)));
    assert_eq!(beat(&mut catalog, 4), None);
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
    assert_eq!(beat(&mut catalog, 5), None);
    assert_eq!(kept(&mut catalog, &heartbeat(0, 6), 1), Some(Revision(7)));
}

#[derive(Clone, Debug)]
enum Talk {
    Keep(u8),
    Light(u8),
    Forget(u8),
    Seen,
    Asked,
    Gone,
    Born,
    Raise(u64),
    Log(usize),
    Lead,
    Catch(usize),
    Tell,
    TellAndLoseTheAnswer,
    Late,
    Reload,
}

fn talk() -> impl Strategy<Value = Talk> {
    prop_oneof![
        3 => any::<u8>().prop_map(Talk::Keep),
        5 => any::<u8>().prop_map(Talk::Light),
        1 => any::<u8>().prop_map(Talk::Forget),
        6 => Just(Talk::Seen),
        4 => Just(Talk::Asked),
        1 => Just(Talk::Gone),
        2 => Just(Talk::Born),
        1 => (1u64..5).prop_map(Talk::Raise),
        5 => any::<usize>().prop_map(Talk::Log),
        6 => Just(Talk::Lead),
        4 => (1usize..4).prop_map(Talk::Catch),
        5 => Just(Talk::Tell),
        1 => Just(Talk::TellAndLoseTheAnswer),
        1 => Just(Talk::Late),
        1 => Just(Talk::Reload),
    ]
}

struct Pair {
    on_the_way: Vec<(LoggedCommand, Option<usize>)>,
    log: Vec<(LoggedCommand, Option<usize>)>,
    leader: ResourceCatalog,
    led: usize,
    member: ResourceCatalog,
    applied: usize,
    states: Vec<serde_json::Value>,
    ready: Option<usize>,
    cursor: Option<Revision>,
    sent: Option<News>,
    seen: BTreeMap<ResourceKey, serde_json::Value>,
    last: Revision,
}

impl Pair {
    fn send(&mut self, entry: LoggedCommand, ready: Option<usize>) {
        match self.leader.choose_road(entry, 1, &BTreeSet::new()) {
            Road::Light(outcome) => {
                if outcome.change.is_some() && ready.is_some() {
                    self.ready = ready;
                }
            }
            Road::Kept(entry) => self.on_the_way.push((entry, ready)),
            Road::NoNumber(entry) => {
                let raise = LoggedCommand::proposed(ResourceCommand::Ceiling { room: 3 });
                self.log.push((raise, None));
                while self.lead() {}
                if self.leader.has_light_number(1) {
                    self.send(entry, ready);
                }
            }
        }
    }

    fn lead(&mut self) -> bool {
        let Some((entry, ready)) = self.log.get(self.led) else {
            return false;
        };
        self.led += 1;
        let outcome = self.leader.apply_logged(entry, 1, self.led as u64);
        if self.led > self.states.len() {
            self.states.push(kept_state(&self.leader));
        }
        assert_eq!(self.states[self.led - 1], kept_state(&self.leader));
        let stands = self.leader.get(&deployment()).is_some();
        if !stands {
            self.ready = None;
        } else if outcome.op == crate::command::ResourceOp::Created
            && outcome.change.is_some_and(|c| c.key == deployment())
        {
            self.ready = Some(0);
        } else if ready.is_some() {
            self.ready = *ready;
        }
        true
    }

    fn see(&mut self, told: &crate::state::Told) {
        if told.lost {
            self.seen.clear();
            for (key, (value, _)) in &self.member.resources {
                self.seen.insert(key.clone(), value.clone());
            }
            self.last = self.member.revision();
            return;
        }
        for change in &told.changes {
            self.see_one(change);
        }
    }

    fn see_one(&mut self, change: &crate::revision::Change) {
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
            let Some((entry, _)) = self.log.get(self.applied) else {
                return;
            };
            self.applied += 1;
            let outcome = self.member.apply_logged(entry, 1, self.applied as u64);
            if self.applied > self.states.len() {
                self.states.push(kept_state(&self.member));
            }
            assert_eq!(self.states[self.applied - 1], kept_state(&self.member));
            self.see(&outcome.told);
            if !outcome.told.lost {
                for change in outcome.changes() {
                    self.see_one(change);
                }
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
        let ready = self
            .leader
            .get(&deployment())
            .map(|d| d["status"]["readyReplicas"].clone());
        assert_eq!(
            ready,
            self.ready.map(|at| json!(at)),
            "a status was lost at the leader"
        );
    }
}

proptest! {
    #[test]
    fn whatever_is_lost_or_late_a_watcher_ends_with_what_the_leader_holds(
        talks in proptest::collection::vec(talk(), 1..120),
    ) {
        let mut p = Pair {
            on_the_way: Vec::new(),
            log: Vec::new(),
            leader: ResourceCatalog::default(),
            led: 0,
            member: ResourceCatalog::default(),
            applied: 0,
            states: Vec::new(),
            ready: None,
            cursor: None,
            sent: None,
            seen: BTreeMap::new(),
            last: Revision::ZERO,
        };
        p.log.push((LoggedCommand::proposed(ResourceCommand::Ceiling { room: 3 }), None));
        p.lead();
        for (at, talk) in talks.into_iter().enumerate() {
            match talk {
                Talk::Keep(n) => p.send(decision(n, at), None),
                Talk::Raise(room) => p.log.push((
                    LoggedCommand::proposed(ResourceCommand::Ceiling { room }),
                    None,
                )),
                Talk::Light(n) => p.send(heartbeat(n, at), None),
                Talk::Seen => p.send(seen(at), Some(at)),
                Talk::Asked => p.send(asked(at), None),
                Talk::Born => {
                    if p.leader.get(&deployment()).is_none() && p.on_the_way.is_empty() && p.led == p.log.len() {
                        p.send(born(), None);
                    }
                }
                Talk::Gone => p.send(
                    LoggedCommand::proposed(ResourceCommand::delete(deployment(), Reason::Operator)),
                    None,
                ),
                Talk::Forget(n) => {
                    let key = heartbeat(n, at).command().keys()[0].clone();
                    let gone = ResourceCommand::delete(key, Reason::Controller);
                    p.send(LoggedCommand::proposed(gone), None);
                }
                Talk::Log(which) => {
                    if !p.on_the_way.is_empty() {
                        let which = which % p.on_the_way.len();
                        let entry = p.on_the_way.remove(which);
                        p.log.push(entry);
                    }
                }
                Talk::Lead => {
                    p.lead();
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
        let rest = std::mem::take(&mut p.on_the_way);
        p.log.extend(rest);
        while p.lead() {}
        p.catch_up(usize::MAX);
        for _ in 0..3 {
            p.tell(true);
        }
        p.check();
        prop_assert_eq!(&p.member.resources, &p.leader.resources);
        prop_assert_eq!(p.member.revision(), p.leader.revision());
    }
}

#[test]
fn a_watcher_that_saw_a_lost_light_write_is_told_to_list_again() {
    let ceiling = LoggedCommand::proposed(ResourceCommand::Ceiling { room: 4 });
    let mut nodes = [
        ResourceCatalog::default(),
        ResourceCatalog::default(),
        ResourceCatalog::default(),
    ];
    for node in &mut nodes {
        kept(node, &born(), 1);
        kept(node, &ceiling, 1);
    }
    let [old, stays, new] = &mut nodes;
    assert_eq!(stays.hear(old.news(None, 1).unwrap()).answer, Heard::Taken);
    let cursor = old.revision();
    light(old, seen(7), 1).unwrap();
    let heard = stays.hear(old.news(Some(cursor), 1).unwrap());
    assert_eq!((heard.answer, heard.told.changes.len()), (Heard::Taken, 1));
    let saw = stays.revision();
    assert_eq!(
        stays.get(&deployment()).unwrap()["status"]["readyReplicas"],
        7
    );

    kept(stays, &ceiling, 2);
    kept(new, &ceiling, 2);
    assert!(
        stays.light_floor() >= saw,
        "a watch from {saw} would go on in silence"
    );
    let heard = stays.hear(new.news(None, 2).unwrap());
    assert_eq!(heard.answer, Heard::Taken);
    assert!(
        heard.told.lost,
        "the write no leader has was not taken back"
    );
    assert_eq!(
        stays.get(&deployment()).unwrap()["status"]["readyReplicas"],
        0
    );
    assert_eq!(stays.resources, new.resources);
}
