use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use engenho_store::command::{Reason, ResourceCommand, ResourceOp};
use engenho_store::testing::judge::{
    Act, Broken, Did, Event, History, Registers, Version, Watched, Write,
};
use engenho_store::testing::{FaultNet, fast_config};
use engenho_store::{ReadConsistency, ResourceKey, Revision, StoreMesh, WatchOpts, WatchSignal};
use serde_json::{Value, json};

const MEMBERS: u64 = 3;
const CLIENTS: u64 = 6;
const RUN: Duration = Duration::from_secs(6);
const PATIENCE: Duration = Duration::from_millis(1500);
const SOON: Duration = Duration::from_secs(30);

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % sides
    }
}

const REGISTERS: [(&str, &str); 3] = [
    ("asked", "/spec/replicas"),
    ("seen", "/status/readyReplicas"),
    ("data", "/data/at"),
];

fn registers(value: &Value) -> Registers {
    REGISTERS
        .iter()
        .filter_map(|(name, path)| Some((*name, value.pointer(path)?.as_u64()?)))
        .collect()
}

fn key_of(object: &str) -> ResourceKey {
    let (group, kind) = if object.starts_with('d') {
        ("apps", "Deployment")
    } else {
        ("", "ConfigMap")
    };
    ResourceKey::namespaced(group, "v1", kind, "default", object)
}

fn version(value: &Value) -> Version {
    let revision = value["metadata"]["resourceVersion"].as_str().unwrap();
    Version {
        revision: revision.parse().unwrap(),
        registers: registers(value),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Planted {
    ReadsAskNobody,
    AWatchDropsOneEventInAHundred,
}

struct World {
    planted: Option<Planted>,
    meshes: Vec<Arc<StoreMesh>>,
    net: FaultNet,
    began: Instant,
    over: AtomicBool,
    next: AtomicU64,
    acts: Mutex<Vec<Act>>,
    room: u64,
}

impl World {
    async fn start(room: u64, planted: Option<Planted>) -> Arc<Self> {
        let net = FaultNet::new();
        let mut meshes = Vec::new();
        for id in 1..=MEMBERS {
            let config = fast_config("judged").unwrap();
            let mesh = StoreMesh::start(id, format!("m{id}"), net.node(id), config)
                .await
                .unwrap()
                .with_light_room(room);
            meshes.push(Arc::new(mesh));
        }
        let voters = (1..=MEMBERS).map(|id| (id, format!("m{id}"))).collect();
        meshes[0].initialize_with_voters(voters).await.unwrap();
        assert!(meshes[0].wait_for_leadership(SOON).await);
        Arc::new(Self {
            planted,
            meshes,
            net,
            began: Instant::now(),
            over: AtomicBool::new(false),
            next: AtomicU64::new(1),
            acts: Mutex::new(Vec::new()),
            room,
        })
    }

    fn any(&self, dice: &mut Dice) -> Arc<StoreMesh> {
        let at = usize::try_from(dice.roll(MEMBERS)).unwrap();
        Arc::clone(&self.meshes[at])
    }

    async fn write(
        &self,
        at: &StoreMesh,
        object: &str,
        register: &'static str,
        expected: Option<u64>,
    ) {
        let value = self.next.fetch_add(1, Ordering::Relaxed);
        let body = match register {
            "asked" => json!({"spec": {"replicas": value}}),
            "seen" => json!({"status": {"readyReplicas": value}}),
            _ => json!({"data": {"at": value}}),
        };
        let key = key_of(object);
        let command = match (register, expected) {
            ("data", None) => ResourceCommand::put(key, body, Reason::Operator),
            ("data", Some(at)) => ResourceCommand::Put {
                key,
                value: body,
                expected: Some(Revision(at)),
                reason: Reason::Operator,
            },
            _ => ResourceCommand::patch(key, body, Reason::Controller),
        };
        let write = Write {
            object: object.into(),
            register,
            value,
            expected,
            light: register == "seen" && self.room > 0,
        };
        let began = self.began.elapsed();
        let answer = tokio::time::timeout(PATIENCE, at.propose(command)).await;
        let did = match answer {
            Ok(Ok(done)) => match done.op {
                ResourceOp::Conflict => Did::Refused(write),
                ResourceOp::Created | ResourceOp::Replaced | ResourceOp::Patched => Did::Wrote {
                    write,
                    revision: done.revision,
                },
                _ => return,
            },
            Ok(Err(_)) | Err(_) => Did::Unsure(write),
        };
        self.note(began, did);
    }

    async fn read(&self, at: &StoreMesh, object: &str) -> Option<u64> {
        let began = self.began.elapsed();
        let key = key_of(object);
        let found = if self.planted == Some(Planted::ReadsAskNobody) {
            at.get(&key).await
        } else {
            let answer = at
                .get_consistent(&key, ReadConsistency::Latest, PATIENCE)
                .await;
            let took = self.began.elapsed() - began;
            if took > Duration::from_millis(50) {
                println!("slow read {took:?} from {began:?}: {:?}", answer.is_ok());
            }
            answer.ok()?
        };
        let found = found.as_ref().map(version);
        let revision = found.as_ref().map(|v| v.revision);
        self.note(
            began,
            Did::Read {
                object: object.into(),
                found,
            },
        );
        revision
    }

    fn note(&self, began: Duration, did: Did) {
        let ended = self.began.elapsed();
        self.acts.lock().unwrap().push(Act { began, ended, did });
    }

    async fn client(self: Arc<Self>, mut dice: Dice) {
        while !self.over.load(Ordering::Relaxed) {
            let at = self.any(&mut dice);
            let object = format!("c{}", dice.roll(3));
            let deployment = format!("d{}", dice.roll(2));
            match dice.roll(10) {
                0..=2 => {
                    if let Some(seen) = self.read(&at, &object).await {
                        let other = self.any(&mut dice);
                        self.write(&other, &object, "data", Some(seen)).await;
                    }
                }
                3 => self.write(&at, &object, "data", None).await,
                4 => {
                    self.read(&at, &object).await;
                }
                5 => {
                    self.read(&at, &deployment).await;
                }
                6 => self.write(&at, &deployment, "asked", None).await,
                _ => self.write(&at, &deployment, "seen", None).await,
            }
            tokio::time::sleep(Duration::from_millis(1 + dice.roll(6))).await;
        }
    }

    async fn watcher(self: Arc<Self>, at: usize) -> Vec<Watched> {
        let mesh = &self.meshes[at];
        let mut watched = Vec::new();
        while !self.over.load(Ordering::Relaxed) {
            let from = mesh.current_revision().await;
            let Ok(mut watch) = mesh.watch_from(WatchOpts::from_revision(from)).await else {
                continue;
            };
            let mut one = Watched {
                from: from.get(),
                events: Vec::new(),
            };
            while !self.over.load(Ordering::Relaxed) {
                let signal = tokio::time::timeout(Duration::from_millis(100), watch.next()).await;
                match signal {
                    Err(_) | Ok(Some(Ok(WatchSignal::Bookmark(_)))) => {}
                    Ok(Some(Ok(WatchSignal::Event(event)))) => {
                        let dropped = self.planted == Some(Planted::AWatchDropsOneEventInAHundred)
                            && version(&event.object).revision % 100 == 0;
                        if !dropped {
                            one.events.push(Event {
                                object: event.key.name.clone(),
                                version: version(&event.object),
                            });
                        }
                    }
                    Ok(None | Some(Err(_))) => break,
                }
            }
            watched.push(one);
        }
        watched
    }

    async fn trouble(self: Arc<Self>, mut dice: Dice) {
        while !self.over.load(Ordering::Relaxed) {
            let one = 1 + dice.roll(MEMBERS);
            let other = 1 + (one + dice.roll(MEMBERS - 1)) % MEMBERS;
            let rest: Vec<u64> = (1..=MEMBERS).filter(|id| *id != one).collect();
            let mut leader = None;
            for mesh in &self.meshes {
                if mesh.is_leader().await {
                    leader = Some(mesh.node_id());
                }
            }
            match dice.roll(7) {
                0 => self.net.partition(&[one], &rest),
                1 | 2 => {
                    if let Some(leader) = leader {
                        let rest: Vec<u64> = (1..=MEMBERS).filter(|id| *id != leader).collect();
                        self.net.partition(&[leader], &rest);
                    }
                }
                3 => self.net.cut(one, other),
                4 => self.net.drop_next(one, other, 20),
                5 => self
                    .net
                    .delay(one, other, Duration::from_millis(5 + dice.roll(60))),
                _ => {
                    let _ = self.meshes[usize::try_from(one - 1).unwrap()]
                        .campaign()
                        .await;
                }
            }
            tokio::time::sleep(Duration::from_millis(100 + dice.roll(500))).await;
            self.net.heal();
            tokio::time::sleep(Duration::from_millis(50 + dice.roll(400))).await;
        }
        self.net.heal();
    }
}

async fn run(seed: u64, room: u64, planted: Option<Planted>) -> History {
    let world = World::start(room, planted).await;
    for n in 0..2 {
        let body = json!({"spec": {"replicas": 0}, "status": {"readyReplicas": 0}});
        let born = ResourceCommand::put(key_of(&format!("d{n}")), body, Reason::Operator);
        world.meshes[0].propose(born).await.unwrap();
    }
    let mut dice = Dice(seed);
    let clients: Vec<_> = (0..CLIENTS)
        .map(|_| tokio::spawn(Arc::clone(&world).client(Dice(dice.roll(u64::MAX)))))
        .collect();
    let watchers: Vec<_> = (0..world.meshes.len())
        .map(|at| tokio::spawn(Arc::clone(&world).watcher(at)))
        .collect();
    let trouble = tokio::spawn(Arc::clone(&world).trouble(Dice(dice.roll(u64::MAX))));
    tokio::time::sleep(RUN).await;
    world.over.store(true, Ordering::Relaxed);
    trouble.await.unwrap();
    for client in clients {
        client.await.unwrap();
    }
    let mut history = History::default();
    for watcher in watchers {
        history.watches.extend(watcher.await.unwrap());
    }

    let last = settle(&world).await;
    for mesh in &world.meshes {
        assert!(mesh.wait_for_revision(last, SOON).await);
    }
    history.members = same(&world).await;
    history.order = order(&world).await;
    history.acts = std::mem::take(&mut world.acts.lock().unwrap());
    history
}

async fn settle(world: &World) -> Revision {
    let end = Instant::now() + SOON;
    loop {
        let last = ResourceCommand::put(key_of("last"), json!({"data": {}}), Reason::Operator);
        if let Ok(Ok(done)) = tokio::time::timeout(PATIENCE, world.meshes[0].propose(last)).await {
            return Revision(done.revision);
        }
        assert!(Instant::now() < end, "the healed system takes no write");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn same(world: &World) -> Vec<BTreeMap<String, Version>> {
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        let mut members = Vec::new();
        for mesh in &world.meshes {
            let mut held = BTreeMap::new();
            mesh.for_each_resource(|key, value, _| {
                held.insert(key.name.clone(), version(value));
            })
            .await;
            members.push(held);
        }
        if members.windows(2).all(|pair| pair[0] == pair[1]) || Instant::now() > end {
            return members;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn order(world: &World) -> Vec<Event> {
    for mesh in &world.meshes {
        let mut order = Vec::new();
        let whole = mesh
            .for_each_change_since(Revision(0), |change| {
                let mut version = version(&change.value);
                version.revision = change.revision.get();
                order.push(Event {
                    object: change.key.name.clone(),
                    version,
                });
            })
            .await;
        if whole.is_ok() {
            return order;
        }
    }
    panic!("no member holds the whole order; make the run shorter");
}

fn seeds() -> Vec<u64> {
    std::env::var("ENGENHO_TRIAL_SEEDS").map_or_else(
        |_| vec![1, 2, 3],
        |seeds| {
            seeds
                .split(',')
                .map(|s| s.trim().parse().unwrap())
                .collect()
        },
    )
}

fn pace(history: &History, register: &str) -> String {
    let mut took: Vec<Duration> = history
        .acts
        .iter()
        .filter(|act| matches!(&act.did, Did::Wrote { write, .. } | Did::Unsure(write) if write.register == register))
        .map(|act| act.ended - act.began)
        .collect();
    took.sort_unstable();
    let at = |part: usize| {
        took.get(took.len() * part / 100)
            .copied()
            .unwrap_or_default()
    };
    format!(
        "{register} {}: {:?} {:?} {:?}",
        took.len(),
        at(50),
        at(90),
        at(99)
    )
}

async fn judged(room: u64) {
    for seed in seeds() {
        let history = run(seed, room, None).await;
        let wrote = history
            .acts
            .iter()
            .filter(|act| matches!(act.did, Did::Wrote { .. }))
            .count();
        let watched: usize = history.watches.iter().map(|w| w.events.len()).sum();
        println!(
            "seed {seed} room {room}: {} acts, {wrote} writes done, {watched} events seen",
            history.acts.len()
        );
        println!(
            "seed {seed} pace: {}, {}, {}",
            pace(&history, "data"),
            pace(&history, "asked"),
            pace(&history, "seen")
        );
        assert!(
            wrote > 100 && watched > 100,
            "seed {seed}: too little was done to judge"
        );
        let broken = history.judge();
        assert!(
            broken.is_empty(),
            "seed {seed} room {room}: {} promises broken, first {:#?}",
            broken.len(),
            &broken[..broken.len().min(8)]
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_clients_saw_is_judged_against_one_order() {
    judged(0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_clients_saw_is_judged_with_light_writes_too() {
    judged(64).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_judge_names_a_planted_fault() {
    let old = run(1, 0, Some(Planted::ReadsAskNobody)).await.judge();
    assert!(
        old.iter().any(|b| matches!(b, Broken::AReadWasOld { .. })),
        "reads that ask nobody went unseen: {old:?}"
    );
    let missed = run(1, 0, Some(Planted::AWatchDropsOneEventInAHundred))
        .await
        .judge();
    assert!(
        missed.iter().any(|b| matches!(b, Broken::AWatchMissed(_))),
        "a dropped event went unseen: {missed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_no_quorum_answers_takes_no_light_write() {
    let world = World::start(64, None).await;
    let key = key_of("d0");
    let body = json!({"status": {"readyReplicas": 0}});
    let born = ResourceCommand::put(key.clone(), body, Reason::Operator);
    world.meshes[0].propose(born).await.unwrap();
    let seen = |at: u64| {
        let body = json!({"status": {"readyReplicas": at}});
        ResourceCommand::patch(key.clone(), body, Reason::Controller)
    };
    let mut led = None;
    for mesh in &world.meshes {
        if mesh.is_leader().await {
            led = Some(Arc::clone(mesh));
        }
    }
    let led = led.unwrap();
    led.propose(seen(1)).await.unwrap();

    let me = led.node_id();
    let rest: Vec<u64> = (1..=MEMBERS).filter(|id| *id != me).collect();
    world.net.partition(&[me], &rest);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(led.is_leader().await, "it does not know better");
    let answer = tokio::time::timeout(PATIENCE, led.propose(seen(2))).await;
    assert!(!matches!(answer, Ok(Ok(_))), "it said yes: {answer:?}");
    assert_eq!(led.get(&key).await.unwrap()["status"]["readyReplicas"], 1);
}
