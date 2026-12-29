use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use engenho_store::command::{Reason, ResourceCommand, ResourceOp};
use engenho_store::hold::{Under, under};
use engenho_store::testing::judge::{
    Act, Broken, Did, Event, History, Registers, Version, Watched, Write,
};
use engenho_store::testing::{FaultNet, fast_config};
use engenho_store::{
    ReadConsistency, ResourceKey, Revision, StoreMesh, StoreOptions, WatchOpts, WatchSignal,
};
use serde_json::{Value, json};
use tokio::runtime::{Handle, Runtime};

const MEMBERS: u64 = 3;
const CLIENTS: u64 = 6;
const RUN: Duration = Duration::from_secs(6);
/// A slow disk does little in one run, so a run goes on until there is enough
/// to judge, and gives up here.
const LONGEST_RUN: Duration = Duration::from_secs(90);
/// Fewer writes than this say nothing about a store.
const ENOUGH: usize = 100;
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

#[derive(Clone, Copy, Debug, Default)]
struct Shape {
    room: u64,
    planted: Option<Planted>,
    /// Every member keeps its state on disk, and all but one stop and start.
    restarts: bool,
    /// A member stops in the middle of what it does, and goes on later.
    stalls: bool,
    /// Clocks leap ahead, and run faster and slower than each other.
    clocks: bool,
    /// One member at a time finds its disk older, empty, torn or full.
    bad_disks: bool,
    /// Four members share three seats: one is let go and wiped, and the one
    /// that stood outside is let in.
    moves: bool,
}

#[derive(Clone, Copy, Debug)]
enum Trouble {
    CutOff,
    CutLeaderOff,
    CutOneWay,
    Drop,
    Slow,
    Campaign,
    Restart,
    Stall,
    Clock,
    Disk,
    Move,
}

impl Shape {
    /// How many engenhos there are, with a seat or without.
    fn crowd(self) -> u64 {
        MEMBERS + u64::from(self.moves)
    }

    fn troubles(self) -> Vec<Trouble> {
        use Trouble::{
            Campaign, Clock, CutLeaderOff, CutOff, CutOneWay, Disk, Drop, Move, Restart, Slow,
            Stall,
        };
        let mut all = vec![
            CutOff,
            CutLeaderOff,
            CutLeaderOff,
            CutOneWay,
            Drop,
            Slow,
            Campaign,
        ];
        if self.restarts {
            all.extend([Restart; 3]);
        }
        if self.stalls {
            all.extend([Stall; 5]);
        }
        if self.clocks {
            all.extend([Clock; 5]);
        }
        if self.bad_disks {
            all.extend([Disk; 5]);
        }
        if self.moves {
            all.extend([Move; 7]);
        }
        all
    }
}

/// The one thread a member runs on, so that it can be made to stand still.
struct Home(Option<Runtime>);

impl Home {
    fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        Self(Some(runtime))
    }

    fn handle(&self) -> Handle {
        self.0.as_ref().unwrap().handle().clone()
    }
}

impl std::ops::Drop for Home {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

#[derive(Clone)]
struct Member {
    mesh: Arc<StoreMesh>,
    on: Handle,
}

impl Member {
    /// What `ask` says when it runs where the member does.
    async fn at_home<T: Send + 'static, F: Future<Output = T> + Send + 'static>(
        &self,
        ask: impl FnOnce(Arc<StoreMesh>) -> F,
    ) -> T {
        self.on.spawn(ask(Arc::clone(&self.mesh))).await.unwrap()
    }
}

struct World {
    shape: Shape,
    seats: Vec<RwLock<Option<Member>>>,
    /// The number each engenho goes by. One that forgot everything takes a new
    /// one, so nobody votes twice under one number.
    numbers: Vec<AtomicU64>,
    homes: Vec<Home>,
    disks: Option<tempfile::TempDir>,
    /// The member that never stops, so one holds every change to the end.
    witness: usize,
    net: FaultNet,
    began: Instant,
    over: AtomicBool,
    next: AtomicU64,
    /// How often a seat changed hands.
    moved: AtomicU64,
    acts: Mutex<Vec<Act>>,
}

impl World {
    async fn start(shape: Shape, witness: usize) -> Arc<Self> {
        let world = Self {
            shape,
            seats: (0..shape.crowd()).map(|_| RwLock::new(None)).collect(),
            numbers: (1..=shape.crowd()).map(AtomicU64::new).collect(),
            homes: (0..shape.crowd()).map(|_| Home::new()).collect(),
            disks: (shape.restarts || shape.bad_disks || shape.moves)
                .then(|| tempfile::tempdir().unwrap()),
            witness,
            net: FaultNet::new(),
            began: Instant::now(),
            over: AtomicBool::new(false),
            next: AtomicU64::new(1),
            moved: AtomicU64::new(0),
            acts: Mutex::new(Vec::new()),
        };
        for at in 0..world.seats.len() {
            world.sit(at, true).await;
        }
        let first = world.member(0).unwrap();
        let voters = (1..=MEMBERS).map(|id| (id, format!("m{id}"))).collect();
        first.mesh.initialize_with_voters(voters).await.unwrap();
        assert!(first.mesh.wait_for_leadership(SOON).await);
        Arc::new(world)
    }

    /// Whether what was done so far can be judged.
    fn enough(&self) -> bool {
        let wrote = writes_done(&self.acts.lock().unwrap());
        wrote > ENOUGH && (!self.shape.moves || self.moved.load(Ordering::Relaxed) > 0)
    }

    fn number(&self, at: usize) -> u64 {
        self.numbers[at].load(Ordering::Relaxed)
    }

    fn numbers(&self) -> Vec<u64> {
        (0..self.numbers.len()).map(|at| self.number(at)).collect()
    }

    async fn sit(&self, at: usize, new: bool) {
        let id = self.number(at);
        let (listen, router) = (format!("m{id}"), self.net.node(id));
        let config = fast_config("judged").unwrap();
        let disk = self.disks.as_ref().map(|d| d.path().join(id.to_string()));
        let room = self.shape.room;
        let on = self.homes[at].handle();
        let others = (1..=MEMBERS)
            .filter(|other| *other != id)
            .map(|other| (other, format!("m{other}")))
            .collect();
        let started = on.spawn(async move {
            let mesh = match disk {
                Some(disk) if !new => {
                    let options = StoreOptions::default();
                    StoreMesh::start_again(id, listen, router, config, disk, options, others).await
                }
                Some(disk) => StoreMesh::start_durable(id, listen, router, config, disk).await,
                None => StoreMesh::start(id, listen, router, config).await,
            };
            Arc::new(mesh.unwrap().with_light_room(room))
        });
        let mesh = started.await.unwrap();
        *self.seats[at].write().unwrap() = Some(Member { mesh, on });
    }

    async fn stop(&self, at: usize) {
        let Member { mut mesh, on } = self.seats[at].write().unwrap().take().unwrap();
        let mesh = loop {
            match Arc::try_unwrap(mesh) {
                Ok(alone) => break alone,
                Err(shared) => mesh = shared,
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        let stopped = on.spawn(mesh.terminate()).await.unwrap();
        assert!(stopped.is_ok() || self.shape.bad_disks, "{stopped:?}");
    }

    /// What the member said it kept is not all there when it starts again.
    async fn harm_disk(&self, at: usize, dice: &mut Dice) {
        let disk = self
            .disks
            .as_ref()
            .unwrap()
            .path()
            .join((at + 1).to_string());
        match dice.roll(4) {
            0 => {
                let old = disk.with_extension("old");
                self.stop(at).await;
                copy(&disk, &old);
                self.sit(at, false).await;
                tokio::time::sleep(Duration::from_millis(100 + dice.roll(500))).await;
                self.stop(at).await;
                std::fs::remove_dir_all(&disk).unwrap();
                std::fs::rename(&old, &disk).unwrap();
            }
            1 => {
                self.stop(at).await;
                std::fs::remove_dir_all(&disk).unwrap();
            }
            2 => {
                self.stop(at).await;
                let mut files = files_under(&disk);
                files.retain(|file| file.metadata().unwrap().len() > 0);
                let file = &files[usize::try_from(dice.roll(files.len() as u64)).unwrap()];
                let mut bytes = std::fs::read(file).unwrap();
                let written = bytes.iter().rposition(|b| *b != 0).map_or(1, |at| at + 1);
                let from = usize::try_from(dice.roll(written as u64)).unwrap();
                for byte in bytes.iter_mut().skip(from).take(64) {
                    *byte ^= 0x5a;
                }
                std::fs::write(file, bytes).unwrap();
            }
            _ => {
                self.member(at).unwrap().mesh.fill_disk();
                tokio::time::sleep(Duration::from_millis(200 + dice.roll(300))).await;
                self.stop(at).await;
            }
        }
        self.sit(at, false).await;
        self.net.heal();
        assert!(self.member(at).unwrap().mesh.came_back(SOON).await);
    }

    /// Whoever leads, does this to its own system.
    async fn led<T: Send + 'static, F: Future<Output = Option<T>> + Send + 'static>(
        &self,
        ask: impl FnOnce(Arc<StoreMesh>) -> F + Clone + Send + 'static,
        within: Duration,
    ) -> Option<T> {
        let end = Instant::now() + within;
        while Instant::now() < end {
            for member in self.members() {
                if member.mesh.is_leader().await {
                    let ask = ask.clone();
                    let one = async move |mesh: Arc<StoreMesh>| {
                        tokio::time::timeout(PATIENCE, ask(mesh)).await
                    };
                    if let Ok(Some(done)) = member.at_home(one).await {
                        return Some(done);
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        None
    }

    /// Seat everyone who stands outside. `false` when no quorum took it.
    async fn seat_all(&self, within: Duration) -> bool {
        let numbers = self.numbers();
        let seat = async move |mesh: Arc<StoreMesh>| {
            let known = mesh.members().await;
            for id in numbers {
                if !known.iter().any(|(node, ..)| *node == id) {
                    mesh.admit(id, format!("m{id}")).await.ok()?;
                }
                if !known.iter().any(|(node, _, votes)| *node == id && *votes) {
                    mesh.promote_voter(id).await.ok()?;
                }
            }
            Some(())
        };
        self.led(seat, within).await.is_some()
    }

    /// Whoever stood outside takes a seat, and another gives up its own. That
    /// one forgets everything and stands outside.
    async fn swap(&self, dice: &mut Dice) {
        if !self.seat_all(Duration::from_secs(2)).await {
            return;
        }
        let at = loop {
            let at = usize::try_from(dice.roll(self.shape.crowd())).unwrap();
            if at != self.witness {
                break at;
            }
        };
        let id = self.number(at);
        let gone = async move |mesh: Arc<StoreMesh>| {
            let known = mesh.members().await;
            if known.iter().any(|(node, ..)| *node == id) {
                mesh.let_go(id).await.ok()?;
            }
            Some(())
        };
        if self.led(gone, Duration::from_secs(2)).await.is_none() {
            return;
        }
        // It may still speak for a while: nobody told it.
        tokio::time::sleep(Duration::from_millis(dice.roll(400))).await;
        self.stop(at).await;
        let disk = self.disks.as_ref().unwrap().path().join(id.to_string());
        std::fs::remove_dir_all(disk).unwrap();
        let moved = self.moved.fetch_add(1, Ordering::Relaxed);
        self.numbers[at].store(self.shape.crowd() + moved + 1, Ordering::Relaxed);
        self.sit(at, true).await;
    }

    /// Everything the member does stands still for a while.
    fn stall(&self, at: usize, during: Duration) {
        drop(
            self.homes[at]
                .handle()
                .spawn(async move { std::thread::sleep(during) }),
        );
    }

    fn member(&self, at: usize) -> Option<Member> {
        self.seats[at].read().unwrap().clone()
    }

    fn members(&self) -> Vec<Member> {
        (0..self.seats.len())
            .filter_map(|at| self.member(at))
            .collect()
    }

    fn any(&self, dice: &mut Dice) -> Member {
        loop {
            let at = usize::try_from(dice.roll(self.shape.crowd())).unwrap();
            if let Some(member) = self.member(at) {
                return member;
            }
        }
    }

    async fn write(
        &self,
        at: &Member,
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
            light: register == "seen" && self.shape.room > 0,
        };
        let began = self.began.elapsed();
        let answer = at
            .at_home(async move |mesh: Arc<StoreMesh>| {
                tokio::time::timeout(PATIENCE, mesh.propose(command)).await
            })
            .await;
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

    async fn read(&self, at: &Member, object: &str) -> Option<u64> {
        let began = self.began.elapsed();
        let key = key_of(object);
        let nobody = self.shape.planted == Some(Planted::ReadsAskNobody);
        let found = at
            .at_home(async move |mesh: Arc<StoreMesh>| {
                if nobody {
                    return Ok(mesh.get(&key).await);
                }
                mesh.get_consistent(&key, ReadConsistency::Latest, PATIENCE)
                    .await
            })
            .await
            .ok()?;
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
        let mut watched = Vec::new();
        while !self.over.load(Ordering::Relaxed) {
            let Some(mesh) = self.member(at) else {
                tokio::time::sleep(Duration::from_millis(5)).await;
                continue;
            };
            let mesh = mesh.mesh;
            let from = mesh.current_revision().await;
            let watch = mesh.watch_from(WatchOpts::from_revision(from)).await;
            drop(mesh);
            let Ok(mut watch) = watch else {
                continue;
            };
            let mut one = Watched {
                from: from.get(),
                events: Vec::new(),
            };
            while !self.over.load(Ordering::Relaxed) && self.member(at).is_some() {
                let signal = tokio::time::timeout(Duration::from_millis(100), watch.next()).await;
                match signal {
                    Err(_) | Ok(Some(Ok(WatchSignal::Bookmark(_)))) => {}
                    Ok(Some(Ok(WatchSignal::Event(event)))) => {
                        let dropped = self.shape.planted
                            == Some(Planted::AWatchDropsOneEventInAHundred)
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
            let numbers = self.numbers();
            let crowd = self.shape.crowd();
            let first = dice.roll(crowd);
            let second = (first + 1 + dice.roll(crowd - 1)) % crowd;
            let [first, second] = [first, second].map(|at| usize::try_from(at).unwrap());
            let (one, other) = (numbers[first], numbers[second]);
            let but =
                |id: u64| -> Vec<u64> { numbers.iter().copied().filter(|n| *n != id).collect() };
            let mut leader = None;
            for member in self.members() {
                if member.mesh.is_leader().await {
                    leader = Some(member.mesh.node_id());
                }
            }
            let seat = |id: u64| numbers.iter().position(|n| *n == id).unwrap();
            let leader_or_one = |dice: &mut Dice| match leader {
                Some(leader) if dice.roll(3) > 0 => seat(leader),
                _ => seat(one),
            };
            let troubles = self.shape.troubles();
            let which = dice.roll(troubles.len() as u64);
            match troubles[usize::try_from(which).unwrap()] {
                Trouble::CutOff => self.net.partition(&[one], &but(one)),
                Trouble::CutLeaderOff => {
                    if let Some(leader) = leader {
                        self.net.partition(&[leader], &but(leader));
                    }
                }
                Trouble::CutOneWay => self.net.cut(one, other),
                Trouble::Drop => self.net.drop_next(one, other, 20),
                Trouble::Slow => {
                    let by = Duration::from_millis(5 + dice.roll(60));
                    self.net.delay(one, other, by);
                }
                Trouble::Campaign => {
                    let _ = self.members()[seat(one)].mesh.campaign().await;
                }
                Trouble::Restart => {
                    let at = leader_or_one(&mut dice);
                    if at != self.witness {
                        self.stop(at).await;
                        tokio::time::sleep(Duration::from_millis(dice.roll(400))).await;
                        if dice.roll(2) == 0 {
                            self.net.cut(one, other);
                        }
                        self.sit(at, false).await;
                    }
                }
                Trouble::Clock => {
                    for member in self.members() {
                        let ahead = Duration::from_millis(dice.roll(3) * dice.roll(500));
                        let percent = [92, 100, 108, 300][usize::try_from(dice.roll(4)).unwrap()];
                        member.mesh.bend_clock(ahead, percent);
                    }
                }
                Trouble::Disk => {
                    let at = leader_or_one(&mut dice);
                    if at != self.witness {
                        self.harm_disk(at, &mut dice).await;
                    }
                }
                Trouble::Move => {
                    if dice.roll(2) == 0 {
                        self.net
                            .delay(one, other, Duration::from_millis(dice.roll(40)));
                    }
                    self.swap(&mut dice).await;
                }
                Trouble::Stall => {
                    let during = Duration::from_millis(200 + dice.roll(900));
                    self.stall(leader_or_one(&mut dice), during);
                    tokio::time::sleep(during).await;
                }
            }
            tokio::time::sleep(Duration::from_millis(100 + dice.roll(500))).await;
            self.net.heal();
            tokio::time::sleep(Duration::from_millis(50 + dice.roll(400))).await;
        }
        self.net.heal();
    }
}

fn files_under(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(files_under(&path));
        } else {
            files.push(path);
        }
    }
    files.sort();
    files
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let to = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy(&path, &to);
        } else {
            std::fs::copy(&path, &to).unwrap();
        }
    }
}

async fn run(seed: u64, shape: Shape) -> History {
    let witness = usize::try_from(seed % MEMBERS).unwrap();
    let world = World::start(shape, witness).await;
    for n in 0..2 {
        let body = json!({"spec": {"replicas": 0}, "status": {"readyReplicas": 0}});
        let born = ResourceCommand::put(key_of(&format!("d{n}")), body, Reason::Operator);
        world.members()[0].mesh.propose(born).await.unwrap();
    }
    let mut dice = Dice(seed);
    let clients: Vec<_> = (0..CLIENTS)
        .map(|_| tokio::spawn(Arc::clone(&world).client(Dice(dice.roll(u64::MAX)))))
        .collect();
    let watchers: Vec<_> = (0..world.seats.len())
        .map(|at| tokio::spawn(Arc::clone(&world).watcher(at)))
        .collect();
    let trouble = tokio::spawn(Arc::clone(&world).trouble(Dice(dice.roll(u64::MAX))));
    tokio::time::sleep(RUN).await;
    while !world.enough() && world.began.elapsed() < LONGEST_RUN {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    world.over.store(true, Ordering::Relaxed);
    trouble.await.unwrap();
    for client in clients {
        client.await.unwrap();
    }
    let mut history = History::default();
    for watcher in watchers {
        history.watches.extend(watcher.await.unwrap());
    }

    if shape.moves {
        assert!(world.seat_all(SOON).await, "the healed system seats nobody");
        let moved = world.moved.load(Ordering::Relaxed);
        println!("seed {seed}: a seat changed hands {moved} times");
        assert!(moved > 0, "seed {seed}: no seat changed hands");
    }
    let last = settle(&world).await;
    for member in world.members() {
        assert!(member.mesh.wait_for_revision(last, SOON).await);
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
        if let Ok(Ok(done)) =
            tokio::time::timeout(PATIENCE, world.members()[0].mesh.propose(last)).await
        {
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
        for member in world.members() {
            let mut held = BTreeMap::new();
            member
                .mesh
                .for_each_resource(|key, value, _| {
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
    let mut order = Vec::new();
    world
        .member(world.witness)
        .unwrap()
        .mesh
        .for_each_change_since(Revision(0), |change| {
            let mut version = version(&change.value);
            version.revision = change.revision.get();
            order.push(Event {
                object: change.key.name.clone(),
                version,
            });
        })
        .await
        .expect("the witness holds every change; make the run shorter");
    order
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

fn writes_done(acts: &[Act]) -> usize {
    acts.iter()
        .filter(|act| matches!(act.did, Did::Wrote { .. }))
        .count()
}

async fn judged(shape: Shape) {
    for seed in seeds() {
        let history = run(seed, shape).await;
        let wrote = writes_done(&history.acts);
        let watched: usize = history.watches.iter().map(|w| w.events.len()).sum();
        println!(
            "seed {seed} {shape:?}: {} acts, {wrote} writes done, {watched} events seen",
            history.acts.len()
        );
        println!(
            "seed {seed} pace: {}, {}, {}",
            pace(&history, "data"),
            pace(&history, "asked"),
            pace(&history, "seen")
        );
        assert!(
            wrote > ENOUGH && watched > ENOUGH,
            "seed {seed}: too little was done to judge"
        );
        let broken = history.judge();
        assert!(
            broken.is_empty(),
            "seed {seed} {shape:?}: {} promises broken, first {:#?}",
            broken.len(),
            &broken[..broken.len().min(8)]
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_clients_saw_is_judged_against_one_order() {
    judged(Shape::default()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_clients_saw_is_judged_with_light_writes_too() {
    judged(Shape {
        room: 64,
        ..Shape::default()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_stops_and_starts_again_under_faults_loses_nothing() {
    for room in [0, 64] {
        judged(Shape {
            room,
            restarts: true,
            ..Shape::default()
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_judge_names_a_planted_fault() {
    let planted = |fault| Shape {
        planted: Some(fault),
        ..Shape::default()
    };
    let mut seen = false;
    for seed in 1..=8 {
        let old = run(seed, planted(Planted::ReadsAskNobody)).await.judge();
        seen |= old.iter().any(|b| matches!(b, Broken::AReadWasOld { .. }));
        if seen {
            break;
        }
    }
    assert!(seen, "reads that ask nobody went unseen in eight runs");
    let missed = run(1, planted(Planted::AWatchDropsOneEventInAHundred))
        .await
        .judge();
    assert!(
        missed.iter().any(|b| matches!(b, Broken::AWatchMissed(_))),
        "a dropped event went unseen: {missed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_no_quorum_answers_takes_no_light_write() {
    let world = World::start(
        Shape {
            room: 64,
            ..Shape::default()
        },
        0,
    )
    .await;
    let members = world.members();
    let key = key_of("d0");
    let body = json!({"status": {"readyReplicas": 0}});
    let born = ResourceCommand::put(key.clone(), body, Reason::Operator);
    members[0].mesh.propose(born).await.unwrap();
    let seen = |at: u64| {
        let body = json!({"status": {"readyReplicas": at}});
        ResourceCommand::patch(key.clone(), body, Reason::Controller)
    };
    let mut led = None;
    for member in &members {
        if member.mesh.is_leader().await {
            led = Some(Arc::clone(&member.mesh));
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

/// It cannot know that it was replaced, so it does nothing outside the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_holder_that_no_quorum_answers_asks_nobody_outside() {
    const DUTY: &str = "outside";
    let world = World::start(Shape::default(), 0).await;
    let members = world.members();
    let mut led = None;
    for member in &members {
        if member.mesh.is_leader().await {
            led = Some(Arc::clone(&member.mesh));
        }
    }
    let led = led.unwrap();
    let order = Under::Order(led.leads_in().unwrap());
    let given = under(order.clone(), led.give_duty(DUTY, None, Some("it")));
    assert!(given.await.unwrap());
    let duty = Under::Duty {
        duty: DUTY.into(),
        number: led.duty(DUTY).await.unwrap().number,
    };
    let both = [order, duty];
    for hold in &both {
        let still = under(hold.clone(), led.still_held()).await.unwrap();
        assert_eq!(still.as_ref(), Some(hold));
    }

    let me = led.node_id();
    let rest: Vec<u64> = (1..=MEMBERS).filter(|id| *id != me).collect();
    world.net.partition(&[me], &rest);
    for hold in both {
        let still = under(hold, led.still_held()).await;
        assert!(still.is_err(), "it said yes: {still:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_stalls_and_wakes_writes_nothing_as_leader() {
    for room in [0, 64] {
        judged(Shape {
            room,
            stalls: true,
            ..Shape::default()
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clock_that_jumps_breaks_no_promise() {
    judged(Shape {
        room: 64,
        clocks: true,
        ..Shape::default()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disk_that_lies_or_fills_up_loses_no_kept_write() {
    for room in [0, 64] {
        judged(Shape {
            room,
            bad_disks: true,
            ..Shape::default()
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_join_and_leave_while_the_judge_looks_on() {
    for room in [0, 64] {
        judged(Shape {
            room,
            moves: true,
            ..Shape::default()
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn who_has_no_seat_stands_for_nothing_and_the_last_seat_is_kept() {
    let world = World::start(
        Shape {
            moves: true,
            ..Shape::default()
        },
        0,
    )
    .await;
    let outside = world.member(3).unwrap();
    assert!(outside.mesh.campaign().await.is_err());
    for id in [2, 3] {
        let go = async move |mesh: Arc<StoreMesh>| mesh.let_go(id).await.ok();
        assert!(world.led(go, SOON).await.is_some(), "{id} goes");
    }
    assert!(
        world
            .led(async |mesh: Arc<StoreMesh>| Some(mesh.node_id()), SOON)
            .await
            == Some(1)
    );
    let last = world.member(0).unwrap();
    assert!(
        last.at_home(async |mesh| mesh.let_go(1).await)
            .await
            .is_err()
    );
    assert!(last.mesh.is_leader().await);
}
