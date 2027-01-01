//! Room for large answers, so that the node keeps its own.
//!
//! A list costs what it shows: every object of it is copied out of the store
//! and written as JSON, and the result is held until its reader has it. No
//! identity makes that free, so nobody is exempt here, not even
//! `system:masters`. What is always small is never asked to wait: a health
//! check, a lease, one object, and a list known to be short.
//!
//! A list is made off the threads that serve connections, a few at once
//! ([`ListLimits::made_at_once`]), and the answers held may take so much
//! memory ([`ListLimits::held_mib`]). The turns are dealt as everywhere else
//! ([`crate::fairness`]): the caller who had the least goes next, and
//! administrators have a share of their own, both ways. Who finds no room in
//! time is told when to come again.
//!
//! The same question asked by many is answered once. They share an answer
//! only if all of them had asked before the store was read for it, so none
//! sees less than it would have seen alone. Each was authorized by itself
//! before it came here, and what a list shows does not depend on who asks.

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use axum::body::Body;
use axum::http::header::CONTENT_LENGTH;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse as _, Response};
use bytes::Bytes;
use engenho_store::Revision;
use engenho_types::auth::UserInfo;
use futures::FutureExt as _;
use futures::future::{BoxFuture, Shared, WeakShared};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

use crate::error::ApiError;
use crate::fairness::lines::Lines;
use crate::fairness::plan::{Full, Level};

/// What is known to be at most this long, of at most [`FEW`] objects, is made
/// at once.
const SHORT: u64 = 256 * 1024;

/// See [`SHORT`].
pub(crate) const FEW: usize = 64;

/// What a list is taken to need until one like it has been made.
const GUESS: u64 = 1024 * 1024;

/// How much a reader is given at a time. A connection lets others go first
/// after each.
const PIECE: usize = 32 * 1024;

/// How often somebody who waits for memory looks for readers who do not read.
const LOOKS: Duration = Duration::from_millis(500);

/// How many kinds and namespaces the length of a list is remembered of.
const REMEMBERED: usize = 4096;

const ADMINISTRATORS: &str = "administrators";
const EVERYONE: &str = "everyone";

/// What large answers may take.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListLimits {
    /// How many are made at once. Zero: as many as are asked for, each by
    /// itself and where its connection is served.
    pub made_at_once: u32,
    /// How much memory the finished ones may take until they are read. One
    /// that is larger alone is made when no other is held.
    pub held_mib: u32,
    /// How long a request waits for its turn.
    pub waits: Duration,
    /// A reader that has taken nothing for so long gives way to who waits.
    pub idle: Duration,
    /// A reader that is not done after so long does too. One that has not
    /// taken a single piece in so long is let go in any case.
    pub reads: Duration,
}

impl Default for ListLimits {
    fn default() -> Self {
        Self {
            made_at_once: Self::for_this_machine(),
            held_mib: 512,
            waits: Duration::from_secs(15),
            idle: Duration::from_secs(10),
            reads: Duration::from_secs(60),
        }
    }
}

impl ListLimits {
    /// Half of the cores, and never fewer than two: one for an administrator
    /// and one for everyone else.
    #[must_use]
    pub fn for_this_machine() -> u32 {
        let cores = std::thread::available_parallelism().map_or(2, std::num::NonZero::get);
        u32::try_from(cores / 2).unwrap_or(u32::MAX).max(2)
    }
}

/// Which objects a list is about.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Scope {
    pub group: String,
    pub kind: String,
    pub namespace: Option<String>,
}

/// Everything an answer depends on, but the state it shows.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Question {
    pub scope: Scope,
    pub version: String,
    pub asked: String,
}

/// Who pays for an answer.
#[derive(Clone, Debug)]
pub(crate) struct Payer {
    user: String,
    administrator: bool,
}

impl From<&UserInfo> for Payer {
    fn from(user: &UserInfo) -> Self {
        Self {
            user: user.username.clone(),
            administrator: user.groups.iter().any(|group| group == "system:masters"),
        }
    }
}

/// An answer as it was made.
pub(crate) struct Made {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
    /// The state it shows.
    pub revision: Revision,
    said: Vec<String>,
}

impl Made {
    pub(crate) async fn from_response(response: Response, revision: Revision) -> Self {
        let (head, body) = response.into_parts();
        let (head, body) = match axum::body::to_bytes(body, usize::MAX).await {
            Ok(body) => (head, body),
            Err(why) => {
                let error = ApiError::Internal(why.to_string()).into_response();
                (error.into_parts().0, Bytes::new())
            }
        };
        Self {
            status: head.status,
            headers: head.headers,
            body,
            revision,
            said: Vec::new(),
        }
    }
}

/// An answer, and the memory it has been given.
pub(crate) struct Answer {
    pub made: Made,
    _held: Held,
}

type Answered = Result<Arc<Answer>, NoAnswer>;
type Waiting = Shared<BoxFuture<'static, Answered>>;

/// Why there is no answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoAnswer {
    NoRoom,
    Broke,
}

impl From<NoAnswer> for ApiError {
    fn from(why: NoAnswer) -> Self {
        match why {
            NoAnswer::NoRoom => Self::TooManyRequests,
            NoAnswer::Broke => Self::Internal("the list could not be made".into()),
        }
    }
}

#[derive(Default)]
struct Books {
    held: u64,
    by: HashMap<String, u64>,
    /// The longest list seen of each scope.
    length: HashMap<Scope, u64>,
    making: usize,
}

struct Reader {
    answer: Mutex<Option<Arc<Answer>>>,
    began: Instant,
    took: Mutex<Instant>,
}

/// The room there is, for one server.
pub struct ListRoom {
    limits: ListLimits,
    lines: Arc<Lines>,
    /// Turns of the lists another server has a part in, so that one that is
    /// slow to answer holds up nobody else's.
    lines_elsewhere: Arc<Lines>,
    books: Mutex<Books>,
    /// One is made of each question at a time; who comes meanwhile waits for
    /// the next together.
    asked: Mutex<HashMap<(Question, bool), Weak<Semaphore>>>,
    /// What is waited for and not begun.
    waiting: Mutex<HashMap<(Question, bool), (u64, WeakShared<BoxFuture<'static, Answered>>)>>,
    readers: Mutex<HashMap<u64, Arc<Reader>>>,
    numbers: AtomicU64,
    made: AtomicU64,
    freed: Notify,
}

/// Memory an answer has been given; it goes back with the value.
struct Held {
    room: Arc<ListRoom>,
    by: String,
    bytes: u64,
}

fn open<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(PoisonError::into_inner)
}

fn turns(at_once: u32) -> Arc<Lines> {
    let level = |name: &str, shares| Level {
        name: name.into(),
        uid: String::new(),
        exempt: false,
        shares,
        lendable: 100,
        borrows: None,
        full: Full::Wait {
            lines: 64,
            hand: 8,
            each: 50,
        },
    };
    let lines = Arc::new(Lines::new(at_once));
    lines.follow(&[level(ADMINISTRATORS, 1), level(EVERYONE, 3)]);
    lines
}

impl Held {
    fn becomes(&mut self, bytes: u64) {
        let mut books = open(&self.room.books);
        books.held = books.held.saturating_sub(self.bytes) + bytes;
        if let Some(own) = books.by.get_mut(&self.by) {
            *own = own.saturating_sub(self.bytes) + bytes;
        }
        drop(books);
        if bytes < self.bytes {
            self.room.freed.notify_waiters();
        }
        self.bytes = bytes;
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let mut books = open(&self.room.books);
        books.held = books.held.saturating_sub(self.bytes);
        if let Some(own) = books.by.get_mut(&self.by) {
            *own = own.saturating_sub(self.bytes);
            if *own == 0 {
                books.by.remove(&self.by);
            }
        }
        drop(books);
        self.room.freed.notify_waiters();
    }
}

/// Counts an answer as being made, until it is.
struct Making(Arc<ListRoom>);

impl Making {
    fn begins(room: &Arc<ListRoom>) -> Self {
        open(&room.books).making += 1;
        Self(room.clone())
    }
}

impl Drop for Making {
    fn drop(&mut self) {
        open(&self.0.books).making -= 1;
        self.0.freed.notify_waiters();
    }
}

/// Lets nobody else join once it is gone.
struct Joinable {
    room: Arc<ListRoom>,
    at: (Question, bool),
    number: u64,
}

impl Drop for Joinable {
    fn drop(&mut self) {
        let mut waiting = open(&self.room.waiting);
        if waiting
            .get(&self.at)
            .is_some_and(|(number, _)| *number == self.number)
        {
            waiting.remove(&self.at);
        }
    }
}

/// Takes a reader off the list of readers.
struct Reading {
    room: Arc<ListRoom>,
    number: u64,
    reader: Arc<Reader>,
    under_way: Arc<Semaphore>,
    at: usize,
}

/// A piece of an answer on its way to one reader. The next is cut when it has
/// been let go of, so an answer longer than [`SHORT`] is read frame by frame and
/// cannot be collected.
struct Piece {
    bytes: Vec<u8>,
    _under_way: Option<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for Piece {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        open(&self.room.readers).remove(&self.number);
    }
}

impl ListRoom {
    #[must_use]
    pub fn new(limits: ListLimits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            lines: turns(limits.made_at_once),
            lines_elsewhere: turns(limits.made_at_once),
            books: Mutex::default(),
            asked: Mutex::default(),
            waiting: Mutex::default(),
            made: AtomicU64::new(0),
            readers: Mutex::default(),
            numbers: AtomicU64::new(0),
            freed: Notify::new(),
        })
    }

    /// What the finished answers take now, in bytes.
    #[must_use]
    pub fn held(&self) -> u64 {
        open(&self.books).held
    }

    /// Whether a list of `scope` is made at once, by who asks for it.
    /// `few` says that it has few objects.
    pub(crate) fn is_short(&self, scope: &Scope, few: bool) -> bool {
        self.limits.made_at_once == 0
            || (few
                && open(&self.books)
                    .length
                    .get(scope)
                    .is_some_and(|length| *length <= SHORT))
    }

    fn learn(&self, scope: &Scope, bytes: u64) {
        let mut books = open(&self.books);
        if books.length.len() >= REMEMBERED && !books.length.contains_key(scope) {
            books.length.clear();
        }
        let length = books.length.entry(scope.clone()).or_default();
        *length = bytes.max(*length);
    }

    /// Nobody holds more than half, and a quarter is kept for
    /// administrators. Who holds nothing may have one that is larger.
    fn take(self: &Arc<Self>, payer: &Payer, bytes: u64) -> Option<Held> {
        let all = u64::from(self.limits.held_mib) * 1024 * 1024;
        let most = if payer.administrator {
            all
        } else {
            all / 4 * 3
        };
        let mut books = open(&self.books);
        let own = books.by.get(&payer.user).copied().unwrap_or(0);
        let fits = books.held + bytes <= most && own + bytes <= all / 2;
        if !fits && !(own == 0 && books.held <= all / 2) {
            return None;
        }
        books.held += bytes;
        *books.by.entry(payer.user.clone()).or_default() += bytes;
        drop(books);
        Some(Held {
            room: self.clone(),
            by: payer.user.clone(),
            bytes,
        })
    }

    /// Takes their answer from the readers who are too slow for others to
    /// wait for.
    fn end_the_late(&self) {
        let late: Vec<Arc<Reader>> = open(&self.readers)
            .values()
            .filter(|reader| {
                reader.began.elapsed() > self.limits.reads
                    || open(&reader.took).elapsed() > self.limits.idle
            })
            .cloned()
            .collect();
        for reader in late {
            let answer = open(&reader.answer).take();
            drop(answer);
        }
    }

    async fn hold(self: &Arc<Self>, payer: &Payer, bytes: u64) -> Option<Held> {
        let until = Instant::now() + self.limits.waits;
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            if let Some(held) = self.take(payer, bytes) {
                return Some(held);
            }
            self.end_the_late();
            if let Some(held) = self.take(payer, bytes) {
                return Some(held);
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return None;
            }
            let _ = tokio::time::timeout(left.min(LOOKS), freed).await;
        }
    }

    /// The answer to `question`, which `make` makes unless one that has not
    /// begun can be shared. `elsewhere` says that another server has a part
    /// in it.
    pub(crate) async fn answer<F>(
        self: &Arc<Self>,
        question: Question,
        payer: Payer,
        elsewhere: bool,
        make: impl FnOnce() -> F + Send + 'static,
    ) -> Result<Arc<Answer>, NoAnswer>
    where
        F: Future<Output = Made> + 'static,
    {
        let at = (question, payer.administrator);
        let found = {
            let waiting = open(&self.waiting);
            waiting.get(&at).and_then(|(_, job)| job.upgrade())
        };
        let job: Waiting = match found {
            Some(job) => job,
            None => {
                let number = self.numbers.fetch_add(1, Relaxed);
                let joinable = Joinable {
                    room: self.clone(),
                    at: at.clone(),
                    number,
                };
                let job = self
                    .clone()
                    .make(joinable, payer, elsewhere, make)
                    .boxed()
                    .shared();
                if let Some(weak) = job.downgrade() {
                    open(&self.waiting).insert(at, (number, weak));
                }
                job
            }
        };
        job.await
    }

    /// The turns of one question.
    fn turns_of(&self, at: &(Question, bool)) -> Arc<Semaphore> {
        let mut asked = open(&self.asked);
        if let Some(turns) = asked.get(at).and_then(Weak::upgrade) {
            return turns;
        }
        asked.retain(|_, turns| turns.strong_count() > 0);
        let turns = Arc::new(Semaphore::new(1));
        asked.insert(at.clone(), Arc::downgrade(&turns));
        turns
    }

    /// How many answers have been made.
    #[must_use]
    pub fn made(&self) -> u64 {
        self.made.load(Relaxed)
    }

    async fn make<F>(
        self: Arc<Self>,
        joinable: Joinable,
        payer: Payer,
        elsewhere: bool,
        make: impl FnOnce() -> F + Send + 'static,
    ) -> Answered
    where
        F: Future<Output = Made> + 'static,
    {
        let scope = joinable.at.0.scope.clone();
        let own = self.turns_of(&joinable.at).acquire_owned();
        let Ok(Ok(own)) = tokio::time::timeout(self.limits.waits, own).await else {
            return Err(turned_away(&payer, &scope, "turns"));
        };
        let guess = open(&self.books).length.get(&scope).copied();
        let mut held = match self.hold(&payer, guess.unwrap_or(GUESS)).await {
            Some(held) => held,
            None => return Err(turned_away(&payer, &scope, "memory")),
        };
        let mut flow = DefaultHasher::new();
        payer.user.hash(&mut flow);
        let (lines, level) = (
            if elsewhere {
                &self.lines_elsewhere
            } else {
                &self.lines
            },
            if payer.administrator {
                ADMINISTRATORS
            } else {
                EVERYONE
            },
        );
        let Ok(seat) = lines.seat(level, flow.finish(), self.limits.waits).await else {
            return Err(turned_away(&payer, &scope, "turns"));
        };
        let making = Making::begins(&self);
        self.made.fetch_add(1, Relaxed);
        drop(joinable);
        let here = tokio::runtime::Handle::current();
        let made = tokio::task::spawn_blocking(move || {
            let (mut made, said) = here.block_on(engenho_controllers::warned::listen(make()));
            made.said = said;
            held.becomes(made.body.len() as u64);
            drop((seat, own, making));
            Arc::new(Answer { made, _held: held })
        });
        let answer = made.await.map_err(|why| {
            tracing::error!(error = %why, "a list could not be made");
            NoAnswer::Broke
        })?;
        self.learn(&scope, answer.made.body.len() as u64);
        Ok(answer)
    }

    /// Remember how long a list was that was made without asking for room.
    pub(crate) fn saw(&self, scope: &Scope, made: &Response) {
        let length = made
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|length| length.to_str().ok()?.parse().ok())
            .or_else(|| axum::body::HttpBody::size_hint(made.body()).exact());
        if let Some(length) = length {
            self.learn(scope, length);
        }
    }

    /// Say `answer` to one who asked.
    pub(crate) fn tell(self: &Arc<Self>, answer: &Arc<Answer>) -> Response {
        let length = HeaderValue::from(answer.made.body.len());
        let body = &answer.made.body;
        let mut response = Response::new(if body.len() as u64 <= SHORT {
            Body::from(body.clone())
        } else {
            Body::from_stream(self.read(answer))
        });
        *response.status_mut() = answer.made.status;
        *response.headers_mut() = answer.made.headers.clone();
        response.headers_mut().insert(CONTENT_LENGTH, length);
        for one in &answer.made.said {
            engenho_controllers::warned::warn(one.as_str());
        }
        response
    }

    /// The body of `answer`, a piece at a time. It ends with an error when
    /// its reader was too slow for those who wait.
    pub(crate) fn read(
        self: &Arc<Self>,
        answer: &Arc<Answer>,
    ) -> impl futures::Stream<Item = Result<Bytes, TooSlow>> + Send + use<> {
        let number = self.numbers.fetch_add(1, Relaxed);
        let reader = Arc::new(Reader {
            answer: Mutex::new(Some(answer.clone())),
            began: Instant::now(),
            took: Mutex::new(Instant::now()),
        });
        open(&self.readers).insert(number, reader.clone());
        let reading = Reading {
            room: self.clone(),
            number,
            reader,
            under_way: Arc::new(Semaphore::new(1)),
            at: 0,
        };
        let length = answer.made.body.len();
        let most = if length as u64 <= SHORT {
            length
        } else {
            PIECE
        };
        futures::stream::try_unfold(reading, move |mut reading| async move {
            if reading.at == length {
                return Ok(None);
            }
            if reading.at > 0 {
                tokio::task::yield_now().await;
            }
            // A connection takes what it is given long before it can send it.
            let gone = reading.under_way.clone().acquire_owned();
            let Ok(under_way) = tokio::time::timeout(reading.room.limits.reads, gone).await else {
                return Err(TooSlow);
            };
            let piece = match open(&reading.reader.answer).as_ref() {
                None => return Err(TooSlow),
                Some(answer) => {
                    let left = &answer.made.body[reading.at..];
                    left[..left.len().min(most)].to_vec()
                }
            };
            *open(&reading.reader.took) = Instant::now();
            reading.at += piece.len();
            let piece = Bytes::from_owner(Piece {
                bytes: piece,
                _under_way: under_way.ok(),
            });
            Ok(Some((piece, reading)))
        })
    }

    /// Waits until no answer is being made, so that nothing holds the store.
    pub async fn rests(&self) {
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            if open(&self.books).making == 0 {
                return;
            }
            freed.await;
        }
    }
}

fn turned_away(payer: &Payer, scope: &Scope, of: &'static str) -> NoAnswer {
    tracing::warn!(
        user = %payer.user, kind = %scope.kind, namespace = scope.namespace, of,
        "a list was turned away: no room"
    );
    NoAnswer::NoRoom
}

/// A reader took its answer too slowly while others waited.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("read too slowly while others waited for the room")]
pub(crate) struct TooSlow;

impl From<Infallible> for TooSlow {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}
