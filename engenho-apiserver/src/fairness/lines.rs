//! The seats of each level, and the lines that wait for one.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;

use super::plan::{Full, Level};

/// What a request is taken to cost until it has ended.
const GUESS: Duration = Duration::from_millis(3);

/// Why a request got no seat.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// Its level turns away what it cannot run now.
    NoSeat,
    LineFull,
    WaitedTooLong,
}

impl Refused {
    pub(crate) const fn reason(self) -> &'static str {
        match self {
            Self::NoSeat => "concurrency-limit",
            Self::LineFull => "queue-full",
            Self::WaitedTooLong => "time-out",
        }
    }
}

pub(crate) struct Lines {
    seats: u32,
    held: Mutex<Held>,
}

#[derive(Default)]
struct Held {
    running: u32,
    levels: BTreeMap<String, Share>,
    last: u64,
}

struct Share {
    rule: Level,
    /// The plan no longer has it; it goes once nobody is left in it.
    gone: bool,
    seats: u32,
    kept: u32,
    most: u32,
    running: u32,
    lines: Vec<Line>,
    /// What the line served last had had of the server.
    clock: Duration,
}

#[derive(Default)]
struct Line {
    waiting: VecDeque<(u64, oneshot::Sender<()>)>,
    running: u32,
    had: Duration,
}

/// The right to run one request.
pub(crate) struct Seat {
    of: Option<(Arc<Lines>, String, Option<usize>, Instant)>,
}

/// A place in a line. Leaving it early gives back a seat that was granted in
/// the meantime.
struct Place {
    lines: Arc<Lines>,
    level: String,
    line: usize,
    number: u64,
    granted: oneshot::Receiver<()>,
    seated: bool,
}

/// `part` of `whole` in hundredths, rounded up.
fn percent(whole: u32, part: u32) -> u32 {
    u32::try_from((u64::from(whole) * u64::from(part)).div_ceil(100)).unwrap_or(u32::MAX)
}

/// The lines a flow may stand in: `hand` different ones out of `lines`.
fn hand(mut flow: u64, lines: usize, hand: usize) -> Vec<usize> {
    let mut dealt: Vec<usize> = Vec::with_capacity(hand);
    for n in 0..hand.min(lines) {
        let left = (lines - n) as u64;
        let mut card = usize::try_from(flow % left).unwrap_or(0);
        flow /= left;
        let mut before = dealt.clone();
        before.sort_unstable();
        for taken in before {
            if taken <= card {
                card += 1;
            }
        }
        dealt.push(card);
    }
    dealt
}

impl Held {
    fn may_run(&self, seats: u32, level: &str) -> bool {
        let Some(own) = self.levels.get(level) else {
            return false;
        };
        if own.running < own.seats {
            return true;
        }
        let owed: u32 = self
            .levels
            .iter()
            .filter(|(name, _)| *name != level)
            .map(|(_, other)| other.kept.saturating_sub(other.running))
            .sum();
        own.running < own.most && self.running.saturating_add(owed) < seats
    }

    fn start(&mut self, level: &str, line: Option<usize>) {
        self.running += 1;
        if let Some(own) = self.levels.get_mut(level) {
            own.running += 1;
            if let Some(line) = line.and_then(|at| own.lines.get_mut(at)) {
                line.running += 1;
                own.clock = own.clock.max(line.had);
                line.had += GUESS;
            }
        }
    }

    fn end(&mut self, level: &str, line: Option<usize>, took: Option<Duration>) {
        self.running = self.running.saturating_sub(1);
        if let Some(own) = self.levels.get_mut(level) {
            own.running = own.running.saturating_sub(1);
            if let Some(line) = line.and_then(|at| own.lines.get_mut(at)) {
                line.running = line.running.saturating_sub(1);
                line.had = line.had.saturating_sub(GUESS) + took.unwrap_or_default();
            }
        }
    }

    /// Seat whoever can be seated now.
    fn call(&mut self, seats: u32) {
        let names: Vec<String> = self.levels.keys().cloned().collect();
        for name in names {
            while self.may_run(seats, &name) {
                let Some(own) = self.levels.get_mut(&name) else {
                    break;
                };
                let next = own
                    .lines
                    .iter()
                    .enumerate()
                    .filter(|(_, line)| !line.waiting.is_empty())
                    .min_by_key(|(_, line)| line.had)
                    .map(|(at, _)| at);
                let Some(at) = next else { break };
                let Some((_, first)) = own.lines[at].waiting.pop_front() else {
                    break;
                };
                if first.send(()).is_ok() {
                    self.start(&name, Some(at));
                }
            }
        }
        self.levels.retain(|_, level| {
            !level.gone
                || level.running > 0
                || level.lines.iter().any(|line| !line.waiting.is_empty())
        });
    }
}

impl Lines {
    pub(crate) fn new(seats: u32) -> Self {
        Self {
            seats,
            held: Mutex::default(),
        }
    }

    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Share the seats out among `levels` from now on.
    pub(crate) fn follow(&self, levels: &[Level]) {
        let mut held = self.held();
        let shares: u64 = levels
            .iter()
            .filter(|level| !level.exempt)
            .map(|level| u64::from(level.shares))
            .sum();
        for own in held.levels.values_mut() {
            own.gone = true;
        }
        for level in levels.iter().filter(|level| !level.exempt) {
            let seats = (u64::from(self.seats) * u64::from(level.shares)).div_ceil(shares.max(1));
            let seats = u32::try_from(seats).unwrap_or(u32::MAX);
            let own = held
                .levels
                .entry(level.name.clone())
                .or_insert_with(|| Share {
                    rule: level.clone(),
                    gone: false,
                    seats: 0,
                    kept: 0,
                    most: 0,
                    running: 0,
                    lines: Vec::new(),
                    clock: Duration::ZERO,
                });
            own.gone = false;
            own.seats = seats;
            own.kept = seats - percent(seats, level.lendable).min(seats);
            own.most = level.borrows.map_or(u32::MAX, |borrows| {
                seats.saturating_add(percent(seats, borrows))
            });
            if let Full::Wait { lines, .. } = level.full
                && own.lines.len() < lines
            {
                own.lines.resize_with(lines, Line::default);
            }
            own.rule = level.clone();
        }
        held.call(self.seats);
    }

    /// Wait for a seat of `level`. A level that is not shared out has always
    /// room.
    pub(crate) async fn seat(
        self: &Arc<Self>,
        level: &str,
        flow: u64,
        waits: Duration,
    ) -> Result<Seat, Refused> {
        let mut place = {
            let mut held = self.held();
            let may = held.may_run(self.seats, level);
            held.last += 1;
            let number = held.last;
            let Some(own) = held.levels.get_mut(level) else {
                return Ok(Seat { of: None });
            };
            let Full::Wait {
                lines,
                hand: cards,
                each,
            } = own.rule.full
            else {
                if !may {
                    return Err(Refused::NoSeat);
                }
                held.start(level, None);
                return Ok(self.seated(level, None));
            };
            let at = hand(flow, lines, cards)
                .into_iter()
                .min_by_key(|at| {
                    let line = &own.lines[*at];
                    (line.waiting.len(), line.running, line.had)
                })
                .unwrap_or(0);
            let clock = own.clock;
            let line = &mut own.lines[at];
            if line.waiting.is_empty() && line.running == 0 {
                line.had = line.had.max(clock);
            }
            if may {
                held.start(level, Some(at));
                return Ok(self.seated(level, Some(at)));
            }
            if line.waiting.len() >= each {
                return Err(Refused::LineFull);
            }
            let (grant, granted) = oneshot::channel();
            line.waiting.push_back((number, grant));
            Place {
                lines: self.clone(),
                level: level.to_string(),
                line: at,
                number,
                granted,
                seated: false,
            }
        };
        match tokio::time::timeout(waits, &mut place.granted).await {
            Ok(Ok(())) => {
                place.seated = true;
                Ok(self.seated(level, Some(place.line)))
            }
            Ok(Err(_)) | Err(_) => Err(Refused::WaitedTooLong),
        }
    }

    fn seated(self: &Arc<Self>, level: &str, line: Option<usize>) -> Seat {
        Seat {
            of: Some((self.clone(), level.to_string(), line, Instant::now())),
        }
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        if let Some((lines, level, line, since)) = self.of.take() {
            let mut held = lines.held();
            held.end(&level, line, Some(since.elapsed()));
            held.call(lines.seats);
        }
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if self.seated {
            return;
        }
        let mut held = self.lines.held();
        if self.granted.try_recv().is_ok() {
            held.end(&self.level, Some(self.line), None);
            held.call(self.lines.seats);
        } else if let Some(own) = held.levels.get_mut(&self.level) {
            own.lines[self.line]
                .waiting
                .retain(|(number, _)| *number != self.number);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONG: Duration = Duration::from_secs(60);

    fn level(name: &str, shares: u32, full: Full) -> Level {
        Level {
            name: name.into(),
            uid: String::new(),
            exempt: false,
            shares,
            lendable: 0,
            borrows: None,
            full,
        }
    }

    fn waits(lines: usize, hand: usize, each: usize) -> Full {
        Full::Wait { lines, hand, each }
    }

    fn lines(seats: u32, levels: &[Level]) -> Arc<Lines> {
        let lines = Arc::new(Lines::new(seats));
        lines.follow(levels);
        lines
    }

    fn running(lines: &Lines) -> u32 {
        lines.held().running
    }

    fn waiting(lines: &Lines) -> usize {
        let held = lines.held();
        let all = held.levels.values().flat_map(|level| &level.lines);
        all.map(|line| line.waiting.len()).sum()
    }

    #[test]
    fn a_hand_is_of_different_lines() {
        for flow in [0, 1, 7, 12_345_678_901, u64::MAX] {
            let mut dealt = hand(flow, 8, 6);
            assert!(dealt.iter().all(|at| *at < 8), "{dealt:?}");
            dealt.sort_unstable();
            dealt.dedup();
            assert_eq!(dealt.len(), 6, "{flow}");
        }
        assert_eq!(hand(9, 1, 6), [0]);
    }

    #[tokio::test]
    async fn a_level_that_turns_away_does_and_a_seat_given_back_is_used() {
        let lines = lines(1, &[level("a", 1, Full::Refuse)]);
        let seat = lines.seat("a", 0, LONG).await.ok().unwrap();
        assert_eq!(lines.seat("a", 0, LONG).await.err(), Some(Refused::NoSeat));
        drop(seat);
        assert!(lines.seat("a", 0, LONG).await.is_ok());
        assert!(lines.seat("nobody shares this", 0, LONG).await.is_ok());
        assert_eq!(running(&lines), 0);
    }

    #[tokio::test]
    async fn a_line_is_as_long_as_it_may_be_and_nobody_waits_for_ever() {
        let lines = lines(1, &[level("a", 1, waits(1, 1, 1))]);
        let seat = lines.seat("a", 0, LONG).await.ok().unwrap();
        let waiter = tokio::spawn({
            let lines = lines.clone();
            async move { lines.seat("a", 0, Duration::from_millis(50)).await.err() }
        });
        tokio::task::yield_now().await;
        assert_eq!(waiting(&lines), 1);
        assert_eq!(
            lines.seat("a", 0, LONG).await.err(),
            Some(Refused::LineFull)
        );
        assert_eq!(waiter.await.unwrap(), Some(Refused::WaitedTooLong));
        assert_eq!((waiting(&lines), running(&lines)), (0, 1));
        drop(seat);
        assert_eq!(running(&lines), 0);
    }

    #[tokio::test]
    async fn a_seat_granted_to_one_who_left_is_given_to_the_next() {
        let lines = lines(1, &[level("a", 1, waits(1, 1, 9))]);
        let seat = lines.seat("a", 0, LONG).await.ok().unwrap();
        let mut leaves = Box::pin(lines.seat("a", 0, LONG));
        assert!(futures::poll!(&mut leaves).is_pending());
        let mut stays = Box::pin(lines.seat("a", 0, LONG));
        assert!(futures::poll!(&mut stays).is_pending());
        drop(seat);
        assert_eq!((waiting(&lines), running(&lines)), (1, 1));
        drop(leaves);
        assert!(futures::poll!(&mut stays).is_ready());
    }

    #[tokio::test(start_paused = true)]
    async fn the_line_that_had_the_least_goes_next() {
        let lines = lines(1, &[level("a", 1, waits(2, 1, 99))]);
        let busy = 0;
        let quiet = 1;
        let first = lines.seat("a", busy, LONG).await.ok().unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut all = tokio::task::JoinSet::new();
        for flow in [busy, busy, busy, busy, quiet, quiet] {
            let (lines, order) = (lines.clone(), order.clone());
            all.spawn(async move {
                let _seat = lines.seat("a", flow, LONG).await.ok().unwrap();
                order.lock().unwrap().push(flow);
                tokio::time::sleep(Duration::from_millis(10)).await;
            });
            tokio::task::yield_now().await;
        }
        drop(first);
        all.join_all().await;
        let order = order.lock().unwrap().clone();
        let last = order.iter().rposition(|flow| *flow == quiet).unwrap();
        assert!(last <= 3, "{order:?}");
    }

    #[tokio::test]
    async fn a_level_borrows_what_is_not_kept_and_never_what_is() {
        let mut lends = level("lends", 1, waits(1, 1, 9));
        lends.lendable = 50;
        let mut limited = level("limited", 1, Full::Refuse);
        limited.borrows = Some(25);
        let lines = lines(8, &[lends, limited]);
        let mut seats = Vec::new();
        while let Ok(seat) = lines.seat("limited", 0, LONG).await {
            seats.push(seat);
        }
        assert_eq!(seats.len(), 5, "its four, and a quarter more");
        seats.clear();
        let lines = {
            let mut lends = level("lends", 1, waits(1, 1, 9));
            lends.lendable = 50;
            super::tests::lines(8, &[lends, level("any", 1, Full::Refuse)])
        };
        while let Ok(seat) = lines.seat("any", 0, LONG).await {
            seats.push(seat);
        }
        assert_eq!(seats.len(), 6, "two of the other's four are kept");
        for _ in 0..4 {
            seats.push(lines.seat("lends", 0, LONG).await.ok().unwrap());
        }
        assert_eq!(running(&lines), 10, "its own seats are always its own");
    }

    #[tokio::test]
    async fn a_level_that_is_taken_away_empties_first() {
        let lines = lines(1, &[level("a", 1, waits(1, 1, 9))]);
        let seat = lines.seat("a", 0, LONG).await.ok().unwrap();
        let mut stays = Box::pin(lines.seat("a", 0, LONG));
        assert!(futures::poll!(&mut stays).is_pending());
        lines.follow(&[level("b", 1, Full::Refuse)]);
        drop(seat);
        assert!(futures::poll!(&mut stays).is_ready());
        drop(stays);
        assert!(!lines.held().levels.contains_key("a"));
    }
}
