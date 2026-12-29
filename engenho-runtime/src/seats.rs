//! Who votes. A system has one, three or five seats and everyone else follows.
//! The leader looks who can hold one, and changes them all in one step: a new
//! voter has caught up before it is counted, and a seat is never left empty
//! while somebody can take it.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use engenho_controllers::node_lease::find_ready_condition;
use engenho_controllers::{
    Controller, ControllerError, DeclaresReads, Effect, Reads, ReconcileOutcome, ReconcileReport,
    ReconcileResult, gvk,
};
use engenho_store::{RaftNodeId, Reason, ResourceCommand, ResourceKey, StoreMesh};
use serde_json::{Value, json};

use crate::leaving::{MEMBER, is_leaving, said};

/// On a Node, whether it votes.
pub(crate) const SEAT: &str = "engenho.io/seat";
const VOTES: &str = "votes";
const FOLLOWS: &str = "follows";

/// How many entries a follower may still miss and count as caught up.
const CAUGHT_UP_WITHIN: u64 = 64;
/// How long a follower has been ready before a voter gives its seat to it only
/// because it is the better one.
const SETTLED: Duration = Duration::from_secs(600);

const ZONE: &str = "topology.kubernetes.io/zone";

/// The labels by which a cloud says that it may take a machine back.
const BRIEF: [(&str, &str); 4] = [
    ("karpenter.sh/capacity-type", "spot"),
    ("eks.amazonaws.com/capacityType", "SPOT"),
    ("cloud.google.com/gke-spot", "true"),
    ("kubernetes.azure.com/scalesetpriority", "spot"),
];

const LOOK_AGAIN: Duration = Duration::from_secs(2);

/// How often a leader that leaves tries to have another lead before it goes
/// all the same and leaves the voters to choose.
const HANDS_OVER_TRIES: usize = 5;
/// The system takes no write while the lead goes over, so one try that failed
/// is followed by this long of serving.
const HANDS_OVER_EVERY: Duration = Duration::from_secs(10);

/// One member, as the leader sees it now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Member<'a> {
    id: RaftNodeId,
    votes: bool,
    /// Heard of lately.
    alive: bool,
    caught_up: bool,
    leaving: bool,
    /// Where it stands, when it says so: two in one place are lost together.
    zone: Option<&'a str>,
    /// Its cloud may take it back at any time.
    brief: bool,
    /// How long it has been ready without a break.
    ready_for: Duration,
}

/// The seats as they should be, or `None` to leave them. `me` leads, so it is
/// alive and has everything. There are never fewer than before while enough
/// machines stay: one that leaves waits until another can take its seat. Of
/// those who can take one, the better comes first; no name or number is asked.
fn seated(me: RaftNodeId, members: &[Member<'_>], at_most: usize) -> Option<BTreeSet<RaftNodeId>> {
    let now: BTreeSet<RaftNodeId> = members.iter().filter(|m| m.votes).map(|m| m.id).collect();
    let staying: Vec<&Member> = members.iter().filter(|m| !m.leaving).collect();
    let wanted = odd(staying.len().min(at_most));
    let rank = |m: &Member<'_>| match (m.id == me, m.votes, m.alive) {
        (true, ..) => Some(0),
        (_, true, true) => Some(1),
        (_, false, true) if m.caught_up => Some(2),
        (_, true, false) => Some(3),
        _ => None,
    };
    let mut able: Vec<(u8, &Member<'_>)> = staying
        .iter()
        .filter_map(|m| rank(m).map(|rank| (rank, *m)))
        .collect();
    let seats = odd(wanted.min(able.len()));
    if seats < wanted.min(now.len()) {
        return None;
    }
    let mut chosen: Vec<(u8, &Member<'_>)> = Vec::new();
    while chosen.len() < seats {
        let at = (0..able.len()).min_by_key(|at| {
            let (rank, m) = able[*at];
            let beside = chosen.iter().filter(|(_, c)| together(c, m)).count();
            (rank, beside, m.brief, Reverse(m.ready_for), m.id)
        })?;
        chosen.push(able.swap_remove(at));
    }
    let next: BTreeSet<RaftNodeId> = chosen.iter().map(|(_, m)| m.id).collect();
    let up = chosen.iter().filter(|(rank, _)| *rank < 3).count();
    if next == now {
        return better(members, &next);
    }
    (up * 2 > next.len()).then_some(next)
}

/// Whether one loss takes both.
fn together(a: &Member<'_>, b: &Member<'_>) -> bool {
    a.zone.is_some() && a.zone == b.zone
}

/// How bad these seats are: how many stand beside another, then how many may
/// be taken back.
fn badness(seats: &[&Member<'_>]) -> (usize, usize) {
    let beside = seats
        .iter()
        .enumerate()
        .filter(|(at, m)| seats[..*at].iter().any(|before| together(before, m)))
        .count();
    (beside, seats.iter().filter(|m| m.brief).count())
}

/// The seats with one of them given to a follower who makes them better and
/// has been there for a while. `None` when there is none.
fn better(members: &[Member<'_>], now: &BTreeSet<RaftNodeId>) -> Option<BTreeSet<RaftNodeId>> {
    let seats: Vec<&Member<'_>> = members.iter().filter(|m| now.contains(&m.id)).collect();
    if seats.iter().any(|m| !m.alive) {
        return None;
    }
    let comes = members.iter().filter(|m| {
        !now.contains(&m.id) && m.alive && m.caught_up && !m.leaving && m.ready_for >= SETTLED
    });
    let (after, _, _, next) = comes
        .flat_map(|comes| (0..seats.len()).map(move |goes| (comes, goes)))
        .map(|(comes, goes)| {
            let mut next = seats.clone();
            next[goes] = comes;
            let ids: BTreeSet<RaftNodeId> = next.iter().map(|m| m.id).collect();
            (badness(&next), Reverse(comes.ready_for), comes.id, ids)
        })
        .min()?;
    (after < badness(&seats)).then_some(next)
}

/// Who leads after a leader that gives its seat up: one that votes already,
/// and another one at each try.
fn heir(members: &[Member<'_>], next: &BTreeSet<RaftNodeId>, tried: usize) -> Option<RaftNodeId> {
    let able: Vec<RaftNodeId> = members
        .iter()
        .filter(|m| next.contains(&m.id) && m.votes && m.alive && m.caught_up)
        .map(|m| m.id)
        .collect();
    able.get(tried.checked_rem(able.len())?).copied()
}

/// The greatest odd number that is no more than `n`; none of none.
const fn odd(n: usize) -> usize {
    if n == 0 { 0 } else { n - (n + 1) % 2 }
}

pub(crate) struct Seats {
    store: Arc<StoreMesh>,
    at_most: Option<usize>,
    tried: AtomicUsize,
    last_tried: std::sync::Mutex<Option<tokio::time::Instant>>,
}

impl Seats {
    pub(crate) fn new(store: Arc<StoreMesh>, at_most: Option<usize>) -> Self {
        Self {
            store,
            at_most,
            tried: AtomicUsize::new(0),
            last_tried: std::sync::Mutex::default(),
        }
    }

    fn last_tried(&self) -> std::sync::MutexGuard<'_, Option<tokio::time::Instant>> {
        self.last_tried
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn may_try_again(&self) -> bool {
        self.last_tried()
            .is_none_or(|last| last.elapsed() >= HANDS_OVER_EVERY)
    }

    async fn settle(&self, at_most: usize) -> Result<ReconcileReport, ControllerError> {
        let mut report = ReconcileReport::default();
        let nodes = self.store.list("", "v1", "Node", None).await;
        let of_member: BTreeMap<RaftNodeId, &(ResourceKey, Value)> = nodes
            .iter()
            .filter_map(|node| Some((said(&node.1, MEMBER)?.parse().ok()?, node)))
            .collect();
        let me = self.store.node_id();
        let members: Vec<Member<'_>> = self
            .store
            .members()
            .await
            .into_iter()
            .map(|(id, _, votes)| {
                let node = of_member.get(&id).map(|(_, node)| node);
                Member {
                    id,
                    votes,
                    alive: id == me || node.is_some_and(is_ready),
                    caught_up: self
                        .store
                        .misses(id)
                        .is_some_and(|missing| missing <= CAUGHT_UP_WITHIN),
                    leaving: node.is_some_and(is_leaving),
                    zone: node.and_then(|node| label(node, ZONE)),
                    brief: node.is_some_and(|node| {
                        BRIEF
                            .iter()
                            .any(|(key, says)| label(node, key) == Some(*says))
                    }),
                    ready_for: node.map_or(Duration::ZERO, ready_for),
                }
            })
            .collect();
        report.objects_examined = members.len();
        if let Some(next) = seated(me, &members, at_most) {
            let could_lead = members.iter().any(|m| next.contains(&m.id) && m.votes);
            if !next.contains(&me) && could_lead {
                if !self.may_try_again() {
                    return Ok(report);
                }
                let tried = self.tried.fetch_add(1, Ordering::Relaxed);
                if tried < HANDS_OVER_TRIES {
                    if let Some(heir) = heir(&members, &next, tried) {
                        tracing::info!(
                            heir,
                            "this machine gives its seat up, and another leads first"
                        );
                        if let Err(why) = self.store.hand_over(heir).await {
                            tracing::warn!(error = %why, "the lead was not handed over");
                        }
                        *self.last_tried() = Some(tokio::time::Instant::now());
                    }
                    return Ok(report);
                }
            }
            self.tried.store(0, Ordering::Relaxed);
            tracing::info!(?members, ?next, "the seats change");
            self.store.seat(next).await?;
            report.record(Effect::answered(true));
            return Ok(report);
        }
        for member in &members {
            let Some((key, node)) = of_member.get(&member.id) else {
                continue;
            };
            let seat = if member.votes { VOTES } else { FOLLOWS };
            if said(node, SEAT) != Some(seat) {
                let answer = self
                    .store
                    .propose(ResourceCommand::patch_cas(
                        key.clone(),
                        json!({"metadata": {"annotations": {SEAT: seat}}}),
                        None,
                        Reason::Controller,
                    ))
                    .await?;
                report.record(Effect::of(answer.op));
            }
        }
        Ok(report)
    }
}

fn label<'a>(of: &'a Value, key: &str) -> Option<&'a str> {
    of.get("metadata")?.get("labels")?.get(key)?.as_str()
}

fn ready_for(of: &Value) -> Duration {
    find_ready_condition(of)
        .filter(|ready| ready["status"] == "True")
        .and_then(|ready| {
            engenho_types::time::age_since_rfc3339(ready["lastTransitionTime"].as_str()?)
        })
        .unwrap_or_default()
}

pub(crate) fn is_ready(of: &Value) -> bool {
    find_ready_condition(of).is_some_and(|ready| ready["status"] == "True")
}

impl DeclaresReads for Seats {
    fn reads(&self) -> Reads {
        Reads::of(&[gvk("", "v1", "Node")])
    }
}

#[async_trait::async_trait]
impl Controller for Seats {
    fn name(&self) -> &'static str {
        "seats"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let Some(at_most) = self.at_most else {
            return Ok(ReconcileOutcome::from(ReconcileReport::default()));
        };
        Ok(ReconcileOutcome::new(
            self.settle(at_most).await?,
            ReconcileResult::Requeue(LOOK_AGAIN),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FOLLOWER: Member<'_> = Member {
        id: 0,
        votes: false,
        alive: true,
        caught_up: true,
        leaving: false,
        zone: None,
        brief: false,
        ready_for: SETTLED,
    };
    const VOTER: Member<'_> = Member {
        votes: true,
        ..FOLLOWER
    };

    /// Member 1 leads; the rest are numbered on from it.
    fn next(members: &[Member<'_>], at_most: usize) -> Option<Vec<RaftNodeId>> {
        let members: Vec<Member<'_>> = (1..)
            .zip(members)
            .map(|(id, member)| Member { id, ..*member })
            .collect();
        seated(1, &members, at_most).map(|next| next.into_iter().collect())
    }

    #[test]
    fn one_three_or_five_vote_and_the_rest_follow() {
        assert_eq!(next(&[VOTER], 3), None);
        assert_eq!(next(&[VOTER, FOLLOWER], 3), None);
        assert_eq!(
            next(&[VOTER, FOLLOWER, FOLLOWER], 3),
            Some(vec![1, 2, 3]),
            "both at once: two voters are worse than one"
        );
        let four = [VOTER, VOTER, VOTER, FOLLOWER];
        assert_eq!(next(&four, 3), None);
        assert_eq!(next(&four, 1), Some(vec![1]));
        let five = [VOTER, VOTER, VOTER, FOLLOWER, FOLLOWER];
        assert_eq!(next(&five, 3), None);
        assert_eq!(next(&five, 5), Some(vec![1, 2, 3, 4, 5]));
    }

    #[test]
    fn a_follower_is_counted_only_once_it_has_caught_up() {
        let behind = Member {
            caught_up: false,
            ..FOLLOWER
        };
        assert_eq!(next(&[VOTER, FOLLOWER, behind], 3), None);
        assert_eq!(
            next(&[VOTER, FOLLOWER, behind, FOLLOWER], 3),
            Some(vec![1, 2, 4])
        );
    }

    #[test]
    fn a_silent_voter_keeps_its_seat_until_somebody_can_take_it() {
        let silent = Member {
            alive: false,
            ..VOTER
        };
        assert_eq!(next(&[VOTER, VOTER, silent], 3), None);
        assert_eq!(
            next(&[VOTER, VOTER, silent, FOLLOWER], 3),
            Some(vec![1, 2, 4])
        );
    }

    #[test]
    fn who_leaves_waits_for_a_newcomer_that_is_not_ready() {
        let going = Member {
            leaving: true,
            ..VOTER
        };
        for late in [
            Member {
                caught_up: false,
                ..FOLLOWER
            },
            Member {
                alive: false,
                ..FOLLOWER
            },
        ] {
            assert_eq!(next(&[VOTER, going, VOTER, late], 3), None);
            assert_eq!(next(&[going, VOTER, VOTER, late], 3), None);
            assert_eq!(
                next(&[VOTER, going, VOTER, late, FOLLOWER], 3),
                Some(vec![1, 3, 5])
            );
        }
    }

    #[test]
    fn who_leaves_gives_its_seat_up_first_and_the_leader_too() {
        let going = Member {
            leaving: true,
            ..VOTER
        };
        assert_eq!(next(&[VOTER, going, VOTER], 3), Some(vec![1]));
        assert_eq!(
            next(&[VOTER, going, VOTER, FOLLOWER], 3),
            Some(vec![1, 3, 4])
        );
        assert_eq!(
            next(&[going, VOTER, VOTER, FOLLOWER], 3),
            Some(vec![2, 3, 4])
        );
        assert_eq!(next(&[going, FOLLOWER], 3), Some(vec![2]));
        assert_eq!(next(&[going], 3), None, "the last one stays");
    }

    #[test]
    fn the_next_leader_votes_already_and_has_caught_up() {
        let behind = Member {
            id: 2,
            caught_up: false,
            ..VOTER
        };
        let able = Member { id: 3, ..VOTER };
        let new = Member { id: 4, ..FOLLOWER };
        let next = BTreeSet::from([2, 3, 4]);
        assert_eq!(heir(&[new, behind, able], &next, 0), Some(3));
        assert_eq!(heir(&[new, behind, able], &next, 1), Some(3));
        assert_eq!(heir(&[new, behind], &next, 0), None);
        let both = [Member { id: 2, ..VOTER }, able];
        assert_eq!(heir(&both, &next, 0), Some(2));
        assert_eq!(heir(&both, &next, 1), Some(3), "another at the next try");
    }

    #[test]
    fn any_member_can_be_elected_a_voter_and_none_is_named_one() {
        let brief = Member {
            brief: true,
            ..FOLLOWER
        };
        for better in [[2, 3], [2, 5], [3, 6], [4, 5], [5, 6]] {
            let six: Vec<Member<'_>> = (1..=6)
                .map(|id| match id {
                    1 => VOTER,
                    id if better.contains(&id) => FOLLOWER,
                    _ => brief,
                })
                .collect();
            assert_eq!(next(&six, 3), Some(vec![1, better[0], better[1]]));
        }
        assert_eq!(
            next(&[VOTER, brief, brief], 3),
            Some(vec![1, 2, 3]),
            "a short life counts against and shuts nobody out"
        );
        let since = |minutes: u64| Member {
            ready_for: Duration::from_secs(minutes * 60),
            ..FOLLOWER
        };
        assert_eq!(
            next(&[VOTER, since(1), since(90), since(30)], 3),
            Some(vec![1, 3, 4])
        );
    }

    #[test]
    fn the_seats_stand_apart_where_they_can() {
        let at = |zone, member| Member {
            zone: Some(zone),
            ..member
        };
        assert_eq!(
            next(
                &[
                    at("a", VOTER),
                    at("a", FOLLOWER),
                    at("b", FOLLOWER),
                    at("b", FOLLOWER),
                    at("c", FOLLOWER)
                ],
                3
            ),
            Some(vec![1, 3, 5])
        );
        assert_eq!(
            next(&[at("a", VOTER), at("a", FOLLOWER), at("a", FOLLOWER)], 3),
            Some(vec![1, 2, 3])
        );
    }

    #[test]
    fn a_seat_goes_to_a_better_member_once_it_has_been_there_for_a_while() {
        let brief = Member {
            brief: true,
            ..VOTER
        };
        assert_eq!(
            next(&[VOTER, VOTER, brief, FOLLOWER], 3),
            Some(vec![1, 2, 4])
        );
        assert_eq!(
            next(&[brief, VOTER, VOTER, FOLLOWER], 3),
            Some(vec![2, 3, 4]),
            "the leader too"
        );
        let new = Member {
            ready_for: Duration::from_secs(5),
            ..FOLLOWER
        };
        assert_eq!(next(&[VOTER, VOTER, brief, new], 3), None);
        assert_eq!(
            next(&[VOTER, VOTER, VOTER, FOLLOWER], 3),
            None,
            "one as good changes nothing"
        );
        let silent = Member {
            alive: false,
            ..VOTER
        };
        let late = Member {
            caught_up: false,
            ..FOLLOWER
        };
        assert_eq!(
            next(&[VOTER, silent, brief, late], 3),
            None,
            "not while one is silent"
        );
    }

    #[test]
    fn what_a_node_says_of_itself_is_read() {
        let mut node = json!({
            "metadata": {"labels": {ZONE: "eu-1a", "karpenter.sh/capacity-type": "on-demand"}},
            "status": {"conditions": [
                {"type": "Ready", "status": "True", "lastTransitionTime": "2026-01-01T00:00:00Z"}]}
        });
        assert_eq!(label(&node, ZONE), Some("eu-1a"));
        assert!(ready_for(&node) > SETTLED);
        node["status"]["conditions"][0]["status"] = json!("Unknown");
        assert_eq!(ready_for(&node), Duration::ZERO);
    }

    #[test]
    fn no_step_is_taken_to_seats_most_of_which_are_silent() {
        let silent = Member {
            alive: false,
            ..VOTER
        };
        let going = Member {
            leaving: true,
            ..VOTER
        };
        assert_eq!(next(&[going, silent, silent], 3), None);
    }
}
