//! Who votes. A system has one, three or five seats and everyone else follows.
//! The leader looks who can hold one, and changes them all in one step: a new
//! voter has caught up before it is counted, and a seat is never left empty
//! while somebody can take it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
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
const LOOK_AGAIN: Duration = Duration::from_secs(2);

/// One member, as the leader sees it now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Member {
    id: RaftNodeId,
    votes: bool,
    /// Heard of lately.
    alive: bool,
    caught_up: bool,
    leaving: bool,
}

/// The seats as they should be, or `None` to leave them. `me` leads, so it is
/// alive and has everything. There are never fewer than before while enough
/// machines stay: one that leaves waits until another can take its seat.
fn seated(me: RaftNodeId, members: &[Member], at_most: usize) -> Option<BTreeSet<RaftNodeId>> {
    let now: BTreeSet<RaftNodeId> = members.iter().filter(|m| m.votes).map(|m| m.id).collect();
    let staying: Vec<&Member> = members.iter().filter(|m| !m.leaving).collect();
    let wanted = odd(staying.len().min(at_most));
    let rank = |m: &Member| match (m.id == me, m.votes, m.alive) {
        (true, ..) => Some(0),
        (_, true, true) => Some(1),
        (_, false, true) if m.caught_up => Some(2),
        (_, true, false) => Some(3),
        _ => None,
    };
    let mut able: Vec<(u8, &Member)> = staying
        .iter()
        .filter_map(|m| rank(m).map(|rank| (rank, *m)))
        .collect();
    able.sort_by_key(|(rank, m)| (*rank, m.id));
    let seats = odd(wanted.min(able.len()));
    if seats < wanted.min(now.len()) {
        return None;
    }
    able.truncate(seats);
    let next: BTreeSet<RaftNodeId> = able.iter().map(|(_, m)| m.id).collect();
    let up = able.iter().filter(|(rank, _)| *rank < 3).count();
    (next != now && up * 2 > next.len()).then_some(next)
}

/// Who leads after a leader that gives its seat up: one that votes already.
fn heir(members: &[Member], next: &BTreeSet<RaftNodeId>) -> Option<RaftNodeId> {
    members
        .iter()
        .find(|m| next.contains(&m.id) && m.votes && m.alive && m.caught_up)
        .map(|m| m.id)
}

/// The greatest odd number that is no more than `n`; none of none.
const fn odd(n: usize) -> usize {
    if n == 0 { 0 } else { n - (n + 1) % 2 }
}

pub(crate) struct Seats {
    store: Arc<StoreMesh>,
    at_most: Option<usize>,
}

impl Seats {
    pub(crate) fn new(store: Arc<StoreMesh>, at_most: Option<usize>) -> Self {
        Self { store, at_most }
    }

    async fn settle(&self, at_most: usize) -> Result<ReconcileReport, ControllerError> {
        let mut report = ReconcileReport::default();
        let nodes = self.store.list("", "v1", "Node", None).await;
        let of_member: BTreeMap<RaftNodeId, &(ResourceKey, Value)> = nodes
            .iter()
            .filter_map(|node| Some((said(&node.1, MEMBER)?.parse().ok()?, node)))
            .collect();
        let me = self.store.node_id();
        let members: Vec<Member> = self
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
                }
            })
            .collect();
        report.objects_examined = members.len();
        if let Some(next) = seated(me, &members, at_most) {
            if !next.contains(&me)
                && let Some(heir) = heir(&members, &next)
            {
                tracing::info!(heir, "this machine leaves, and another leads first");
                match self.store.hand_over(heir).await {
                    Ok(()) => return Ok(report),
                    Err(why) => tracing::warn!(error = %why, "the lead was not handed over"),
                }
            }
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

    const FOLLOWER: Member = Member {
        id: 0,
        votes: false,
        alive: true,
        caught_up: true,
        leaving: false,
    };
    const VOTER: Member = Member {
        votes: true,
        ..FOLLOWER
    };

    /// Member 1 leads; the rest are numbered on from it.
    fn next(members: &[Member], at_most: usize) -> Option<Vec<RaftNodeId>> {
        let members: Vec<Member> = (1..)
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
        assert_eq!(heir(&[new, behind, able], &next), Some(3));
        assert_eq!(heir(&[new, behind], &next), None);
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
