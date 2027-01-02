//! Every state a small protocol can come to, in every order of its events.

use std::collections::BTreeSet;

/// All that was reached, and how.
#[derive(Debug)]
pub struct Walk<S> {
    states: Vec<S>,
    /// The state each was first reached from. The start names itself.
    from: Vec<usize>,
}

/// Walk from `start` until no step leads to a new state, or to one that is
/// `enough`, which is then the last. Two states with one
/// `key` are one: what follows must depend on nothing the key leaves out.
///
/// # Panics
///
/// When there are more than `most` states, since it then is no small protocol.
pub fn every_state<S, K: Ord>(
    start: S,
    most: usize,
    key: impl Fn(&S) -> K,
    step: impl Fn(&S) -> Vec<S>,
    enough: impl Fn(&S) -> bool,
) -> Walk<S> {
    let mut seen = BTreeSet::from([key(&start)]);
    let mut walk = Walk {
        states: vec![start],
        from: vec![0],
    };
    let mut at = 0;
    while at < walk.states.len() {
        for next in step(&walk.states[at]) {
            if seen.insert(key(&next)) {
                let last = enough(&next);
                walk.states.push(next);
                walk.from.push(at);
                if last {
                    return walk;
                }
            }
        }
        assert!(walk.states.len() <= most, "more than {most} states");
        at += 1;
    }
    walk
}

impl<S> Walk<S> {
    #[must_use]
    pub fn states(&self) -> &[S] {
        &self.states
    }

    /// The shortest way to a state that `is` so, from the start on.
    pub fn way_to(&self, is: impl Fn(&S) -> bool) -> Option<Vec<&S>> {
        let mut at = self.states.iter().position(is)?;
        let mut way = vec![&self.states[at]];
        while at != 0 {
            at = self.from[at];
            way.push(&self.states[at]);
        }
        way.reverse();
        Some(way)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_finds_all_and_the_shortest_way() {
        let walk = every_state(
            1_u32,
            20,
            |n| *n,
            |n| vec![(n * 2) % 20, (n + 1) % 20],
            |_| false,
        );
        assert_eq!(walk.states().len(), 20);
        assert_eq!(walk.way_to(|n| *n == 12), Some(vec![&1, &2, &3, &6, &12]));
        assert_eq!(walk.way_to(|n| *n == 21), None);
        let short = every_state(1_u32, 20, |n| *n, |n| vec![n * 2, n + 1], |n| *n == 3);
        assert_eq!(short.states(), [1, 2, 4, 3]);
    }

    #[test]
    #[should_panic(expected = "more than 5 states")]
    fn one_that_has_no_end_is_told() {
        every_state(0_u32, 5, |n| *n, |n| vec![n + 1], |_| false);
    }
}
