use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ImageCadence {
    pub(crate) applies: usize,
    pub(crate) interval: Duration,
    pub(crate) rest_per_cost: u32,
}

impl ImageCadence {
    pub(crate) fn due(&self, applies: usize, since: Duration, last_cost: Duration) -> bool {
        (applies >= self.applies || since >= self.interval)
            && since >= last_cost.saturating_mul(self.rest_per_cost)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CADENCE: ImageCadence = ImageCadence {
        applies: 64,
        interval: Duration::from_secs(5),
        rest_per_cost: 19,
    };
    const FREE: Duration = Duration::ZERO;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn an_image_that_costs_nothing_is_written_by_count_or_by_time() {
        assert!(!CADENCE.due(63, ms(4999), FREE));
        assert!(CADENCE.due(64, FREE, FREE));
        assert!(CADENCE.due(1, ms(5000), FREE));
    }

    #[test]
    fn a_dear_image_waits_nineteen_times_its_cost_however_many_writes_pass() {
        assert!(!CADENCE.due(1_000_000, ms(18_999), ms(1000)));
        assert!(CADENCE.due(1_000_000, ms(19_000), ms(1000)));
    }

    #[test]
    fn no_rest_is_the_old_cadence() {
        let cadence = ImageCadence {
            rest_per_cost: 0,
            ..CADENCE
        };
        assert!(cadence.due(64, FREE, ms(1000)));
        assert!(!cadence.due(63, FREE, ms(1000)));
    }
}
