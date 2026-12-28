//! A clock that no one sets, and that goes on while the machine sleeps.
//!
//! `Instant` stands still while a laptop sleeps, on Linux and on macOS. A
//! leader that slept would find its lease as fresh as it left it.

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

#[derive(Debug, Clone, Copy)]
struct Bend {
    from: Duration,
    shown: Duration,
    percent: u32,
}

/// One member's clock. A test may bend it.
#[derive(Debug)]
pub(crate) struct Clock(Mutex<Bend>);

impl Clock {
    pub(crate) fn new() -> Self {
        Self(Mutex::new(Bend {
            from: Duration::ZERO,
            shown: Duration::ZERO,
            percent: 100,
        }))
    }

    /// Time since some moment in the past, the same one at every call.
    pub(crate) fn now(&self) -> Duration {
        let bend = *self.0.lock().unwrap_or_else(PoisonError::into_inner);
        bend.shown + awake_and_asleep().saturating_sub(bend.from) * bend.percent / 100
    }

    /// From now on it is `ahead` of where it was, and runs at `percent` of its
    /// speed.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn bend(&self, ahead: Duration, percent: u32) {
        let shown = self.now() + ahead;
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Bend {
            from: awake_and_asleep(),
            shown,
            percent,
        };
    }
}

#[cfg(unix)]
fn awake_and_asleep() -> Duration {
    #[cfg(target_os = "linux")]
    const WHICH: libc::clockid_t = libc::CLOCK_BOOTTIME;
    #[cfg(target_vendor = "apple")]
    const WHICH: libc::clockid_t = libc::CLOCK_MONOTONIC_RAW;
    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    const WHICH: libc::clockid_t = libc::CLOCK_MONOTONIC;
    let mut at = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `at` is a valid timespec that outlives the call.
    let failed = unsafe { libc::clock_gettime(WHICH, &raw mut at) };
    assert_eq!(failed, 0, "this machine has no clock that nobody sets");
    let (secs, nanos) = (u64::try_from(at.tv_sec), u32::try_from(at.tv_nsec));
    Duration::new(secs.unwrap_or_default(), nanos.unwrap_or_default())
}

#[cfg(not(unix))]
fn awake_and_asleep() -> Duration {
    use std::sync::OnceLock;
    use std::time::Instant;
    static FIRST: OnceLock<Instant> = OnceLock::new();
    FIRST.get_or_init(Instant::now).elapsed()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_clock_goes_on_and_never_back_however_it_is_bent() {
        let clock = Clock::new();
        let mut last = clock.now();
        assert!(last > Duration::ZERO);
        for (ahead, percent) in [(0, 100), (5, 50), (0, 300), (3600, 92)] {
            clock.bend(Duration::from_secs(ahead), percent);
            let now = clock.now();
            assert!(now >= last + Duration::from_secs(ahead));
            assert!(now < last + Duration::from_secs(ahead + 1));
            last = now;
        }
        std::thread::sleep(Duration::from_millis(20));
        assert!(clock.now() >= last + Duration::from_millis(18));
    }
}
