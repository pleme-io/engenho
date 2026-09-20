//! Bridge from operator-facing [`engenho_config::SchedulerConfig`] to a
//! running scheduler.
//!
//! [`Scheduler::from_config`] is the ONLY reader of `SchedulerConfig`, and
//! the only way to build a scheduler from one. It destructures the struct
//! with no `..`, so a field added to the config does not compile (E0027)
//! until this file says what it means. A field can still be discarded as
//! `field: _`, and only review catches that.
//!
//! What it returns is a [`ConfiguredScheduler`]: the scheduler and the
//! fallback cadence config named, carried together. A caller takes them
//! apart with [`ConfiguredScheduler::into_parts`] and hosts them itself, or
//! hands both to a [`WatchDriver`] in one step with
//! [`ConfiguredScheduler::into_watch_driver`]. There is no third path that
//! reads `strategy` alone and leaves `namespace` and
//! `tick_interval_seconds` on the floor.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use engenho_config::{SchedulerConfig, SchedulerStrategyKind};
use engenho_controllers::{WatchDriver, WatchDriverConfig};
use engenho_store::StoreMesh;

use crate::error::SchedulerError;
use crate::scheduler::Scheduler;
use crate::scope::NamespaceScope;
use crate::strategy::{RoundRobinStrategy, SchedulingStrategy};

/// A [`Scheduler`] built from [`SchedulerConfig`], together with the
/// fallback cadence that config names.
///
/// The cadence belongs to the driver that hosts the scheduler, not to the
/// reconcile itself, so it is carried beside the scheduler rather than in
/// it. The two travel together so that a host cannot pick up the scheduler
/// and drive it on some other loop's tick: to get the `Scheduler` out at
/// all you call [`Self::into_parts`], which hands you the cadence in the
/// same expression.
pub struct ConfiguredScheduler {
    scheduler: Scheduler,
    /// Non-zero by construction: built only from a [`NonZeroU32`].
    fallback_interval: Duration,
}

impl ConfiguredScheduler {
    /// The configured scheduler.
    #[must_use]
    pub fn scheduler(&self) -> &Scheduler {
        &self.scheduler
    }

    /// How long the scheduler's driver waits with no Pod or Node event
    /// before ticking anyway (`scheduler.tick_interval_seconds`).
    #[must_use]
    pub fn fallback_interval(&self) -> Duration {
        self.fallback_interval
    }

    /// Take the pair apart: the configured scheduler, and the fallback
    /// cadence whatever hosts it must run on.
    ///
    /// For a host that owns its own driver wiring and so cannot use
    /// [`Self::into_watch_driver`]. It is one call returning both, rather
    /// than a getter per field, so a host that reaches for the scheduler
    /// is handed its cadence whether it asked or not — taking the
    /// scheduler and driving it on the controllers' tick is not a shape
    /// this type will spell.
    #[must_use]
    pub fn into_parts(self) -> (Scheduler, Duration) {
        let Self {
            scheduler,
            fallback_interval,
        } = self;
        (scheduler, fallback_interval)
    }

    /// Host the scheduler in a [`WatchDriver`] over its own store.
    ///
    /// `base` carries the runtime-wide driver policy (wake filter,
    /// debounce, stuck-tick window). Its `fallback_interval` is replaced by
    /// the configured one; everything else is kept.
    #[must_use]
    pub fn into_watch_driver(self, base: WatchDriverConfig) -> WatchDriver<Scheduler> {
        let (scheduler, fallback_interval) = self.into_parts();
        let store = Arc::clone(scheduler.store());
        WatchDriver::new(
            scheduler,
            store,
            WatchDriverConfig {
                fallback_interval,
                ..base
            },
        )
    }
}

impl Scheduler {
    /// Build a scheduler over `store` from the operator's config.
    ///
    /// Every field of [`SchedulerConfig`] is read here:
    ///
    /// - `strategy` constructs the strategy. An unimplemented one is an
    ///   error, never a round-robin fallback.
    /// - `namespace` scopes which pods are placed. Empty is every
    ///   namespace ([`NamespaceScope::from_name`]).
    /// - `tick_interval_seconds` is the driver's fallback tick
    ///   ([`ConfiguredScheduler::fallback_interval`]).
    ///
    /// # Errors
    ///
    /// - [`SchedulerError::UnsupportedStrategy`] for `BinPack` or
    ///   `Affinity`.
    /// - [`SchedulerError::ZeroTickInterval`] when
    ///   `tick_interval_seconds` is 0.
    pub fn from_config(
        store: Arc<StoreMesh>,
        cfg: &SchedulerConfig,
    ) -> Result<ConfiguredScheduler, SchedulerError> {
        // ★ No `..`. A new SchedulerConfig field is E0027 here until it is
        // given a meaning below.
        let SchedulerConfig {
            strategy,
            namespace,
            tick_interval_seconds,
        } = cfg;
        let strategy = strategy_for(*strategy)?;
        let scope = NamespaceScope::from_name(namespace);
        let tick =
            NonZeroU32::new(*tick_interval_seconds).ok_or(SchedulerError::ZeroTickInterval)?;
        Ok(ConfiguredScheduler {
            scheduler: Scheduler::assemble(store, strategy, scope),
            fallback_interval: Duration::from_secs(u64::from(tick.get())),
        })
    }
}

/// The strategy trait object the operator's config asks for.
///
/// Private, and the only caller is [`Scheduler::from_config`]. It was
/// public as `make_scheduling_strategy` while the daemon still built the
/// scheduler a piece at a time; that caller is gone, and with it the one
/// way to read `strategy` while leaving `namespace` and
/// `tick_interval_seconds` unread.
///
/// Future strategies (`BinPack`, `Affinity`) plug in here as new match
/// arms. Until a strategy is actually implemented, requesting it returns
/// a typed [`SchedulerError::UnsupportedStrategy`] — NOT a silent
/// downgrade to round-robin. The operator asked for `BinPack`; giving them
/// round-robin + a warning log is a warn-then-wrong-answer that the
/// CONTINUOUS-CONVERGENCE + TYPED-SPEC rules forbid. A misconfigured
/// strategy fails fast at config-validate / boot time with a named error
/// instead of running the wrong scheduler.
fn strategy_for(
    kind: SchedulerStrategyKind,
) -> Result<Box<dyn SchedulingStrategy>, SchedulerError> {
    match kind {
        SchedulerStrategyKind::RoundRobin => Ok(Box::new(RoundRobinStrategy::new())),
        requested @ (SchedulerStrategyKind::BinPack | SchedulerStrategyKind::Affinity) => {
            Err(SchedulerError::UnsupportedStrategy { requested })
        }
    }
}
