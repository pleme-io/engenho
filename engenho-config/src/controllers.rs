//! engenho-controllers tunables + per-controller toggles.

use serde::{Deserialize, Serialize};
use shikumi::TieredConfig;

use crate::error::ConfigError;

/// The cap of the `WatchDriver`'s re-subscribe backoff, in seconds: how
/// long a loop whose watch stream was lost may wait before it re-subscribes
/// and ticks again.
///
/// ── ★ WHY THE NUMBER IS WRITTEN HERE TOO ─────────────────────────────────
/// It is `engenho_controllers::RESUBSCRIBE.cap()`, and that is where it is
/// *decided*. This crate cannot read it: engenho-controllers depends on
/// engenho-config, so the edge cannot run the other way. So the value is
/// written a second time, and the two derivations are pinned equal by a
/// test in engenho-runtime — the one crate that sees both
/// (`health::tests::the_resubscribe_cap_this_crate_cross_checks_is_the_one_the_driver_waits`).
/// A drift is a red test, not a silently looser bound: the tier is
/// CI-caught, not unrepresentable.
pub const RESUBSCRIBE_CAP_SECONDS: u32 = 30;

/// Controllers config — per-controller enable toggles + runtime
/// tunables.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllersConfig {
    /// Per-controller enable toggles.
    pub enable: ControllerEnable,
    /// Namespace scope (empty = all).
    pub namespace: String,
    /// `WatchDriver` fallback tick interval (seconds).
    pub fallback_interval_seconds: u32,
    /// `WatchDriver` event-coalescing window (milliseconds).
    pub debounce_milliseconds: u32,
    /// How long one tick may be in flight before the driver logs it BLOCKED
    /// and liveness reads that loop's driver as stalled (seconds). The tick
    /// is never cancelled; this is upstream's `syncLoopHealthCheck` posture.
    ///
    /// It is also T1.3c's pod-sync threshold: the node lease is renewed only
    /// while the kubelet's row is alive, so a kubelet tick in flight longer
    /// than this stops the renewals and the node reads `NotReady` one grace
    /// period later. Upstream's PLEG health check allows three minutes; 120
    /// plus the grace period is about 160 s. An image pull longer than this
    /// is read as a hung tick.
    ///
    /// `#[serde(default)]` is REQUIRED (the struct is `deny_unknown_fields`)
    /// so operator YAML written before this key existed still deserializes;
    /// 0 means "inherit the tier below", exactly as the two windows above do.
    #[serde(default)]
    pub stuck_tick_after_seconds: u32,
}

/// Per-controller enable flags.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "one named bool PER CONTROLLER is the point: this is a toggle               surface an operator reads and sets by name, and packing it into               bitflags would trade a self-describing config schema for a lint"
)]
pub struct ControllerEnable {
    /// `ReplicaSet` → Pod controller.
    pub replicaset: bool,
    /// Deployment → `ReplicaSet` controller.
    pub deployment: bool,
    /// `StatefulSet` → ordered Pod controller.
    #[serde(default = "default_true")]
    pub statefulset: bool,
    /// `DaemonSet` → one node-pinned Pod per schedulable node.
    /// `#[serde(default)]` is REQUIRED (the struct is
    /// `deny_unknown_fields`) so pre-existing operator YAML written
    /// before this flag still deserializes (defaults on).
    #[serde(default = "default_true")]
    pub daemonset: bool,
    /// Job → Pod-to-completion controller.
    #[serde(default = "default_true")]
    pub job: bool,
    /// `CronJob` → Job factory controller. Parses `spec.schedule` (5-field
    /// cron) and creates a `batch/v1` Job from the jobTemplate on schedule;
    /// the `JobController` then runs that Job's Pods. `#[serde(default)]` is
    /// REQUIRED (the struct is `deny_unknown_fields`) so pre-existing
    /// operator YAML written before this flag still deserializes (on).
    #[serde(default = "default_true")]
    pub cronjob: bool,
    /// Service → Endpoints controller.
    pub endpoints: bool,
    /// Service VIP routing controller (`ServiceRoutingController`):
    /// resolves Service + Endpoints → typed `ServiceRoute`s and drives the
    /// platform-selected datapath backend (iptables/ipvs on Linux,
    /// compute-only off-Linux per `networking.datapath_mode`).
    /// `#[serde(default)]` is REQUIRED (the struct is
    /// `deny_unknown_fields`) so pre-existing operator YAML written before
    /// this flag still deserializes (defaults on).
    #[serde(default = "default_true")]
    pub service_routing: bool,
    /// Owner-reference garbage collector.
    pub gc: bool,
    /// CRD → dynamic CR-handler registration controller. Watches
    /// `CustomResourceDefinition` objects + registers a `StoreBackedHandler`
    /// per served version into the live apiserver router table.
    #[serde(default = "default_true")]
    pub crd: bool,
    /// Namespace → cascade-deletion controller. Watches Namespaces; for
    /// each Terminating namespace holding the `kubernetes` finalizer it
    /// lists+deletes every namespaced object in that namespace then clears
    /// the finalizer (Background propagation). `#[serde(default)]` is
    /// REQUIRED (the struct is `deny_unknown_fields`) so pre-existing
    /// operator YAML written before this flag still deserializes.
    #[serde(default = "default_true")]
    pub namespace: bool,
    /// PV/PVC binder + local-path dynamic provisioner
    /// (`PvBinderController`). Binds Pending `PersistentVolumeClaims` to
    /// matching Available `PersistentVolumes` (capacity/accessModes/SC/
    /// volumeName) and dynamically provisions a node-local hostPath PV via
    /// the local-path provisioner / default `StorageClass` when no PV matches.
    /// `#[serde(default)]` is REQUIRED (the struct is `deny_unknown_fields`)
    /// so pre-existing operator YAML written before this flag still
    /// deserializes (defaults on).
    #[serde(default = "default_true")]
    pub pv_binder: bool,
    /// `PodDisruptionBudget` controller: computes `status.{currentHealthy,
    /// desiredHealthy,expectedPods,disruptionsAllowed,observedGeneration}`
    /// from the pods its selector matches vs minAvailable/maxUnavailable.
    /// `#[serde(default)]` REQUIRED (`deny_unknown_fields`) so pre-existing
    /// operator YAML still deserializes (defaults on).
    #[serde(default = "default_true")]
    pub pdb: bool,
}

/// serde default for the `statefulset` / `job` toggles — `true` so an
/// operator YAML written before these flags existed still enables them
/// (mirrors `prescribed_default`).
fn default_true() -> bool {
    true
}

impl TieredConfig for ControllersConfig {
    fn bare() -> Self {
        Self {
            enable: ControllerEnable {
                replicaset: false,
                deployment: false,
                statefulset: false,
                daemonset: false,
                job: false,
                cronjob: false,
                endpoints: false,
                service_routing: false,
                gc: false,
                crd: false,
                namespace: false,
                pv_binder: false,
                pdb: false,
            },
            namespace: String::new(),
            fallback_interval_seconds: 0,
            debounce_milliseconds: 0,
            stuck_tick_after_seconds: 0,
        }
    }

    fn prescribed_default() -> Self {
        Self {
            enable: ControllerEnable {
                replicaset: true,
                deployment: true,
                statefulset: true,
                daemonset: true,
                job: true,
                cronjob: true,
                endpoints: true,
                service_routing: true,
                gc: true,
                crd: true,
                namespace: true,
                pv_binder: true,
                pdb: true,
            },
            namespace: String::new(),
            fallback_interval_seconds: 30,
            debounce_milliseconds: 50,
            stuck_tick_after_seconds: 120,
        }
    }

    fn extend(self, base: &Self) -> Self {
        Self {
            enable: self.enable,
            namespace: if self.namespace.is_empty() {
                base.namespace.clone()
            } else {
                self.namespace
            },
            fallback_interval_seconds: if self.fallback_interval_seconds == 0 {
                base.fallback_interval_seconds
            } else {
                self.fallback_interval_seconds
            },
            debounce_milliseconds: if self.debounce_milliseconds == 0 {
                base.debounce_milliseconds
            } else {
                self.debounce_milliseconds
            },
            stuck_tick_after_seconds: if self.stuck_tick_after_seconds == 0 {
                base.stuck_tick_after_seconds
            } else {
                self.stuck_tick_after_seconds
            },
        }
    }
}

impl ControllersConfig {
    /// How long an idle tick loop on these windows may go without beginning
    /// a tick, in seconds: twice the fallback (upstream's syncLoop check
    /// allows twice its resync interval), plus a lost stream's re-subscribe
    /// wait, plus the debounce rounded UP to the next whole second.
    ///
    /// Saturating throughout, so an operator's absurd fallback is refused by
    /// [`Self::validate`] rather than wrapping into a bound that accepts it.
    /// This is the same derivation `engenho_runtime::health::Windows::
    /// idle_after` performs on the `Duration`s these fields become.
    const fn idle_after_seconds(&self) -> u32 {
        self.fallback_interval_seconds
            .saturating_mul(2)
            .saturating_add(RESUBSCRIBE_CAP_SECONDS)
            .saturating_add(self.debounce_milliseconds.div_ceil(1000))
    }

    /// Validate the controllers config.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidField`] when the fallback interval is
    /// zero, when the stuck-tick threshold is zero, or when the stuck-tick
    /// threshold does not exceed the idle window the other two windows imply
    /// ([`Self::idle_after_seconds`]).
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.fallback_interval_seconds == 0 {
            return Err(ConfigError::InvalidField {
                field: "controllers.fallback_interval_seconds".into(),
                reason: "fallback interval must be > 0".into(),
            });
        }
        if self.stuck_tick_after_seconds == 0 {
            return Err(ConfigError::InvalidField {
                field: "controllers.stuck_tick_after_seconds".into(),
                reason: "stuck-tick threshold must be > 0".into(),
            });
        }
        // ── ★ A BUSY LOOP IS NEVER JUDGED HARDER THAN A SLEEPING ONE ─────
        // Liveness judges a loop mid-tick against the stuck window and a
        // loop between ticks against the idle window. If the stuck window
        // were the shorter of the two, a loop that is doing work would be
        // called stalled while an identical loop doing nothing at all read
        // Alive — progress punished, idleness excused. Refuse the pair
        // rather than let a node report that.
        if self.stuck_tick_after_seconds <= self.idle_after_seconds() {
            return Err(ConfigError::InvalidField {
                field: "controllers.stuck_tick_after_seconds".into(),
                reason: "stuck-tick threshold must exceed the idle window its siblings imply \
                         (2 * fallback_interval_seconds + the 30 s re-subscribe cap + \
                         debounce_milliseconds rounded up to a second); otherwise a loop mid-tick \
                         is read as stalled sooner than one that has not ticked at all"
                    .into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prescribed_default_enables_all_controllers_and_validates() {
        let cfg = ControllersConfig::prescribed_default();
        assert!(cfg.enable.replicaset);
        assert!(cfg.enable.deployment);
        assert!(cfg.enable.statefulset);
        assert!(cfg.enable.job);
        assert!(cfg.enable.cronjob);
        assert!(cfg.enable.endpoints);
        assert!(cfg.enable.service_routing);
        assert!(cfg.enable.gc);
        assert!(cfg.enable.crd);
        assert!(cfg.enable.namespace);
        assert!(cfg.enable.pv_binder);
        cfg.validate().unwrap();
        // The prescribed pair is coherent: the stuck window is longer than
        // the idle one, so a loop mid-tick is given more rope than an idle
        // one, not less.
        assert!(cfg.stuck_tick_after_seconds > cfg.idle_after_seconds());
    }

    #[test]
    fn a_stuck_window_inside_the_idle_window_is_refused_naming_the_field() {
        // 30 s with a 30 s fallback: the idle window is 2*30 + 30 + 1 = 91 s,
        // so this config would call a loop stalled 61 s before it would call
        // an idle one stalled. Refused at the parse boundary.
        let cfg = ControllersConfig {
            stuck_tick_after_seconds: 30,
            ..ControllersConfig::prescribed_default()
        };
        let err = cfg
            .validate()
            .expect_err("a stuck window inside the idle window is refused");
        match err {
            ConfigError::InvalidField { field, .. } => {
                assert_eq!(field, "controllers.stuck_tick_after_seconds");
            }
            other => panic!("wrong error: {other}"),
        }
    }

    #[test]
    fn a_stuck_window_just_past_the_idle_window_is_accepted() {
        // The boundary is exclusive on the idle window: 91 is refused, 92 is
        // taken. Pins WHICH side of the comparison is strict, so a `<`
        // written for a `<=` is a red test rather than a silently looser
        // bound.
        let base = ControllersConfig::prescribed_default();
        let idle = base.idle_after_seconds();
        assert_eq!(
            idle, 91,
            "2 * 30 + 30 + ceil(50ms) with the prescribed pair"
        );
        let refused = ControllersConfig {
            stuck_tick_after_seconds: idle,
            ..base.clone()
        };
        assert!(refused.validate().is_err(), "equal to the idle window");
        let accepted = ControllersConfig {
            stuck_tick_after_seconds: idle + 1,
            ..base
        };
        accepted.validate().unwrap();
    }

    #[test]
    fn a_zero_stuck_window_is_refused_naming_its_own_field() {
        let cfg = ControllersConfig {
            stuck_tick_after_seconds: 0,
            ..ControllersConfig::prescribed_default()
        };
        match cfg.validate().expect_err("zero is refused") {
            ConfigError::InvalidField { field, .. } => {
                assert_eq!(field, "controllers.stuck_tick_after_seconds");
            }
            other => panic!("wrong error: {other}"),
        }
    }

    #[test]
    fn an_absurd_fallback_cannot_wrap_the_idle_window_into_accepting_a_short_one() {
        // u32::MAX seconds of fallback doubles past u32; saturating, so the
        // implied idle window stays at the ceiling and every stuck window is
        // refused. Wrapping arithmetic here would have produced a tiny
        // window that accepted 120.
        let cfg = ControllersConfig {
            fallback_interval_seconds: u32::MAX,
            stuck_tick_after_seconds: 120,
            ..ControllersConfig::prescribed_default()
        };
        assert_eq!(cfg.idle_after_seconds(), u32::MAX);
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn pre_existing_yaml_without_namespace_flag_still_deserializes() {
        // The serde default-true contract: an operator YAML written before
        // `enable.namespace` existed (deny_unknown_fields struct) still
        // deserializes, defaulting the flag on.
        let yaml = r#"
enable:
  replicaset: true
  deployment: true
  statefulset: true
  job: true
  endpoints: true
  gc: true
  crd: true
namespace: ""
fallback_interval_seconds: 30
debounce_milliseconds: 50
"#;
        let cfg: ControllersConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(cfg.enable.namespace, "missing flag defaults to true");
        // The same default-true contract covers the later service_routing
        // flag — pre-existing YAML lacking it still enables it.
        assert!(
            cfg.enable.service_routing,
            "missing service_routing flag defaults to true"
        );
        // Same default-true contract covers the later cronjob flag — the
        // YAML above omits it, so it must default on.
        assert!(cfg.enable.cronjob, "missing cronjob flag defaults to true");
        // And the later pv_binder flag — omitted above, must default on.
        assert!(
            cfg.enable.pv_binder,
            "missing pv_binder flag defaults to true"
        );
        // The later stuck_tick_after_seconds key: omitted above, so it
        // deserializes as 0 — the inherit marker the two sibling windows
        // already use — and the fold resolves it to the prescribed 120,
        // NOT to a zero window that would read every in-flight tick as
        // stalled.
        assert_eq!(cfg.stuck_tick_after_seconds, 0, "omitted means inherit");
        let resolved = cfg.extend(&ControllersConfig::prescribed_default());
        assert_eq!(resolved.stuck_tick_after_seconds, 120);
        resolved
            .validate()
            .expect("the resolved pair is the prescribed one and validates");
    }

    #[test]
    fn bare_disables_everything_and_fails_validation() {
        let cfg = ControllersConfig::bare();
        assert!(!cfg.enable.replicaset);
        assert!(cfg.validate().is_err());
    }
}
