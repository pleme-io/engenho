//! `GET /metrics` — the Prometheus exposition endpoint.
//!
//! ★ WHY ITS ABSENCE WAS LOAD-BEARING. Without it nothing can be
//! monitored: no dashboard, no alerting rule, no HorizontalPodAutoscaler
//! (which reads through metrics-server), no capacity signal at all. It is
//! the single endpoint that the largest number of off-the-shelf tools
//! assume, and a distribution missing it cannot be dropped into an
//! existing monitoring estate however good its API is.
//!
//! The gap was visible from inside the codebase before this: RBAC already
//! classified `/metrics` as a non-resource URL (`coords.rs`), i.e. authz
//! knew how to authorize a path nothing served.
//!
//! ★ THE FORMAT IS A CONTRACT, NOT A CONVENIENCE. Prometheus text
//! exposition is line-oriented and strict: `# HELP` then `# TYPE` then
//! samples, one metric family at a time, families never interleaved, and a
//! trailing newline. A scraper rejects the whole payload on a malformed
//! line rather than skipping it, so "mostly right" is indistinguishable
//! from "down". That is why this module renders through a typed
//! [`MetricFamily`] rather than assembling strings at call sites, and why
//! the tests assert ORDER and not merely presence.
//!
//! ★ THE FAMILIES. This is every family the endpoint can render, and
//! `tests/t5_10_metrics_doc_truth.rs` holds this header to the scrape in
//! both directions. A family named in backticks anywhere in this header
//! that the scrape lacks fails it; a label set given in braces that the
//! scrape's samples do not carry, in that order, fails it; and a family
//! the scrape renders that this header does not name fails it. So: a
//! family is named in backticks, a Rust item is linked as [`Item`] (which
//! the check skips), and a name this module does not emit is not written
//! here at all.
//!
//! | family | rendered from |
//! |---|---|
//! | `apiserver_registered_resources` | the router's handler set |
//! | `etcd_object_counts{resource}` | the [`MetricsSource`] |
//! | `engenho_store_revision` | the [`MetricsSource`] |
//! | `engenho_panics_total` | the [`MetricsSource`], once a panic hook counts |
//! | `controller_runtime_reconcile_total{controller,result}` | the [`MetricsSource`] |
//! | `engenho_controller_last_tick_timestamp_seconds{controller}` | the [`MetricsSource`] |
//! | `engenho_controller_proposing_continuously{controller}` | the [`MetricsSource`] |
//! | `engenho_controller_propose_busy_seconds{controller}` | the [`MetricsSource`] |
//! | `engenho_would_reject_total{gate,reason}` | the rollout-gate ledger |
//! | `engenho_watch_ends_total{end}` | the router's [`crate::counters::ApiCounters`] |
//! | `engenho_content_negotiation_total{direction,served}` | the same counters |
//!
//! ★ THE ROUTER'S OWN COUNTERS RENDER EVERY ROW, ZEROS INCLUDED, and that
//! is not the same claim the source-derived families refuse to make. A row
//! there would be a number nobody took; a row here is one this process
//! counted and found to be none. Rendering the whole closed series set from
//! the first scrape is also what lets an alert on the rate of a bad watch
//! end exist before the first bad watch end does. See
//! [`crate::counters`] for the label vocabulary, which is closed: every
//! value comes from an enum, never from a request.
//!
//! ★ ONE REQUEST CAN COUNT TWICE IN THE NEGOTIATION FAMILY, on purpose.
//! The family counts DECISIONS, not requests. A client that prefers
//! protobuf is counted once as `direction="response",served="protobuf"`
//! when `Accept` is read, and again as `served="json_fallback"` if the
//! object turns out to have no exact protobuf form. Summing the response
//! direction therefore over-counts requests, and the fallback rate is read
//! against the protobuf count rather than against the total.
//!
//! ★ NAMES ARE UPSTREAM'S WHERE UPSTREAM HAS ONE. `etcd_object_counts` is
//! the name kube-apiserver published this gauge under, and
//! `controller_runtime_reconcile_total` with its label set is
//! controller-runtime's. Existing dashboards and alerting rules select on
//! those names, and a plausible rename produces metrics that scrape cleanly
//! and match no query anyone has — the same failure mode as an invented
//! Event reason. The `engenho_` families have no upstream equivalent.
//!
//! ★ THE RUNTIME'S FAMILIES COME FROM A SOURCE, NOT A LITERAL. The store
//! revision used to be the literal `0` and the object counts a literal
//! empty slice: a scrape that parsed cleanly and said nothing true. Every
//! family the table marks as rendered from the [`MetricsSource`] comes from
//! one [`MetricsSnapshot`] read per scrape through the source the runtime
//! installs. With no source installed they are ABSENT, which a dashboard
//! shows as "no data" rather than charting a zero as fact.
//!
//! ★ A SCRAPE AFTER THE STORE IS GONE HAS NO REVISION TO REPORT, and says
//! so by omitting the family. [`MetricsSnapshot::store_revision`] is an
//! `Option`, so a source with nothing left to read cannot hand the
//! renderer a number: the last revision anyone read is a fact about the
//! past, and republishing it every 15s as the present is how a shut-down
//! store charts as a quiet one. Absent is the state a dashboard already
//! renders as "no data".
//!
//! ★ THE PROPOSE-RATE FAMILIES CARRY A JUDGEMENT AND, ONLY WHERE THERE IS
//! ONE, ITS EVIDENCE. `engenho_controller_proposing_continuously` renders
//! every controller the runtime's detector judged, zeros included, because
//! a `0` here is a verdict the detector reached and not a number nobody
//! took — which is what makes an alert on the gc-churn class
//! (`rate(...) == 1` for N minutes) expressible before the first churn.
//! `engenho_controller_propose_busy_seconds` renders only the controllers
//! judged [`ProposeVerdict::Continuous`], which is the only verdict that
//! carries the count behind it: the busy-second total of a quiet
//! controller is absent rather than `0`, since the detector never reports
//! one. [`ProposeVerdict`] is an enum, not a flag beside a number, so a
//! "continuous" sample whose busy seconds are missing has no
//! representation to render from.

use std::fmt::Write as _;

/// A Prometheus metric type. Only the two engenho actually emits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricType {
    /// Monotonically increasing.
    Counter,
    /// Can go up or down.
    Gauge,
}

impl MetricType {
    fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
        }
    }
}

/// One sample: label pairs plus a value.
#[derive(Debug, Clone)]
pub struct Sample {
    /// Ordered label pairs. Order is preserved as given so output is
    /// deterministic — a scrape that reorders labels between polls
    /// produces spurious series churn.
    pub labels: Vec<(String, String)>,
    pub value: f64,
}

/// One metric family — the unit Prometheus parses.
#[derive(Debug, Clone)]
pub struct MetricFamily {
    pub name: String,
    pub help: String,
    pub kind: MetricType,
    pub samples: Vec<Sample>,
}

/// Render families to the Prometheus text exposition format.
///
/// Families are emitted in the order given; a family with no samples is
/// omitted entirely rather than emitting a bare header, which some
/// scrapers treat as a parse error.
#[must_use]
pub fn render(families: &[MetricFamily]) -> String {
    let mut out = String::new();
    for f in families.iter().filter(|f| !f.samples.is_empty()) {
        let _ = writeln!(out, "# HELP {} {}", f.name, f.help);
        let _ = writeln!(out, "# TYPE {} {}", f.name, f.kind.as_str());
        for s in &f.samples {
            if s.labels.is_empty() {
                let _ = writeln!(out, "{} {}", f.name, fmt_value(s.value));
            } else {
                let labels = s
                    .labels
                    .iter()
                    .map(|(k, v)| format!("{k}=\"{}\"", escape(v)))
                    .collect::<Vec<_>>()
                    .join(",");
                let _ = writeln!(out, "{}{{{}}} {}", f.name, labels, fmt_value(s.value));
            }
        }
    }
    out
}

/// Prometheus requires an integral value to render without a decimal
/// point's worth of noise, and rejects `NaN`-adjacent formatting quirks.
fn fmt_value(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        format!("{v}")
    }
}

/// Escape a label VALUE per the exposition format: backslash, double
/// quote and newline. An unescaped quote in a resource name would break
/// the whole scrape, not just that line.
fn escape(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

/// Build the families the router answers from its own state.
///
/// Object counts are not among them: they come from the
/// [`MetricsSource`] (see [`MetricsSnapshot::object_counts`]), because the
/// router has no cheap way to count and a literal in their place is a
/// scrape that parses cleanly and says nothing true.
#[must_use]
pub fn apiserver_families(registered_resources: usize) -> Vec<MetricFamily> {
    vec![MetricFamily {
        name: "apiserver_registered_resources".into(),
        help: "Number of API resources this server serves.".into(),
        kind: MetricType::Gauge,
        samples: vec![Sample {
            labels: vec![],
            #[allow(clippy::cast_precision_loss)]
            value: registered_resources as f64,
        }],
    }]
}

/// How many objects of one resource the store holds: one
/// `etcd_object_counts{resource}` sample.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectCount {
    /// The resource's plural name (`pods`, `configmaps`, a CRD's plural).
    /// Owned, not `&'static` like the controller label: CRD plurals are
    /// data, so this label's values grow with the resources served.
    pub resource: String,
    /// How many are stored.
    pub count: u64,
}

/// What the runtime's metric families are rendered from, read once per
/// scrape through a [`MetricsSource`].
#[derive(Debug, Clone, PartialEq)]
pub struct MetricsSnapshot {
    /// `etcd_object_counts{resource}`, keyed by resource, which is what
    /// capacity dashboards chart.
    ///
    /// ★ COUNTS ARE SUPPLIED, NOT GATHERED AT SCRAPE TIME, and that is
    /// deliberate: a scrape must not become a full keyspace walk.
    /// Prometheus polls every 15–30s and a handler that listed every kind
    /// per scrape would turn monitoring into load. The source reports what
    /// it can produce cheaply; an empty `Vec` omits the family rather than
    /// publishing zeros a dashboard would chart as "everything vanished".
    pub object_counts: Vec<ObjectCount>,
    /// The store's current global revision (`engenho_store_revision`).
    /// `None` once the store is gone: the family is then omitted rather
    /// than re-publishing the last revision anyone read as the present
    /// one, which would chart a shut-down store as an idle one.
    pub store_revision: Option<engenho_store::Revision>,
    /// Panics counted since the process started (`engenho_panics_total`).
    /// `None` until a panic hook counts them: absent, not zero, because
    /// zero would claim a count nobody took.
    pub panics_total: Option<u64>,
    /// `controller_runtime_reconcile_total{controller,result}`.
    pub reconciles: Vec<ReconcileCount>,
    /// `engenho_controller_last_tick_timestamp_seconds{controller}`.
    pub last_ticks: Vec<LastTick>,
    /// `engenho_controller_proposing_continuously{controller}` and, for
    /// the controllers it is reported for,
    /// `engenho_controller_propose_busy_seconds{controller}`.
    ///
    /// One entry per controller the runtime's propose-rate detector
    /// judged. Empty omits both families — the detector judged nobody,
    /// which is what an unwired source or an un-spawned catalog looks
    /// like, and is not the same claim as "every controller is quiet".
    pub propose_rates: Vec<ProposeRateSample>,
}

/// What the runtime's propose-rate detector said about one controller: it
/// is churning, or it is not, and the churn carries the count behind it.
///
/// ★ AN ENUM, NOT A FLAG BESIDE A NUMBER. The detector reports a verdict
/// and, when that verdict is [`Self::Continuous`], the busy-second count
/// that reached it; below the threshold it reports the verdict alone. A
/// `bool` plus a `u32` would let a caller say "continuous" while carrying
/// no evidence, or "below" while carrying 60 busy seconds, and the two
/// families rendered from it would then disagree with each other on the
/// same scrape. Here neither is representable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProposeVerdict {
    /// A write landed in fewer than the detector's threshold of seconds,
    /// including none at all. Not a claim the controller is settled: only
    /// that the detector has no evidence it is not. The detector does not
    /// report the count behind this verdict, so
    /// `engenho_controller_propose_busy_seconds` carries no sample for it.
    Below,
    /// A write landed in `busy_seconds` of the detector's window, enough
    /// for it to judge the controller as never reaching a fixpoint.
    Continuous {
        /// Seconds of the detector's window in which a write landed.
        busy_seconds: u32,
    },
}

impl ProposeVerdict {
    /// The `engenho_controller_proposing_continuously` gauge value: `1`
    /// for a churning controller, `0` for one the detector judged below
    /// its threshold.
    #[must_use]
    pub const fn gauge(self) -> f64 {
        match self {
            Self::Below => 0.0,
            Self::Continuous { .. } => 1.0,
        }
    }

    /// The busy-second count this verdict carries, or `None` where the
    /// detector reported none.
    #[must_use]
    pub const fn busy_seconds(self) -> Option<u32> {
        match self {
            Self::Below => None,
            Self::Continuous { busy_seconds } => Some(busy_seconds),
        }
    }
}

/// One controller's propose-rate verdict, as one pair of samples.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProposeRateSample {
    /// The controller's name: a `&'static str`, like every other
    /// controller label here, so a label value can only come from code.
    pub controller: &'static str,
    /// What the detector judged.
    pub verdict: ProposeVerdict,
}

/// How one reconcile ended, in controller-runtime's `result` vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReconcileResult {
    /// Done; nothing re-queued.
    Success,
    /// Returned an error.
    Error,
    /// Asked to be re-queued with rate limiting.
    Requeue,
    /// Asked to be re-queued after a fixed delay.
    RequeueAfter,
}

impl ReconcileResult {
    /// The `result` label, exactly as controller-runtime spells it.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
            Self::Requeue => "requeue",
            Self::RequeueAfter => "requeue_after",
        }
    }
}

/// One `(controller, result)` reconcile counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileCount {
    /// The controller's name: a `&'static str`, so a label value can only
    /// come from code, never from a request or an object.
    pub controller: &'static str,
    /// How the counted reconciles ended.
    pub result: ReconcileResult,
    /// How many.
    pub count: u64,
}

/// When one controller last finished a tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LastTick {
    /// The controller's name.
    pub controller: &'static str,
    /// When its last tick finished.
    pub at: engenho_substrate::Instant,
}

/// Where `/metrics` reads the runtime's families from. Implemented by the
/// runtime; [`FixedMetrics`] is the test double. Installed with
/// [`crate::router::RouterState::with_metrics_source`].
#[async_trait::async_trait]
pub trait MetricsSource: Send + Sync {
    /// The current values, read once per scrape.
    async fn snapshot(&self) -> MetricsSnapshot;
}

/// A [`MetricsSource`] that answers one fixed snapshot: the test double for
/// the runtime's source.
#[derive(Debug, Clone)]
pub struct FixedMetrics(pub MetricsSnapshot);

#[async_trait::async_trait]
impl MetricsSource for FixedMetrics {
    async fn snapshot(&self) -> MetricsSnapshot {
        self.0.clone()
    }
}

/// The name of the last-tick gauge. engenho-native: controller-runtime has
/// no equivalent, and `_timestamp_seconds` is Prometheus's suffix for a
/// Unix time.
pub const LAST_TICK_TIMESTAMP_SECONDS: &str = "engenho_controller_last_tick_timestamp_seconds";

/// The name of the propose-rate verdict gauge. engenho-native: neither
/// kube-apiserver nor controller-runtime has a churn detector to publish.
pub const PROPOSING_CONTINUOUSLY: &str = "engenho_controller_proposing_continuously";

/// The name of the busy-second gauge behind a `Continuous` verdict.
pub const PROPOSE_BUSY_SECONDS: &str = "engenho_controller_propose_busy_seconds";

/// The two propose-rate families, rendered from the detector's verdicts.
///
/// The verdict family carries every controller judged, zeros included; the
/// busy-second family carries only those whose verdict reports a count, so
/// a quiet controller's busy seconds are absent rather than a `0` the
/// detector never measured. Both are sorted by controller.
fn propose_families(rates: &[ProposeRateSample]) -> [MetricFamily; 2] {
    let mut rates = rates.to_vec();
    rates.sort_by_key(|p| p.controller);
    [
        MetricFamily {
            name: PROPOSING_CONTINUOUSLY.into(),
            help: "1 where the propose-rate detector judged a controller to be landing writes continuously, 0 where it judged it below that threshold.".into(),
            kind: MetricType::Gauge,
            samples: rates
                .iter()
                .map(|p| Sample {
                    labels: vec![("controller".into(), p.controller.into())],
                    value: p.verdict.gauge(),
                })
                .collect(),
        },
        MetricFamily {
            name: PROPOSE_BUSY_SECONDS.into(),
            help: "Seconds of the detector's window in which a write landed, for each controller it judged to be proposing continuously.".into(),
            kind: MetricType::Gauge,
            samples: rates
                .iter()
                .filter_map(|p| {
                    p.verdict.busy_seconds().map(|busy| Sample {
                        labels: vec![("controller".into(), p.controller.into())],
                        value: as_sample(u64::from(busy)),
                    })
                })
                .collect(),
        },
    ]
}

/// The runtime's families, rendered from one snapshot.
///
/// Object-count, reconcile, last-tick and propose-rate samples are sorted
/// by their labels, so the output does not depend on the order the source
/// happened to report in.
#[must_use]
pub fn source_families(snapshot: &MetricsSnapshot) -> Vec<MetricFamily> {
    let mut object_counts: Vec<&ObjectCount> = snapshot.object_counts.iter().collect();
    object_counts.sort_by(|a, b| a.resource.cmp(&b.resource));
    let mut reconciles = snapshot.reconciles.clone();
    reconciles.sort_by_key(|r| (r.controller, r.result));
    let mut last_ticks = snapshot.last_ticks.clone();
    last_ticks.sort_by_key(|t| t.controller);
    let mut families = vec![
        MetricFamily {
            name: "etcd_object_counts".into(),
            help: "Number of stored objects, by resource.".into(),
            kind: MetricType::Gauge,
            samples: object_counts
                .iter()
                .map(|c| Sample {
                    labels: vec![("resource".into(), c.resource.clone())],
                    value: as_sample(c.count),
                })
                .collect(),
        },
        MetricFamily {
            name: "engenho_store_revision".into(),
            help: "The store's current global revision.".into(),
            kind: MetricType::Gauge,
            samples: snapshot
                .store_revision
                .map(|r| Sample {
                    labels: vec![],
                    value: as_sample(r.get()),
                })
                .into_iter()
                .collect(),
        },
        MetricFamily {
            name: "engenho_panics_total".into(),
            help: "Panics counted since the process started.".into(),
            kind: MetricType::Counter,
            samples: snapshot
                .panics_total
                .map(|n| Sample {
                    labels: vec![],
                    value: as_sample(n),
                })
                .into_iter()
                .collect(),
        },
        MetricFamily {
            name: "controller_runtime_reconcile_total".into(),
            help: "Total number of reconciliations per controller, by result.".into(),
            kind: MetricType::Counter,
            samples: reconciles
                .iter()
                .map(|r| Sample {
                    labels: vec![
                        ("controller".into(), r.controller.into()),
                        ("result".into(), r.result.label().into()),
                    ],
                    value: as_sample(r.count),
                })
                .collect(),
        },
        MetricFamily {
            name: LAST_TICK_TIMESTAMP_SECONDS.into(),
            help: "Unix time each controller last finished a reconcile tick.".into(),
            kind: MetricType::Gauge,
            samples: last_ticks
                .iter()
                .map(|t| Sample {
                    labels: vec![("controller".into(), t.controller.into())],
                    value: as_sample(t.at.physical_ms) / 1000.0,
                })
                .collect(),
        },
    ];
    families.extend(propose_families(&snapshot.propose_rates));
    families
}

/// A count as a Prometheus sample, which is an `f64`.
#[allow(
    clippy::cast_precision_loss,
    reason = "Prometheus samples are f64; a count past 2^53 loses low bits, which every scraper accepts"
)]
fn as_sample(n: u64) -> f64 {
    n as f64
}

/// The one metric family every rollout gate reports through.
///
/// engenho-native: upstream has no shadow gates. Shares its vocabulary with
/// the Event reason [`engenho_substrate::WouldReject::EVENT_REASON`].
pub const WOULD_REJECT_TOTAL: &str = "engenho_would_reject_total";

/// `engenho_would_reject_total{gate,reason}`: what each gate in
/// [`engenho_substrate::Rollout::Shadow`] allowed that `Enforce` would have
/// refused.
///
/// Label order is fixed (`gate`, then `reason`) and the samples keep the
/// ledger's order, so the series set is stable from scrape to scrape.
#[must_use]
pub fn would_reject_family(counts: &[engenho_substrate::WouldRejectCount]) -> MetricFamily {
    MetricFamily {
        name: WOULD_REJECT_TOTAL.into(),
        help: "Refusals a gate in shadow rollout allowed that enforce would have made, by gate and reason.".into(),
        kind: MetricType::Counter,
        samples: counts
            .iter()
            .map(|c| Sample {
                labels: vec![
                    ("gate".into(), c.gate.into()),
                    ("reason".into(), c.reason.into()),
                ],
                #[allow(clippy::cast_precision_loss)]
                value: c.count as f64,
            })
            .collect(),
    }
}

/// The production log hook for a [`engenho_substrate::WouldRejectLedger`]:
/// one structured WARN per refusal a Shadow gate allowed.
pub fn log_would_reject(event: &engenho_substrate::WouldReject<'_>) {
    tracing::warn!(
        gate = event.gate,
        reason = event.reason,
        subject = %event.subject,
        event_reason = engenho_substrate::WouldReject::EVENT_REASON,
        "shadow gate allowed what enforce would refuse"
    );
}

/// The name of the watch-end counter. engenho-native: kube-apiserver counts
/// watch events and watchers, never how a watch STOPPED, because its cacher
/// has only one bad ending (`too old resource version`) to report.
pub const WATCH_ENDS_TOTAL: &str = "engenho_watch_ends_total";

/// The name of the content-negotiation counter. engenho-native for the same
/// reason: upstream's negotiation cannot fall back, so it has nothing to
/// count.
pub const CONTENT_NEGOTIATION_TOTAL: &str = "engenho_content_negotiation_total";

/// `engenho_watch_ends_total{end}`: how streaming watches stopped, by what
/// it cost the client.
///
/// Every [`crate::counters::WatchEndLabel`] renders, in `ALL` order, so the
/// series set is the same at every scrape and from the first one.
#[must_use]
pub fn watch_ends_family(counters: &crate::counters::ApiCounters) -> MetricFamily {
    MetricFamily {
        name: WATCH_ENDS_TOTAL.into(),
        help: "Streaming watches that stopped, by how they ended.".into(),
        kind: MetricType::Counter,
        samples: counters
            .watch_ends()
            .into_iter()
            .map(|(end, count)| Sample {
                labels: vec![("end".into(), end.label().into())],
                value: as_sample(count),
            })
            .collect(),
    }
}

/// `engenho_content_negotiation_total{direction,served}`: what each
/// content-type decision resolved to, on each side of the exchange.
///
/// Label order is fixed (`direction`, then `served`) and the samples are in
/// the two enums' `ALL` order. A response can be counted twice — see this
/// module's header — because the family counts decisions, not requests.
#[must_use]
pub fn content_negotiation_family(counters: &crate::counters::ApiCounters) -> MetricFamily {
    MetricFamily {
        name: CONTENT_NEGOTIATION_TOTAL.into(),
        help: "Content-type decisions, by direction and what they resolved to.".into(),
        kind: MetricType::Counter,
        samples: counters
            .negotiations()
            .into_iter()
            .map(|(direction, served, count)| Sample {
                labels: vec![
                    ("direction".into(), direction.label().into()),
                    ("served".into(), served.label().into()),
                ],
                value: as_sample(count),
            })
            .collect(),
    }
}

/// Everything `GET /metrics` serves, rendered from the router's state and,
/// when one is installed, its [`MetricsSource`].
pub async fn render_state(state: &crate::router::RouterState) -> String {
    let mut families = apiserver_families(state.handler_set().len());
    if let Some(source) = &state.metrics_source {
        families.extend(source_families(&source.snapshot().await));
    }
    families.push(would_reject_family(&state.would_reject.snapshot()));
    families.push(watch_ends_family(&state.counters));
    families.push(content_negotiation_family(&state.counters));
    render(&families)
}

/// `GET /metrics` — render the apiserver's families.
pub async fn metrics(
    axum::extract::State(state): axum::extract::State<crate::router::RouterState>,
) -> impl axum::response::IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        render_state(&state).await,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use engenho_substrate::{Gate, RejectReason, Rollout, WouldRejectLedger};
    use std::sync::Arc;

    #[derive(Debug)]
    struct Stale;

    impl RejectReason for Stale {
        fn label(&self) -> &'static str {
            "stale"
        }
    }

    fn fam(name: &str, samples: Vec<Sample>) -> MetricFamily {
        MetricFamily {
            name: name.into(),
            help: "h".into(),
            kind: MetricType::Gauge,
            samples,
        }
    }

    fn s(labels: &[(&str, &str)], value: f64) -> Sample {
        Sample {
            labels: labels
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            value,
        }
    }

    #[test]
    fn the_exposition_format_is_help_then_type_then_samples() {
        // A scraper rejects the WHOLE payload on a malformed line, so the
        // order is a contract, not a preference.
        let out = render(&[fam("m", vec![s(&[], 1.0)])]);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines[0], "# HELP m h");
        assert_eq!(lines[1], "# TYPE m gauge");
        assert_eq!(lines[2], "m 1");
        assert!(out.ends_with('\n'), "a trailing newline is required");
    }

    #[test]
    fn families_never_interleave() {
        let out = render(&[
            fam("a", vec![s(&[], 1.0), s(&[("x", "1")], 2.0)]),
            fam("b", vec![s(&[], 3.0)]),
        ]);
        let a_last = out.find("a{x=\"1\"} 2").expect("a's samples");
        let b_first = out.find("# HELP b").expect("b's header");
        assert!(
            a_last < b_first,
            "family a must be complete before b starts"
        );
    }

    #[test]
    fn an_empty_family_is_omitted_not_left_as_a_bare_header() {
        // Some scrapers treat a header with no samples as a parse error.
        assert_eq!(render(&[fam("empty", vec![])]), "");
    }

    #[test]
    fn label_values_are_escaped_so_one_name_cannot_break_the_scrape() {
        let out = render(&[fam("m", vec![s(&[("resource", "we\"ird\\one")], 1.0)])]);
        assert!(
            out.contains(r#"m{resource="we\"ird\\one"} 1"#),
            "got: {out}"
        );
    }

    #[test]
    fn integral_values_render_without_decimal_noise() {
        let out = render(&[fam("m", vec![s(&[], 42.0)])]);
        assert!(out.contains("m 42\n"), "got: {out}");
    }

    #[test]
    fn the_metric_names_are_the_ones_existing_dashboards_select_on() {
        // A plausible rename scrapes cleanly and matches no query anyone
        // has — the same failure mode as an invented Event reason.
        let mut families = apiserver_families(52);
        families.extend(source_families(&snapshot(41)));
        let out = render(&families);
        assert!(out.contains(r#"etcd_object_counts{resource="pods"} 3"#));
        assert!(out.contains(r#"etcd_object_counts{resource="configmaps"} 7"#));
        assert!(out.contains("engenho_store_revision 41"));
        assert!(out.contains("apiserver_registered_resources 52"));
        assert!(out.contains("# TYPE controller_runtime_reconcile_total counter\n"));
        assert!(out.contains("# TYPE engenho_panics_total counter\n"));
    }

    #[test]
    fn would_reject_is_one_counter_labelled_by_gate_then_reason() {
        let out = render(&[would_reject_family(&[
            engenho_substrate::WouldRejectCount {
                gate: "boot_tripwire",
                reason: "stale",
                count: 2,
            },
            engenho_substrate::WouldRejectCount {
                gate: "rbac",
                reason: "no_rule",
                count: 5,
            },
        ])]);
        assert!(
            out.contains("# TYPE engenho_would_reject_total counter\n"),
            "got: {out}"
        );
        assert!(
            out.contains("engenho_would_reject_total{gate=\"boot_tripwire\",reason=\"stale\"} 2\n"),
            "got: {out}"
        );
        assert!(
            out.contains("engenho_would_reject_total{gate=\"rbac\",reason=\"no_rule\"} 5\n"),
            "got: {out}"
        );
    }

    #[tokio::test]
    async fn a_shadow_gate_refusal_reaches_the_scrape_and_an_enforced_one_does_not() {
        let state = crate::router::RouterState::new(vec![], crate::router::test_ledger());
        let shadow = Gate::new("shadow_gate", Rollout::Shadow);
        let enforce = Gate::new("enforce_gate", Rollout::Enforce);
        let _ = shadow.judge(Err(Stale), &state.would_reject, &"ns/a");
        let _ = shadow.judge(Err(Stale), &state.would_reject, &"ns/b");
        let _ = enforce.judge(Err(Stale), &state.would_reject, &"ns/c");
        let out = render_state(&state).await;
        assert!(
            out.contains("engenho_would_reject_total{gate=\"shadow_gate\",reason=\"stale\"} 2\n"),
            "got: {out}"
        );
        assert!(!out.contains("enforce_gate"), "got: {out}");
    }

    #[tokio::test]
    async fn the_scrape_reads_the_ledger_the_runtime_shares() {
        // Gates outside the apiserver (store, scheduler) count into the
        // runtime's ledger; the scrape must read THAT one, not a private one.
        let shared = Arc::new(WouldRejectLedger::new(log_would_reject));
        let state = crate::router::RouterState::new(vec![], shared.clone());
        let elsewhere = Gate::new("scheduler_filter", Rollout::Shadow);
        let _ = elsewhere.judge(Err(Stale), &shared, &"ns/pod");
        assert!(render_state(&state).await.contains(
            "engenho_would_reject_total{gate=\"scheduler_filter\",reason=\"stale\"} 1\n"
        ));
    }

    fn snapshot(store_revision: u64) -> MetricsSnapshot {
        MetricsSnapshot {
            object_counts: vec![
                ObjectCount {
                    resource: "pods".into(),
                    count: 3,
                },
                ObjectCount {
                    resource: "configmaps".into(),
                    count: 7,
                },
            ],
            store_revision: Some(engenho_store::Revision(store_revision)),
            panics_total: Some(3),
            reconciles: vec![
                ReconcileCount {
                    controller: "replicaset",
                    result: ReconcileResult::Success,
                    count: 9,
                },
                ReconcileCount {
                    controller: "deployment",
                    result: ReconcileResult::RequeueAfter,
                    count: 2,
                },
                ReconcileCount {
                    controller: "deployment",
                    result: ReconcileResult::Error,
                    count: 1,
                },
            ],
            last_ticks: vec![
                LastTick {
                    controller: "replicaset",
                    at: engenho_substrate::Instant::from_ms(1_758_000_000_250),
                },
                LastTick {
                    controller: "deployment",
                    at: engenho_substrate::Instant::from_ms(1_758_000_000_000),
                },
            ],
            // One churning controller and one quiet one, reported in the
            // wrong order on purpose: the render sorts by controller.
            propose_rates: vec![
                ProposeRateSample {
                    controller: "gc",
                    verdict: ProposeVerdict::Continuous { busy_seconds: 58 },
                },
                ProposeRateSample {
                    controller: "cronjob",
                    verdict: ProposeVerdict::Below,
                },
            ],
        }
    }

    fn sourced(snapshot: MetricsSnapshot) -> crate::router::RouterState {
        crate::router::RouterState::new(vec![], crate::router::test_ledger())
            .with_metrics_source(Arc::new(FixedMetrics(snapshot)))
    }

    #[tokio::test]
    async fn the_scrape_renders_the_store_revision_the_source_reports() {
        // Red before T2.8: `render_state` passed the literal 0.
        let out = render_state(&sourced(snapshot(41))).await;
        assert!(out.contains("engenho_store_revision 41\n"), "got: {out}");
        assert!(!out.contains("engenho_store_revision 0\n"), "got: {out}");
    }

    #[tokio::test]
    async fn panics_reconciles_and_last_ticks_render_from_the_source() {
        let out = render_state(&sourced(snapshot(41))).await;
        assert!(out.contains("engenho_panics_total 3\n"), "got: {out}");
        // controller-runtime's name, label order and result vocabulary,
        // sorted by label so the source's order does not leak.
        let reconcile_lines: Vec<&str> = out
            .lines()
            .filter(|l| l.starts_with("controller_runtime_reconcile_total{"))
            .collect();
        assert_eq!(
            reconcile_lines,
            [
                "controller_runtime_reconcile_total{controller=\"deployment\",result=\"error\"} 1",
                "controller_runtime_reconcile_total{controller=\"deployment\",result=\"requeue_after\"} 2",
                "controller_runtime_reconcile_total{controller=\"replicaset\",result=\"success\"} 9",
            ]
        );
        assert!(
            out.contains(
                "engenho_controller_last_tick_timestamp_seconds{controller=\"deployment\"} 1758000000\n"
            ),
            "got: {out}"
        );
        assert!(
            out.contains(
                "engenho_controller_last_tick_timestamp_seconds{controller=\"replicaset\"} 1758000000.25\n"
            ),
            "got: {out}"
        );
    }

    #[tokio::test]
    async fn object_counts_render_from_the_source_sorted_by_resource() {
        // Red before T5.10: `render_state` fed `etcd_object_counts` the
        // literal `&[]`, so the family was never served whatever the
        // store held.
        let out = render_state(&sourced(snapshot(41))).await;
        let count_lines: Vec<&str> = out
            .lines()
            .filter(|l| l.starts_with("etcd_object_counts{"))
            .collect();
        assert_eq!(
            count_lines,
            [
                "etcd_object_counts{resource=\"configmaps\"} 7",
                "etcd_object_counts{resource=\"pods\"} 3",
            ],
            "got: {out}"
        );
    }

    #[tokio::test]
    async fn no_object_counts_from_the_source_omit_the_family_rather_than_zero_it() {
        let mut snap = snapshot(41);
        snap.object_counts.clear();
        let out = render_state(&sourced(snap)).await;
        assert!(!out.contains("etcd_object_counts"), "got: {out}");
        assert!(out.contains("engenho_store_revision 41\n"), "got: {out}");
    }

    #[tokio::test]
    async fn an_unwired_router_publishes_no_runtime_families_rather_than_zeros() {
        let out = render_state(&crate::router::RouterState::new(
            vec![],
            crate::router::test_ledger(),
        ))
        .await;
        for absent in [
            "etcd_object_counts",
            "engenho_store_revision",
            "engenho_panics_total",
            "controller_runtime_reconcile_total",
            LAST_TICK_TIMESTAMP_SECONDS,
            PROPOSING_CONTINUOUSLY,
            PROPOSE_BUSY_SECONDS,
        ] {
            assert!(!out.contains(absent), "{absent} must be absent; got: {out}");
        }
        assert!(
            out.contains("apiserver_registered_resources 0\n"),
            "got: {out}"
        );
    }

    #[tokio::test]
    async fn an_uncounted_panic_total_is_absent_not_zero() {
        let mut snap = snapshot(7);
        snap.panics_total = None;
        let out = render_state(&sourced(snap)).await;
        assert!(!out.contains("engenho_panics_total"), "got: {out}");
        assert!(out.contains("engenho_store_revision 7\n"), "got: {out}");
    }

    #[tokio::test]
    async fn the_propose_rate_detectors_verdict_reaches_the_scrape_for_every_controller() {
        // The gc-churn class (ryn, 2026-09-18) was invisible because the
        // detector's verdict stopped at a log line. A quiet controller
        // renders `0` — a verdict the detector reached, not a number
        // nobody took — so an alert on the churning one can exist before
        // the first churn does.
        let out = render_state(&sourced(snapshot(41))).await;
        let lines: Vec<&str> = out
            .lines()
            .filter(|l| l.starts_with(PROPOSING_CONTINUOUSLY))
            .collect();
        assert_eq!(
            lines,
            [
                "engenho_controller_proposing_continuously{controller=\"cronjob\"} 0",
                "engenho_controller_proposing_continuously{controller=\"gc\"} 1",
            ],
            "got: {out}"
        );
    }

    #[tokio::test]
    async fn only_a_continuous_verdict_carries_its_busy_seconds() {
        // `Below` reports no count, so charting one for it would be a
        // measurement nobody made.
        let out = render_state(&sourced(snapshot(41))).await;
        let lines: Vec<&str> = out
            .lines()
            .filter(|l| l.starts_with(PROPOSE_BUSY_SECONDS))
            .collect();
        assert_eq!(
            lines,
            ["engenho_controller_propose_busy_seconds{controller=\"gc\"} 58"],
            "got: {out}"
        );
    }

    #[tokio::test]
    async fn a_source_that_judged_nobody_omits_both_propose_families() {
        let mut snap = snapshot(41);
        snap.propose_rates.clear();
        let out = render_state(&sourced(snap)).await;
        assert!(!out.contains(PROPOSING_CONTINUOUSLY), "got: {out}");
        assert!(!out.contains(PROPOSE_BUSY_SECONDS), "got: {out}");
        assert!(out.contains("engenho_store_revision 41\n"), "got: {out}");
    }

    #[tokio::test]
    async fn a_scrape_with_no_store_left_omits_the_revision_rather_than_a_stale_one() {
        // Republishing the last revision anyone read charts a shut-down
        // store as an idle one: a flat line, which is what a healthy
        // quiet cluster looks like too.
        let mut snap = snapshot(41);
        snap.store_revision = None;
        let out = render_state(&sourced(snap)).await;
        assert!(!out.contains("engenho_store_revision"), "got: {out}");
        // The rest of the snapshot still renders: the store is what went
        // away, not the scrape.
        assert!(out.contains("engenho_panics_total 3\n"), "got: {out}");
    }

    #[test]
    fn result_labels_are_controller_runtimes() {
        let labels: Vec<&str> = [
            ReconcileResult::Success,
            ReconcileResult::Error,
            ReconcileResult::Requeue,
            ReconcileResult::RequeueAfter,
        ]
        .iter()
        .map(|r| r.label())
        .collect();
        assert_eq!(labels, ["success", "error", "requeue", "requeue_after"]);
    }
}
