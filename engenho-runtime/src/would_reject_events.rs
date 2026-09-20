//! The would-reject ledger's Event emitter (T0.11).
//!
//! ## What was missing
//!
//! A gate in [`Rollout::Shadow`] lets through what `Enforce` would refuse
//! and records the refusal into the daemon's one [`WouldRejectLedger`].
//! Until this controller, that recording reached exactly two places: the
//! ledger's log hook (a line in the daemon's own log) and
//! `engenho_would_reject_total{gate,reason}` on `/metrics`. Both are
//! outside the cluster. An operator with kubectl and no shell on the node
//! had no way to learn that a Shadow gate was allowing anything at all —
//! and a Shadow gate ships in production today (the apiserver's typed
//! decode, W2), so the refusals it allows were invisible to the only
//! interface most operators have.
//!
//! That matters precisely at the moment the gate is about to be flipped:
//! `Enforce` turns every one of those allowances into a rejected object.
//! "Is anything being refused?" has to be answerable from inside the
//! cluster, or the flip is made blind.
//!
//! ## What it does
//!
//! Every tick it takes the ledger's [`snapshot`](WouldRejectLedger::snapshot)
//! and compares each `(gate, reason)` series' total with the total it last
//! reported. A series that has grown is *fresh*; when any series is fresh it
//! records ONE `v1.Event` on this node's Node with reason
//! [`Reason::WouldReject`], naming each fresh gate, its reason and how many
//! refusals are new. Then — and only then — it stores the new totals, so a
//! tick that panics between the two re-derives the same delta next time
//! rather than losing it.
//!
//! ## Why the delta, and not the total
//!
//! The ledger is cumulative and this loop ticks forever. Emitting on the
//! total would put one Event on the Node per tick for the rest of the
//! node's life after a single refusal — the Node's event stream becomes
//! noise, and the signal an operator is looking for ("something was refused
//! *just now*") is exactly what drowns. The last-reported map is what makes
//! an Event mean "new refusals since the last one".
//!
//! ## Why ONE Event per tick and not one per series
//!
//! [`EventRecord::event_name`] is `{involved.name}.{reason}.{timestamp}`.
//! Every Event this emitter records shares one involved object (this node's
//! Node) and one reason (`WouldReject`), so the timestamp is the only thing
//! that distinguishes two of them — and two Events written at one key are
//! one object, the second silently overwriting the first. Two gates
//! refusing in the same tick would therefore be reported as one. So the
//! tick records a single Event that names every fresh series, and stamps it
//! with a [`MicroTime`](engenho_types::time::now_micro_time_utc) rather than
//! a whole second, which is also the precision `eventTime`'s own upstream
//! type asks for. Two Events cannot collide because a tick emits at most
//! one, and two ticks inside one second still stamp differently.
//!
//! ## Tier
//!
//! Only-mitigated. Nothing makes a second emitter, or an emitter wired to a
//! ledger other than the daemon's, unrepresentable; what holds it is that
//! the runtime hands this controller the same `Arc` it hands the apiserver,
//! and the tests below.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use engenho_controllers::event_recorder::{EventRecord, EventSink, InvolvedObject, Reason};
use engenho_controllers::{
    Controller, ControllerError, DeclaresReads, Reads, ReconcileOutcome, ReconcileReport,
};
use engenho_substrate::{WouldRejectCount, WouldRejectLedger};

use crate::child::Driver;

/// The `source.component` every Event from this emitter carries. The daemon
/// itself, not any one controller: the gates that record into the ledger
/// belong to the apiserver, the store and the scheduler alike.
const COMPONENT: &str = "engenho";

/// One `(gate, reason)` series that has refused more since the last Event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Fresh {
    /// The gate's name, as `engenho_would_reject_total{gate=…}` spells it.
    gate: &'static str,
    /// The reason's bounded label, the same one the metric carries.
    reason: &'static str,
    /// The series' total now — what the next tick compares against.
    total: u64,
    /// How much of that total is new since the last Event.
    delta: u64,
}

/// The fresh series as the Event's message, rendered through `Display`
/// (★★ TYPED EMISSION: no `format!` of the wire string).
struct Refusals<'a>(&'a [Fresh]);

impl fmt::Display for Refusals<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, fresh) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str("; ")?;
            }
            write!(
                f,
                "gate {} would refuse {} object(s): {}",
                fresh.gate, fresh.delta, fresh.reason
            )?;
        }
        Ok(())
    }
}

/// Turns the daemon's would-reject ledger into Events on this node's Node.
///
/// It reads nothing from the store and writes through the shared
/// [`EventSink`], so it holds no store handle: its whole input is the
/// ledger every gate in the process records into.
pub struct WouldRejectEvents {
    /// The daemon's ONE ledger — the same `Arc` the apiserver renders
    /// `/metrics` from, so the Events and the metric can never disagree.
    ledger: Arc<WouldRejectLedger>,
    /// Where the Event goes. Infallible by contract and lossy under
    /// pressure (see [`EventSink`]), which is why a recorded Event is never
    /// the only record of a refusal — the metric is the durable one.
    events: Arc<dyn EventSink>,
    /// This node's name: the Node the Events hang off.
    node: String,
    /// The series totals as of the last Event, so an Event means "new
    /// refusals", not "refusals ever".
    ///
    /// A `std::sync::Mutex` read through [`PoisonError::into_inner`]: every
    /// write replaces whole entries, so a panic leaves no half-applied
    /// state, and a poisoned map must not wedge the loop that is the
    /// operator's only in-cluster warning.
    reported: Mutex<BTreeMap<(&'static str, &'static str), u64>>,
}

impl WouldRejectEvents {
    /// Emit onto `node`'s Node, through `events`, from `ledger`.
    #[must_use]
    pub fn new(
        ledger: Arc<WouldRejectLedger>,
        events: Arc<dyn EventSink>,
        node: impl Into<String>,
    ) -> Self {
        Self {
            ledger,
            events,
            node: node.into(),
            reported: Mutex::new(BTreeMap::new()),
        }
    }

    /// The series of `snapshot` that have grown since the last Event.
    ///
    /// Reads the map; never writes it. Nothing is marked reported until the
    /// Event naming it has been handed to the sink ([`Self::reported`]).
    fn fresh(&self, snapshot: &[WouldRejectCount]) -> Vec<Fresh> {
        let reported = self.reported.lock().unwrap_or_else(PoisonError::into_inner);
        snapshot
            .iter()
            .filter_map(|count| {
                let last = reported.get(&(count.gate, count.reason)).copied();
                // A total that went DOWN cannot happen (the ledger only
                // saturating-adds), and if it ever did, reporting a
                // negative delta as a refusal would be worse than silence.
                let delta = count.count.checked_sub(last.unwrap_or(0))?;
                (delta > 0).then_some(Fresh {
                    gate: count.gate,
                    reason: count.reason,
                    total: count.count,
                    delta,
                })
            })
            .collect()
    }

    /// Record `fresh` as reported, so the next tick's delta starts here.
    fn remember(&self, fresh: &[Fresh]) {
        let mut reported = self.reported.lock().unwrap_or_else(PoisonError::into_inner);
        for f in fresh {
            reported.insert((f.gate, f.reason), f.total);
        }
    }

    /// The Event `fresh` becomes: a Warning on this node's Node, under the
    /// gate's own reason string.
    fn event(&self, fresh: &[Fresh]) -> EventRecord {
        EventRecord {
            involved: InvolvedObject {
                api_version: "v1".to_owned(),
                kind: "Node".to_owned(),
                // A Node is cluster-scoped; `EventRecord::key` files the
                // Event in `default` for it, where `kubectl get events`
                // finds it without a namespace flag.
                namespace: None,
                name: self.node.clone(),
                uid: None,
            },
            reason: Reason::WouldReject,
            message: Refusals(fresh).to_string(),
            component: COMPONENT.to_owned(),
            // MicroTime, not a whole second: the stamp is the only thing
            // that distinguishes two of this emitter's Events (see the
            // module docs).
            timestamp: engenho_types::time::now_micro_time_utc(),
        }
    }
}

/// It reads nothing from the store: the ledger is its input, and the
/// fallback tick is what drives it.
impl DeclaresReads for WouldRejectEvents {
    fn reads(&self) -> Reads {
        Reads::nothing()
    }
}

#[async_trait::async_trait]
impl Controller for WouldRejectEvents {
    fn name(&self) -> &'static str {
        Driver::WouldRejectEvents.name()
    }

    /// One Event for every series that has refused more since the last one;
    /// nothing at all when none has.
    ///
    /// `objects_changed` counts the Event handed to the sink, not one
    /// proven to be in the store: the sink's contract is infallible and
    /// lossy, so this loop cannot learn whether the write landed. The
    /// durable count is `engenho_would_reject_total`.
    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let snapshot = self.ledger.snapshot();
        let mut report = ReconcileReport {
            objects_examined: snapshot.len(),
            ..ReconcileReport::default()
        };
        let fresh = self.fresh(&snapshot);
        if fresh.is_empty() {
            return Ok(ReconcileOutcome::from(report));
        }
        self.events.record(self.event(&fresh)).await;
        // After the record, never before: a panic in between re-derives the
        // same delta next tick rather than dropping it.
        self.remember(&fresh);
        report.objects_changed = 1;
        Ok(ReconcileOutcome::from(report))
    }
}

#[cfg(test)]
mod tests {
    use engenho_controllers::event_recorder::CollectingEventSink;
    use engenho_substrate::{Gate, RejectReason, Rollout, WouldReject};

    use super::*;

    /// A gate no production code declares.
    const PROBE: Gate = Gate::new("t0_11_event_probe", Rollout::Shadow);
    /// A second one, for the two-gates-in-one-tick case. Its name is NOT a
    /// superstring of `PROBE`'s: a `contains` assertion over overlapping
    /// names cannot tell "both are named" from "only the longer one is".
    const OTHER: Gate = Gate::new("t0_11_second_probe", Rollout::Shadow);

    #[derive(Debug, Clone, Copy)]
    struct Malformed;

    impl RejectReason for Malformed {
        fn label(&self) -> &'static str {
            "malformed"
        }
    }

    #[derive(Debug, Clone, Copy)]
    struct Unknown;

    impl RejectReason for Unknown {
        fn label(&self) -> &'static str {
            "unknown_field"
        }
    }

    fn quiet(_: &WouldReject<'_>) {}

    /// The emitter, its ledger and the sink its Events land in.
    fn wired() -> (
        WouldRejectEvents,
        Arc<WouldRejectLedger>,
        Arc<CollectingEventSink>,
    ) {
        let ledger = Arc::new(WouldRejectLedger::new(quiet));
        let sink = Arc::new(CollectingEventSink::new());
        let emitter = WouldRejectEvents::new(
            Arc::clone(&ledger),
            Arc::clone(&sink) as Arc<dyn EventSink>,
            "node-A",
        );
        (emitter, ledger, sink)
    }

    /// Judge `reason` through `gate` `times` times.
    fn refuse<R: RejectReason + Copy>(
        gate: Gate,
        reason: R,
        ledger: &WouldRejectLedger,
        times: usize,
    ) {
        for _ in 0..times {
            let _ = gate.judge(Err(reason), ledger, &"default/probe");
        }
    }

    #[tokio::test]
    async fn refusals_a_shadow_gate_allowed_become_one_event_naming_the_gate_and_the_count() {
        // The whole point: with only the log and /metrics, an operator
        // holding kubectl cannot see that a Shadow gate is allowing
        // anything — which is exactly what they need before flipping it to
        // Enforce.
        let (emitter, ledger, sink) = wired();
        refuse(PROBE, Malformed, &ledger, 2);

        emitter.tick().await.expect("the tick reports");

        let events = sink.drain();
        assert_eq!(
            events.len(),
            1,
            "one Event for the burst, not one per refusal"
        );
        let event = &events[0];
        assert_eq!(event.reason, Reason::WouldReject);
        assert_eq!(event.involved.kind, "Node");
        assert_eq!(event.involved.name, "node-A");
        assert_eq!(event.component, COMPONENT);
        assert!(
            event.message.contains(PROBE.name()),
            "the Event must name the gate: {}",
            event.message
        );
        assert!(
            event.message.contains("malformed"),
            "the Event must name the reason: {}",
            event.message
        );
        assert!(
            event.message.contains('2'),
            "the Event must say how many were refused: {}",
            event.message
        );
        // A Warning, derived from the reason — something Enforce would have
        // rejected is going through.
        assert_eq!(event.to_value()["type"], "Warning");
    }

    #[tokio::test]
    async fn a_tick_with_no_new_refusal_records_nothing() {
        // The ledger is cumulative and this loop ticks forever. Without the
        // reported-totals map a single refusal would put an Event on the
        // Node every fallback tick for the life of the node, and the one
        // thing an operator wants to see — a refusal that happened JUST NOW
        // — is what drowns.
        let (emitter, ledger, sink) = wired();
        refuse(PROBE, Malformed, &ledger, 2);
        emitter.tick().await.expect("the first tick reports");
        assert_eq!(sink.drain().len(), 1);

        emitter.tick().await.expect("the second tick reports");

        assert!(
            sink.drain().is_empty(),
            "a tick over a ledger that has not grown must record nothing"
        );
    }

    #[tokio::test]
    async fn a_later_refusal_is_reported_as_the_delta_not_the_total() {
        // "3 refused" after a fifth refusal would be a lie an operator
        // reads as a burst three times bigger than it was.
        let (emitter, ledger, sink) = wired();
        refuse(PROBE, Malformed, &ledger, 2);
        emitter.tick().await.expect("the first tick reports");
        assert_eq!(sink.drain().len(), 1, "the first burst was reported");

        refuse(PROBE, Malformed, &ledger, 3);
        emitter.tick().await.expect("the second tick reports");

        let events = sink.drain();
        assert_eq!(events.len(), 1);
        assert!(
            events[0].message.contains("refuse 3 "),
            "the second Event reports the 3 new refusals, not the total of 5: {}",
            events[0].message
        );
    }

    #[tokio::test]
    async fn two_gates_refusing_in_one_tick_are_both_named_in_the_one_event() {
        // Two Events in one tick would share an involved object, a reason
        // and a timestamp, so they would share `event_name` and the second
        // would overwrite the first: one of the two gates would vanish.
        // Naming both in one Event is what makes that unreachable.
        let (emitter, ledger, sink) = wired();
        refuse(PROBE, Malformed, &ledger, 1);
        refuse(OTHER, Unknown, &ledger, 4);

        emitter.tick().await.expect("the tick reports");

        let events = sink.drain();
        assert_eq!(events.len(), 1);
        let message = &events[0].message;
        assert!(message.contains(PROBE.name()), "{message}");
        assert!(message.contains(OTHER.name()), "{message}");
        assert!(message.contains("unknown_field"), "{message}");
    }

    #[tokio::test]
    async fn one_gates_new_refusals_do_not_re_report_another_gates_old_ones() {
        // The map is per series. Keying it per gate, or resetting it whole,
        // would re-report every series each time any one of them grew.
        let (emitter, ledger, sink) = wired();
        refuse(PROBE, Malformed, &ledger, 1);
        refuse(OTHER, Unknown, &ledger, 1);
        emitter.tick().await.expect("the first tick reports");
        assert_eq!(sink.drain().len(), 1, "both gates were reported once");

        refuse(OTHER, Unknown, &ledger, 1);
        emitter.tick().await.expect("the second tick reports");

        let events = sink.drain();
        assert_eq!(events.len(), 1);
        let message = &events[0].message;
        assert!(message.contains(OTHER.name()), "{message}");
        assert!(
            !message.contains(PROBE.name()),
            "the gate that did not grow must not be re-reported: {message}"
        );
    }

    #[tokio::test]
    async fn an_empty_ledger_is_a_quiet_tick() {
        let (emitter, _ledger, sink) = wired();
        emitter.tick().await.expect("the tick reports");
        assert!(sink.drain().is_empty());
    }

    #[test]
    fn it_declares_no_reads_so_the_fallback_tick_is_what_drives_it() {
        // Its input is the ledger, not the store; a declared kind here
        // would build a wake filter over events that tell it nothing.
        let (emitter, _ledger, _sink) = wired();
        assert_eq!(emitter.reads(), Reads::nothing());
    }
}
