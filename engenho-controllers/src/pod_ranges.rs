//! Each node has its own range of pod addresses, `spec.podCIDR`. The leader
//! cuts them from `networking.pod_cidr`, and a range that was given stays with
//! its Node until that is gone.

use std::sync::Arc;

use engenho_cni::Cidr;
use engenho_store::{Reason, ResourceCommand, StoreMesh};
use serde_json::{Value, json};

use crate::controller::{Controller, ReconcileOutcome, ReconcileReport, ReconcileResult};
use crate::effect::Effect;
use crate::error::ControllerError;
use crate::reads::{DeclaresReads, Reads, gvk};
use crate::status::resource_version_of;

/// The range a Node has, if it has one.
#[must_use]
pub fn range_of(node: &Value) -> Option<Cidr> {
    Cidr::parse(node.pointer("/spec/podCIDR")?.as_str()?).ok()
}

/// The first range of `/prefix` in `all` that touches none of `taken`.
#[must_use]
pub fn next_free(all: Cidr, prefix: u8, taken: &[Cidr]) -> Option<Cidr> {
    let bits = prefix.checked_sub(all.prefix)?;
    (0..1u64 << bits)
        .map(|n| all.nth(prefix, n))
        .find(|range| !taken.iter().any(|held| held.touches(*range)))
}

/// Gives every Node its range.
pub struct PodRanges {
    store: Arc<StoreMesh>,
    all: Option<Cidr>,
    prefix: u8,
}

impl PodRanges {
    /// Ranges of `/prefix` out of `all`; without `all`, none.
    #[must_use]
    pub fn new(store: Arc<StoreMesh>, all: Option<Cidr>, prefix: u8) -> Self {
        Self { store, all, prefix }
    }

    async fn give(&self, all: Cidr) -> Result<ReconcileReport, ControllerError> {
        let mut report = ReconcileReport::default();
        let nodes = self.store.list("", "v1", "Node", None).await;
        report.objects_examined = nodes.len();
        let mut taken: Vec<Cidr> = nodes.iter().filter_map(|(_, n)| range_of(n)).collect();
        for (key, node) in &nodes {
            if range_of(node).is_some() {
                continue;
            }
            let Some(range) = next_free(all, self.prefix, &taken) else {
                tracing::warn!(node = %key.name, pods = %all, "no range of pod addresses is left for this node");
                report.objects_skipped += 1;
                continue;
            };
            let text = range.to_string();
            let applied = self
                .store
                .propose(ResourceCommand::patch_cas(
                    key.clone(),
                    json!({"spec": {"podCIDR": text, "podCIDRs": [text]}}),
                    resource_version_of(node),
                    Reason::Controller,
                ))
                .await?;
            let effect = Effect::of(applied.op);
            if matches!(effect, Effect::Written(_)) {
                taken.push(range);
                tracing::info!(node = %key.name, range = %range, "a node has its pod addresses");
            }
            report.record(effect);
        }
        Ok(report)
    }
}

impl DeclaresReads for PodRanges {
    fn reads(&self) -> Reads {
        Reads::of(&[gvk("", "v1", "Node")])
    }
}

#[async_trait::async_trait]
impl Controller for PodRanges {
    fn name(&self) -> &'static str {
        "pod_ranges"
    }

    async fn tick(&self) -> Result<ReconcileOutcome, ControllerError> {
        let report = match self.all {
            Some(all) => self.give(all).await?,
            None => ReconcileReport::default(),
        };
        Ok(ReconcileOutcome::new(report, ReconcileResult::Done))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cidr(text: &str) -> Cidr {
        Cidr::parse(text).expect("a range")
    }

    #[test]
    fn a_range_is_the_first_that_touches_no_other() {
        let all = cidr("10.244.0.0/16");
        assert_eq!(next_free(all, 24, &[]), Some(cidr("10.244.0.0/24")));
        let taken = [cidr("10.244.0.0/24"), cidr("10.244.2.0/23")];
        assert_eq!(next_free(all, 24, &taken), Some(cidr("10.244.1.0/24")));
        let taken = [cidr("10.244.0.0/23"), cidr("10.244.2.0/23")];
        assert_eq!(next_free(all, 24, &taken), Some(cidr("10.244.4.0/24")));
        assert_eq!(next_free(all, 24, &[cidr("10.0.0.0/8")]), None);
        assert_eq!(next_free(cidr("10.244.0.0/25"), 24, &[]), None);
        assert_eq!(
            next_free(cidr("0.0.0.0/0"), 32, &[]),
            Some(cidr("0.0.0.0/32"))
        );
    }
}
