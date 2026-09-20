//! # engenho-scheduler
//!
//! The **first real K8s controller** on the engenho substrate.
//! Reconciles pending Pods (those without `spec.nodeName`) by
//! picking a Node via a typed [`SchedulingStrategy`] trait + patching
//! the Pod through [`engenho_store::StoreMesh`].
//!
//! ## Why this matters
//!
//! Until R8, the substrate had stores + servers but no production
//! consumer. engenho-scheduler is the proof that:
//!
//!   1. `StoreMesh` is a usable foundation for K8s controllers.
//!   2. The reconcile-loop pattern (poll → decide → patch) works
//!      cleanly on top of typed resource commands.
//!   3. Future controllers (Deployment, `ReplicaSet`, Service,
//!      Endpoints, GC, etc.) follow this exact shape.
//!
//! ## Architecture
//!
//! ```text
//!   StoreMesh::list("", "v1", "Pod", scope)   scope ← scheduler.namespace
//!         ↓
//!   PodSchedulingState::of: Bound | Terminating | OtherScheduler
//!                           | NoRevision | Schedulable(token)
//!         ↓
//!   candidates ← StoreMesh::list("", "v1", "Node", None)
//!     each Node's Ready derived from its own Lease (ObservedNode::observe)
//!         ↓
//!   for each pending pod:
//!     filter(pod, nodes): every FilterPlugin, in order
//!       NodeReady → Cordon → NodeName → NodeSelector
//!         → TaintToleration → Resources
//!         ↓
//!     Feasible(set)     → SchedulingStrategy::pick(pod, &set) -> String
//!                         bind_cas: patch {"spec":{"nodeName":"node-X"}} AT the
//!                         revision the pod was classified at
//!     Infeasible(why)   → mark_unschedulable_cas: PodScheduled=False /
//!                         Unschedulable by condition TYPE, message = why
//!     NoNodesObserved   → nothing written
//! ```
//!
//! The strategy is pluggable — `RoundRobinStrategy` is the default;
//! production can swap in `BinPackStrategy`, `AffinityStrategy`, etc.

#![warn(clippy::pedantic)]
#![allow(clippy::module_name_repetitions)]

pub mod affinity;
pub mod config_bridge;
pub mod error;
pub mod filter;
pub mod fit;
pub mod ledger;
pub mod observed;
pub mod predicates;
pub mod preemption;
pub mod scheduler;
pub mod scope;
pub mod strategy;

pub use config_bridge::ConfiguredScheduler;
pub use error::SchedulerError;
pub use filter::{
    Candidate, Diagnosis, Feasible, FilterPlugin, Filtered, Rejection, admit, filter,
};
pub use fit::{NodeResources, PodRequests, fits, node_allocatable, pod_requests};
pub use ledger::{CapacityHold, Headroom, NodeLedger, holds_capacity};
pub use observed::ObservedNode;
pub use scheduler::{Scheduler, TickReport};

/// A bind the store confirmed, re-exported from where it is DEFINED
/// ([`engenho_controllers::pod_scheduling`]) rather than declared a second
/// time here. Its fields are private and only a `Patched` answer builds
/// one, so a [`TickReport`] cannot list a bind that did not land — which a
/// struct owned by this crate could not promise, because this crate is
/// where a bind is only PROPOSED.
pub use engenho_controllers::Binding;
pub use scope::{NamespaceScope, ScopedNamespace};
pub use strategy::{RoundRobinStrategy, SchedulingStrategy};
