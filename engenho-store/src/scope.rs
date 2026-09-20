//! The store SCOPE — WHOSE work a store call is part of.
//!
//! A `StoreMesh` call carries the object it touches and nothing about the
//! caller, so the store can say *what* was written but never *who* wrote
//! it. Threading a caller argument down every call site would answer that,
//! and would also be a lie the moment one call site forgot to pass the
//! right one. The scope answers it out of band instead: a caller wraps its
//! unit of work, and every store call made inside that future — however
//! deep — is attributed to it.
//!
//! ```
//! # async fn demo(mesh: &engenho_store::StoreMesh) {
//! engenho_store::scoped("pod-gc", async {
//!     assert_eq!(engenho_store::current_controller(), "pod-gc");
//! })
//! .await;
//! assert_eq!(engenho_store::current_controller(), engenho_store::UNSCOPED);
//! # }
//! ```
//!
//! ## What it is NOT
//!
//! It is not an identity and not a permission. Nothing is refused on the
//! strength of a scope, and a caller may claim any name; the scope exists so
//! a TELEMETRY row can name a controller, and a row it names is a lead to
//! confirm rather than a verdict.
//!
//! ## Absence is a value, not a gap
//!
//! A store call made outside any scope is attributed to [`UNSCOPED`] — a
//! real name that appears in the telemetry as itself. It is never folded
//! into whichever controller ran last, and never silently dropped: a
//! [`crate::ObjectChurn`] row reading `unscoped` says the writes are real
//! and the writer is unknown, which is a different finding from no writes
//! at all.
//!
//! ## Task-local, therefore future-shaped
//!
//! The scope follows the FUTURE, not the thread: it survives every `.await`
//! inside `f`, moves with `f` across the runtime's worker threads, and does
//! NOT leak into a task spawned from inside `f` — a `tokio::spawn`ed child
//! starts unscoped, because it outlives the scope that spawned it and
//! attributing its writes to that scope would be a guess. Work that must
//! carry the name re-enters the scope itself.

use std::future::Future;

/// What a store call is attributed to when no scope is entered.
///
/// A name, not a sentinel: it is rendered and compared like any controller
/// name, so an `unscoped` telemetry row is a finding ("these writes are
/// real and unattributed") rather than the absence of one.
pub const UNSCOPED: &str = "unscoped";

/// The unit of work the CURRENT future belongs to.
///
/// Constructed only by [`scoped`] — the task-local it lives in is private,
/// so there is no way to set one except by entering a scope around a
/// future, and therefore no way to leave a stale one behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreScope {
    controller: &'static str,
}

impl StoreScope {
    /// Who this scope attributes work to.
    #[must_use]
    pub const fn controller(self) -> &'static str {
        self.controller
    }
}

tokio::task_local! {
    /// Private on purpose: [`scoped`] is the only entry and
    /// [`current_controller`] the only read, so the scope's lifetime is
    /// exactly one future's.
    static SCOPE: StoreScope;
}

/// Run `f` with every store call inside it attributed to `controller`.
///
/// Nested scopes shadow: the innermost one wins for the duration of its
/// future, and the outer one is intact again afterwards.
///
/// `controller` is `&'static str` so a name cannot be built per call out of
/// request data — the set of names is the set written in the source, which
/// is what makes a telemetry row keyed by it bounded.
pub async fn scoped<F: Future>(controller: &'static str, f: F) -> F::Output {
    SCOPE.scope(StoreScope { controller }, f).await
}

/// Who the CURRENT future is attributed to, or [`UNSCOPED`] outside any
/// scope.
///
/// Total: there is no "I could not tell" answer, because outside a scope
/// the honest answer is the name [`UNSCOPED`], not a missing one.
#[must_use]
pub fn current_controller() -> &'static str {
    SCOPE
        .try_with(|scope| scope.controller())
        .unwrap_or(UNSCOPED)
}

#[cfg(test)]
mod tests {
    use super::{UNSCOPED, current_controller, scoped};

    #[tokio::test]
    async fn a_scope_names_the_controller_and_ends_with_the_future() {
        assert_eq!(current_controller(), UNSCOPED);
        scoped("pod-gc", async {
            assert_eq!(current_controller(), "pod-gc");
        })
        .await;
        assert_eq!(current_controller(), UNSCOPED);
    }

    #[tokio::test]
    async fn a_scope_survives_an_await_point() {
        scoped("endpoints", async {
            assert_eq!(current_controller(), "endpoints");
            tokio::task::yield_now().await;
            assert_eq!(current_controller(), "endpoints");
        })
        .await;
    }

    #[tokio::test]
    async fn a_nested_scope_shadows_and_restores() {
        scoped("outer", async {
            scoped("inner", async {
                assert_eq!(current_controller(), "inner");
            })
            .await;
            assert_eq!(current_controller(), "outer");
        })
        .await;
    }

    /// A spawned child outlives the scope that spawned it, so it starts
    /// unscoped rather than inheriting a name it may outlast.
    #[tokio::test]
    async fn a_spawned_task_does_not_inherit_the_scope() {
        let name = scoped("parent", async {
            tokio::spawn(async { current_controller() })
                .await
                .expect("the child task runs to completion")
        })
        .await;
        assert_eq!(name, UNSCOPED);
    }
}
