//! `contained` is reachable from outside this crate, and behaves, across the
//! crate boundary (W6).
//!
//! ## Why this test exists at all
//!
//! `contain::contained` was `pub(crate)`. The runtime's listener rebind needs
//! exactly it — a listener's bind-and-serve attempt is contained for the same
//! reason a `TickState::Stateless` tick is — and, unable to `use` it, carried
//! a line-for-line copy marked `pending-dedup: contained`. A copy is not a
//! stylistic complaint: it is a second answer to "is a panic on a LATER poll
//! caught", and the two answers drift apart silently, because each copy's
//! tests only ever exercise its own.
//!
//! This file lives in `tests/`, so it links `engenho-controllers` the way any
//! other crate does and sees only its public API. That is the gate: put
//! `pub(crate)` back on `contain::contained`, or drop it from the crate root's
//! `pub use`, and this file stops compiling — which is how the export is
//! pinned as a promise to other crates rather than an accident of visibility.
//!
//! ## Tier
//!
//! The export is a type: unreachable is `E0603`/`E0425` at compile time, in
//! this crate's own test suite. The DEDUP is not — nothing here can see
//! whether another crate still keeps a copy. Deleting the copy and importing
//! this one is `pending-dedup: contained` in `engenho-runtime/src/rebind.rs`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use engenho_controllers::{PanicMessage, contained};

/// A future that returns `Pending` once and then panics, counting every poll
/// it receives. Containment has to survive the poll boundary to catch this.
struct PanicsOnSecondPoll {
    polls: Arc<AtomicUsize>,
}

impl Future for PanicsOnSecondPoll {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.polls.fetch_add(1, Ordering::SeqCst) == 0 {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        panic!("the second poll");
    }
}

#[tokio::test]
async fn a_future_that_completes_is_returned_through_the_public_name() {
    assert_eq!(contained(async { 7 }).await, Ok(7));
}

#[tokio::test]
async fn a_panic_is_caught_with_its_text_through_the_public_name() {
    let got = contained(async {
        panic!("bad object");
    })
    .await;
    assert_eq!(got, Err::<(), _>(PanicMessage::Text("bad object".into())));
}

/// The property a re-derived copy loses most easily: the panic lands on a
/// poll AFTER the future has already returned `Pending`, so containment that
/// only wrapped the first poll would let it unwind into the caller.
#[tokio::test]
async fn a_panic_on_a_later_poll_is_caught_and_the_future_is_not_polled_again() {
    let polls = Arc::new(AtomicUsize::new(0));
    let got = contained(PanicsOnSecondPoll {
        polls: Arc::clone(&polls),
    })
    .await;

    assert_eq!(
        got,
        Err::<(), _>(PanicMessage::Text("the second poll".into())),
        "a panic after the first poll must come back as Err, not unwind"
    );
    assert_eq!(
        polls.load(Ordering::SeqCst),
        2,
        "the future is polled once to Pending and once to the panic, and \
         never again after it"
    );
}

/// A payload that is not a string is reported as opaque rather than dropped,
/// and says something when displayed — the caller logs this.
#[tokio::test]
async fn a_non_text_payload_is_opaque_and_still_says_something() {
    let got = contained(async {
        std::panic::panic_any(17_u32);
    })
    .await;
    assert_eq!(got, Err::<(), _>(PanicMessage::Opaque));
    assert_ne!(PanicMessage::Opaque.to_string(), "");
}

/// The crate-root `contained` and `contain::contained` are ONE function, not
/// two names for two bodies.
///
/// Each `async fn` has its own zero-sized fn-item type and its own opaque
/// return type, and no two of them unify — so an array literal holding both
/// paths type-checks only when both paths name the same function. If the root
/// export were ever replaced by a second definition, this stops compiling.
#[test]
fn the_crate_root_name_is_a_re_export_not_a_second_definition() {
    let both = [
        engenho_controllers::contained::<std::future::Ready<u8>>,
        engenho_controllers::contain::contained::<std::future::Ready<u8>>,
    ];
    assert_eq!(both.len(), 2);
}
