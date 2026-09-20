//! The listener's panic containment IS engenho-controllers' containment
//! (rt-15, the runtime half of ctrl-24).
//!
//! `engenho-runtime/src/rebind.rs` carries a copy of
//! `engenho_controllers::contain::contained`, marked `pending-dedup:
//! contained`, because the original is `pub(crate)` in its own crate and no
//! other crate can name it. The swap — `pub` there, import here, delete the
//! copy — needs two lines in engenho-controllers, which this lane does not
//! own, so the copy outlives this test.
//!
//! A duplicate that waits is a duplicate that rots. If engenho-controllers
//! ever corrects its containment — a payload read differently, a poll that
//! stops being wrapped — nothing in the build notices that the listener's
//! copy kept the old behaviour. Both crates compile, both suites stay green,
//! and the divergence is invisible until a listener panics on a node and is
//! contained the way last quarter's code contained it. The `pending-dedup`
//! comment asserts the two are "line for line" the same, and a comment has
//! no call site: it is read as fact and checked by nothing.
//!
//! So the claim itself is what is checked here. While there are two
//! definitions they are the same bytes; once there is one, the runtime
//! reaches it by import. There is no third state in which the listener's
//! containment is something of its own.
//!
//! This is the second of two oracles for the swap, and they cover different
//! halves. `rebind.rs`'s `a_serve_that_panics_after_it_has_yielded_is_
//! contained_too` proves the replacement *behaves* the same — a panic on a
//! poll after the first is still caught. This proves the copy has not
//! drifted *before* anyone gets there, which a behaviour test cannot: a
//! drifted copy that still contains panics passes it.
//!
//! Tier-honest: a SOURCE SCAN — a gate, not a type. It refuses the drift of
//! this one function; it cannot stop a fresh containment written under
//! another name. What makes the drift unrepresentable is the swap itself,
//! one definition with no copy to drift from, which is why this test is
//! written to survive the swap rather than be deleted with it.

/// The two sources, embedded at compile time: the scan reads the same bytes
/// the compiler read and needs no filesystem at run time.
const REBIND: &str = include_str!("../src/rebind.rs");
const CONTAIN: &str = include_str!("../../engenho-controllers/src/contain.rs");

/// The signature both definitions share, from `async` on — so the scan is
/// unaffected by the visibility in front of it, which is the one token
/// ctrl-24 changes (`pub(crate)` to `pub`).
const SIGNATURE: &str =
    "async fn contained<F: Future>(fut: F) -> Result<F::Output, PanicMessage> {";

/// The load-bearing line of the implementation, used as the positive control
/// on every extraction: two bodies that compare equal because both came back
/// empty would otherwise pass unfalsifiably.
const CATCH: &str = "catch_unwind(AssertUnwindSafe(";

/// The head of the `use` item that would name the original after the dedup.
const USE: &str = "use engenho_controllers::";

/// The body of `contained` in `source`, or `None` if it defines no such
/// function.
///
/// Both definitions are items at column zero, so the first `"\n}\n"` after
/// the signature closes the one that was found.
fn contained_body(source: &str) -> Option<&str> {
    let from = source.find(SIGNATURE)? + SIGNATURE.len();
    let rest = &source[from..];
    let until = rest.find("\n}\n")?;
    Some(&rest[..until])
}

/// Whether `rebind.rs` names engenho-controllers' `contained` rather than
/// defining one — the shape the dedup leaves behind. Both the flat re-export
/// and the module path count.
///
/// Comments are stripped first, and this is not fastidiousness: the
/// `pending-dedup` note in `rebind.rs` spells out
/// `engenho_controllers::contain::contained` in prose, so a scan of the raw
/// file finds that path whether or not any code imports it. The first draft
/// of this test did exactly that and passed while the containment had been
/// renamed out from under it — a guard answered by the sentence describing
/// the thing rather than by the thing.
fn imports_contained(source: &str) -> bool {
    let code: String = source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");

    // A `use` item naming the crate, up to its `;`, however rustfmt wrapped
    // the brace list across lines.
    let imported = code.match_indices(USE).any(|(at, _)| {
        let rest = &code[at..];
        let item = rest.find(';').map_or(rest, |end| &rest[..end]);
        item.contains("contained")
    });

    imported
        || code.contains("engenho_controllers::contained(")
        || code.contains("engenho_controllers::contain::contained(")
}

#[test]
fn the_listeners_containment_is_the_controllers_containment() {
    let controllers = contained_body(CONTAIN).expect(
        "engenho-controllers/src/contain.rs no longer defines `contained` under the \
         signature this scan reads; the listener's copy in engenho-runtime/src/rebind.rs \
         is now the only one, which is the state `pending-dedup: contained` says is wrong",
    );
    assert!(
        controllers.contains(CATCH),
        "the body read out of engenho-controllers/src/contain.rs does not contain \
         `{CATCH}`, so the scan did not read the containment implementation and any \
         comparison against it would pass for the wrong reason"
    );

    let Some(runtime) = contained_body(REBIND) else {
        // The dedup landed: there is one definition. It must be the one the
        // listener reaches, or the containment moved somewhere unnamed.
        assert!(
            imports_contained(REBIND),
            "engenho-runtime/src/rebind.rs defines no `contained` and imports none from \
             engenho_controllers either, so the listener's panic containment is now \
             something this gate cannot see; import it (`use engenho_controllers::\
             {{contained, ..}}`, or the `contain::contained` path) or say in rebind.rs \
             what contains an attempt's panic instead"
        );
        return;
    };

    assert!(
        runtime.contains(CATCH),
        "the body read out of engenho-runtime/src/rebind.rs does not contain `{CATCH}`, \
         so the scan did not read the containment implementation"
    );
    assert_eq!(
        runtime, controllers,
        "engenho-runtime/src/rebind.rs's copy of `contained` has drifted from \
         engenho-controllers/src/contain.rs's original, which its `pending-dedup: \
         contained` comment says it is line for line. A listener's panic is now \
         contained differently from a Stateless tick's, and nothing else in the build \
         would have said so. Either put the two back in step or land the dedup \
         (make contain::contained `pub`, re-export it, delete this copy)"
    );
    assert!(
        REBIND.contains("pending-dedup: contained"),
        "engenho-runtime/src/rebind.rs still defines its own `contained` but no longer \
         carries the `pending-dedup: contained` marker naming the swap, so the copy \
         reads as deliberate and nothing records that it is owed"
    );
}
