//! What a request's hooks say to whoever sent it, beside the answer.
//!
//! A hook deep in a write has no response to put a warning on. It says it
//! here, and whoever answers the request takes what was said. A write nobody
//! is waiting for, one of engenho's own controllers', has no such listener,
//! and there it is dropped.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;

tokio::task_local! {
    static SAID: RefCell<Vec<String>>;
    static NOTED: RefCell<Notes>;
}

/// What the record of the API keeps beside a request, by its annotation. An
/// annotation holds each thing said under it once.
pub type Notes = BTreeMap<String, Vec<String>>;

/// Keep `text` under `annotation` in the record of the request being served.
pub fn note(annotation: impl Into<String>, text: impl Into<String>) {
    let (annotation, text) = (annotation.into(), text.into());
    let _ = NOTED.try_with(|noted| {
        let mut noted = noted.borrow_mut();
        let kept = noted.entry(annotation).or_default();
        if !kept.contains(&text) {
            kept.push(text);
        }
    });
}

/// Run `serve` and answer what was noted while it ran.
pub async fn noting<F: Future>(serve: F) -> (F::Output, Notes) {
    NOTED
        .scope(RefCell::default(), async {
            let answer = serve.await;
            (answer, NOTED.with(RefCell::take))
        })
        .await
}

/// Say `text` to whoever sent the request being served.
pub fn warn(text: impl Into<String>) {
    let text = text.into();
    let _ = SAID.try_with(|said| said.borrow_mut().push(text));
}

/// Run `serve` and answer what was said while it ran.
pub async fn listen<F: Future>(serve: F) -> (F::Output, Vec<String>) {
    SAID.scope(RefCell::default(), async {
        let answer = serve.await;
        (answer, SAID.with(RefCell::take))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn what_is_said_reaches_the_one_who_asked_and_nobody_else() {
        warn("nobody is listening");
        let one = |text: &'static str| {
            listen(async move {
                warn(text);
                tokio::task::yield_now().await;
                warn(text);
                text.len()
            })
        };
        let (a, b) = tokio::join!(one("a"), one("bc"));
        assert_eq!(a, (1, vec!["a".to_string(), "a".into()]));
        assert_eq!(b, (2, vec!["bc".to_string(), "bc".into()]));
    }
}
