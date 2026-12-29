//! What was good when a request came may end while its answer still runs.
//!
//! A watch can last for hours. A machine leaves the system, a key ends, an
//! account is deleted: each of them ends what was opened under it.
//! [`while_good`] asks again for as long as an answer runs.

use std::future::Future;
use std::pin::Pin;
use std::sync::Weak;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, Bytes, HttpBody};
use engenho_store::StoreMesh;
use hyper::body::Frame;

/// How often a credential is asked about while an answer runs.
const ASKED_AGAIN: Duration = Duration::from_secs(5);
/// How long a second look at the newest list of members may take.
const SECOND_LOOK: Duration = Duration::from_secs(2);

/// Who is a member of the system.
#[async_trait::async_trait]
pub trait Members: Send + Sync {
    /// Whether `member` is one.
    async fn has(&self, member: u64) -> bool;
}

/// [`Members`] as the store knows them. This member may be behind, so an
/// answer that somebody is none is asked again of the newest state.
pub struct StoreMembers(pub Weak<StoreMesh>);

#[async_trait::async_trait]
impl Members for StoreMembers {
    async fn has(&self, member: u64) -> bool {
        let Some(store) = self.0.upgrade() else {
            return false;
        };
        if store.is_member(member).await {
            return true;
        }
        match store.linearizable_revision(SECOND_LOOK).await {
            Ok(newest) => {
                store.wait_for_revision(newest, SECOND_LOOK).await;
                store.is_member(member).await
            }
            Err(_) => false,
        }
    }
}

struct Until {
    body: Body,
    ended: Pin<Box<dyn Future<Output = ()> + Send>>,
}

impl HttpBody for Until {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        if self.ended.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Pin::new(&mut self.body).poll_frame(cx)
    }
}

/// `body`, which ends once `good` says no. A body of a known size is sent as
/// it is: it does not outlast the question.
pub fn while_good<F>(body: Body, good: impl Fn() -> F + Send + 'static) -> Body
where
    F: Future<Output = bool> + Send + 'static,
{
    if body.size_hint().exact().is_some() {
        return body;
    }
    let ended = Box::pin(async move {
        loop {
            tokio::time::sleep(ASKED_AGAIN).await;
            if !good().await {
                return;
            }
        }
    });
    Body::new(Until { body, ended })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures::StreamExt as _;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn an_answer_that_runs_ends_with_what_it_was_given_for() {
        let good = Arc::new(AtomicBool::new(true));
        let asked = good.clone();
        let endless = futures::stream::unfold((), |()| async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Some((Ok::<_, std::io::Error>("word\n"), ()))
        });
        let mut said = while_good(Body::from_stream(endless), move || {
            let good = asked.load(Ordering::Relaxed);
            async move { good }
        })
        .into_data_stream();
        for _ in 0..20 {
            assert!(said.next().await.is_some(), "it runs while it is good");
        }
        good.store(false, Ordering::Relaxed);
        let mut after = 0;
        while said.next().await.is_some() {
            after += 1;
        }
        assert!(after <= 5, "{after} words after it ended");
    }

    #[tokio::test]
    async fn an_answer_of_a_known_size_is_sent_whole() {
        let body = while_good(Body::from("all of it"), || async { false });
        let all = axum::body::to_bytes(body, 64).await.unwrap();
        assert_eq!(all, "all of it");
    }
}
