//! Work that takes as long as a pod makes it take, done beside whoever asked.
//!
//! A volume is as large as its pod wrote it. To give, copy or remove one is
//! work for a thread that may block, never for a controller's pass: that
//! would hold every other object, and whoever runs on the same worker. The
//! first who asks sends for it and waits a moment; whoever asks again for the
//! same finds it under way, and one of them takes its answer.
//!
//! It is a thread of its own and none of the runtime's: that one waits for
//! its threads when it ends, and engenho ends when it is told to.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

/// How long whoever sends for one waits. Most volumes are done by then.
const A_MOMENT: Duration = Duration::from_secs(1);

/// How long whoever asks again does: a pass over many is not to wait for each.
const A_LOOK: Duration = Duration::from_millis(20);

/// Errands of one kind under way at once. Whoever comes later asks again.
const AT_ONCE: usize = 128;

/// How many of them are for one namespace: it is not to keep every other
/// waiting for as long as its volumes take.
const FOR_ONE: usize = 8;

/// How long an answer that nobody asks for is kept.
const KEPT: Duration = Duration::from_secs(4 * 3600);

/// Each by its namespace and its key.
type Under<T> = BTreeMap<(String, String), Sent<T>>;

/// When it was sent for, and its answer.
type Sent<T> = (Instant, oneshot::Receiver<T>);

/// The errands of one kind, each by a key of its own.
#[derive(Debug)]
pub struct Errands<T> {
    under_way: Mutex<Under<T>>,
}

impl<T> Default for Errands<T> {
    fn default() -> Self {
        Self {
            under_way: Mutex::default(),
        }
    }
}

impl<T: Send + 'static> Errands<T> {
    /// The answer of the errand `key` of `namespace`, sent for with `work` when
    /// none is under way. `None` while it is, and while there are too many
    /// others, of that namespace or of all.
    ///
    /// # Errors
    ///
    /// There was no thread for it, or it ended without an answer.
    pub async fn run(
        &self,
        namespace: &str,
        key: &str,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Option<Result<T, String>> {
        let (since, waits, mut answer) = match self.known(namespace, key)? {
            Some((since, answer)) => (since, A_LOOK, answer),
            None => {
                let (say, answer) = oneshot::channel();
                let sent = std::thread::Builder::new()
                    .name("errand".to_owned())
                    .spawn(move || {
                        let _ = say.send(work());
                    });
                if let Err(e) = sent {
                    return Some(Err(e.to_string()));
                }
                (Instant::now(), A_MOMENT, answer)
            }
        };
        match tokio::time::timeout(waits, &mut answer).await {
            Ok(done) => Some(done.map_err(|_| "it ended without an answer".to_owned())),
            Err(_) => {
                self.lock()
                    .insert((namespace.to_owned(), key.to_owned()), (since, answer));
                None
            }
        }
    }

    /// The errand `key`, taken out, or `Some(None)` when it may be sent for.
    #[allow(clippy::option_option)]
    fn known(&self, namespace: &str, key: &str) -> Option<Option<Sent<T>>> {
        let mut under_way = self.lock();
        under_way.retain(|_, (since, _)| since.elapsed() < KEPT);
        let known = under_way.remove(&(namespace.to_owned(), key.to_owned()));
        let (mut all, mut its) = (0, 0);
        for ((of, _), (_, answer)) in under_way.iter() {
            if answer.is_empty() {
                all += 1;
                its += usize::from(of == namespace);
            }
        }
        let many = all >= AT_ONCE || its >= FOR_ONE;
        (known.is_some() || !many).then_some(known)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Under<T>> {
        self.under_way
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[tokio::test]
    async fn an_errand_is_done_once_beside_who_asks_and_its_answer_is_taken_once() {
        let errands = Errands::default();
        let times = Arc::new(AtomicU32::new(0));
        let (say, wait) = std::sync::mpsc::channel::<()>();
        let slow = {
            let times = times.clone();
            move || {
                times.fetch_add(1, Ordering::SeqCst);
                let _ = wait.recv();
                7
            }
        };
        let again = || {
            let times = times.clone();
            move || {
                times.fetch_add(1, Ordering::SeqCst);
                8
            }
        };
        assert_eq!(errands.run("ns", "a", slow).await, None, "it is under way");
        assert_eq!(
            errands.run("ns", "b", again()).await,
            Some(Ok(8)),
            "another goes on"
        );
        say.send(()).unwrap();
        assert_eq!(errands.run("ns", "a", again()).await, Some(Ok(7)));
        assert_eq!(times.load(Ordering::SeqCst), 2);
        assert_eq!(
            errands.run("ns", "a", again()).await,
            Some(Ok(8)),
            "and is sent for anew"
        );
    }
    #[tokio::test]
    async fn one_that_ends_without_an_answer_says_so_and_more_than_enough_wait() {
        let errands = Errands::<u8>::default();
        let broken = errands.run("ns", "a", || panic!("as told")).await;
        assert!(broken.unwrap().is_err());
        let mut say = Vec::new();
        let mut send = |namespace: &str, n: usize| {
            let (done, answer) = oneshot::channel();
            say.push(done);
            let key = (namespace.to_owned(), n.to_string());
            errands.lock().insert(key, (Instant::now(), answer));
        };
        for n in 0..FOR_ONE {
            send("slow", n);
        }
        assert_eq!(errands.run("slow", "one more", || 1).await, None);
        let other = errands.run("other", "a", || 7).await;
        assert_eq!(other, Some(Ok(7)), "one namespace keeps no other waiting");
        for n in FOR_ONE..AT_ONCE {
            send(&n.to_string(), n);
        }
        assert_eq!(errands.run("late", "a", || 1).await, None, "enough of all");
        let last = AT_ONCE - 1;
        say.pop().unwrap().send(5).unwrap();
        assert_eq!(errands.run("late", "a", || 1).await, Some(Ok(1)));
        let known = errands
            .run(&last.to_string(), &last.to_string(), || 1)
            .await;
        assert_eq!(known, Some(Ok(5)));
    }
}
