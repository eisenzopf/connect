//! Save what the media engine already answered. The answer exists only here
//! until the Store has it, so a busy or full Store never ends the attempt.
//! Nothing in this file can reach the engine again.
use crate::{
    canonical_consultation::{store_call, MovementWait},
    canonical_runtime::Runtime,
};
use connect_protocol::{Error, Result};
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;

/// How long a stopping server still asks. The drain waits three seconds for
/// these workers. A restart finishes an unsaved original as `unknown`.
const LAST_RECORDING: Duration = Duration::from_secs(2);

/// The originals whose outcome is being recorded now. A status request for one
/// of them, or a refused end of a Session, asks its Store again. That covers a
/// repaired disk on a server where nothing else writes.
#[derive(Default)]
pub(crate) struct Recordings(Mutex<HashMap<String, Arc<Notify>>>);

struct Waiting<'a> {
    all: &'a Recordings,
    record: &'a str,
    asked: Arc<Notify>,
}
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut all = self.all.0.lock().unwrap_or_else(|p| p.into_inner());
        if all
            .get(self.record)
            .is_some_and(|current| Arc::ptr_eq(current, &self.asked))
        {
            all.remove(self.record);
        }
    }
}

impl Recordings {
    fn wait<'a>(&'a self, record: &'a str) -> Waiting<'a> {
        let asked = Arc::new(Notify::new());
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(record.to_owned(), asked.clone());
        Waiting {
            all: self,
            record,
            asked,
        }
    }
    /// One stored permit, so a request between an attempt and its wait counts.
    fn ask(&self, record: &str) {
        if let Some(asked) = self.0.lock().unwrap_or_else(|p| p.into_inner()).get(record) {
            asked.notify_one();
        }
    }

    fn ask_all(&self) {
        for asked in self.0.lock().unwrap_or_else(|p| p.into_inner()).values() {
            asked.notify_one();
        }
    }

    /// Repeat one idempotent record call while the Store cannot take it.
    /// Another holder's release, a later commit or a status request for this
    /// original brings the next try. There is no timer.
    pub(crate) async fn keep<T, F, Fut>(
        &self,
        record: &str,
        mut changes: MovementWait<'_>,
        stop: &CancellationToken,
        mut call: F,
    ) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let waiting = self.wait(record);
        let mut last: Option<Instant> = None;
        loop {
            changes.arm()?;
            let error = match changes.turn(call()).await {
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "authority-busy" | "storage-unavailable" | "capacity-exceeded"
                    ) =>
                {
                    error
                }
                result => return result,
            };
            tokio::select! { biased;
                _ = stop.cancelled(), if last.is_none() => {
                    last = Some(Instant::now() + LAST_RECORDING);
                }
                _ = async {
                    match last {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => return Err(error),
                _ = waiting.asked.notified() => {}
                _ = changes.changed(error.code != "capacity-exceeded") => {}
            }
        }
    }
}

impl Runtime {
    /// `keep` for one blocking Store call.
    pub(crate) async fn keep_recording<T, W>(
        &self,
        record: &str,
        mut prepare: impl FnMut() -> W,
    ) -> Result<T>
    where
        W: FnOnce(&connect_store::Store) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        self.recordings
            .keep(
                record,
                MovementWait::new(&self.media.store),
                &self.stop,
                || {
                    let store = self.media.store.clone();
                    let work = prepare();
                    #[cfg(feature = "test-support")]
                    let faults = self.media.switch_faults.clone();
                    store_call(move || {
                        #[cfg(feature = "test-support")]
                        faults.save()?;
                        work(&store)
                    })
                },
            )
            .await
    }

    /// Somebody asked how an unfinished original ended.
    pub(crate) fn ask_recording(&self, record: &str) {
        self.recordings.ask(record);
    }

    /// A switch that waits to be saved keeps its Session's next revision, so
    /// the end of that Session was refused as stale. Save it before the caller
    /// reads the Session again.
    pub(crate) fn ask_after_refused_end<T>(&self, end: Result<T>) -> Result<T> {
        end.inspect_err(|error| {
            if error.code == "conflict" {
                self.recordings.ask_all();
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn full() -> Error {
        Error::new("capacity-exceeded", "Original journal full")
    }

    #[tokio::test]
    async fn an_outcome_is_kept_through_temporary_recording_pressure() {
        let calls = AtomicUsize::new(0);
        Recordings::default()
            .keep(
                "original",
                MovementWait::Inject(true),
                &CancellationToken::new(),
                || {
                    std::future::ready(match calls.fetch_add(1, Ordering::SeqCst) {
                        0 => Err(Error::new("authority-busy", "Original reader drains")),
                        1 => Err(Error::storage()),
                        2 => Err(full()),
                        _ => Ok(()),
                    })
                },
            )
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_request_that_needs_this_original_repeats_a_quiet_recording() {
        let recordings = Recordings::default();
        let calls = AtomicUsize::new(0);
        let stop = CancellationToken::new();
        let recording = recordings.keep("original", MovementWait::Inject(false), &stop, || {
            let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
            std::future::ready(if first { Err(Error::storage()) } else { Ok(()) })
        });
        tokio::pin!(recording);
        // Hours pass, and somebody asks about another original.
        for _ in 0..2 {
            assert!(
                tokio::time::timeout(Duration::from_secs(7200), &mut recording)
                    .await
                    .is_err()
            );
            recordings.ask("another");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        recordings.ask("original");
        recording.await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        // The refused end of a Session asks for everything that waits.
        let recording = recordings.keep("original", MovementWait::Inject(false), &stop, || {
            let third = calls.fetch_add(1, Ordering::SeqCst) == 2;
            std::future::ready(if third { Err(Error::storage()) } else { Ok(()) })
        });
        tokio::pin!(recording);
        assert!(
            tokio::time::timeout(Duration::from_secs(7200), &mut recording)
                .await
                .is_err()
        );
        recordings.ask_all();
        recording.await.unwrap();
        assert!(recordings.0.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_stopping_server_asks_again_and_then_gives_up_within_its_drain() {
        for saved in [false, true] {
            let stop = CancellationToken::new();
            let calls = AtomicUsize::new(0);
            let started = Instant::now();
            let result: Result<()> = Recordings::default()
                .keep("original", MovementWait::Inject(false), &stop, || {
                    let again = calls.fetch_add(1, Ordering::SeqCst) > 0;
                    stop.cancel();
                    std::future::ready(if saved && again { Ok(()) } else { Err(full()) })
                })
                .await;
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            if saved {
                result.unwrap();
            } else {
                assert_eq!(result.unwrap_err().code, "capacity-exceeded");
                assert_eq!(started.elapsed(), LAST_RECORDING);
            }
        }
    }

    #[tokio::test]
    async fn a_definite_refusal_is_not_repeated() {
        let calls = AtomicUsize::new(0);
        let result: Result<()> = Recordings::default()
            .keep(
                "original",
                MovementWait::Inject(true),
                &CancellationToken::new(),
                || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    std::future::ready(Err(Error::forbidden()))
                },
            )
            .await;
        assert_eq!(result.unwrap_err().code, "forbidden");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
