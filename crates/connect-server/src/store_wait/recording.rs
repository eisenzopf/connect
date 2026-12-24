//! Custody of a captured external result. No socket, dispatch permit or
//! provider request is reachable from a recording attempt.
use super::{park, signalled, Parked};
use connect_protocol::Result;
use connect_store::{NativeRecoveryWait, Store, StoreChange, StoreChangeSignal};
use std::cell::Cell;
use std::sync::{Arc, Mutex, Weak};
use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;

/// One weak registration per Store with active captures. The per-installation
/// component limit must never become a limit on simultaneous calls.
pub(crate) struct Progress(pub(crate) watch::Sender<()>);
// A Store commit hook can run on the recording thread before the
// transaction's final outcome is known. A rolled-back write must not wake
// itself or any other recorder. Keep the marker local to this synchronous
// turn and this Store. Other writers keep their own independent signals.
thread_local! {
    static RECORDING: Cell<Option<(usize, bool)>> = const { Cell::new(None) };
}

struct Restore(Option<(usize, bool)>);
impl Drop for Restore {
    fn drop(&mut self) {
        RECORDING.set(self.0);
    }
}

pub(crate) fn recording<T>(
    progress: Option<&Progress>,
    work: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let Some(progress) = progress else {
        return work();
    };
    let key = progress as *const Progress as usize;
    let previous = Restore(RECORDING.replace(Some((key, false))));
    let result = work();
    let hinted = RECORDING.get() == Some((key, true));
    drop(previous);
    if hinted && result.is_ok() {
        progress.committed();
    }
    result
}

impl StoreChangeSignal for Progress {
    fn changed(&self, _: &StoreChange) {}
    fn committed(&self) {
        let key = self as *const Progress as usize;
        if RECORDING.get().is_some_and(|(owner, _)| owner == key) {
            RECORDING.set(Some((key, true)));
            return;
        }
        let _ = self.0.send(());
    }
}

impl Progress {
    fn subscribe(store: &Arc<Store>) -> Option<Arc<Self>> {
        Self::register(store, || Arc::new(Self(watch::channel(()).0))).ok()
    }

    pub(crate) fn register(
        store: &Arc<Store>,
        make: impl FnOnce() -> Arc<Self>,
    ) -> Result<Arc<Self>> {
        type Entry = (Weak<Store>, Weak<Progress>);
        static ACTIVE: Mutex<Vec<Entry>> = Mutex::new(Vec::new());
        let mut active = ACTIVE
            .lock()
            .map_err(|_| connect_protocol::Error::storage())?;
        active.retain(|(s, p)| s.strong_count() != 0 && p.strong_count() != 0);
        let key = Arc::downgrade(store);
        if let Some(progress) =
            active.iter().find_map(
                |(owner, p)| {
                    if key.ptr_eq(owner) {
                        p.upgrade()
                    } else {
                        None
                    }
                },
            )
        {
            return Ok(progress);
        }
        let progress = make();
        let signal: Arc<dyn StoreChangeSignal> = progress.clone();
        store.register_store_changes(&signal)?;
        active.push((key, Arc::downgrade(&progress)));
        Ok(progress)
    }
}

/// Do not let a missing progress source suppress the first record attempt.
/// A notification is a hint to retry that exact capture, never confirmation.
pub(crate) async fn settle<T, W>(
    store: &Arc<Store>,
    stop: &CancellationToken,
    deadline: Option<Instant>,
    mut prepare: impl FnMut() -> W,
) -> Result<T>
where
    W: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    // Register before the first attempt. Registration verifies file identity,
    // so it belongs in the same blocking turn as the write. Retain the strong
    // registration until this capture has settled or has been withdrawn.
    let owner = store.clone();
    let first = prepare();
    let (signal, mut commits, outcome) = tokio::task::spawn_blocking(move || {
        let signal = Progress::subscribe(&owner);
        let commits = signal.as_ref().map(|s| s.0.subscribe());
        let outcome = Store::contended_attempt(|| recording(signal.as_deref(), first));
        (signal, commits, outcome)
    })
    .await
    .map_err(|_| connect_protocol::Error::storage())?;
    let mut initial = Some(outcome);
    let mut kept: Option<NativeRecoveryWait> = None;
    loop {
        let (result, mut wake) = match initial.take() {
            Some(outcome) => outcome,
            None => {
                if let Some(receiver) = commits.as_mut() {
                    receiver.borrow_and_update();
                }
                let progress = signal.clone();
                let work = prepare();
                // A refused writer stays asked for until this try has ended.
                let mut wake = kept.take().unwrap_or_default();
                tokio::task::spawn_blocking(move || {
                    let result = wake.recording(|| recording(progress.as_deref(), work));
                    (result, wake)
                })
                .await
                .map_err(|_| connect_protocol::Error::storage())?
            }
        };
        if signalled(&result, &wake) {
            if park(stop, deadline, &mut wake).await == Parked::Released {
                kept = Some(wake);
                continue;
            }
            return result;
        }
        let Some(receiver) = commits.as_mut() else {
            return result;
        };
        if !result.as_ref().is_err_and(|e| {
            matches!(
                e.code.as_str(),
                "storage-unavailable" | "authority-busy" | "capacity-exceeded"
            )
        }) || deadline.is_some_and(|at| at <= Instant::now())
        {
            return result;
        }
        tokio::select! { biased;
            _ = stop.cancelled() => return result,
            _ = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => return result,
            changed = receiver.changed() => if changed.is_err() { return result; },
        }
    }
}

#[cfg(test)]
pub(crate) fn progress_for_test(store: &Arc<Store>) -> Arc<dyn StoreChangeSignal> {
    Progress::subscribe(store).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_protocol::Error;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn a_vetoed_recording_cannot_signal_itself_or_a_sibling() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize_owned_for_test(&dir.path().join("record.sqlite"), Default::default())
                .unwrap(),
        );
        let progress = Progress::subscribe(&store).unwrap();
        let other = progress.0.subscribe();
        let stop = CancellationToken::new();
        let mut calls = 0;
        let result = settle(
            &store,
            &stop,
            Some(Instant::now() + Duration::from_millis(250)),
            || {
                calls += 1;
                assert_eq!(calls, 1, "a vetoed write restarted its own attempt");
                let progress = progress.clone();
                move || -> Result<()> {
                    // A transaction can announce a change before a final veto.
                    progress.committed();
                    Err(Error::storage())
                }
            },
        )
        .await;
        assert_eq!(result.unwrap_err().code, "storage-unavailable");
        assert_eq!(calls, 1);
        assert!(!other.has_changed().unwrap());
        // A later successful recorder still wakes siblings on this Store.
        recording(Some(&progress), || {
            progress.committed();
            assert!(!other.has_changed().unwrap());
            Ok(())
        })
        .unwrap();
        assert!(other.has_changed().unwrap());
    }

    #[tokio::test]
    async fn captured_pressure_waits_for_commit_or_shutdown_without_ticks() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize_owned_for_test(&dir.path().join("record.sqlite"), Default::default())
                .unwrap(),
        );
        let progress = Progress::subscribe(&store).unwrap();
        // A commit before the first attempt is not a reason to repeat it.
        progress.committed();
        let stop = CancellationToken::new();
        let count = Arc::new(AtomicUsize::new(0));
        let (entered, mut observed) = tokio::sync::mpsc::unbounded_channel();
        let waiter = {
            let store = store.clone();
            let count = count.clone();
            let shutdown = stop.clone();
            tokio::spawn(async move {
                settle(&store, &shutdown, None, || {
                    let count = count.clone();
                    let entered = entered.clone();
                    move || -> Result<()> {
                        let n = count.fetch_add(1, Ordering::SeqCst);
                        entered.send(n).unwrap();
                        Err(Error::storage())
                    }
                })
                .await
            })
        };
        for expected in 0..2 {
            let call = tokio::time::timeout(Duration::from_secs(2), observed.recv())
                .await
                .unwrap();
            assert_eq!(call, Some(expected));
            assert!(
                tokio::time::timeout(Duration::from_millis(100), observed.recv())
                    .await
                    .is_err()
            );
            if expected == 0 {
                progress.committed();
            }
        }
        stop.cancel();
        let result = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.unwrap_err().code, "storage-unavailable");
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    /// Audio renews its reads all the time. A refused save must stay asked for
    /// until its next try has ended, or audio takes the lock again before it.
    #[tokio::test]
    async fn a_refused_save_stays_asked_for_until_its_next_try_has_ended() {
        use connect_store::{AuthorityMode, AuthorityScope};
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize_owned_for_test(&dir.path().join("record.sqlite"), Default::default())
                .unwrap(),
        );
        let scope = |mode| [AuthorityScope::identity("save", mode).unwrap()];
        let read = store.try_acquire_authority(&scope(AuthorityMode::Read));
        let mut read = Some(read.unwrap());
        let (tried, mut tries) = tokio::sync::mpsc::unbounded_channel();
        let waiter = {
            let store = store.clone();
            tokio::spawn(async move {
                let stop = CancellationToken::new();
                settle(&store, &stop, None, || {
                    let (store, tried) = (store.clone(), tried.clone());
                    let write = scope(AuthorityMode::Write);
                    move || {
                        store.waiting_writer_for_test(&write, |asking| {
                            tried.send(asking).unwrap();
                        })
                    }
                })
                .await
            })
        };
        let mut next = async || {
            let next = tokio::time::timeout(Duration::from_secs(5), tries.recv());
            next.await.expect("the save never got its turn")
        };
        assert_eq!(next().await, Some(0));
        tokio::time::timeout(Duration::from_secs(5), async {
            while store.waiting_writers_for_test() == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the refused save did not ask");
        read.take();
        assert_eq!(next().await, Some(1), "the request ended before the try");
        waiter.await.unwrap().unwrap();
        assert_eq!(next().await, None, "one release, one more try");
        assert_eq!(store.waiting_writers_for_test(), 0);
    }

    #[tokio::test]
    async fn unmounted_capture_returns_original_failure_without_an_unowned_retry() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(&dir.path().join("record.sqlite"), Default::default()).unwrap(),
        );
        let stop = CancellationToken::new();
        let mut calls = 0;
        let result = settle(
            &store,
            &stop,
            Some(Instant::now() + Duration::from_secs(1)),
            || {
                calls += 1;
                assert_eq!(calls, 1);
                move || -> Result<()> { Err(Error::new("capacity-exceeded", "original capacity")) }
            },
        )
        .await;
        assert_eq!(result.unwrap_err().code, "capacity-exceeded");
        assert_eq!(calls, 1);
    }
}
