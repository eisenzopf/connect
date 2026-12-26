//! An authority observation may fail before a projection has named its
//! scopes. Capture the *refused* file or metadata release at that leaf.
//! Retrying still requires a complete fresh Manager admission.
use super::AuthorityScope;
use connect_protocol::{Error, Result};
use event_listener::{Event, EventListener};
use fs2::FileExt;
use std::{
    cell::RefCell,
    collections::BTreeMap,
    fs::File,
    io,
    os::unix::fs::MetadataExt,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

pub(crate) enum Source {
    Metadata(EventListener),
    Admission(AuthorityScope, File),
    Changed,
    Failed,
}

thread_local! {
    // Active only during the synchronous off-media factory or probe.
    static CAPTURE: RefCell<Option<Option<Source>>> = const { RefCell::new(None) };
}

pub(crate) fn observe<T>(operation: impl FnOnce() -> T) -> (T, Option<Source>) {
    struct Restore(Option<Option<Source>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CAPTURE.with(|slot| slot.replace(self.0.take()));
        }
    }
    let _restore = Restore(CAPTURE.with(|slot| slot.replace(Some(None))));
    let result = operation();
    (result, CAPTURE.with(|slot| slot.take().flatten()))
}

fn refused(source: impl FnOnce() -> Source) {
    let _ = CAPTURE.try_with(|slot| {
        if let Some(capture) = slot.borrow_mut().as_mut() {
            *capture = Some(source());
        }
    });
}

pub(super) fn metadata(released: &crate::wake::Signal, seen: u64) {
    refused(|| {
        let listener = released.listen();
        if released.seen() == seen {
            Source::Metadata(listener)
        } else {
            Source::Changed
        }
    });
}

pub(super) fn admission(scope: impl FnOnce() -> AuthorityScope, file: &File) {
    refused(|| match file.try_clone() {
        Ok(file) => Source::Admission(scope(), file),
        Err(_) => Source::Failed,
    });
}

// Separate from the bounded pool used by control admissions. A long-lived
// foreign reservation must not take those slots away from ordinary callers.
const MAX_WAITERS: usize = 32;
type Identity = (u64, u64);

struct Worker(Arc<Unlocks>);
impl Drop for Worker {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Only a foreign exclusive reservation needs a kernel release edge. Local
/// writers signal after releasing their files. Share one waiter per inode
/// across all refreshes and observations. A killed writer has no Drop hook.
#[derive(Default)]
pub(crate) struct Unlocks {
    parked: Mutex<BTreeMap<Identity, Arc<Event>>>,
    active: AtomicUsize,
    failed: AtomicBool,
}
impl Unlocks {
    pub(crate) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub(crate) fn listen(
        self: &Arc<Self>,
        file: File,
        changed: Arc<Event>,
    ) -> Result<EventListener> {
        let meta = file.metadata().map_err(|_| Error::storage())?;
        let key = (meta.dev(), meta.ino());
        let mut parked = self.parked.lock().map_err(|_| Error::storage())?;
        if let Some(existing) = parked.get(&key) {
            return Ok(existing.listen());
        }
        // Reserve through callback completion, including the interval
        // after an inode leaves the map and a new writer can reserve it.
        self.active
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                (count < MAX_WAITERS).then_some(count + 1)
            })
            .map_err(|_| {
                Error::new(
                    "capacity-exceeded",
                    "Media authority unlock capacity exceeded",
                )
            })?;
        let worker = Worker(self.clone());
        let event = Arc::new(Event::new());
        let listener = event.listen();
        let ready = event.clone();
        // No Store, Manager, SQL connection, media grant or earlier scope
        // crosses this boundary. The failed description has been released
        // by its original caller. Its last duplicate closes before the wake.
        std::thread::Builder::new()
            .name("connect-media-unlock".into())
            .stack_size(128 * 1024)
            .spawn(move || {
                let owner = &worker.0;
                let result = loop {
                    match FileExt::lock_shared(&file) {
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        result => break result,
                    }
                };
                drop(file);
                owner
                    .parked
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&key);
                if result.is_err() {
                    owner.failed.store(true, Ordering::Release);
                    changed.notify(usize::MAX);
                }
                ready.notify(usize::MAX);
            })
            .map_err(|_| Error::storage())?;
        parked.insert(key, event);
        Ok(listener)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use event_listener::Listener;
    use std::time::Duration;

    #[test]
    fn full_unlock_pool_shares_existing_inode_and_refuses_a_distinct_blocker() {
        let unlocks = Arc::new(Unlocks::default());
        let changed = Arc::new(Event::new());
        let mut writers = Vec::new();
        let mut waiting = Vec::new();
        for _ in 0..MAX_WAITERS {
            let writer = tempfile::NamedTempFile::new().unwrap();
            FileExt::try_lock_exclusive(writer.as_file()).unwrap();
            waiting.push(
                unlocks
                    .listen(writer.reopen().unwrap(), changed.clone())
                    .unwrap(),
            );
            writers.push(writer);
        }
        let second = unlocks
            .listen(writers[0].reopen().unwrap(), changed.clone())
            .unwrap();
        assert_eq!(unlocks.active.load(Ordering::Acquire), MAX_WAITERS);
        let other = tempfile::NamedTempFile::new().unwrap();
        FileExt::try_lock_exclusive(other.as_file()).unwrap();
        let refused = unlocks.listen(other.reopen().unwrap(), changed);
        assert!(refused.is_err_and(|e| e.code == "capacity-exceeded"));
        assert_eq!(unlocks.active.load(Ordering::Acquire), MAX_WAITERS);
        drop(writers);
        for listener in waiting.into_iter().chain([second]) {
            assert!(listener.wait_timeout(Duration::from_secs(1)).is_some());
        }
        assert!(unlocks.parked.lock().unwrap().is_empty());
    }

    #[test]
    fn metadata_release_before_registration_or_before_first_poll_is_retained() {
        let released = crate::wake::Signal::new();
        let seen = released.seen();
        released.notify();
        let (_, before) = observe(|| metadata(&released, seen));
        assert!(matches!(before, Some(Source::Changed)));
        let (_, after) = observe(|| metadata(&released, released.seen()));
        let Some(Source::Metadata(listener)) = after else {
            panic!("a held metadata lock needs a listener");
        };
        released.notify();
        assert!(listener.wait_timeout(Duration::from_secs(1)).is_some());
    }
}
