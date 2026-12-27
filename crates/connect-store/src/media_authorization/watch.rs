//! Retain only negative lifetime subscriptions, separately from publication
//! and IO custody. A notification only schedules a fresh authority observation.
use super::*;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Wake, Waker},
};

struct Dirty {
    changed: Arc<Event>,
    fired: AtomicBool,
}
impl Wake for Dirty {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if !self.fired.swap(true, Ordering::AcqRel) {
            self.changed.notify(usize::MAX);
        }
    }
}

pub(crate) struct Watch {
    number: u64,
    deadline: Option<Instant>,
    dirty: Arc<Dirty>,
    subscriptions: Vec<Pin<Box<dyn Future<Output = ()> + Send>>>,
}
impl Watch {
    pub(crate) fn listen(&mut self, signal: impl Future<Output = ()> + Send + 'static) {
        let mut signal = Box::pin(signal);
        let waker = Waker::from(self.dirty.clone());
        if signal
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_ready()
        {
            self.dirty.wake_by_ref();
        } else {
            self.subscriptions.push(signal);
        }
    }
    pub(crate) fn deadline(&mut self, unix_seconds: i64) {
        let now = Instant::now();
        let remaining = std::time::UNIX_EPOCH
            .checked_add(Duration::from_secs(unix_seconds.max(0) as u64))
            .and_then(|at| at.duration_since(std::time::SystemTime::now()).ok())
            .unwrap_or_default();
        if let Some(at) = now.checked_add(remaining) {
            self.deadline = Some(self.deadline.map_or(at, |old| old.min(at)));
        }
    }
    pub(crate) fn generation(&mut self, generation: &crate::runtime_membership::Generation) {
        let generation = generation.clone();
        self.listen(async move { generation.invalidated().await });
    }
}

/// An event hands a signal that was never read to its next listener when the
/// signalled one goes. That listener is often the one that has just replaced
/// it, and the worker would then turn for ever on one change. Read every
/// signal once before its subscription goes. All these events signal all of
/// their listeners, so nobody else loses anything by it.
impl Drop for Watch {
    fn drop(&mut self) {
        let mut cx = Context::from_waker(Waker::noop());
        for signal in &mut self.subscriptions {
            let _ = signal.as_mut().poll(&mut cx);
        }
    }
}

impl<T: SnapshotFacts> Slot<T> {
    // Only the owner worker arms subscriptions. A live packet never enters
    // this mutex or polls a watcher. Re-arm after a phase transition even
    // when the original is still valid (for example PENDING -> READY).
    pub(super) fn arm(&self, changed: &Arc<Event>) -> Option<Instant> {
        let mut events = self.events.lock().unwrap_or_else(|p| p.into_inner());
        let Some(current) = self.publication.load_full() else {
            *events = None;
            return None;
        };
        if let Some(watch) = events.as_ref().filter(|watch| {
            current.number == watch.number
                && !watch.dirty.fired.load(Ordering::Acquire)
                && watch.deadline.is_none_or(|at| at > Instant::now())
        }) {
            return watch.deadline;
        }
        let mut watch = Watch::new(changed);
        watch.number = current.number;
        current.prepared.facts.watch(&mut watch);
        // Close the gap after preparation and before first poll, including
        // loss of a Weak offer for which no listener could be installed.
        if !current.current() {
            watch.dirty.wake_by_ref();
        }
        let deadline = watch.deadline;
        // The new subscriptions stand before the old ones are read and
        // dropped, so a change in between reaches them.
        *events = Some(watch);
        deadline
    }
}

impl Watch {
    pub(super) fn new(changed: &Arc<Event>) -> Self {
        Self {
            number: 0,
            deadline: None,
            dirty: Arc::new(Dirty {
                fired: AtomicBool::new(false),
                changed: changed.clone(),
            }),
            subscriptions: Vec::new(),
        }
    }

    pub(super) fn fired(&self) -> bool {
        self.dirty.fired.load(Ordering::Acquire)
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    pub(super) fn arm_refusal(
        &mut self,
        registry: &Registry,
        refused: crate::authority_fences::media_unlock::Source,
    ) -> Result<()> {
        use crate::authority_fences::media_unlock::Source;
        match refused {
            Source::Metadata(signal) => self.listen(signal),
            Source::Changed => self.dirty.wake_by_ref(),
            Source::Failed => return Err(Error::storage()),
            Source::Admission(scope, file) => {
                // The notice is removed after the file unlock. Its sequence
                // change invalidates the attempt even if this turn races it.
                if registry
                    .control
                    .lock()
                    .map_err(|_| Error::storage())?
                    .writers
                    .iter()
                    .any(|writer| writer.scopes.contains(&scope))
                {
                    return Ok(());
                }
                self.listen(registry.unlocks.listen(file, registry.changed.clone())?);
            }
        }
        Ok(())
    }
}
