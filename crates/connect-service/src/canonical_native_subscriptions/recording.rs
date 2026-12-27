//! Observation may be retried after an ambiguous reply. Match the exact
//! outcome without retaining a publisher, a signed reader or a media handle.
use super::*;
use crate::canonical_native_streams::CapturedStreamOutcome;
use connect_protocol::native_streams::CodecBinding;

#[derive(PartialEq)]
pub(super) enum Captured {
    Success(u64, bool),
    Unknown(NativeOfferError),
    NoEffect(NativeOfferError),
}

impl Captured {
    pub(super) fn new(
        result: &Result<NativeSubscriptionOutcome, NativeOfferError>,
        no_effect: bool,
    ) -> Self {
        match result {
            Ok(out) => Self::Success(out.revision, out.resources_changed),
            Err(error) if no_effect => Self::NoEffect(*error),
            Err(error) => Self::Unknown(*error),
        }
    }
}

pub(super) struct Recording {
    pub(super) captured: Captured,
    done: AtomicBool,
    ready: Arc<tokio::sync::Notify>,
}

impl Recording {
    pub(super) fn new(captured: Captured) -> Self {
        Self {
            captured,
            done: AtomicBool::new(false),
            ready: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub(super) fn committed(&self) {
        self.done.store(true, Ordering::Release);
        // One observer per physical port. Remember a completion between its
        // state check and its first poll.
        self.ready.notify_one();
    }

    pub(super) fn pending(&self) -> Option<Arc<tokio::sync::Notify>> {
        // A journaled uncertainty never authorizes another adapter attempt.
        (!self.done.load(Ordering::Acquire) || matches!(self.captured, Captured::Unknown(_)))
            .then(|| self.ready.clone())
    }

    pub(super) fn acknowledge(&self, captured: &Captured) -> Result<(), DispatchError> {
        if captured != &self.captured {
            return Err(DispatchError::Authority);
        }
        if !self.done.load(Ordering::Acquire) || matches!(captured, Captured::Unknown(_)) {
            return Err(DispatchError::SubmissionUnknown);
        }
        Ok(())
    }
}

impl Policy {
    pub(super) fn capture(
        &self,
        runtime: &Arc<Runtime>,
        lease: Lease,
        recording: Arc<Recording>,
        bindings: Option<Vec<CodecBinding>>,
    ) -> Result<(), DispatchError> {
        let lease = match lease {
            Lease::Session(observer) => return session::capture(observer, recording, bindings),
            Lease::Store(lease) => lease,
        };
        // An effect without its complete description is journaled as uncertain,
        // and its observation is never acknowledged as settled.
        let described = !matches!(recording.captured, Captured::Success(..)) || bindings.is_some();
        let original = match &recording.captured {
            Captured::Success(..) if !described => CapturedStreamOutcome::Uncertain(lease),
            Captured::Success(rev, resources) => CapturedStreamOutcome::Committed(
                lease
                    .committed(*rev, *resources, bindings)
                    .map_err(|_| DispatchError::Authority)?,
            ),
            Captured::NoEffect(error) => CapturedStreamOutcome::NoEffect(lease.without_effect(
                connect_protocol::Error::new("native-reconciliation-no-effect", &error.to_string()),
            )),
            Captured::Unknown(_) => CapturedStreamOutcome::Uncertain(lease),
        };
        let store = runtime.media.store.clone();
        let stop = runtime.stop.clone();
        let listener = self.listener.clone();
        let mut work = runtime.work.lock().map_err(|_| DispatchError::Authority)?;
        runtime.reap_control_work(&mut work);
        work.spawn(runtime.drive_admitted(async move {
            // Contention waits for the holder's release, unavailable storage
            // for the next commit. A permanent refusal ends this worker and
            // leaves the started command to the Store's own recovery.
            if let Some(saved) = original.settled(&store, &stop).await {
                if described {
                    recording.committed();
                }
                listener.recorded(&saved);
            }
        }));
        Ok(())
    }
}
