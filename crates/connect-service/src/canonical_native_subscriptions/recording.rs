//! Observation may be retried after an ambiguous reply. Match the exact
//! outcome without retaining a publisher, a signed reader or a media handle.
use super::*;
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

enum Original {
    Success(NativeStreamCommitted),
    Unknown(NativeStreamLease),
    NoEffect(NativeStreamNoEffect),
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
            Captured::Success(..) if !described => Original::Unknown(lease),
            Captured::Success(rev, resources) => Original::Success(
                lease
                    .committed(*rev, *resources, bindings)
                    .map_err(|_| DispatchError::Authority)?,
            ),
            Captured::NoEffect(error) => Original::NoEffect(lease.without_effect(
                connect_protocol::Error::new("native-reconciliation-no-effect", &error.to_string()),
            )),
            Captured::Unknown(_) => Original::Unknown(lease),
        };
        let store = runtime.media.store.clone();
        let stop = runtime.stop.clone();
        let listener = self.listener.clone();
        let mut work = runtime.work.lock().map_err(|_| DispatchError::Authority)?;
        runtime.reap_control_work(&mut work);
        work.spawn(async move {
            loop {
                let notice = store.release_notice();
                let saved = match &original {
                    Original::Success(receipt) => store.complete_native_stream(receipt),
                    Original::Unknown(lease) => store.native_stream_attempt_uncertain(lease),
                    Original::NoEffect(receipt) => {
                        store.record_native_stream_without_effect(receipt)
                    }
                };
                let error = match saved {
                    Ok(saved) => {
                        drop(notice);
                        if described {
                            recording.committed();
                        }
                        listener.recorded(&saved);
                        return;
                    }
                    Err(error) => error,
                };
                if error.code == "authority-busy" {
                    // An in-process holder notifies on release.
                    let released = notice.busy();
                    tokio::select! {
                        biased;
                        _ = stop.cancelled() => return,
                        _ = released => {}
                    }
                    continue;
                }
                drop(notice);
                // Other refusals (cross-process SQLite, storage) have no
                // release notification: keep the original recheck.
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                }
            }
        });
        Ok(())
    }
}
