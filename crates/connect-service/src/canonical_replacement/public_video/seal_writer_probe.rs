//! Opt-in rendezvous on the original post-Ready control writer. No media state is changed.
use super::*;
use std::sync::{Condvar, Mutex, Weak};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct State {
    deferred: CancellationToken,
    exited: CancellationToken,
    released: Mutex<bool>,
    wake: Condvar,
    verified: AtomicBool,
}

pub struct OriginalVideoSealWriter {
    state: Arc<State>,
}

impl State {
    pub(super) fn observe_restored_deferral(&self) {
        self.deferred.cancel();
    }

    fn release(&self) {
        *self.released.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.wake.notify_one();
    }
}

impl OriginalVideoSealWriter {
    /// Fires only after the real seal returned the confirmed restored-original outcome.
    pub async fn deferred(&self) {
        self.state.deferred.cancelled().await;
    }

    pub async fn release_and_verify(&self) -> Result<()> {
        self.state.release();
        self.state.exited.cancelled().await;
        self.state
            .verified
            .load(Ordering::Acquire)
            .then_some(())
            .ok_or_else(Error::forbidden)
    }
}

impl Drop for OriginalVideoSealWriter {
    fn drop(&mut self) {
        self.state.release();
    }
}

impl crate::Service {
    pub fn arm_original_video_seal_writer_for_test(
        &self,
        operation: &str,
    ) -> Result<OriginalVideoSealWriter> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::forbidden)?;
        let root = runtime.public_video_probe_root(operation)?;
        let p = &root.public_video;
        if !p.required()
            || p.ready.get().is_some()
            || root.handle.is_committed()
            || root.handle.cancellation().is_cancelled()
            || runtime.stop.is_cancelled()
            || tokio::time::Instant::now() >= root.deadline
        {
            return Err(Error::forbidden());
        }
        let state = Arc::new(State::default());
        p.seal_writer_probe
            .set(Arc::downgrade(&state))
            .map_err(|_| Error::forbidden())?;
        Ok(OriginalVideoSealWriter { state })
    }
}

impl Runtime {
    pub(super) async fn start_incumbent_writer_probe(
        &self,
        root: &Arc<PreparedReplacement>,
    ) -> Result<Option<Arc<State>>> {
        let Some(state) = root
            .public_video
            .seal_writer_probe
            .get()
            .and_then(Weak::upgrade)
        else {
            return Ok(None);
        };
        if root.public_video.ready.get().is_none()
            || !root
                .public_video
                .ready_readers_released
                .load(Ordering::Acquire)
        {
            return Err(Error::forbidden());
        }
        let core = self.core.clone();
        let handle = root.handle.clone();
        let until = root.deadline;
        let writer = state.clone();
        let (entered, acquired) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let result =
                core.with_staged_replacement_video_source_metadata_for_test(&handle, || {
                    // This callback runs after the original state writer is acquired.
                    // Its peer-side route count is observed under the incumbent test hook.
                    let released = writer.released.lock().unwrap_or_else(|e| e.into_inner());
                    if entered.send(()).is_err() {
                        return false;
                    }
                    let (released, _) = writer
                        .wake
                        .wait_timeout_while(
                            released,
                            until.saturating_duration_since(tokio::time::Instant::now()),
                            |released| !*released,
                        )
                        .unwrap_or_else(|e| e.into_inner());
                    *released && tokio::time::Instant::now() < until
                });
            writer.verified.store(
                matches!(result, Ok((true, before, after)) if before == after),
                Ordering::Release,
            );
            writer.exited.cancel();
        });
        tokio::time::timeout_at(until, acquired)
            .await
            .map_err(|_| Error::forbidden())?
            .map_err(|_| Error::forbidden())?;
        Ok(Some(state))
    }
}
