//! Isolated listener fixture. Inject a proven rollback after staging the
//! actual INSERT and signal when the same captured evidence can be retried.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Default)]
pub(super) struct State {
    policy: String,
    issuer: String,
    calls: AtomicUsize,
    fail: AtomicBool,
    rolled_back: CancellationToken,
    resume: CancellationToken,
}

pub struct CodecProbe(Arc<State>);

impl CodecProbe {
    pub fn dispatches(&self) -> usize {
        self.0.calls.load(Ordering::Acquire)
    }

    pub async fn rolled_back(&self) {
        self.0.rolled_back.cancelled().await;
    }

    pub fn release(&self) {
        self.0.resume.cancel();
    }
}

impl Drop for CodecProbe {
    fn drop(&mut self) {
        self.release();
    }
}

impl crate::Service {
    pub fn observe_codec_batch_for_test(
        &self,
        issuer: &str,
        policy: &str,
        rollback: bool,
    ) -> Result<CodecProbe> {
        let host = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let state = Arc::new(State {
            issuer: issuer.into(),
            policy: policy.into(),
            fail: rollback.into(),
            ..Default::default()
        });
        host.codec_book
            .probe
            .set(Arc::downgrade(&state))
            .map_err(|_| Error::storage())?;
        Ok(CodecProbe(state))
    }
}

impl Book {
    fn probe(&self, plan: &Plan) -> Option<Arc<State>> {
        self.probe
            .get()?
            .upgrade()
            .filter(|p| p.policy == plan.policy && p.issuer == plan.owner)
    }
    pub(super) fn dispatched(&self, plan: &Plan) {
        if let Some(probe) = self.probe(plan) {
            probe.calls.fetch_add(1, Ordering::AcqRel);
        }
    }
    pub(super) fn rollback(&self, plan: &Plan) -> Option<Arc<State>> {
        self.probe(plan)
            .filter(|p| p.fail.swap(false, Ordering::AcqRel))
    }
}

impl State {
    pub(super) async fn wait(&self) {
        self.rolled_back.cancel();
        self.resume.cancelled().await;
    }
}
