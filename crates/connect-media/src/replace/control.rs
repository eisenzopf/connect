//! What the media path needs from rvoip participant control, and the test
//! fake. connect-service implements [`ParticipantControl`] over rvoip.
use crate::replace::live::LiveRefusal;
use connect_session_runtime::CutPlan;
use std::collections::BTreeMap;
use std::sync::Mutex;

/// The rvoip participant-control calls the adapter makes (what
/// `RvoipReplaceMedia` needs from `rvoip_core::orchestrator::participant_control`).
pub trait ParticipantControl: Send + Sync + 'static {
    /// Device preparation offer/answer for the new connection.
    fn prepare(&self, original: &str, connection: &str) -> Result<(), LiveRefusal>;
    /// Signed takeover plus route switch for a cut.
    fn takeover(&self, original: &str, plan: &CutPlan) -> Result<(), LiveRefusal>;
    fn discard(&self, original: &str, connection: &str) -> Result<(), LiveRefusal>;
    fn drain(&self, original: &str, connection: &str) -> Result<(), LiveRefusal>;
    fn retire(&self, original: &str, connection: &str) -> Result<(), LiveRefusal>;
    fn fence(&self, original: &str, connection: &str) -> Result<(), LiveRefusal>;
}

/// One recorded participant-control call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlCall {
    pub method: &'static str,
    pub original: String,
    pub target: String,
}

/// Test participant control: records every call and fails the methods it is
/// told to. Replaces `Policy::new(store, 1)` and live rvoip in tests.
#[derive(Default)]
pub struct FakeParticipantControl {
    calls: Mutex<Vec<ControlCall>>,
    fail: Mutex<BTreeMap<&'static str, LiveRefusal>>,
}

impl FakeParticipantControl {
    pub fn calls(&self) -> Vec<ControlCall> {
        self.calls.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Make every later call of `method` fail with `refusal`.
    pub fn fail(&self, method: &'static str, refusal: LiveRefusal) {
        self.fail
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(method, refusal);
    }

    fn call(&self, method: &'static str, original: &str, target: &str) -> Result<(), LiveRefusal> {
        self.calls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(ControlCall {
                method,
                original: original.to_owned(),
                target: target.to_owned(),
            });
        match self
            .fail
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(method)
        {
            Some(refusal) => Err(refusal.clone()),
            None => Ok(()),
        }
    }
}

impl ParticipantControl for FakeParticipantControl {
    fn prepare(&self, original: &str, connection: &str) -> Result<(), LiveRefusal> {
        self.call("prepare", original, connection)
    }
    fn takeover(&self, original: &str, plan: &CutPlan) -> Result<(), LiveRefusal> {
        self.call("takeover", original, &format!("{plan:?}"))
    }
    fn discard(&self, original: &str, connection: &str) -> Result<(), LiveRefusal> {
        self.call("discard", original, connection)
    }
    fn drain(&self, original: &str, connection: &str) -> Result<(), LiveRefusal> {
        self.call("drain", original, connection)
    }
    fn retire(&self, original: &str, connection: &str) -> Result<(), LiveRefusal> {
        self.call("retire", original, connection)
    }
    fn fence(&self, original: &str, connection: &str) -> Result<(), LiveRefusal> {
        self.call("fence", original, connection)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_fake_control_records_calls_and_fails_on_request() {
        let fake = FakeParticipantControl::default();
        assert_eq!(fake.prepare("op-1", "phone"), Ok(()));
        fake.fail("drain", LiveRefusal::Busy);
        assert_eq!(fake.drain("op-1", "laptop"), Err(LiveRefusal::Busy));
        let calls = fake.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].method, "prepare");
        assert_eq!(calls[1].target, "laptop");
    }
}
