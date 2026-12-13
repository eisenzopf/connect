//! What the media path needs from rvoip participant control, and the test
//! fake. connect-service implements [`ParticipantControl`] over rvoip.
//!
//! C1 preparation drives attach, plan/activate, preroll and observe through
//! its step machine's `Action`s (`CoreAttach`, `PlanActivation`,
//! `CoreActivate`, `PrepareEndpoint`, `CoreObserve`); the adapter answers
//! each with one call here and reports the result back. [`Plan`],
//! [`ControlError`], [`Revisions`] and [`Confirmation`] are the values
//! those reports carry.
use crate::replace::live::LiveRefusal;
use connect_session_runtime::CutPlan;
use std::collections::BTreeMap;
use std::sync::Mutex;

/// A Core activation plan, reduced to the one fact preparation decides on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// Core's strict muted-endpoint preparation singleton: advances only the
    /// dormant candidate and may be retried while Core's metadata is busy.
    pub muted_only: bool,
}

/// A refused Core call, reduced to what preparation decides on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlError {
    /// Core's metadata try-lock was busy. Before publication this is safe to
    /// retry with fresh authority.
    MetadataBusy,
    /// Anything else. The label is for diagnostics only.
    Refused(&'static str),
}

/// Revisions Core reported for each connection the activation committed:
/// (before, after) per runtime connection ID.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Revisions {
    pub by_connection: BTreeMap<String, (u64, u64)>,
}

/// The endpoint confirmation Core reports for the media-observed event.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Confirmation {
    /// Nothing more is required: the endpoint decoded this challenge's media.
    #[default]
    NotRequired,
    /// Still pending; keep waiting.
    Pending,
}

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
    /// Attach the staged replacement under the current read (C1
    /// `CoreAttach`).
    fn attach(&self, original: &str, connection: &str) -> Result<(), ControlError>;
    /// Plan the staged replacement's activation, with no read held (C1
    /// `PlanActivation`).
    fn plan(&self, original: &str, connection: &str) -> Result<Plan, LiveRefusal>;
    /// Run `plan` and return the revisions it committed (C1 `CoreActivate`).
    fn activate(
        &self,
        original: &str,
        connection: &str,
        plan: Plan,
    ) -> Result<Revisions, ControlError>;
    /// Audience observation, public video reservation and the private video
    /// and audio prerolls (C1 `PrepareEndpoint`). The preparation lease is
    /// the owner's, not Core's.
    fn preroll(&self, original: &str, connection: &str) -> Result<(), LiveRefusal>;
    /// Capture and observe the media-observed endpoint event (C1
    /// `CoreObserve`).
    fn observe(&self, original: &str, connection: &str) -> Result<Confirmation, ControlError>;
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
    refuse: Mutex<BTreeMap<&'static str, ControlError>>,
    planned: Mutex<Plan>,
    revisions: Mutex<Revisions>,
    confirmation: Mutex<Confirmation>,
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

    /// Make every later `attach`, `activate` or `observe` fail with `error`.
    pub fn refuse(&self, method: &'static str, error: ControlError) {
        self.refuse
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(method, error);
    }

    /// What later `plan`, `activate` and `observe` calls answer.
    pub fn answer(&self, plan: Plan, revisions: Revisions, confirmation: Confirmation) {
        *self.planned.lock().unwrap_or_else(|p| p.into_inner()) = plan;
        *self.revisions.lock().unwrap_or_else(|p| p.into_inner()) = revisions;
        *self.confirmation.lock().unwrap_or_else(|p| p.into_inner()) = confirmation;
    }

    fn core(&self, method: &'static str, original: &str, target: &str) -> Result<(), ControlError> {
        let _ = self.call(method, original, target);
        match self
            .refuse
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(method)
        {
            Some(error) => Err(*error),
            None => Ok(()),
        }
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
    fn attach(&self, original: &str, connection: &str) -> Result<(), ControlError> {
        self.core("attach", original, connection)
    }
    fn plan(&self, original: &str, connection: &str) -> Result<Plan, LiveRefusal> {
        self.call("plan", original, connection)?;
        Ok(*self.planned.lock().unwrap_or_else(|p| p.into_inner()))
    }
    fn activate(
        &self,
        original: &str,
        connection: &str,
        plan: Plan,
    ) -> Result<Revisions, ControlError> {
        self.core("activate", original, &format!("{connection} {plan:?}"))?;
        Ok(self
            .revisions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone())
    }
    fn preroll(&self, original: &str, connection: &str) -> Result<(), LiveRefusal> {
        self.call("preroll", original, connection)
    }
    fn observe(&self, original: &str, connection: &str) -> Result<Confirmation, ControlError> {
        self.core("observe", original, connection)?;
        Ok(*self.confirmation.lock().unwrap_or_else(|p| p.into_inner()))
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

    #[test]
    fn the_fake_control_answers_the_preparation_calls() {
        let fake = FakeParticipantControl::default();
        assert_eq!(fake.attach("op-1", "phone"), Ok(()));
        assert_eq!(fake.plan("op-1", "phone"), Ok(Plan::default()));
        let revisions = Revisions {
            by_connection: BTreeMap::from([("phone".to_owned(), (3, 4))]),
        };
        let muted = Plan { muted_only: true };
        fake.answer(muted, revisions.clone(), Confirmation::Pending);
        assert_eq!(fake.plan("op-1", "phone"), Ok(muted));
        assert_eq!(fake.activate("op-1", "phone", muted), Ok(revisions));
        assert_eq!(fake.preroll("op-1", "phone"), Ok(()));
        assert_eq!(fake.observe("op-1", "phone"), Ok(Confirmation::Pending));
        fake.refuse("activate", ControlError::MetadataBusy);
        assert_eq!(
            fake.activate("op-1", "phone", muted),
            Err(ControlError::MetadataBusy)
        );
        fake.fail("preroll", LiveRefusal::Stale);
        assert_eq!(fake.preroll("op-1", "phone"), Err(LiveRefusal::Stale));
        let methods: Vec<_> = fake.calls().iter().map(|c| c.method).collect();
        assert_eq!(
            methods,
            ["attach", "plan", "plan", "activate", "preroll", "observe", "activate", "preroll"]
        );
    }
}
