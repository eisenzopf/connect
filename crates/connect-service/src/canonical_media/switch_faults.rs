//! Faults inside or just after one real media switch, for tests of what the
//! operation says afterwards. Compiled only with test-support.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

/// What happens to the next consultation, return or handoff switch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SwitchFault {
    /// The engine asks for current permission and is refused.
    Refused,
    /// The engine's own call panics before it has changed anything.
    Panics,
    /// The switch happens, and the task that has its answer dies.
    AnswerLost,
}

#[derive(Default)]
pub struct SwitchFaults {
    next: Mutex<Option<SwitchFault>>,
    unsaved: AtomicBool,
    unsavable: AtomicBool,
}
impl SwitchFaults {
    pub fn arm(&self, fault: SwitchFault) {
        assert!(self.next.lock().unwrap().replace(fault).is_none());
    }
    /// True once the armed fault has happened.
    pub fn happened(&self) -> bool {
        self.next.lock().unwrap().is_none()
    }
    /// While true, no outcome of a switch can be saved. Other writes can.
    pub fn hold_outcomes(&self, held: bool) {
        self.unsaved.store(held, Ordering::SeqCst);
    }
    /// From now on the Store refuses every outcome of a switch for good.
    pub fn refuse_outcomes(&self) {
        self.unsavable.store(true, Ordering::SeqCst);
    }
    fn take(&self, wanted: impl Fn(SwitchFault) -> bool) -> Option<SwitchFault> {
        let mut next = self.next.lock().unwrap();
        next.is_some_and(wanted).then(|| next.take()).flatten()
    }
    /// Called by the engine, before its first effect.
    pub(crate) fn inside(&self) -> ControlResult<()> {
        // The guard is gone before the panic, so the next test step can arm.
        match self.take(|fault| fault != SwitchFault::AnswerLost) {
            Some(SwitchFault::Panics) => panic!("armed panic inside the engine"),
            Some(_) => Err(StreamControlError::Authority),
            None => Ok(()),
        }
    }
    pub(crate) fn answered(&self) {
        if self
            .take(|fault| fault == SwitchFault::AnswerLost)
            .is_some()
        {
            panic!("armed loss of the engine's answer");
        }
    }
    pub(crate) fn save(&self) -> connect_protocol::Result<()> {
        if self.unsaved.load(Ordering::SeqCst) {
            return Err(connect_protocol::Error::storage());
        }
        if self.unsavable.load(Ordering::SeqCst) {
            return Err(connect_protocol::Error::new("conflict", "armed refusal"));
        }
        Ok(())
    }
}
