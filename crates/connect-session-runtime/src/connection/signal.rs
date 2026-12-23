//! The live runtime's entry to the shared signal decision.
use super::ConnectionError;
use crate::RuntimeModel;
use connect_orchestration::typed::signal;
pub use connect_orchestration::typed::signal::{SignalEffect, SignalFacts, SignalIntent};

impl RuntimeModel {
    /// Only installed, usable physical sources enter this service path.
    /// The caller must bind the selected effect to the original source and
    /// retain independent destination authority through physical dispatch.
    pub fn signal(
        self,
        intent: SignalIntent,
        facts: SignalFacts,
    ) -> Result<SignalEffect, ConnectionError> {
        signal::decide(intent, facts).map_err(|_| ConnectionError::WrongState)
    }
}
