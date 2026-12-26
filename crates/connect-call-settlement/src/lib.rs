//! What a telephone call lost in a restart still holds, and who may end that.
//!
//! A lost call is one whose INVITE may have left, that was never retired, and
//! that belongs to an earlier runtime. What this installation holds for it is
//! separate from what happened to it: nothing here changes an outcome.
//!
//! The generated chart step decides. The callers supply facts from their own
//! signed journals and write the result there. No SIP message, tag, Call-ID or
//! address is an input, so a late or forged reply has nothing to pass in.
mod copied;
mod evidence;
mod own;
mod release;
#[cfg(test)]
mod tests;
mod unanswered;

pub use copied::{release_copied, CopiedCall, CopyRefused, CopyRelease, CopyRequest};
pub use evidence::{Attestation, InvalidAttestation};
pub use own::{release_own, OwnLeg, OwnRefused, OwnRequest};
pub use release::{release, Refused, Release, Request};
pub use unanswered::{release_unanswered, Dial, Held, Unanswered};

use connect_orchestration::typed::connection_selection::{
    step, CapacityHold, Event, GuardValues, OperationEffect, State,
};

/// How long a phone may ring when its dial recorded no limit, in seconds.
pub const DEFAULT_RING_LIMIT: u64 = 180;
/// SIP's 64*T1 with the default T1. A call gets it twice: once for the retry
/// after an authentication challenge and once for delivery.
pub const TRANSACTION_TIMEOUT: u64 = 32;

/// The recorded outcome of a call that was sent and never retired. The
/// journal reaches a failed or cancelled outcome only by retiring the call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Unknown,
    /// The call was connected.
    Completed,
}

/// The journal's facts about one call. Times are wall-clock seconds.
#[derive(Clone, Copy, Debug)]
pub struct Call<'a> {
    /// The runtime that dialled, from the call itself and not its parent.
    pub runtime: &'a str,
    pub revision: u64,
    pub outcome: Outcome,
    /// When the dial was recorded, just before the INVITE could leave.
    pub sent_at: Option<u64>,
    /// The limit its INVITE carried, if it carried one.
    pub ring_limit: Option<u64>,
    pub retired: bool,
    pub released: bool,
}

impl Call<'_> {
    fn lost(&self, current_runtime: &str) -> bool {
        self.sent_at.is_some()
            && !self.retired
            && !self.runtime.is_empty()
            && !current_runtime.is_empty()
            && self.runtime != current_runtime
    }

    fn state(&self, hold: CapacityHold) -> State {
        State {
            operation_effect: match self.outcome {
                Outcome::Unknown => OperationEffect::Unknown,
                Outcome::Completed => OperationEffect::Applied,
            },
            capacity_hold: hold,
            ..State::default()
        }
    }
}

/// What this installation holds for a lost call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Custody {
    Held,
    Released,
}

/// The journal holds facts that no reviewed rule produces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidRecord;

/// The custody of a call after a start, or none for a call that is not lost.
/// It is a function of the journal alone, so every further start agrees. It
/// asks for no write and no dispatch.
pub fn restart(call: &Call<'_>, current_runtime: &str) -> Result<Option<Custody>, InvalidRecord> {
    if !call.lost(current_runtime) {
        // Only a lost call can have been released.
        return if call.released && !call.retired {
            Err(InvalidRecord)
        } else {
            Ok(None)
        };
    }
    let event = match call.outcome {
        Outcome::Unknown => Event::OperationRestartUnknown,
        Outcome::Completed => Event::OperationRestartConnected,
    };
    let source = call.state(if call.released {
        CapacityHold::Released
    } else {
        CapacityHold::Absent
    });
    let facts = GuardValues {
        event_custody_matches_fact_custody: true,
        fact_lost_call: true,
        ..GuardValues::default()
    };
    let (next, row) = step(source, event, &facts).map_err(|_| InvalidRecord)?;
    if next.operation_effect != source.operation_effect || !row.effects.is_empty() {
        return Err(InvalidRecord);
    }
    match next.capacity_hold {
        CapacityHold::Unknown => Ok(Some(Custody::Held)),
        CapacityHold::Released => Ok(Some(Custody::Released)),
        _ => Err(InvalidRecord),
    }
}
