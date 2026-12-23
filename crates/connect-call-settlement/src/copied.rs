//! A call that another copy of this installation accepted, held after a backup
//! was restored. The original may still be on the call or dial it later, so no
//! time that passes here proves anything. A person says that the original is
//! stopped or no longer has the call, or an operator already recorded that. In
//! either case the person also says that the call itself is over.
use super::{Attestation, CapacityHold, OperationEffect, State};
use connect_orchestration::{
    typed::{
        connection_selection::{step, Event, GuardValues},
        Refusal,
    },
    Effect,
};

/// The journal's facts about one held call. Copies are opaque names.
#[derive(Clone, Copy, Debug)]
pub struct CopiedCall<'a> {
    /// The copy that accepted the call, if the call names one.
    pub accepted_by: Option<&'a str>,
    /// Its outcome is uncertain and it still holds its Conversation, or did
    /// until it was released.
    pub uncertain: bool,
    pub released: bool,
}

/// What the caller asks, after the server authenticated it.
#[derive(Clone, Debug)]
pub struct CopyRequest {
    /// Current rights to this exact call.
    pub authorized: bool,
    /// The person states that the original is stopped or no longer has the call.
    pub original_stopped: bool,
    /// An operator recorded, for this exact copy, that the original is stopped.
    /// Every backup and restore clears that record, so it is always newer than
    /// the calls that this copy brought with it.
    pub taken_over: bool,
    /// The person states that the call has ended or that its phone can no
    /// longer ring. A carrier can keep a call up after the server stopped, so
    /// neither field above says this.
    pub call_over: bool,
    /// The caller knows that the call does not name the copy that accepted it,
    /// and that `original_stopped` speaks for every server that may have.
    pub accepted_by_unknown: bool,
    pub evidence: Attestation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyRefused {
    /// The same answer as for a call that does not exist. It is given before
    /// anything else about the call is looked at.
    Forbidden,
    /// The call does not name its copy and the caller did not accept that, or
    /// this copy does not know its own name.
    IdentityInDoubt,
    /// `accepted_by_unknown` was said of a call that does name its copy.
    AcceptedByKnown,
    /// This copy accepted the call itself.
    AcceptedHere,
    /// Its outcome is known, or a provider read may still settle it.
    NotUncertain,
    AlreadyReleased,
    OriginalNotStopped,
    /// The carrier may still have the call.
    CallMayRun,
}

/// An accepted decision. Only [`release_copied`] can make one, and it cannot
/// stand in for the release of a call this installation lost itself.
///
/// ```compile_fail
/// let forged = connect_call_settlement::CopyRelease { evidence: todo!() };
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CopyRelease {
    evidence: Attestation,
}

impl CopyRelease {
    pub fn evidence(&self) -> &Attestation {
        &self.evidence
    }
}

/// Decide the release of a call another copy accepted. It sends nothing, and
/// this copy may never dial or end the call because of it.
pub fn release_copied(
    call: &CopiedCall<'_>,
    this_copy: &str,
    request: CopyRequest,
) -> Result<CopyRelease, CopyRefused> {
    if !request.authorized {
        return Err(CopyRefused::Forbidden);
    }
    let accepted_by = call.accepted_by.filter(|copy| !copy.is_empty());
    if this_copy.is_empty() || (accepted_by.is_none() && !request.accepted_by_unknown) {
        return Err(CopyRefused::IdentityInDoubt);
    }
    if accepted_by.is_some() && request.accepted_by_unknown {
        return Err(CopyRefused::AcceptedByKnown);
    }
    if !call.uncertain {
        return Err(CopyRefused::NotUncertain);
    }
    let facts = GuardValues {
        event_custody_matches_fact_custody: true,
        fact_current_authority: true,
        fact_accepted_elsewhere: accepted_by != Some(this_copy),
        // The record speaks for the copy that a call names, not for an
        // unnamed server.
        event_original_stopped: request.original_stopped
            || (request.taken_over && accepted_by.is_some()),
        event_call_over: request.call_over,
        event_attributed_evidence: true,
        ..GuardValues::default()
    };
    let state = |capacity_hold| State {
        operation_effect: OperationEffect::Unknown,
        capacity_hold,
        ..State::default()
    };
    let source = state(if call.released {
        CapacityHold::Released
    } else {
        CapacityHold::Unknown
    });
    let (next, row) =
        step(source, Event::CustodyReleaseCopy, &facts).map_err(|refusal| match refusal {
            Refusal::GuardRejected("originalStopped") => CopyRefused::OriginalNotStopped,
            Refusal::GuardRejected("callOver") => CopyRefused::CallMayRun,
            Refusal::OutOfState if call.released => CopyRefused::AlreadyReleased,
            _ => CopyRefused::AcceptedHere,
        })?;
    if next != state(CapacityHold::Released) || row.effects != [Effect::JournalRecordCustodyRelease]
    {
        return Err(CopyRefused::NotUncertain);
    }
    Ok(CopyRelease {
        evidence: request.evidence,
    })
}
