//! One attributed decision that ends the custody of a lost call.
use super::{Attestation, Call, DEFAULT_RING_LIMIT, TRANSACTION_TIMEOUT};
use connect_orchestration::{
    typed::{
        connection_selection::{step, CapacityHold, Event, GuardValues},
        Refusal,
    },
    Effect,
};

/// What the caller asks, after the server authenticated it.
#[derive(Clone, Debug)]
pub struct Request {
    /// Current rights to this exact call, read again when the decision is
    /// written.
    pub authorized: bool,
    pub expected_revision: u64,
    /// The caller knows that this dial carried no ring limit.
    pub without_ring_limit: bool,
    /// This installation is a restored copy, and no operator recorded that the
    /// original is stopped. The original may still be on the call.
    pub original_may_run: bool,
    pub evidence: Attestation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// The same answer as for a call that does not exist. It is given before
    /// anything else about the call is looked at.
    Forbidden,
    /// The call is retired, was never sent, or belongs to this runtime.
    NotLost,
    /// First an operator must record that this copy takes over.
    OriginalMayRun,
    AlreadyReleased,
    StaleRevision,
    /// `without_ring_limit` does not match how the call was dialled.
    RingLimitMismatch,
    /// The phone may still ring. The request can succeed from this second on.
    TooEarly {
        until: u64,
    },
}

/// An accepted decision. Only [`release`] can make one, so a journal writer
/// that asks for this type cannot be reached by a late SIP reply.
///
/// ```compile_fail
/// let forged = connect_call_settlement::Release { at: 0, without_ring_limit: false };
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Release {
    evidence: Attestation,
    without_ring_limit: bool,
    at: u64,
}

impl Release {
    pub fn evidence(&self) -> &Attestation {
        &self.evidence
    }

    /// The dial had no limit of its own and the caller said so.
    pub fn without_ring_limit(&self) -> bool {
        self.without_ring_limit
    }

    pub fn at(&self) -> u64 {
        self.at
    }
}

/// Decide a release at `now`, in wall-clock seconds. It sends nothing and does
/// not show that the far end stopped.
pub fn release(
    call: &Call<'_>,
    current_runtime: &str,
    now: u64,
    request: Request,
) -> Result<Release, Refused> {
    if !request.authorized {
        return Err(Refused::Forbidden);
    }
    let lost = call.lost(current_runtime);
    if !lost {
        return Err(Refused::NotLost);
    }
    if request.original_may_run {
        return Err(Refused::OriginalMayRun);
    }
    if request.expected_revision != call.revision {
        return Err(Refused::StaleRevision);
    }
    if request.without_ring_limit != call.ring_limit.is_none() {
        return Err(Refused::RingLimitMismatch);
    }
    let until = ringing_over(call);
    let facts = GuardValues {
        event_custody_matches_fact_custody: true,
        fact_current_authority: true,
        fact_lost_call: lost,
        event_now: Some(now),
        fact_ringing_deadline: Some(until),
        event_attributed_evidence: true,
        ..GuardValues::default()
    };
    let source = call.state(if call.released {
        CapacityHold::Released
    } else {
        CapacityHold::Unknown
    });
    let (next, row) =
        step(source, Event::CustodyRelease, &facts).map_err(|refusal| match refusal {
            Refusal::GuardRejected("ringingOver") => Refused::TooEarly { until },
            Refusal::OutOfState if call.released => Refused::AlreadyReleased,
            _ => Refused::NotLost,
        })?;
    if next != call.state(CapacityHold::Released)
        || row.effects != [Effect::JournalRecordCustodyRelease]
    {
        return Err(Refused::NotLost);
    }
    Ok(Release {
        evidence: request.evidence,
        without_ring_limit: request.without_ring_limit,
        at: now,
    })
}

/// The first second at which an unanswered phone should have stopped ringing.
pub(super) fn ringing_over(call: &Call<'_>) -> u64 {
    call.sent_at
        .unwrap_or(u64::MAX)
        .saturating_add(call.ring_limit.unwrap_or(DEFAULT_RING_LIMIT))
        .saturating_add(2 * TRANSACTION_TIMEOUT)
}
