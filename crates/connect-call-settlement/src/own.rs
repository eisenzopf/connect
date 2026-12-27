//! The release of a SIP leg that this server accepted itself and that a crash
//! left uncertain. It is the rule for a lost call of an ended runtime. A leg has
//! no recorded outcome and no ring limit, so the person states what is missing.
use super::{release, Attestation, Call, Outcome, Refused, Release, Request};

/// What the journal knows about the leg.
#[derive(Clone, Copy, Debug)]
pub struct OwnLeg {
    /// The start of this runtime found the leg in the journal, and this runtime
    /// has not worked on it since.
    pub ended_runtime: bool,
    pub uncertain: bool,
    /// Wall-clock seconds at which the dial was handed over.
    pub sent_at: Option<u64>,
    pub released: bool,
}

/// What the caller asks, after the server authenticated it.
#[derive(Clone, Debug)]
pub struct OwnRequest {
    pub authorized: bool,
    /// As in [`Request::original_may_run`].
    pub original_may_run: bool,
    /// A statement about another server. There is none for this leg.
    pub names_other_server: bool,
    /// The person states that nobody is on this call any more and that its
    /// phone can no longer ring.
    pub call_over: bool,
    pub without_ring_limit: bool,
    pub evidence: Attestation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnRefused {
    /// The rule for a lost call refused it.
    Call(Refused),
    NamesOtherServer,
    CallMayRun,
}

/// Decide a release at `now`, in wall-clock seconds. Nothing is sent.
pub fn release_own(leg: &OwnLeg, now: u64, request: OwnRequest) -> Result<Release, OwnRefused> {
    const HERE: &str = "this";
    let call = Call {
        runtime: if leg.ended_runtime { "ended" } else { HERE },
        revision: 0,
        outcome: Outcome::Unknown,
        // A leg that is not uncertain is not lost, like a call never sent.
        sent_at: leg.sent_at.filter(|_| leg.uncertain),
        ring_limit: None,
        retired: false,
        released: leg.released,
    };
    let decided = release(
        &call,
        HERE,
        now,
        Request {
            authorized: request.authorized,
            expected_revision: 0,
            without_ring_limit: request.without_ring_limit,
            original_may_run: request.original_may_run,
            evidence: request.evidence,
        },
    )
    .map_err(OwnRefused::Call)?;
    if request.names_other_server {
        return Err(OwnRefused::NamesOtherServer);
    }
    if !request.call_over {
        return Err(OwnRefused::CallMayRun);
    }
    Ok(decided)
}
