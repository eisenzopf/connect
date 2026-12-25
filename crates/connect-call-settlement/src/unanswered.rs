//! The one release that no person decides: a dial of this very copy that nobody
//! answered, once its phone can no longer ring. It is off for a dial unless the
//! operator had switched it on for that trunk when it was made.
use super::{release::ringing_over, Call, CapacityHold, Outcome, State};
use connect_orchestration::{
    typed::{
        connection_selection::{step, Event, GuardValues},
        Refusal,
    },
    Effect,
};

/// What the journal knows about one lost dial.
#[derive(Clone, Copy, Debug)]
pub struct Dial<'a> {
    pub call: Call<'a>,
    /// An answer is recorded, whatever happened next.
    pub answered: bool,
    /// The dial was made under the rule that no answer is acknowledged before
    /// it is recorded. Without it, a missing answer shows nothing.
    pub answer_stored_first: bool,
    /// The copy that dialled, if the dial names one. Opaque.
    pub dialled_by: Option<&'a str>,
    /// The operator had switched this release on for the trunk.
    pub switched_on: bool,
}

/// Why the dial stays held. A person may still release it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Held {
    SwitchedOff,
    /// Not lost: retired, never sent, or a call of this runtime.
    NotLost,
    /// Its answer is recorded, or might be missing.
    MayBeAnswered,
    /// Its INVITE carried no limit, so nobody knows when it stops ringing.
    NoRingLimit,
    /// Another copy dialled, or nobody knows which one did.
    NotDialledHere,
    /// Allowed from this second on.
    Until(u64),
    AlreadyReleased,
}

/// The server's own decision. Only [`release_unanswered`] can make one, and it
/// is no [`Release`](super::Release): no person stands behind it.
///
/// ```compile_fail
/// let forged = connect_call_settlement::Unanswered { at: 0, ring_limit: 0 };
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unanswered {
    at: u64,
    ring_limit: u64,
}

impl Unanswered {
    pub fn at(&self) -> u64 {
        self.at
    }

    /// The limit that the INVITE carried.
    pub fn ring_limit(&self) -> u64 {
        self.ring_limit
    }
}

/// Decide at `now`, in wall-clock seconds. It sends nothing and keeps the
/// outcome unknown.
pub fn release_unanswered(
    dial: &Dial<'_>,
    this_copy: &str,
    current_runtime: &str,
    now: u64,
) -> Result<Unanswered, Held> {
    let call = &dial.call;
    if !call.lost(current_runtime) {
        return Err(Held::NotLost);
    }
    if !dial.switched_on {
        return Err(Held::SwitchedOff);
    }
    let ring_limit = call.ring_limit.ok_or(Held::NoRingLimit)?;
    let until = ringing_over(call);
    let facts = GuardValues {
        event_custody_matches_fact_custody: true,
        fact_lost_call: true,
        event_now: Some(now),
        fact_ringing_deadline: Some(until),
        fact_unanswered: !dial.answered && dial.answer_stored_first,
        fact_dialled_here: !this_copy.is_empty() && dial.dialled_by == Some(this_copy),
        ..GuardValues::default()
    };
    let source = call.state(if call.released {
        CapacityHold::Released
    } else {
        CapacityHold::Unknown
    });
    let (next, row) = step(source, Event::CustodyReleaseUnanswered, &facts).map_err(|refusal| {
        match refusal {
            Refusal::OutOfState if call.released => Held::AlreadyReleased,
            Refusal::GuardRejected("ringingOver") => Held::Until(until),
            Refusal::GuardRejected("dialledHere") => Held::NotDialledHere,
            // Also a connected call, for which the chart has no such step.
            _ => Held::MayBeAnswered,
        }
    })?;
    let released = State {
        capacity_hold: CapacityHold::Released,
        ..source
    };
    if call.outcome != Outcome::Unknown
        || next != released
        || row.effects != [Effect::JournalRecordCustodyRelease]
    {
        return Err(Held::MayBeAnswered);
    }
    Ok(Unanswered {
        at: now,
        ring_limit,
    })
}
