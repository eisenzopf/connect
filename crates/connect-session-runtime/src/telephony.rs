//! SIP legs as a Connection transport, the Call-ID index and SIP consult
//! candidates.
//!
//! A SIP leg is the transport of one Connection: the Connection book keeps
//! the Connection's identity and lineage, this book keeps what only a phone
//! call has (Call-ID, the INVITE's external effect, the answer and its
//! parent call). It replaces what SQLite holds today in `sip_legs`,
//! `initial_telephone_operations`, `initial_telephone_answers`,
//! `telephone_connection_lifetimes` and `sip_consultation_reservations`.
//!
//! Live state only: nothing here is stored. Durable results leave as
//! [`Record`] values inside [`TelephonyEffect::Durable`] for the durable
//! store's ordered writer:
//!
//! - an outbound INVITE is preceded by [`Record::EffectBegun`] (the effect
//!   row committed as submitting) and is sent only after
//!   [`SipLegs::begun`] reports that commit. This is call setup, not
//!   established media, so the wait is allowed (ruling 5.1);
//! - the effect is settled once, [`Record::EffectSettled`];
//! - an answered leg writes [`Record::CallAnswered`] once and
//!   [`Record::CallEnded`] once, each answered leg linked to its parent call
//!   (ruling 5.3). A running call writes nothing;
//! - inbound admission is not an operation: it is in memory only and the
//!   Call-ID absorbs retransmits (ruling 5.2).
//!
//! A peer's BYE (or CANCEL) is a confirmed absence in every phase: the leg
//! ends and its records settle without waiting for anything else. A leg
//! ended by the peer while its admission is still in flight never leaves an
//! unconfirmed teardown behind (the old path's drain failure, classified in
//! `.local/wait-tests/p3-progress.txt`).
//!
//! Every method is one bounded step: hash lookups and a constant number of
//! effects. Nothing depends on how many legs or Sessions are resident.
use crate::connection::{EndpointId, RuntimeConnectionId};
use crate::host::Lane;
use crate::ids::{ConnectionId, InvalidId, OriginalId, ParticipantId, MAX_ID_BYTES};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::hash::Hash;

macro_rules! bounded_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(Box<str>);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, InvalidId> {
                let value = value.into();
                if value.is_empty() || value.len() > MAX_ID_BYTES {
                    return Err(InvalidId);
                }
                Ok(Self(value.into_boxed_str()))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl std::borrow::Borrow<str> for $name {
            fn borrow(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

bounded_id!(
    /// A SIP dialog's Call-ID: planned before the INVITE (outbound) or taken
    /// from the request (inbound).
    CallId
);
bounded_id!(
    /// The durable external effect that records one INVITE.
    EffectId
);

/// The provider name the INVITE's effect row carries.
pub const SIP_INVITE_PROVIDER: &str = "sip-invite";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Direction {
    Inbound,
    Outbound,
}

/// Why a leg exists. Every answered leg is linked to its parent call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LegParent {
    /// A root outbound call placed by `session.invite` or `connection.offer`
    /// of a phone participant.
    Invitation { original: OriginalId },
    /// A root inbound call. Admission is not an operation.
    Inbound,
    /// A private consultation candidate placed by `session.consult`.
    Consultation {
        original: OriginalId,
        parent_call: CallId,
    },
    /// A device-replacement target placed by `connection.replace`. The
    /// parent call is the call being moved, when the source is a phone.
    Replacement {
        original: OriginalId,
        parent_call: Option<CallId>,
    },
}

impl LegParent {
    pub fn original(&self) -> Option<&OriginalId> {
        match self {
            Self::Invitation { original }
            | Self::Consultation { original, .. }
            | Self::Replacement { original, .. } => Some(original),
            Self::Inbound => None,
        }
    }

    pub fn parent_call(&self) -> Option<&CallId> {
        match self {
            Self::Consultation { parent_call, .. } => Some(parent_call),
            Self::Replacement { parent_call, .. } => parent_call.as_ref(),
            Self::Invitation { .. } | Self::Inbound => None,
        }
    }

    pub fn is_consultation(&self) -> bool {
        matches!(self, Self::Consultation { .. })
    }
}

/// What a caller hands in to place or admit a leg.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegSpec {
    /// The Connection this leg is the transport of.
    pub connection: ConnectionId,
    /// The Core connection ID the SIP adapter knows the leg by.
    pub runtime_connection: RuntimeConnectionId,
    pub endpoint: EndpointId,
    pub participant: ParticipantId,
    pub call_id: CallId,
    pub parent: LegParent,
    pub direction: Direction,
    pub from_uri: Box<str>,
    pub to_uri: Box<str>,
    /// No-answer bound in caller ticks.
    pub deadline: u64,
}

impl LegSpec {
    fn valid(&self) -> bool {
        let uri = |u: &str| !u.is_empty() && u.len() <= MAX_ID_BYTES;
        let parent = match (&self.direction, &self.parent) {
            (Direction::Inbound, LegParent::Inbound) => true,
            (Direction::Inbound, _) | (Direction::Outbound, LegParent::Inbound) => false,
            (Direction::Outbound, _) => true,
        };
        parent && uri(&self.from_uri) && uri(&self.to_uri)
    }
}

/// Why a leg ended. Mapped to the call record's `end_reason` token.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EndCause {
    /// Ended here: `connection.end`, Session end or return of a consultation.
    Local,
    /// The peer sent BYE (answered) or CANCEL (inbound, unanswered).
    Remote,
    /// Membership, route or credential authority was withdrawn.
    Revoked,
    /// A successor Connection replaced this one.
    Replaced,
    /// The server is stopping.
    Shutdown,
    /// The peer refused the INVITE with a final status.
    Rejected(u16),
    /// The no-answer deadline passed.
    NoAnswer,
    /// The durable store refused the INVITE's effect: nothing was sent.
    Refused,
    /// The adapter could not confirm the teardown of an unanswered INVITE.
    Unknown,
}

impl EndCause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Remote => "remote",
            Self::Revoked => "revoked",
            Self::Replaced => "replaced",
            Self::Shutdown => "shutdown",
            Self::Rejected(_) => "rejected",
            Self::NoAnswer => "no-answer",
            Self::Refused => "refused",
            Self::Unknown => "unknown",
        }
    }
}

/// Where a leg is. Steps are once-only and ordered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LegPhase {
    /// Outbound only: the INVITE's effect is being committed as submitting.
    /// Nothing has left the process.
    Reserving,
    /// The INVITE is out (outbound) or the call is ringing here (inbound).
    Signalling,
    /// A 200 OK was exchanged; media is not admitted yet.
    Answered,
    /// Media is admitted.
    Connected,
    /// CANCEL or BYE is out; the adapter's release report is awaited.
    Ending(EndCause),
    Ended(EndCause),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegAnswer {
    pub codec: Box<str>,
    /// Milliseconds since the Unix epoch.
    pub answered_at: i64,
    pub connected_at: Option<i64>,
}

/// The durable store's answer to [`Record::EffectBegun`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Begin {
    Committed,
    /// Definitely not recorded.
    Refused,
    /// May have committed. Nothing is sent; restart recovery closes the row.
    Unknown,
}

/// The effect row's final answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settlement {
    Confirmed,
    Failed,
}

/// Durable results: values the durable store writes, never writes done here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    /// Commit the INVITE as a submitting external effect of `original`
    /// before it is sent. A second begin with the same key is refused by the
    /// store, so an INVITE is never resubmitted.
    EffectBegun {
        original: OriginalId,
        effect: EffectId,
        provider: &'static str,
        idempotency_key: CallId,
        provider_ref: CallId,
    },
    /// The INVITE's final answer, once.
    EffectSettled {
        effect: EffectId,
        settlement: Settlement,
        provider_ref: CallId,
    },
    /// The leg was answered, once. `parent_call` links consultation and
    /// replacement legs to the call they belong to.
    CallAnswered {
        call_id: CallId,
        parent_call: Option<CallId>,
        original: Option<OriginalId>,
        direction: Direction,
        connection: ConnectionId,
        participant: ParticipantId,
        endpoint: EndpointId,
        codec: Box<str>,
        from_uri: Box<str>,
        to_uri: Box<str>,
        answered_at: i64,
    },
    /// The answered leg ended, once.
    CallEnded {
        call_id: CallId,
        ended_at: i64,
        reason: EndCause,
    },
}

/// Work the caller dispatches after the step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TelephonyEffect {
    /// Hand to the durable store's ordered writer.
    Durable(Record),
    /// Media: send the INVITE. Only ever after its `EffectBegun` committed.
    Invite {
        connection: ConnectionId,
        runtime_connection: RuntimeConnectionId,
        call_id: CallId,
        endpoint: EndpointId,
        to_uri: Box<str>,
    },
    /// Media: answer an inbound call with 200 OK.
    Accept {
        connection: ConnectionId,
        runtime_connection: RuntimeConnectionId,
        call_id: CallId,
    },
    /// Media: CANCEL (unanswered) or BYE (answered). Sent at most once per
    /// leg phase; the adapter reports [`SipLegs::released`].
    Hangup {
        connection: ConnectionId,
        runtime_connection: RuntimeConnectionId,
        call_id: CallId,
        answered: bool,
    },
    /// Wake [`SipLegs::expire`] for this leg at this tick.
    Schedule { call_id: CallId, at: u64 },
    /// The leg ended: tell the operation that placed it (and the Session's
    /// participants) now, so a caller never waits on a leg that is gone.
    Ended {
        connection: ConnectionId,
        call_id: CallId,
        original: Option<OriginalId>,
        cause: EndCause,
        answered: bool,
    },
}

impl TelephonyEffect {
    /// The same carriers [`crate::Host`] routes session effects to.
    pub fn lane(&self) -> Lane {
        match self {
            Self::Durable(_) => Lane::Store,
            Self::Invite { .. } | Self::Accept { .. } | Self::Hangup { .. } => Lane::Media,
            Self::Schedule { .. } => Lane::Timer,
            Self::Ended { .. } => Lane::Notice,
        }
    }
}

pub type Effects = Vec<TelephonyEffect>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LegError {
    /// The Connection, Call-ID or consultation already has a leg.
    Exists,
    UnknownLeg,
    InvalidRequest,
    /// The leg is not in a phase that accepts this command.
    WrongState,
    /// The deadline is not in the future.
    Expired,
}

impl fmt::Display for LegError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl std::error::Error for LegError {}

/// The result of an adapter or store report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Report {
    Applied(Effects),
    /// Already applied; no new work.
    Duplicate,
    /// Unknown Call-ID or a phase that no longer accepts this report. Late
    /// evidence never changes state.
    Stale,
}

/// The result of admitting an inbound INVITE.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InboundAdmit {
    Admitted,
    /// The Call-ID is already held: a retransmit, absorbed.
    Retransmit(ConnectionId),
}

/// A read-only copy of one leg.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LegView {
    pub spec: LegSpec,
    pub phase: LegPhase,
    pub effect: Option<EffectId>,
    pub answer: Option<LegAnswer>,
    pub effect_settled: bool,
    pub call_ended: bool,
}

struct Leg {
    spec: LegSpec,
    phase: LegPhase,
    effect: Option<EffectId>,
    answer: Option<LegAnswer>,
    /// A stop requested while the effect commit is pending, applied when the
    /// store answers (nothing may be sent or recorded before then).
    held_stop: Option<EndCause>,
    effect_settled: bool,
    call_ended: bool,
}

impl Leg {
    fn live(&self) -> bool {
        !matches!(self.phase, LegPhase::Ended(_))
    }

    fn hangup(&self, answered: bool) -> TelephonyEffect {
        TelephonyEffect::Hangup {
            connection: self.spec.connection.clone(),
            runtime_connection: self.spec.runtime_connection.clone(),
            call_id: self.spec.call_id.clone(),
            answered,
        }
    }

    /// Settle the INVITE's effect once, if this leg has one.
    fn settle(&mut self, settlement: Settlement, out: &mut Effects) {
        if self.effect_settled {
            return;
        }
        if let Some(effect) = &self.effect {
            self.effect_settled = true;
            out.push(TelephonyEffect::Durable(Record::EffectSettled {
                effect: effect.clone(),
                settlement,
                provider_ref: self.spec.call_id.clone(),
            }));
        }
    }

    /// Record the answer once and settle the INVITE as confirmed.
    fn answer(&mut self, codec: &str, at: i64, out: &mut Effects) -> bool {
        if self.answer.is_some() {
            return false;
        }
        self.answer = Some(LegAnswer {
            codec: codec.into(),
            answered_at: at,
            connected_at: None,
        });
        self.settle(Settlement::Confirmed, out);
        out.push(TelephonyEffect::Durable(Record::CallAnswered {
            call_id: self.spec.call_id.clone(),
            parent_call: self.spec.parent.parent_call().cloned(),
            original: self.spec.parent.original().cloned(),
            direction: self.spec.direction,
            connection: self.spec.connection.clone(),
            participant: self.spec.participant.clone(),
            endpoint: self.spec.endpoint.clone(),
            codec: codec.into(),
            from_uri: self.spec.from_uri.clone(),
            to_uri: self.spec.to_uri.clone(),
            answered_at: at,
        }));
        true
    }

    /// End the leg: an answered leg records its end once; an unanswered
    /// outbound leg settles its effect as failed unless the cause is unknown.
    fn end(&mut self, cause: EndCause, at: i64, out: &mut Effects) {
        if self.answer.is_some() {
            if !self.call_ended {
                self.call_ended = true;
                // A call never ends before its answer.
                let answered_at = self.answer.as_ref().map_or(at, |a| a.answered_at);
                out.push(TelephonyEffect::Durable(Record::CallEnded {
                    call_id: self.spec.call_id.clone(),
                    ended_at: at.max(answered_at),
                    reason: cause,
                }));
            }
        } else if cause != EndCause::Unknown {
            self.settle(Settlement::Failed, out);
        }
        self.phase = LegPhase::Ended(cause);
        self.notify_end(cause, out);
    }

    fn notify_end(&self, cause: EndCause, out: &mut Effects) {
        out.push(TelephonyEffect::Ended {
            connection: self.spec.connection.clone(),
            call_id: self.spec.call_id.clone(),
            original: self.spec.parent.original().cloned(),
            cause,
            answered: self.answer.is_some(),
        });
    }
}

/// Counters for "work does not depend on residency" checks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LegStats {
    pub resident: usize,
    pub live: usize,
    pub retained_terminal: usize,
}

/// One Session's SIP legs.
pub struct SipLegs {
    legs: HashMap<CallId, Leg>,
    by_connection: HashMap<ConnectionId, CallId>,
    /// The one SIP candidate of each consultation original.
    candidates: HashMap<OriginalId, CallId>,
    terminal: VecDeque<CallId>,
    retain: usize,
    live: usize,
}

impl SipLegs {
    /// `retain` bounds how many ended legs stay readable, so late reports
    /// (a retransmitted BYE, a 200 OK after CANCEL) are recognised.
    pub fn new(retain: usize) -> Self {
        Self {
            legs: HashMap::new(),
            by_connection: HashMap::new(),
            candidates: HashMap::new(),
            terminal: VecDeque::new(),
            retain: retain.max(1),
            live: 0,
        }
    }

    pub fn stats(&self) -> LegStats {
        LegStats {
            resident: self.legs.len(),
            live: self.live,
            retained_terminal: self.terminal.len(),
        }
    }

    pub fn get(&self, call_id: &str) -> Option<LegView> {
        self.legs.get(call_id).map(|leg| LegView {
            spec: leg.spec.clone(),
            phase: leg.phase,
            effect: leg.effect.clone(),
            answer: leg.answer.clone(),
            effect_settled: leg.effect_settled,
            call_ended: leg.call_ended,
        })
    }

    /// The legs whose media is admitted, for the conversation snapshot's
    /// live Connection state (the runtime is the owner of a switched leg).
    pub fn connected_legs(&self) -> impl Iterator<Item = &LegSpec> + '_ {
        self.legs
            .values()
            .filter(|leg| leg.phase == LegPhase::Connected)
            .map(|leg| &leg.spec)
    }

    /// The Call-ID carried by a Connection's SIP transport.
    pub fn call_of(&self, connection: &ConnectionId) -> Option<&CallId> {
        self.by_connection.get(connection)
    }

    /// The SIP candidate Connection of a consultation, if it placed one.
    pub fn candidate(&self, consultation: &OriginalId) -> Option<&ConnectionId> {
        self.candidates
            .get(consultation)
            .and_then(|call| self.legs.get(call))
            .map(|leg| &leg.spec.connection)
    }

    fn insert(&mut self, spec: LegSpec, phase: LegPhase, effect: Option<EffectId>) {
        if let LegParent::Consultation { original, .. } = &spec.parent {
            self.candidates
                .insert(original.clone(), spec.call_id.clone());
        }
        self.by_connection
            .insert(spec.connection.clone(), spec.call_id.clone());
        self.live += 1;
        self.legs.insert(
            spec.call_id.clone(),
            Leg {
                spec,
                phase,
                effect,
                answer: None,
                held_stop: None,
                effect_settled: false,
                call_ended: false,
            },
        );
    }

    fn admissible(&self, spec: &LegSpec) -> Result<(), LegError> {
        if !spec.valid() {
            return Err(LegError::InvalidRequest);
        }
        if self.legs.contains_key(&spec.call_id)
            || self.by_connection.contains_key(&spec.connection)
        {
            return Err(LegError::Exists);
        }
        if let LegParent::Consultation { original, .. } = &spec.parent {
            if self.candidates.contains_key(original) {
                return Err(LegError::Exists);
            }
        }
        Ok(())
    }

    /// Place an outbound leg. Returns the effect-begin record and the
    /// deadline; the INVITE waits for [`SipLegs::begun`].
    pub fn place(&mut self, spec: LegSpec, now: u64) -> Result<Effects, LegError> {
        if spec.direction != Direction::Outbound {
            return Err(LegError::InvalidRequest);
        }
        self.admissible(&spec)?;
        if spec.deadline <= now {
            return Err(LegError::Expired);
        }
        let original = spec
            .parent
            .original()
            .cloned()
            .ok_or(LegError::InvalidRequest)?;
        let effect = EffectId::new(format!("{SIP_INVITE_PROVIDER}:{}", spec.call_id))
            .map_err(|_| LegError::InvalidRequest)?;
        let out = vec![
            TelephonyEffect::Durable(Record::EffectBegun {
                original,
                effect: effect.clone(),
                provider: SIP_INVITE_PROVIDER,
                idempotency_key: spec.call_id.clone(),
                provider_ref: spec.call_id.clone(),
            }),
            TelephonyEffect::Schedule {
                call_id: spec.call_id.clone(),
                at: spec.deadline,
            },
        ];
        self.insert(spec, LegPhase::Reserving, Some(effect));
        Ok(out)
    }

    /// The store's answer to `EffectBegun`. Committed: the INVITE goes out,
    /// unless a stop arrived meanwhile (then the row is settled as failed and
    /// nothing is sent). Refused: nothing was recorded and nothing is sent.
    pub fn begun(&mut self, call_id: &str, begin: Begin, at: i64) -> Report {
        let Some(leg) = self.legs.get_mut(call_id) else {
            return Report::Stale;
        };
        if leg.phase != LegPhase::Reserving {
            return Report::Duplicate;
        }
        let mut out = Vec::new();
        match (begin, leg.held_stop.take()) {
            (Begin::Committed, None) => {
                leg.phase = LegPhase::Signalling;
                out.push(TelephonyEffect::Invite {
                    connection: leg.spec.connection.clone(),
                    runtime_connection: leg.spec.runtime_connection.clone(),
                    call_id: leg.spec.call_id.clone(),
                    endpoint: leg.spec.endpoint.clone(),
                    to_uri: leg.spec.to_uri.clone(),
                });
                return Report::Applied(out);
            }
            (Begin::Committed, Some(cause)) => leg.end(cause, at, &mut out),
            // No row exists, so there is nothing to settle.
            (Begin::Refused, _) => {
                leg.effect_settled = true;
                leg.phase = LegPhase::Ended(EndCause::Refused);
                leg.notify_end(EndCause::Refused, &mut out);
            }
            // The row may exist as submitting: it stays for restart recovery.
            // The caller learns now that the attempt failed.
            (Begin::Unknown, _) => {
                leg.phase = LegPhase::Ended(EndCause::Unknown);
                leg.notify_end(EndCause::Unknown, &mut out);
            }
        }
        self.retire(call_id);
        Report::Applied(out)
    }

    /// Admit an inbound INVITE in memory. A retransmit of a held Call-ID is
    /// absorbed. A crash before the answer loses the call (ruling 5.2).
    pub fn admit(&mut self, spec: LegSpec) -> Result<InboundAdmit, LegError> {
        if spec.direction != Direction::Inbound {
            return Err(LegError::InvalidRequest);
        }
        if let Some(leg) = self.legs.get(&spec.call_id) {
            return Ok(InboundAdmit::Retransmit(leg.spec.connection.clone()));
        }
        self.admissible(&spec)?;
        self.insert(spec, LegPhase::Signalling, None);
        Ok(InboundAdmit::Admitted)
    }

    /// Answer a ringing inbound leg.
    pub fn accept(&mut self, call_id: &str) -> Result<Effects, LegError> {
        let leg = self.legs.get(call_id).ok_or(LegError::UnknownLeg)?;
        if leg.spec.direction != Direction::Inbound || leg.phase != LegPhase::Signalling {
            return Err(LegError::WrongState);
        }
        Ok(vec![TelephonyEffect::Accept {
            connection: leg.spec.connection.clone(),
            runtime_connection: leg.spec.runtime_connection.clone(),
            call_id: leg.spec.call_id.clone(),
        }])
    }

    /// A 200 OK was exchanged. A 200 OK crossing our CANCEL is answered with
    /// BYE: the call is recorded, then ended.
    pub fn answered(&mut self, call_id: &str, codec: &str, at: i64) -> Report {
        let Some(leg) = self.legs.get_mut(call_id) else {
            return Report::Stale;
        };
        let mut out = Vec::new();
        match leg.phase {
            LegPhase::Signalling => {
                leg.answer(codec, at, &mut out);
                leg.phase = LegPhase::Answered;
            }
            LegPhase::Ending(_) if leg.answer.is_none() => {
                leg.answer(codec, at, &mut out);
                out.push(leg.hangup(true));
            }
            LegPhase::Answered | LegPhase::Connected => return Report::Duplicate,
            _ => return Report::Stale,
        }
        Report::Applied(out)
    }

    /// Media is admitted. A running call writes nothing.
    pub fn connected(&mut self, call_id: &str, at: i64) -> Report {
        let Some(leg) = self.legs.get_mut(call_id) else {
            return Report::Stale;
        };
        match leg.phase {
            LegPhase::Answered => {
                if let Some(answer) = &mut leg.answer {
                    answer.connected_at = Some(at);
                }
                leg.phase = LegPhase::Connected;
                Report::Applied(Vec::new())
            }
            LegPhase::Connected => Report::Duplicate,
            _ => Report::Stale,
        }
    }

    /// The peer refused the INVITE with a final status.
    pub fn rejected(&mut self, call_id: &str, status: u16, at: i64) -> Report {
        let Some(leg) = self.legs.get_mut(call_id) else {
            return Report::Stale;
        };
        if leg.answer.is_some() || !matches!(leg.phase, LegPhase::Signalling | LegPhase::Ending(_))
        {
            return Report::Stale;
        }
        let cause = match leg.phase {
            // A 487 after our CANCEL keeps the cause that stopped it.
            LegPhase::Ending(cause) => cause,
            _ => EndCause::Rejected(status),
        };
        let mut out = Vec::new();
        leg.end(cause, at, &mut out);
        self.retire(call_id);
        Report::Applied(out)
    }

    /// The peer ended the call (BYE, or CANCEL of an inbound INVITE). This
    /// is a confirmed absence in every live phase: the leg ends now and its
    /// records settle once, whether or not our own admission had finished.
    pub fn remote_ended(&mut self, call_id: &str, at: i64) -> Report {
        let Some(leg) = self.legs.get_mut(call_id) else {
            return Report::Stale;
        };
        let cause = match leg.phase {
            LegPhase::Ended(_) => return Report::Duplicate,
            // Nothing has been sent; the peer cannot know this call.
            LegPhase::Reserving => return Report::Stale,
            // Our own teardown crossed theirs: our cause stands.
            LegPhase::Ending(cause) => cause,
            LegPhase::Signalling | LegPhase::Answered | LegPhase::Connected => EndCause::Remote,
        };
        let mut out = Vec::new();
        leg.end(cause, at, &mut out);
        self.retire(call_id);
        Report::Applied(out)
    }

    /// End a leg from this side. Before the effect commit answers, the stop
    /// is held; otherwise CANCEL or BYE goes out once.
    pub fn hang_up(&mut self, call_id: &str, cause: EndCause) -> Result<Effects, LegError> {
        let leg = self.legs.get_mut(call_id).ok_or(LegError::UnknownLeg)?;
        match leg.phase {
            LegPhase::Reserving => {
                leg.held_stop.get_or_insert(cause);
                Ok(Vec::new())
            }
            LegPhase::Signalling => {
                leg.phase = LegPhase::Ending(cause);
                Ok(vec![leg.hangup(false)])
            }
            LegPhase::Answered | LegPhase::Connected => {
                leg.phase = LegPhase::Ending(cause);
                Ok(vec![leg.hangup(true)])
            }
            LegPhase::Ending(_) | LegPhase::Ended(_) => Ok(Vec::new()),
        }
    }

    /// The no-answer deadline. Stale wakes change nothing.
    pub fn expire(&mut self, call_id: &str, now: u64) -> Effects {
        match self.legs.get(call_id) {
            Some(leg)
                if leg.spec.deadline <= now
                    && leg.answer.is_none()
                    && matches!(leg.phase, LegPhase::Reserving | LegPhase::Signalling) =>
            {
                self.hang_up(call_id, EndCause::NoAnswer)
                    .unwrap_or_default()
            }
            _ => Vec::new(),
        }
    }

    /// The adapter's report on our CANCEL or BYE. `confirmed` is false when
    /// it could not say whether the peer saw the teardown: an answered call
    /// still ends here (media stopped); an unanswered INVITE's effect is left
    /// for restart recovery to close as unknown.
    pub fn released(&mut self, call_id: &str, confirmed: bool, at: i64) -> Report {
        let Some(leg) = self.legs.get_mut(call_id) else {
            return Report::Stale;
        };
        let LegPhase::Ending(cause) = leg.phase else {
            return match leg.phase {
                LegPhase::Ended(_) => Report::Duplicate,
                _ => Report::Stale,
            };
        };
        let cause = if confirmed || leg.answer.is_some() {
            cause
        } else {
            EndCause::Unknown
        };
        let mut out = Vec::new();
        leg.end(cause, at, &mut out);
        self.retire(call_id);
        Report::Applied(out)
    }

    fn retire(&mut self, call_id: &str) {
        let Some(leg) = self.legs.get(call_id) else {
            return;
        };
        if leg.live() {
            return;
        }
        self.live = self.live.saturating_sub(1);
        self.terminal.push_back(leg.spec.call_id.clone());
        while self.terminal.len() > self.retain {
            let Some(old) = self.terminal.pop_front() else {
                break;
            };
            if let Some(leg) = self.legs.remove(&old) {
                if self.by_connection.get(&leg.spec.connection) == Some(&old) {
                    self.by_connection.remove(&leg.spec.connection);
                }
                if let Some(original) = leg.spec.parent.original() {
                    if self.candidates.get(original) == Some(&old) {
                        self.candidates.remove(original);
                    }
                }
            }
        }
    }
}

/// Call-ID to (Session, Connection), so inbound SIP events (BYE, INFO,
/// re-INVITE, retransmits) find their Session in one hash lookup. Live only;
/// bounded by `capacity`.
pub struct CallIndex<K> {
    calls: HashMap<CallId, (K, ConnectionId)>,
    capacity: usize,
}

impl<K: Clone + Eq + Hash> CallIndex<K> {
    pub fn new(capacity: usize) -> Self {
        Self {
            calls: HashMap::new(),
            capacity: capacity.max(1),
        }
    }

    pub fn len(&self) -> usize {
        self.calls.len()
    }

    pub fn is_empty(&self) -> bool {
        self.calls.is_empty()
    }

    /// Register a Call-ID. The same Call-ID for the same leg is a no-op; for
    /// another leg it is refused.
    pub fn insert(
        &mut self,
        call_id: CallId,
        session: K,
        connection: ConnectionId,
    ) -> Result<(), LegError> {
        match self.calls.get(&call_id) {
            Some((s, c)) if *s == session && *c == connection => return Ok(()),
            Some(_) => return Err(LegError::Exists),
            None => {}
        }
        if self.calls.len() >= self.capacity {
            return Err(LegError::WrongState);
        }
        self.calls.insert(call_id, (session, connection));
        Ok(())
    }

    pub fn get(&self, call_id: &str) -> Option<&(K, ConnectionId)> {
        self.calls.get(call_id)
    }

    pub fn remove(&mut self, call_id: &str) -> Option<(K, ConnectionId)> {
        self.calls.remove(call_id)
    }
}

#[cfg(test)]
#[path = "telephony/tests.rs"]
mod tests;
