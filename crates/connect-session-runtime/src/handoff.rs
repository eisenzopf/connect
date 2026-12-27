//! The handoff family in memory: `session.consult` prepares a private
//! consultation, `session.handoff` commits a responsibility transfer, and
//! `session.consult.return` brings the primary back to the retained remote.
//!
//! - **Prepare** (`session.consult`). The primary and a fresh candidate (the
//!   consultant's device) form a private audience. The candidate is prepared
//!   muted: no route reaches or leaves it until the audience applies. Applying
//!   is one owner step: every outside receiver loses the primary as a source
//!   (the exclusion fence), the primary and candidate hear only each other,
//!   and the retained remote gets its hold treatment. The removed routes are
//!   kept in memory as the held programme. Nothing transient is written: the
//!   durable side sees the accepted intent and the outcome only.
//! - **Commit** (`session.handoff`). The consultant takes the speaking role.
//!   This is the shared move executor's [`MoveVariant::TransferResponsibility`]
//!   with the primary as incumbent and the candidate as successor: the guarded
//!   cut fences the primary's sending and closes the private leg. In the turn
//!   that learns the cut published, the held programme is restored mapped
//!   through the transfer (the remote hears the successor; an observing
//!   primary keeps its authorized receive routes) and the hold ends. A handoff
//!   with no consultation is the plain warm transfer and goes straight to the
//!   executor.
//! - **Return** (`session.consult.return`). A new original linked to the
//!   consultation. The held programme is restored exactly, limited to the
//!   pairs the policy owner authorized at admission, the hold ends and the
//!   candidate, which stays private for life, is detached and closed. The
//!   return completes when the candidate's retirement is observed.
//!
//! Return is not a device replacement or a role transfer, so it does not use
//! the move plan's variants; it has its own small typed phase.
//!
//! Permissions. Every route this module installs after a wait (the mapped
//! routes after a handoff cut, the restored routes of a return) needs both
//! ends still under the participant epochs recorded when the policy owner
//! resolved the permission sets. A withdrawal before, during or after the
//! cut therefore drops the route; it is never installed again from a stale
//! grant.
//!
//! Durable boundary. The module emits intents and outcomes only and never
//! asks to read durable state at run time: an abandoned durable reservation
//! waits for the ordered writer's own report on its `RecordIntent`.
//!
//! Seams. Credential binding and the source lease come from the shared
//! `binding` module: its fences arrive at [`Handoffs::binding_lost`], which
//! fences the connection at once and ends an applied context when the agent
//! or the consultant lost its credential. The private floor is
//! enforced by [`Handoffs::admits`] until the Session's permitted-set gate
//! carries it.
//!
//! [`Handoffs`] is per Session and sits beside its [`Session`]. Each method is
//! one bounded synchronous step inside the caller's owner turn: no I/O, no
//! clock, no storage. Work is proportional to the routes of the three named
//! attachments, never to the number of resident Sessions. A programme change
//! that a guarded cut in flight blocks is not polled: it is retried in
//! [`Handoffs::cut_completed`], the event that unblocks it.

mod consult;
mod events;
mod return_to_retained;
mod routing;
mod transfer;

use crate::ids::{ConnectionId, OriginalId, ParticipantId, TrackId};
use crate::moves::{
    CutAttempt, CutOutcome, Disposition, MovePhase, MoveRequest, MoveVariant, Readiness,
    ReadyOutcome, RoleScope, TimerKind,
};
use crate::receipts::{Admission, Receipt, ReceiptIndex, ReceiptState};
use crate::session::{
    AdmitOutcome, AttachmentState, Edge, Effect, MoveError, Session, TrackKey, Withdrawal,
};
use routing::{live, programme, set_programmes, Grants, Programme};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// What the retained remote hears while the consultation holds the primary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HoldTreatment {
    Silence,
    ConfiguredMedia,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsultRequest {
    pub original: OriginalId,
    /// Canonical intent digest. A retry with another digest conflicts.
    pub digest: String,
    /// The retained remote (the customer's connection). It never receives
    /// private media.
    pub remote: ConnectionId,
    /// The consulting primary's connection.
    pub primary: ConnectionId,
    /// The consultant's fresh connection. It must have no route at admission
    /// and stays private for its whole life.
    pub candidate: ConnectionId,
    /// Tracks of the primary the candidate receives in the private bridge.
    pub primary_tracks: Vec<TrackId>,
    /// Tracks of the candidate the primary receives in the private bridge.
    pub candidate_tracks: Vec<TrackId>,
    /// Tracks the candidate must prove usable before the audience applies.
    pub required: Vec<TrackKey>,
    /// Preparation deadline in caller ticks.
    pub deadline: u64,
    pub hold: HoldTreatment,
    /// As [`MoveRequest::durable`]: preparation waits for the Store worker to
    /// confirm the original.
    pub durable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HandoffRequest {
    /// Published lifecycle state at admission, supplied by the trusted
    /// owner. An attached connection alone cannot establish engagement.
    pub engagement: crate::SessionEngagement,
    /// Expected Session topology revision of the operation.
    pub expected_revision: u64,
    pub original: OriginalId,
    pub digest: String,
    /// The applied consultation this handoff commits, if any. Without one this
    /// is a plain warm transfer between two attached participants.
    pub consultation: Option<OriginalId>,
    /// Connect has decoded private audio from the consultant of that
    /// consultation at least once. It says nothing about any other handoff.
    pub private_audio_heard: bool,
    pub from: ParticipantId,
    pub from_connection: ConnectionId,
    pub to: ParticipantId,
    pub to_connection: ConnectionId,
    pub disposition: Disposition,
    pub scope: RoleScope,
    pub required: Vec<TrackKey>,
    pub deadline: u64,
    pub durable: bool,
    /// Sources the successor may receive, as the policy owner resolved them.
    pub successor_may_receive: BTreeSet<ConnectionId>,
    /// Receivers that may receive the successor when a held route is mapped
    /// to it. No inherit-everything default.
    pub successor_audience: BTreeSet<ConnectionId>,
    /// Sources an observing former speaker may keep receiving when its held
    /// receive routes are restored.
    pub observer_may_receive: BTreeSet<ConnectionId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReturnRequest {
    pub original: OriginalId,
    pub digest: String,
    pub consultation: OriginalId,
    /// Must name the consultation's retained remote.
    pub retained: ConnectionId,
    /// Held routes (source, receiver) the policy owner authorizes again at
    /// this admission. A held route outside this set stays withdrawn.
    pub authorized: BTreeSet<(ConnectionId, ConnectionId)>,
}

/// The consultation's lifecycle. The private floor holds from `Active`
/// until the context ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConsultPhase {
    /// The durable reservation is committing; nothing is prepared.
    Reserving,
    /// The candidate is being prepared muted.
    Preparing,
    /// The private audience is applied.
    Active { route_generation: u64 },
    /// A handoff from this context is between admission and its outcome.
    Committing { handoff: OriginalId },
    /// The handoff published; the held programme waits for a cut in flight
    /// on one of its receivers to finish.
    Restoring { handoff: OriginalId },
    /// A return is restoring the held programme.
    Returning { ret: OriginalId },
    /// A private party's credential was revoked and the context is ending;
    /// the agent's held routes wait for a cut in flight on a receiver.
    Ending { revoked: ConnectionId },
}

impl ConsultPhase {
    /// The private floor: edges touching the primary or the candidate stay
    /// inside the private set.
    pub fn private_floor(&self) -> bool {
        !matches!(self, Self::Reserving | Self::Preparing)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReturnPhase {
    /// A guarded cut in flight blocks a restored route; retried when it ends.
    Restoring,
    /// Restored; the candidate's retirement is awaited.
    AwaitingRetirement {
        route_generation: u64,
        remote_continuing: bool,
    },
}

/// The operation a durable intent records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verb {
    Consult,
    Handoff,
    Return,
}

/// A durable outcome of a consultation or return. Handoff outcomes are the
/// executor's [`Effect::Settle`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The private audience applied.
    Applied {
        route_generation: u64,
    },
    /// The primary is back with the remote and the candidate retired.
    Returned {
        route_generation: u64,
        /// False when the remote had already departed: the old engagement is
        /// settled without inventing a continuing call.
        remote_continuing: bool,
    },
    Cancelled,
    Expired,
    Revoked,
    /// A linked handoff's cut published, but its successor's credential was
    /// revoked while the cut was in flight. The cut cannot be undone; no
    /// route was installed for the successor.
    RevokedAtCut {
        route_generation: u64,
    },
    Refused(&'static str),
}

impl Outcome {
    fn receipt(&self) -> ReceiptState {
        match self {
            Self::Applied { route_generation }
            | Self::Returned {
                route_generation, ..
            } => ReceiptState::Published {
                route_generation: *route_generation,
            },
            Self::Cancelled => ReceiptState::Cancelled,
            Self::Expired => ReceiptState::Expired,
            Self::Revoked | Self::RevokedAtCut { .. } => ReceiptState::Revoked,
            Self::Refused(why) => ReceiptState::Refused(why),
        }
    }
}

/// Work the caller dispatches after the turn, routed like [`Effect`]:
/// durable effects to the Store worker, media effects to the adapter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandoffEffect {
    /// An effect of the shared Session executor, unchanged.
    Session(Effect),
    /// Durable: the accepted original, its verb and the consultation it is
    /// linked to. Replaces the executor's `RecordIntent` for a handoff, so
    /// one admission is one intent.
    RecordIntent {
        original: OriginalId,
        digest: String,
        verb: Verb,
        linked: Option<OriginalId>,
    },
    /// Media: prepare the candidate muted for these tracks.
    PrepareMuted {
        original: OriginalId,
        candidate: ConnectionId,
        generation: u64,
        required: Vec<TrackKey>,
    },
    /// The last required track cleared; call [`Handoffs::apply`].
    Runnable { original: OriginalId },
    /// Wake this original at the given tick with a typed timer.
    Schedule {
        original: OriginalId,
        at: u64,
        timer: TimerKind,
    },
    /// Media: release a prepared candidate that will never apply.
    Discard {
        original: OriginalId,
        candidate: ConnectionId,
    },
    /// Durable: release the original's reservation.
    ReleaseReservation { original: OriginalId },
    /// Media: play the hold treatment to the retained remote.
    StartHold {
        original: OriginalId,
        remote: ConnectionId,
        treatment: HoldTreatment,
    },
    /// Media: end the hold treatment.
    StopHold {
        original: OriginalId,
        remote: ConnectionId,
    },
    /// Media: close the private candidate. Its retirement observation
    /// ([`Handoffs::candidate_retired`]) completes the return.
    CloseCandidate {
        original: OriginalId,
        candidate: ConnectionId,
    },
    /// Durable, journal only: an applied consultation's private context
    /// ended because a private party's credential was revoked. One journal
    /// append for the parties and no write to the operation row. It exists
    /// because such an end has no admission of its own: a second `Settle` on
    /// the consultation's original would give one admission two finish
    /// records. The consultation's receipt keeps its `Applied` outcome.
    ContextEnded {
        consultation: OriginalId,
        revoked: ConnectionId,
    },
    /// Notice to the application, not durable: the retained remote has no
    /// party left to talk to (the agent was revoked, or a handoff's
    /// successor was revoked at the cut). What to do (for example requeue
    /// the caller) is the application's decision.
    RemoteAlone {
        original: OriginalId,
        remote: ConnectionId,
    },
    /// Durable: record the outcome. Scheduled outside the media turn.
    Settle {
        original: OriginalId,
        outcome: Outcome,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admitted {
    Accepted(Vec<HandoffEffect>),
    /// The same original with the same intent: read its current receipt.
    Replay(Receipt),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandoffError {
    /// Refused by the shared executor.
    Move(MoveError),
    /// The original exists with another intent digest or as another verb.
    Conflict,
    /// A named attachment belongs to another live consultation.
    Busy,
    UnknownAttachment,
    WrongParticipant,
    InvalidRequest,
    UnknownOriginal,
    /// The consultation is not applied, or already committing or returning.
    NotActive,
    /// Only a consultation that has not applied can be cancelled.
    NotPreparing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyRefusal {
    NotReady,
    NotPreparing,
    Expired,
    /// An affected attachment or participant generation changed, or the
    /// candidate is no longer private.
    Changed,
    /// A guarded cut in flight blocks an affected route. The apply is retried
    /// in [`Handoffs::cut_completed`].
    Busy,
}

#[derive(Clone, Debug)]
struct Consultation {
    request: ConsultRequest,
    /// Participants of the remote, primary and candidate, in that order.
    participants: [ParticipantId; 3],
    phase: ConsultPhase,
    readiness: Readiness,
    attachments: [(ConnectionId, u64); 3],
    epochs: [(ParticipantId, u64); 3],
    /// Routes the exclusion fence removed: every route that touched the
    /// primary when the audience applied.
    held: Vec<Edge>,
    applied_generation: u64,
    /// A private party's credential was revoked while a linked handoff cut
    /// was in flight: if the cut does not publish, the context ends instead
    /// of going back to `Active`.
    ending: Option<ConnectionId>,
    /// Permissions of the held routes as they stood at apply, minus the
    /// withdrawals reported since: an end after a revocation puts back only
    /// what still passes.
    grants: Grants,
}

/// What a consultation-linked handoff needs after it publishes.
#[derive(Clone, Debug)]
struct Link {
    consultation: OriginalId,
    disposition: Disposition,
    successor_may_receive: BTreeSet<ConnectionId>,
    successor_audience: BTreeSet<ConnectionId>,
    observer_may_receive: BTreeSet<ConnectionId>,
    /// Permissions as the policy owner resolved the sets above.
    grants: Grants,
}

#[derive(Clone, Debug)]
struct Return {
    request: ReturnRequest,
    phase: ReturnPhase,
    /// Permissions as the policy owner resolved `request.authorized`.
    grants: Grants,
}

/// Per-Session handoff state. Live records only: a consultation or return
/// leaves memory when it ends, and its bounded receipt answers status.
pub struct Handoffs {
    consultations: HashMap<OriginalId, Consultation>,
    /// The live consultation of each of its three connections.
    by_connection: HashMap<ConnectionId, OriginalId>,
    /// Consultation-linked handoffs until their restoration is done.
    links: HashMap<OriginalId, Link>,
    returns: HashMap<OriginalId, Return>,
    /// Consultations abandoned while their reservation was committing. A
    /// reservation that lands later is released, never activated.
    abandoned_reservations: HashSet<OriginalId>,
    /// Originals whose programme change a cut in flight blocked.
    pending: BTreeSet<OriginalId>,
    receipts: ReceiptIndex,
}

fn session(effects: Vec<Effect>) -> impl Iterator<Item = HandoffEffect> {
    effects.into_iter().map(HandoffEffect::Session)
}

impl Handoffs {
    pub fn new(receipt_capacity: usize) -> Self {
        Self {
            consultations: HashMap::new(),
            by_connection: HashMap::new(),
            links: HashMap::new(),
            returns: HashMap::new(),
            abandoned_reservations: HashSet::new(),
            pending: BTreeSet::new(),
            receipts: ReceiptIndex::new(receipt_capacity),
        }
    }

    fn replay(
        &self,
        original: &OriginalId,
        digest: &str,
    ) -> Option<Result<Admitted, HandoffError>> {
        self.receipts.get(original).map(|r| {
            if r.digest == digest {
                Ok(Admitted::Replay(r.clone()))
            } else {
                Err(HandoffError::Conflict)
            }
        })
    }

    /// Remove an ended consultation and its index entries.
    fn forget(&mut self, original: &OriginalId) -> Option<Consultation> {
        let k = self.consultations.remove(original)?;
        for c in [&k.request.remote, &k.request.primary, &k.request.candidate] {
            if self.by_connection.get(c) == Some(original) {
                self.by_connection.remove(c);
            }
        }
        self.pending.remove(original);
        Some(k)
    }

    /// Whether a new subscription may be installed. Until the Session's
    /// permitted-set gate carries this private floor (see the report), every
    /// path that calls [`Session::subscribe`] or [`Session::set_programme`]
    /// outside this module must ask first: a candidate stays muted until its audience
    /// applies, and under the private floor a route touching the primary or
    /// the candidate stays inside the private set.
    pub fn admits(&self, edge: &Edge) -> bool {
        for end in [&edge.source, &edge.receiver] {
            let Some(cid) = self.by_connection.get(end) else {
                continue;
            };
            let k = &self.consultations[cid];
            let private = [&k.request.primary, &k.request.candidate];
            let touches = |c: &ConnectionId| private.contains(&c);
            if !k.phase.private_floor() {
                if edge.source == k.request.candidate || edge.receiver == k.request.candidate {
                    return false;
                }
            } else if (touches(&edge.source) || touches(&edge.receiver))
                && !(touches(&edge.source) && touches(&edge.receiver))
            {
                return false;
            }
        }
        true
    }

    /// The live consultation that holds this connection, if any. A move
    /// admission on such a connection (for example `connection.replace`) must
    /// be refused while it is live, except this module's own handoff.
    pub fn consultation_of(&self, connection: &ConnectionId) -> Option<&OriginalId> {
        self.by_connection.get(connection)
    }

    pub fn phase(&self, consultation: &OriginalId) -> Option<&ConsultPhase> {
        self.consultations.get(consultation).map(|k| &k.phase)
    }

    pub fn return_phase(&self, ret: &OriginalId) -> Option<&ReturnPhase> {
        self.returns.get(ret).map(|r| &r.phase)
    }

    /// Ordinary status of a consultation or return: one lookup.
    pub fn receipt(&self, original: &OriginalId) -> Option<&Receipt> {
        self.receipts.get(original)
    }

    /// Live records held in memory (consultations, linked handoffs, returns).
    pub fn live_records(&self) -> usize {
        self.consultations.len() + self.links.len() + self.returns.len()
    }

    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }
}

#[cfg(test)]
mod tests;
