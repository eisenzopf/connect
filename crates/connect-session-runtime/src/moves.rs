//! The typed move plan shared by `connection.replace` and `session.handoff`.
//!
//! Both public verbs reserve one original and run the same executor. They
//! differ only in the physical outcome:
//! - [`MoveVariant::ReplaceAttachment`]: one participant moves to a new device.
//!   The old attachment's sending is fenced at the cut and it is retired, after
//!   an optional bounded receive-only drain.
//! - [`MoveVariant::TransferResponsibility`]: another participant takes the
//!   speaking role. The old sender is fenced at the cut and keeps only an
//!   explicitly requested receive-only observer leg.
pub(crate) mod selection;

use crate::ids::{ConnectionId, OriginalId, ParticipantId};
use crate::session::TrackKey;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    /// The former speaker keeps a receive-only path.
    Observe,
    /// The former speaker leaves the Session at the cut.
    Leave,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleScope {
    /// Only this Session's roles change.
    Session,
    /// The Conversation default changes with this Session. The caller must
    /// have reserved this Conversation default revision under the same original.
    Conversation { default_revision: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MoveVariant {
    ReplaceAttachment {
        participant: ParticipantId,
        old: ConnectionId,
        new: ConnectionId,
    },
    TransferResponsibility {
        from: ParticipantId,
        from_connection: ConnectionId,
        to: ParticipantId,
        to_connection: ConnectionId,
        disposition: Disposition,
        scope: RoleScope,
    },
}

impl MoveVariant {
    /// The attachment that serves before the cut.
    pub fn incumbent(&self) -> &ConnectionId {
        match self {
            Self::ReplaceAttachment { old, .. } => old,
            Self::TransferResponsibility {
                from_connection, ..
            } => from_connection,
        }
    }

    /// The attachment that serves after the cut.
    pub fn successor(&self) -> &ConnectionId {
        match self {
            Self::ReplaceAttachment { new, .. } => new,
            Self::TransferResponsibility { to_connection, .. } => to_connection,
        }
    }
}

/// A negotiated bounded receive-only drain for the replaced device.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DrainPolicy {
    /// Ticks after the actual publication.
    pub duration: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveRequest {
    /// Published lifecycle state at admission, supplied by the trusted
    /// owner. An attached connection alone cannot establish engagement.
    pub engagement: crate::SessionEngagement,
    /// Expected Session topology revision of the operation.
    pub expected_revision: u64,
    pub original: OriginalId,
    /// Canonical intent digest. A retry with another digest conflicts.
    pub digest: String,
    pub variant: MoveVariant,
    /// Tracks the successor must prove usable before the cut.
    pub required: Vec<TrackKey>,
    /// Preparation deadline in caller ticks.
    pub deadline: u64,
    pub drain: Option<DrainPolicy>,
    /// The profile promises a durable reservation: private preparation waits
    /// for the Store worker to confirm the original (`move.reserved`). An
    /// ephemeral profile prepares in the admitting turn.
    pub durable: bool,
    /// Sources the successor is authorized to receive, as the policy owner
    /// resolved them at admission (receiver and sender permission per pair).
    /// The cut adds no receive edge from any other source; there is no
    /// inherit-everything default.
    pub successor_may_receive: std::collections::BTreeSet<ConnectionId>,
}

/// Each deadline carries its kind, so a preparation, drain or notice timer can
/// never be delivered as another kind's expiry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TimerKind {
    Preparation,
    Drain,
    /// A private consultation has to be switched by then.
    Consultation,
}

/// The four device-change phases, plus terminal results.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MovePhase {
    /// The incumbent serves while the durable reservation commits.
    Reserving,
    /// The incumbent serves while the successor prepares.
    Preparing,
    /// One guarded publication is in flight at the adapter.
    CutInFlight {
        route_generation: u64,
    },
    /// The adapter could not say whether it published. Reconcile the original.
    Uncertain {
        route_generation: u64,
    },
    /// The successor serves; the replaced receiver drains until `until`.
    Draining {
        route_generation: u64,
        until: u64,
    },
    /// The successor serves alone.
    Alone {
        route_generation: u64,
        retired: RetireReason,
    },
    Cancelled,
    Expired,
    /// Authority changed before the cut.
    Revoked,
    /// The adapter definitely refused preparation. The incumbent keeps serving.
    Refused,
}

impl MovePhase {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Alone { .. } | Self::Cancelled | Self::Expired | Self::Revoked | Self::Refused
        )
    }

    pub fn published(&self) -> bool {
        matches!(self, Self::Draining { .. } | Self::Alone { .. })
    }
}

/// Why the replaced receiver stopped. Recorded separately so a deadline
/// retirement is never counted as a successful presentation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetireReason {
    /// No drain was negotiated; the incumbent stopped at the cut.
    AtCut,
    /// The successor presented every required track.
    Takeover,
    /// The fixed drain deadline passed.
    Deadline,
    /// The affected permission was withdrawn.
    Revoked,
    /// The Session or connection ended.
    Ended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadyOutcome {
    /// This observation cleared a requirement; `remaining` are still missing.
    Satisfied { remaining: usize },
    /// The last requirement cleared. The move is runnable.
    AllReady,
    /// Already cleared. No new work.
    Duplicate,
    /// Wrong candidate generation, unknown track or a move that is no longer
    /// preparing. Late evidence never switches media.
    Stale,
}

/// Per-track readiness slots for one candidate generation.
#[derive(Clone, Debug)]
pub(crate) struct Readiness {
    generation: u64,
    slots: BTreeMap<TrackKey, bool>,
    outstanding: usize,
}

impl Readiness {
    pub(crate) fn new(generation: u64, required: &[TrackKey]) -> Self {
        let slots: BTreeMap<_, _> = required.iter().cloned().map(|k| (k, false)).collect();
        Self {
            generation,
            outstanding: slots.len(),
            slots,
        }
    }

    pub(crate) fn observe(&mut self, track: &TrackKey, generation: u64) -> ReadyOutcome {
        if generation != self.generation {
            return ReadyOutcome::Stale;
        }
        match self.slots.get_mut(track) {
            None => ReadyOutcome::Stale,
            Some(true) => ReadyOutcome::Duplicate,
            Some(slot) => {
                *slot = true;
                self.outstanding -= 1;
                if self.outstanding == 0 {
                    ReadyOutcome::AllReady
                } else {
                    ReadyOutcome::Satisfied {
                        remaining: self.outstanding,
                    }
                }
            }
        }
    }

    pub(crate) fn ready(&self) -> bool {
        self.outstanding == 0
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }
}

/// The exact generations a move was prepared against. The cut compares only
/// these, so an unrelated move in the same Session cannot invalidate it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Expected {
    pub(crate) attachments: Vec<(ConnectionId, u64)>,
    pub(crate) epochs: Vec<(ParticipantId, u64)>,
}

#[derive(Clone, Debug)]
pub(crate) struct Move {
    pub(crate) request: MoveRequest,
    // The signed target can negotiate overlap only during preparation.
    pub(crate) overlap: Option<Box<ReceiverOverlap>>,
    pub(crate) flow: selection::Flow,
    pub(crate) readiness: Readiness,
    pub(crate) expected: Expected,
    /// The plan handed to the adapter while the cut is in flight. Completion
    /// applies exactly this plan, never a recomputed one.
    pub(crate) plan: Option<CutPlan>,
    /// An authorized cancel crossed the issue of this move's physical cut.
    /// It can only apply if that exact attempt is proved unpublished.
    pub(crate) cancel_on_nonpublication: bool,
    /// Consultation and durable follower already authorized at admission.
    /// The physical move has its own (client operation) original.
    pub(crate) linked_transfer: Option<Box<(OriginalId, OriginalId)>>,
    /// Whether the exact issued cut had a successor sender to fence. This
    /// survives uncertainty and is never a current grant.
    pub(crate) issued_sender: bool,
    /// The target's exact stay, independent of a change of speaking role.
    pub(crate) target_stay: u64,
    /// A followed Store publication may have projected its revision before
    /// the physical acknowledgement reaches this Session.
    pub(crate) projected_cut: bool,
    /// A previously public incumbent detached while this exact attempt was
    /// being published. It can preserve appearance only to the original deadline.
    pub(crate) public_claim: Option<u64>,
    /// Withdrawals that arrived while the cut was in flight. They are applied
    /// in the same turn that learns the publication outcome.
    pub(crate) deferred: Vec<(ParticipantId, crate::session::Withdrawal, u64)>,
}

/// A single physical publication, scoped by the Session slot that issued
/// it. Retrying an unpublished cut can target the same route generation.
/// The adapter returns this entire token unchanged, including on reconcile.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CutAttempt {
    pub original: OriginalId,
    pub route_generation: u64,
    pub sequence: u64,
}

/// What the adapter must do at the guarded publication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CutPlan {
    pub attempt: CutAttempt,
    /// Directed edges whose source moves from the incumbent to the successor.
    pub switch_sources: Vec<crate::session::Edge>,
    /// Edges the successor starts receiving at the cut.
    pub add_receivers: Vec<crate::session::Edge>,
    /// Edges removed at the cut (incumbent receive legs without drain/observe,
    /// and the private leg between the transfer parties).
    pub remove: Vec<crate::session::Edge>,
    /// Attachments whose sending is fenced at the cut.
    pub fence_senders: Vec<ConnectionId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CutRefusal {
    NotReady,
    InFlight,
    NotPreparing,
    Expired,
    /// An affected attachment or participant generation changed.
    Changed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CutOutcome {
    Published,
    /// Explicitly not published; another attempt is safe after a dependency change.
    Unpublished,
    /// The adapter cannot say. Reconcile under the original.
    Uncertain,
}

#[derive(Clone, Debug)]
pub(crate) struct ReceiverOverlap {
    pub(crate) presentation: TrackKey,
    pub(crate) publication: Option<(CutAttempt, u64)>,
}
