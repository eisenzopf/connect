//! Session lifecycle and conversation membership, owned in memory.
//!
//! Two owners take part, as `connect-session-runtime-proposal.html` assigns
//! them:
//!
//! * [`Conversation`] owns membership: who is a member, under which
//!   membership epoch and role, and which invitations are pending. A member
//!   who leaves or is removed closes their epoch; a later admission opens a
//!   new one.
//! * [`SessionMembership`] owns one Session's lifecycle (invited, accepted,
//!   ended) and its presence list (invited, present, left, removed), each
//!   entry pinned to the membership epoch it was granted under.
//!
//! Permission checks read only this owner state and the caller's
//! authenticated [`Actor`]; nothing here reads storage. Every accepted
//! command returns at most one durable [`Intent`] for the Store lane, and the
//! media work of the route owner ([`crate::Session`]) in the same turn, so a
//! revocation fences the participant's routes in the turn that decides it.
//!
//! Membership changes reach Sessions as typed messages between owners:
//!
//! * [`Grant`]: the conversation admits a participant into one Session under
//!   its current epoch. Issuing the grant registers the Session as a
//!   dependent of that epoch in the same conversation turn, so a revocation
//!   decided afterwards always names the Session.
//! * [`Revocation`]: the conversation closed an epoch. Every dependent
//!   Session removes the participant and fences their routes. A Session that
//!   learns the revocation before a grant of the closed epoch arrives refuses
//!   that grant, so a concurrent join cannot escape the removal.
//! * [`Release`]: a Session no longer depends on an epoch (the participant
//!   left or the Session ended); the conversation forgets the dependency.
//!
//! Work in every step is proportional to the named participants, their
//! connections and the Sessions that depend on them, never to the number of
//! resident Sessions or conversations.
mod conversation;
mod lane;
mod lifecycle;
mod load;
mod originals;
#[cfg(test)]
mod tests;

pub use conversation::{close, Conversation, ConversationLimits, Invitation, Member};
pub use lane::{Coalesce, Mailbox, Next, PriorityCommand};
pub(crate) use lifecycle::Owner;
pub use lifecycle::{
    CancelInvitation, CancelledInvitations, EndDispatch, EndFrom, EndJoin, EndKind, EndTurn,
    GraceTimer, Interruption, InvitationReply, InvitationSource, MembershipAction,
    MembershipOriginal, MembershipRequest, MembershipStage, MembershipStamp, MembershipWrite,
    PendingInvitation, Permission, Phase, Presence, PresenceState, SessionLimits, SessionMember,
    SessionMembership, TerminalFence, INTERRUPTED,
};
pub use load::{Loading, Snapshot};

use crate::ids::{InvalidId, OriginalId, ParticipantId, SessionId, MAX_ID_BYTES};
use crate::session::Effect;
use std::fmt;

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

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

bounded_id!(
    /// Conversation that owns the membership.
    ConversationId
);
bounded_id!(
    /// Stable authenticated principal behind a participant.
    IdentityId
);
bounded_id!(
    /// A conversation invitation.
    InvitationId
);

/// A member's or Session participant's role. The only rule the runtime
/// enforces itself is the protocol's: an Observer may listen but never be
/// a media source (`connect_protocol::session_control::role_permits_rtp_source`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Role(Box<str>);

impl Role {
    pub const OBSERVER: &'static str = "observer";
    /// May remove other members (not the conversation's owner).
    pub const MANAGER: &'static str = "manager";

    /// Same bound as the protocol's role check: 1 to 64 bytes, no control
    /// characters.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidId> {
        let value = value.into();
        if value.is_empty() || value.len() > 64 || value.chars().any(char::is_control) {
            return Err(InvalidId);
        }
        Ok(Self(value.into_boxed_str()))
    }

    pub fn participant() -> Self {
        Self("participant".into())
    }

    pub fn observer() -> Self {
        Self(Self::OBSERVER.into())
    }

    pub fn manager() -> Self {
        Self(Self::MANAGER.into())
    }

    pub fn is_manager(&self) -> bool {
        &*self.0 == Self::MANAGER
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn may_send(&self) -> bool {
        &*self.0 != Self::OBSERVER
    }
}

/// The caller as ingress authenticated it. The runtime never authenticates;
/// it checks this against owner state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Actor {
    pub identity: IdentityId,
    /// Installation administrator (`admin` scope).
    pub admin: bool,
    /// May manage any Session of the conversation (`session.manage` scope).
    pub manage_sessions: bool,
    /// The caller's current Participant and membership epoch in the
    /// Conversation, as the service's directory states them. Read only for a
    /// manager who never had a place in the Session.
    pub place: Option<(ParticipantId, u64)>,
}

impl Actor {
    pub fn member(identity: IdentityId) -> Self {
        Self {
            identity,
            admin: false,
            manage_sessions: false,
            place: None,
        }
    }
}

/// An original command: its logical operation ID and canonical intent
/// digest. A retry with the same digest replays; another digest conflicts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Original {
    pub id: OriginalId,
    pub digest: String,
}

/// Why a command was refused. A refused command changes nothing and emits
/// no intent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The actor lacks the permission in current owner state.
    Forbidden,
    /// The original exists with another digest.
    Conflict,
    /// The expected revision is not the owner's current revision.
    StaleRevision,
    /// The command does not fit the current state (for example accepting
    /// without a pending invitation, or inviting someone already present).
    WrongState,
    UnknownParticipant,
    UnknownInvitation,
    InvitationExpired,
    /// The grant's epoch was closed by a revocation this owner has seen.
    StaleEpoch,
    /// The grant names another conversation or Session.
    WrongScope,
    UnknownConnection,
    Ended,
    /// The Conversation has begun to close or is closed, and takes no new
    /// Session or decision to join one.
    ConversationClosed,
    Capacity,
    InvalidRequest,
    /// The owner is fenced after the writer refused one of its intents, or
    /// its membership is still loading past the caller's deadline. The
    /// client retries after the reload.
    Unavailable,
    /// The request's deadline passed while it waited for admission. Nothing
    /// was recorded, so the same operation ID may be retried.
    Deadline,
}

impl Refusal {
    /// The public error code, as the Store path reports it today.
    pub fn code(self) -> &'static str {
        match self {
            Self::Forbidden | Self::UnknownParticipant | Self::WrongScope => "forbidden",
            Self::Conflict
            | Self::StaleRevision
            | Self::WrongState
            | Self::StaleEpoch
            | Self::Ended
            | Self::UnknownInvitation
            | Self::InvitationExpired => "conflict",
            Self::ConversationClosed => "conversation-closed",
            Self::UnknownConnection | Self::InvalidRequest => "invalid-request",
            Self::Capacity => "capacity-exceeded",
            Self::Unavailable => "unavailable",
            Self::Deadline => "deadline-exceeded",
        }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for Refusal {}

/// The conversation's permission for one participant to appear in one
/// Session under one membership epoch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Grant {
    pub conversation: ConversationId,
    pub session: SessionId,
    pub participant: ParticipantId,
    pub identity: IdentityId,
    pub epoch: u64,
    pub role: Role,
}

/// The conversation closed `participant`'s `epoch`. The host delivers it to
/// each Session in `sessions` as a turn of its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Revocation {
    /// The original whose acceptance closed the epoch.
    pub original: OriginalId,
    pub conversation: ConversationId,
    pub participant: ParticipantId,
    pub epoch: u64,
    pub sessions: Vec<SessionId>,
}

/// A Session no longer depends on `participant`'s `epoch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Release {
    pub session: SessionId,
    pub participant: ParticipantId,
    pub epoch: u64,
}

/// How a member departed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Departure {
    Left,
    Removed {
        reason: Option<Box<str>>,
    },
    /// The identity or credential behind the member was revoked; arrives on
    /// the priority lane from the binding index (R5).
    Revoked {
        cause: RevocationCause,
    },
}

/// Why an identity or credential was revoked, as the binding index reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RevocationCause {
    IdentityRevoked,
    CredentialRevoked,
    TenantSuspended,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InvitationOutcome {
    Declined,
    Cancelled,
}

/// A Session's terminal result, carried by the intent that ends it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ending {
    pub kind: EndKind,
    pub reason: Box<str>,
}

/// The durable fact of one accepted command. The Store worker records the
/// original's outcome and appends this fact to the journal, visible to
/// `Intent::audience`. Nothing transient is in it: connections, routes,
/// readiness and phase observations stay in memory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fact {
    MemberAdmitted {
        participant: ParticipantId,
        identity: IdentityId,
        role: Role,
        epoch: u64,
        /// The invitation this admission used, or the identity's pending
        /// invitation it superseded.
        invitation: Option<InvitationId>,
    },
    InvitationIssued {
        invitation: InvitationId,
        identity: IdentityId,
        role: Role,
        expires_at: u64,
        /// An expired pending invitation for the same identity it replaced.
        replaced: Option<InvitationId>,
    },
    InvitationClosed {
        invitation: InvitationId,
        outcome: InvitationOutcome,
    },
    MemberDeparted {
        participant: ParticipantId,
        epoch: u64,
        departure: Departure,
        /// Pending invitations the departed member had issued, now cancelled.
        cancelled_invitations: Vec<InvitationId>,
    },
    RoleChanged {
        participant: ParticipantId,
        epoch: u64,
        role: Role,
    },
    TopologyConfirmed {
        departed: Option<ParticipantId>,
    },
    SessionPolicyChanged {
        by: ParticipantId,
        codec: bool,
    },
    SessionOpened {
        creator: ParticipantId,
        creator_epoch: u64,
        invited: Vec<(ParticipantId, u64)>,
        phase: Phase,
    },
    ParticipantsInvited {
        invited: Vec<(ParticipantId, u64)>,
    },
    InvitationAccepted {
        source: std::sync::Arc<InvitationSource>,
        participant: ParticipantId,
        epoch: u64,
        /// The Session left `Invited` with this acceptance.
        session_accepted: bool,
    },
    InvitationRejected {
        source: std::sync::Arc<InvitationSource>,
        participant: ParticipantId,
        epoch: u64,
        ending: Option<Ending>,
    },
    Cancelled {
        ending: Ending,
        invitations: Box<CancelledInvitations>,
    },
    ParticipantLeft {
        participant: ParticipantId,
        epoch: u64,
        /// The participant who asked, when the actor is one; a manager with
        /// only an authenticated scope has none.
        by: Option<ParticipantId>,
        ending: Option<Ending>,
    },
    /// The conversation closed the participant's epoch while they were
    /// invited to or present in this Session.
    ParticipantRemoved {
        participant: ParticipantId,
        epoch: u64,
        ending: Option<Ending>,
    },
    SessionRoleChanged {
        participant: ParticipantId,
        epoch: u64,
        role: Role,
    },
    SessionEnded {
        by: Option<SessionMember>,
        reason_code: u16,
        recipients: Box<[SessionMember]>,
        ending: Ending,
    },
}

/// A durable intent for the Store lane.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Intent {
    pub original: OriginalId,
    pub conversation: ConversationId,
    /// `None` for a conversation-scoped fact.
    pub session: Option<SessionId>,
    /// The owner's revision this change was decided against. The writer
    /// refuses the intent unless the durable revision still equals it, so a
    /// stale owner cannot overwrite newer records (the owner then fences and
    /// reloads: [`Conversation::write_refused`]). `SessionOpened` creates its
    /// record and has base 0 with revision 0.
    pub base_revision: u64,
    /// The owner's revision after the change: conversation revision, or the
    /// Session's topology revision.
    pub revision: u64,
    /// Identities whose journal view receives the fact, frozen here.
    pub audience: Vec<IdentityId>,
    pub fact: Fact,
}

/// What one accepted turn decided.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Decision {
    pub revision: u64,
    /// Store lane. At most one per command.
    pub intent: Option<Intent>,
    /// Route-owner effects (fences, retirements, hints), in decision order.
    /// The host routes them with [`crate::route`]: media first.
    pub effects: Vec<Effect>,
    /// Conversation to Session messages.
    pub revocations: Vec<Revocation>,
    /// Session to conversation messages.
    pub releases: Vec<Release>,
}

/// The answer to an original command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// Boxed: a decision is much larger than a replay.
    Applied(Box<Decision>),
    /// The same original with the same digest was already applied at
    /// `revision`; nothing changed and nothing is written again.
    Replay { revision: u64 },
}

impl From<Decision> for Answer {
    fn from(d: Decision) -> Self {
        Self::Applied(Box::new(d))
    }
}

impl Answer {
    pub fn decision(&self) -> Option<&Decision> {
        match self {
            Self::Applied(d) => Some(d),
            Self::Replay { .. } => None,
        }
    }
}
