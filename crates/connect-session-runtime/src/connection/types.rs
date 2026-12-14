//! Values that cross the connection book's boundary: what callers hand in,
//! what adapters report, and the effects a turn returns.
use crate::host::Lane;
use crate::ids::{ConnectionId, InvalidId, OriginalId, ParticipantId, TrackId, MAX_ID_BYTES};
use std::collections::BTreeSet;
use std::fmt;

/// Most streams one Connection may offer or negotiate. Same bound as the
/// wire offer and the codec-binding validator.
pub const MAX_STREAMS: usize = 32;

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
    /// The endpoint (device technology binding) the Connection runs on.
    EndpointId
);
bounded_id!(
    /// The server-issued Core connection ID the media adapter knows this
    /// Connection by. Unique while the Connection is held in memory.
    RuntimeConnectionId
);

/// One physical negotiation attempt. Issued by the book, never by the wire,
/// and never reused within a book, so a late report from an earlier attempt
/// cannot touch a later one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AttemptId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Medium {
    Audio,
    Video,
    Screen,
    Data,
}

/// Direction as offered and answered (SDP-style, from the device's side).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum StreamDirection {
    SendRecv,
    SendOnly,
    RecvOnly,
    Inactive,
}

impl StreamDirection {
    /// An answer may narrow an offered direction, never widen it.
    pub fn permits(self, answered: StreamDirection) -> bool {
        match self {
            Self::SendRecv => true,
            Self::SendOnly => matches!(answered, Self::SendOnly | Self::Inactive),
            Self::RecvOnly => matches!(answered, Self::RecvOnly | Self::Inactive),
            Self::Inactive => answered == Self::Inactive,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfferedStream {
    pub id: TrackId,
    pub medium: Medium,
    pub direction: StreamDirection,
    /// Codec preferences in order. Opaque canonical names chosen by ingress.
    pub codecs: Vec<Box<str>>,
}

/// The immutable logical offer recorded at prepare.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Offer {
    pub streams: Vec<OfferedStream>,
}

impl Offer {
    pub(crate) fn valid(&self) -> bool {
        if self.streams.is_empty() || self.streams.len() > MAX_STREAMS {
            return false;
        }
        let mut ids = BTreeSet::new();
        self.streams
            .iter()
            .all(|s| !s.codecs.is_empty() && ids.insert(&s.id))
    }

    pub(crate) fn stream(&self, id: &TrackId) -> Option<&OfferedStream> {
        self.streams.iter().find(|s| &s.id == id)
    }
}

/// One negotiated stream, as the adapter's codec binding reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NegotiatedStream {
    pub id: TrackId,
    pub medium: Medium,
    pub direction: StreamDirection,
    pub codec: Box<str>,
    pub local_id: u16,
    pub stream_generation: u64,
    /// Must equal the Connection's generation.
    pub connection_generation: u64,
}

/// The adapter's answer to the offer. It proves nothing about media flow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    pub streams: Vec<NegotiatedStream>,
}

/// The adapter's physical admission: media can flow on the answered streams.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyReport {
    /// Exact negotiated bindings observed usable by the adapter.
    pub streams: Vec<NegotiatedStream>,
    pub stream_revision: u64,
    pub participant_revision: u64,
}

/// What a Ready Connection carries in place of `connections.readiness_json`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Readiness {
    pub streams: Vec<NegotiatedStream>,
    pub stream_revision: u64,
    pub participant_revision: u64,
}

/// Client-visible Connection state, with the same names as the public
/// `ConnectionState.state` values it maps to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ConnectionState {
    Preparing,
    Ready,
    /// A release is in flight at the adapter. Never written to storage.
    Retiring,
    Retired,
    /// The negotiation's physical outcome is unknown; the attempt is still
    /// bound until the adapter reports its release.
    Unknown,
}

impl ConnectionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Preparing => "preparing",
            Self::Ready => "ready",
            Self::Retiring => "retiring",
            Self::Retired => "retired",
            Self::Unknown => "unknown",
        }
    }
}

/// How a `connection.offer` original ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OfferOutcome {
    /// The adapter answered and admitted media. Operation state `completed`.
    Completed,
    /// The adapter definitely allocated nothing. Operation state `failed`.
    Refused,
    /// The adapter dropped the attempt before it was ready. `failed`.
    Failed,
    /// The owner cancelled before ready. `cancelled`.
    Cancelled,
    /// The deadline passed before ready. `failed`.
    Expired,
    /// The Connection was retired (Session or membership ended) before ready.
    /// `cancelled`.
    Ended,
    /// The adapter could not say whether it allocated. `unknown`.
    Unknown,
}

/// The phase of the offer original, as status reads report it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OfferPhase {
    /// Waiting for the durable store to confirm the accepted original.
    Reserving,
    /// The adapter is negotiating.
    Negotiating,
    /// The adapter answered; media is not admitted yet.
    Answered,
    /// Stopping after a cancel, deadline or end. With an attempt bound, the
    /// adapter is releasing it; with none, the original is waiting for the
    /// store's answer on `Accepted` before anything may be recorded.
    Aborting(OfferOutcome),
    Finished(OfferOutcome),
}

/// Why a Connection's lifetime ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RetireCause {
    /// `connection.end`, or the Session ended.
    Ended,
    /// A successor Connection replaced it.
    Replaced,
    /// Membership or permission was withdrawn.
    Revoked,
    /// The adapter released it without being asked (peer gone).
    Lost,
    /// It never became ready; the offer's outcome says why.
    Unestablished(OfferOutcome),
}

/// The client-visible fact a durable record or hint carries, in place of
/// re-reading the `connections` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionFact {
    pub connection: ConnectionId,
    pub participant: ParticipantId,
    pub membership_epoch: u64,
    pub endpoint: EndpointId,
    pub generation: u64,
    pub revision: u64,
    pub state: ConnectionState,
    pub replaces: Option<ConnectionId>,
    /// The stream revision when ready; `None` otherwise.
    pub stream_revision: Option<u64>,
}

/// Correlation for one in-flight journal acceptance. Only the host's
/// completion carries it back. It never becomes a journal key or wire ID.
/// Holding an old response prevents reuse even after eviction or restart.
#[derive(Clone, Debug)]
pub struct Reservation(std::sync::Arc<()>);

impl Reservation {
    pub(super) fn issue() -> Self {
        Self(std::sync::Arc::new(()))
    }
}
impl PartialEq for Reservation {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for Reservation {}

/// Durable results. These are the only things this module asks storage to
/// keep; each is a value the durable store writes, never a write performed
/// here. Live negotiation, answers, readiness and bindings stay in memory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Durable {
    /// The `connection.offer` original was accepted: its ID and intent digest
    /// for duplicate protection and the receipt.
    Accepted {
        /// Return this local token with the answer. Never persist it.
        reservation: Reservation,
        original: OriginalId,
        digest: String,
        connection: ConnectionId,
        participant: ParticipantId,
        membership_epoch: u64,
        /// Deadline in caller ticks.
        deadline: u64,
    },
    /// The original ended. `fact` is the Connection after it (`ready`, or
    /// `retired`/`unknown` when it never became ready); `recipients` get the
    /// matching journal entry (`connection_ready` or `connection_retired`).
    /// `readiness` is present only for `Completed`.
    Finished {
        original: OriginalId,
        outcome: OfferOutcome,
        fact: ConnectionFact,
        readiness: Option<Readiness>,
        recipients: BTreeSet<ParticipantId>,
    },
    /// A Connection that had become ready (or whose negotiation was unknown)
    /// ended. Journal `connection_retired` to `recipients`.
    Retired {
        fact: ConnectionFact,
        cause: RetireCause,
        recipients: BTreeSet<ParticipantId>,
    },
}

/// Work the caller dispatches after the turn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionEffect {
    /// Hand to the durable store's ordered writer.
    Durable(Durable),
    /// Media: start negotiating this offer for this attempt.
    Negotiate {
        original: OriginalId,
        connection: ConnectionId,
        runtime_connection: RuntimeConnectionId,
        attempt: AttemptId,
        generation: u64,
        offer: Offer,
    },
    /// Media: stop the attempt before it is ready and release what it holds.
    Abort {
        connection: ConnectionId,
        runtime_connection: RuntimeConnectionId,
        attempt: AttemptId,
    },
    /// Media: release a ready Connection's physical binding.
    Release {
        connection: ConnectionId,
        runtime_connection: RuntimeConnectionId,
        attempt: AttemptId,
        generation: u64,
    },
    /// Wake `expire(original, at)` at this tick.
    Schedule {
        original: OriginalId,
        connection: ConnectionId,
        at: u64,
    },
    /// Notice: a participant-local hint for a state nothing durable records.
    Hint {
        fact: ConnectionFact,
        recipients: BTreeSet<ParticipantId>,
    },
}

impl ConnectionEffect {
    /// The same carriers [`crate::Host`] routes session effects to.
    pub fn lane(&self) -> Lane {
        match self {
            Self::Durable(_) => Lane::Store,
            Self::Negotiate { .. } | Self::Abort { .. } | Self::Release { .. } => Lane::Media,
            Self::Schedule { .. } => Lane::Timer,
            Self::Hint { .. } => Lane::Notice,
        }
    }
}

/// Register a Connection (`connection.prepare`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrepareSpec {
    pub connection: ConnectionId,
    pub participant: ParticipantId,
    pub membership_epoch: u64,
    pub endpoint: EndpointId,
    pub runtime_connection: RuntimeConnectionId,
    /// Lineage generation, at least 1; above the replaced Connection's.
    pub generation: u64,
    pub replaces: Option<ConnectionId>,
    /// The only original that may run the offer exchange for this Connection.
    pub offer_original: OriginalId,
    pub offer: Offer,
    /// Frozen audience for this Connection's facts.
    pub recipients: BTreeSet<ParticipantId>,
}

/// Admit the `connection.offer` original.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfferRequest {
    pub original: OriginalId,
    pub connection: ConnectionId,
    /// Canonical intent digest. A retry with another digest conflicts.
    pub digest: String,
    /// Deadline in caller ticks.
    pub deadline: u64,
}

/// The current answer for an original, read without storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfferStatus {
    pub original: OriginalId,
    pub connection: ConnectionId,
    pub digest: String,
    pub phase: OfferPhase,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OfferAdmit {
    Accepted(Vec<ConnectionEffect>),
    /// The same original with the same digest: its current status.
    Replay(OfferStatus),
}

/// The result of an adapter report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Observed {
    Applied(Vec<ConnectionEffect>),
    /// Already applied. No new work.
    Duplicate,
    /// Unknown runtime connection, another attempt, or a phase that no longer
    /// accepts this report. Late evidence never changes state.
    Stale,
    /// The report contradicts the offer, the generation or an earlier answer.
    /// Nothing changes; the deadline still bounds the attempt.
    Invalid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionError {
    /// The Connection ID or runtime connection ID is already held.
    Exists,
    UnknownConnection,
    UnknownOriginal,
    /// The original exists with another digest, or the Connection belongs to
    /// another original.
    Conflict,
    InvalidRequest,
    /// The Connection is not in a state that accepts this command.
    WrongState,
    /// The deadline is not in the future.
    Expired,
    /// The offer already finished.
    Finished,
}

impl fmt::Display for ConnectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl std::error::Error for ConnectionError {}

/// A read-only copy of one Connection's live state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionView {
    pub fact: ConnectionFact,
    pub runtime_connection: RuntimeConnectionId,
    /// The attempt currently bound at the adapter, if any.
    pub attempt: Option<AttemptId>,
    pub observed_at: Option<u64>,
    pub answer: Option<Answer>,
    pub readiness: Option<Readiness>,
    pub offer: Option<OfferStatus>,
    pub retired: Option<RetireCause>,
}
