//! Fixed vocabularies stored as INTEGER codes. Each enum is defined once
//! here, with no lookup table in SQLite. A code is never reused: a retired
//! variant keeps its number and a new one takes the next number.
use crate::{Error, Result};

macro_rules! codes {
    ($(#[$meta:meta])* $name:ident { $($(#[$vmeta:meta])* $variant:ident = $code:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
        pub enum $name { $($(#[$vmeta])* $variant = $code),+ }

        impl $name {
            /// Every variant, in code order.
            pub const ALL: &'static [$name] = &[$($name::$variant),+];

            /// The stored INTEGER code.
            pub fn code(self) -> i64 {
                self as i64
            }

            /// The variant for a stored code.
            pub fn from_code(code: i64) -> Result<Self> {
                match code {
                    $($code => Ok($name::$variant),)+
                    _ => Err(Error::Invalid(concat!("unknown ", stringify!($name), " code"))),
                }
            }
        }

        impl rusqlite::types::FromSql for $name {
            fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
                let code = value.as_i64()?;
                $name::from_code(code).map_err(|_| rusqlite::types::FromSqlError::OutOfRange(code))
            }
        }

        impl rusqlite::types::ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
                Ok(rusqlite::types::ToSqlOutput::from(self.code()))
            }
        }
    };
}

codes! {
    /// A mutating command, as the operation row records it. Each code names
    /// one command *and* the path that runs it, because the capacity budget
    /// (`connect-store/src/tasks/budget.rs`) depends on the tables the path
    /// writes: a native `connection.offer` and a SIP `connection.offer` are
    /// different codes.
    Command {
        /// `connection.offer` over a native connection: writes
        /// `native_offer_operations` (a `native_admission_sources` row).
        ConnectionOffer = 1,
        /// `connection.replace`: a ledger-version-1 operation and, once
        /// allocated, `native_replacement_lifetimes` (a
        /// `native_admission_sources` row).
        ConnectionReplace = 2,
        /// `connection.update` over a native stream.
        ConnectionUpdate = 3,
        /// `connection.end` over a native stream.
        ConnectionEnd = 4,
        SessionInvite = 5,
        SessionAccept = 6,
        SessionReject = 7,
        SessionCancel = 8,
        SessionEnd = 9,
        /// `session.handoff`: a ledger-version-1 operation only.
        SessionHandoff = 10,
        /// `session.consult`: a ledger-version-1 operation only.
        SessionConsult = 11,
        /// `session.consult.return`: a ledger-version-1 operation only.
        SessionConsultReturn = 12,
        SessionUpdate = 13,
        /// `message.send` to a conversation (not a native stream).
        MessageSend = 14,
        ConversationParticipantAdd = 15,
        ConversationParticipantUpdate = 16,
        ConversationParticipantRemove = 17,
        ConversationHistoryShare = 18,
        ConversationClose = 19,
        ParticipantProvision = 20,
        /// `message.send` over a native stream: a stream operation plus one
        /// `native_data_writes` row per target.
        StreamData = 21,
        /// `dtmf.send` over a native stream: a stream operation plus one
        /// `native_dtmf_deliveries` row per target.
        StreamDtmf = 22,
        StreamSubscribe = 23,
        StreamUnsubscribe = 24,
        CapabilityAdvertise = 25,
        StreamReconcile = 26,
        /// `connection.offer` of an initial SIP call: a ledger-version-1
        /// operation, no native row.
        TelephoneOffer = 27,
        /// `dtmf.send` raised by received SIP DTMF: ledger version 0 and no
        /// native row, so no budget term.
        ReceivedDtmf = 28,
    }
}

codes! {
    /// The runtime capacity kind an entry holds (`capacity::Kind` in
    /// connect-session-runtime). Never stored: [`Command::capacity`] is the
    /// one mapping, so a rehold after restart derives it from the row's
    /// command code.
    CapacityKind {
        /// A `native_admission_sources` row (native offer or replacement).
        Native = 1,
        /// A `native_stream_operations` row.
        Stream = 2,
        /// A ledger-version-1 operation that is not terminal.
        Operation = 3,
        /// A `native_data_writes` row without a disposition (per target).
        DataWrite = 4,
        /// A `native_dtmf_deliveries` row without a disposition (per target).
        Dtmf = 5,
    }
}

/// What one command writes, term by term, as `budget.rs` sums it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capacity {
    /// The kind the operation row itself holds: the first term. None when
    /// the command writes no budget term (it consumes only stored rows).
    pub kind: Option<CapacityKind>,
    /// Every budget term the command's path writes, the operation's own
    /// first, then per-target entries.
    pub terms: &'static [CapacityKind],
}

use CapacityKind as K;

/// The one capacity table, filled from what each command's path writes
/// in connect-store (December 13, 2026):
///
/// | budget.rs term | written by |
/// |---|---|
/// | `operations WHERE ledger_version=1` | `transitions/mod.rs` (replace, handoff, consult, consult return), `initial_telephone.rs` (SIP offer) |
/// | `native_admission_sources` | `native_offers.rs` (`native_offer_operations`), replacement allocation (`native_replacement_lifetimes`) |
/// | `native_stream_operations` | `transitions/native_streams.rs` and its codec/reconcile paths |
/// | `native_data_writes` | stream `message.send`, per target |
/// | `native_dtmf_deliveries` | stream `dtmf.send`, per target |
///
/// Ruling (December 2026): `connection.replace` counts as Native only. v3
/// keeps one operation row for it, and the native reserve covers its finish
/// and receipt, so it is not also an Operation term (connect-store's
/// `budget.rs` counts it in both; the runtime capacity module holds Native).
///
/// Every other command (ledger version 0, no native row) writes no term.
/// `tests/rules.rs` pins this table and checks every command code against
/// it exactly once.
pub const CAPACITY: &[(Command, &[CapacityKind])] = &[
    (Command::ConnectionOffer, &[K::Native]),
    (Command::ConnectionReplace, &[K::Native]),
    (Command::ConnectionUpdate, &[K::Stream]),
    (Command::ConnectionEnd, &[K::Stream]),
    (Command::SessionInvite, &[]),
    (Command::SessionAccept, &[]),
    (Command::SessionReject, &[]),
    (Command::SessionCancel, &[]),
    (Command::SessionEnd, &[]),
    (Command::SessionHandoff, &[K::Operation]),
    (Command::SessionConsult, &[K::Operation]),
    (Command::SessionConsultReturn, &[K::Operation]),
    (Command::SessionUpdate, &[]),
    (Command::MessageSend, &[]),
    (Command::ConversationParticipantAdd, &[]),
    (Command::ConversationParticipantUpdate, &[]),
    (Command::ConversationParticipantRemove, &[]),
    (Command::ConversationHistoryShare, &[]),
    (Command::ConversationClose, &[]),
    (Command::ParticipantProvision, &[]),
    (Command::StreamData, &[K::Stream, K::DataWrite]),
    (Command::StreamDtmf, &[K::Stream, K::Dtmf]),
    (Command::StreamSubscribe, &[K::Stream]),
    (Command::StreamUnsubscribe, &[K::Stream]),
    (Command::CapabilityAdvertise, &[K::Stream]),
    (Command::StreamReconcile, &[K::Stream]),
    (Command::TelephoneOffer, &[K::Operation]),
    (Command::ReceivedDtmf, &[]),
];

impl Command {
    /// Whether an operation of this command may save an attempt that
    /// signals a device. The others send nothing to a device of their own,
    /// so the writer refuses such an attempt for them and every saved one
    /// has a name in the closed provider list of the contract.
    pub fn signals_device(self) -> bool {
        matches!(
            self,
            Self::ConnectionOffer
                | Self::ConnectionReplace
                | Self::ConnectionUpdate
                | Self::ConnectionEnd
                | Self::SessionEnd
                | Self::SessionHandoff
                | Self::SessionConsult
                | Self::SessionConsultReturn
                | Self::StreamData
                | Self::StreamDtmf
                | Self::StreamSubscribe
                | Self::StreamUnsubscribe
                | Self::CapabilityAdvertise
                | Self::StreamReconcile
                | Self::TelephoneOffer
                | Self::ReceivedDtmf
        )
    }

    /// What this command writes per the capacity table. Only a command
    /// whose operation holds `Native` carries a terminal reserve.
    pub fn capacity(self) -> Capacity {
        let terms = CAPACITY
            .iter()
            .find(|(command, _)| *command == self)
            .map_or(&[][..], |(_, terms)| *terms);
        Capacity {
            kind: terms.first().copied(),
            terms,
        }
    }

    /// The kind the operation row holds, if any.
    pub fn capacity_kind(self) -> Option<CapacityKind> {
        self.capacity().kind
    }
}

codes! {
    /// Original server-selected delivery class. Never a live media grant.
    ReplacementTransport {
        Native = 1,
        Webrtc = 2,
        Telephone = 3,
    }
}

codes! {
    OperationState {
        Accepted = 1,
        /// An external attempt is about to be, or was, sent.
        Committing = 2,
        Succeeded = 3,
        /// With a [`FailureCode`]; `Interrupted` is written only by
        /// close-out, `Expired` by close-out or the owning process's finish.
        Failed = 4,
        Cancelled = 5,
        /// A restart found it Committing; awaiting reconciliation.
        Unknown = 6,
    }
}

impl OperationState {
    /// Accepted or Committing: the owning process may still finish it.
    pub fn is_open(self) -> bool {
        matches!(self, Self::Accepted | Self::Committing)
    }
}

codes! {
    FailureCode {
        /// Close-out of an Accepted row of a dead process; retryable.
        Interrupted = 1,
        /// Past its deadline: close-out of an Accepted row, or the owning
        /// process's own finish (from Accepted or Committing).
        Expired = 2,
        Refused = 3,
        Forbidden = 4,
        Conflict = 5,
        Invalid = 6,
        Unavailable = 7,
        ProviderFailed = 8,
        Timeout = 9,
        /// Selection failed before any route or adapter effect.
        SelectionNotFound = 10,
        SelectionIncompatible = 11,
    }
}

impl FailureCode {
    pub(crate) fn selection_refusal(self) -> bool {
        matches!(self, Self::SelectionNotFound | Self::SelectionIncompatible)
    }
}

codes! {
    EventKind {
        OperationAccepted = 1,
        OperationUpdated = 2,
        OperationCompleted = 3,
        ConnectionPreparing = 4,
        ConnectionReady = 5,
        ConnectionReplaced = 6,
        ConnectionRetired = 7,
        SessionControl = 8,
        SessionInterrupted = 9,
        ConversationParticipantAdded = 10,
        ConversationParticipantUpdated = 11,
        ConversationParticipantRemoved = 12,
        InvitationIssued = 13,
        InvitationClosed = 14,
        HistoryShared = 15,
        Message = 16,
        MessageReceipt = 17,
        RecordReady = 18,
        RecordUnavailable = 19,
        ContextDelivery = 20,
        NativeDataWrite = 21,
    }
}

impl EventKind {
    /// `operation_*` kinds, which must name their operation.
    pub fn is_operation(self) -> bool {
        matches!(
            self,
            Self::OperationAccepted | Self::OperationUpdated | Self::OperationCompleted
        )
    }
}

codes! {
    ResourceKind {
        Conversation = 1,
        Session = 2,
        Connection = 3,
        Participant = 4,
        Invitation = 5,
        Message = 6,
        Record = 7,
        Operation = 8,
        Call = 9,
    }
}

codes! {
    SourceKind {
        ConnectJournal = 1,
        OperationLedger = 2,
        Provider = 3,
        Device = 4,
    }
}

codes! {
    Provider {
        SipInitial = 1,
        SipConsult = 2,
        DeviceSignal = 3,
        Assistant = 4,
        Transcription = 5,
        /// The outbound INVITE of a telephone replace; `provider_ref` is its
        /// SIP Call-ID, written before the INVITE is sent.
        SipReplace = 6,
    }
}

codes! {
    EffectState {
        Submitting = 1,
        Confirmed = 2,
        Failed = 3,
        Unknown = 4,
    }
}

codes! {
    Direction {
        Inbound = 1,
        Outbound = 2,
    }
}

codes! {
    EndReason {
        Hangup = 1,
        RemoteHangup = 2,
        Busy = 3,
        NoAnswer = 4,
        Cancelled = 5,
        Transferred = 6,
        Failure = 7,
        Timeout = 8,
    }
}

codes! {
    Role {
        Member = 1,
        Moderator = 2,
        Owner = 3,
        Observer = 4,
    }
}

codes! {
    InvitationState {
        Pending = 1,
        Accepted = 2,
        Rejected = 3,
        Revoked = 4,
    }
}

codes! {
    /// A runtime-owned keyspace, handed out in reserved blocks.
    KeyKind {
        Conversation = 1,
        Session = 2,
        Call = 3,
    }
}
