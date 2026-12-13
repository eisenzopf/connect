//! Fixed vocabularies stored as INTEGER codes. Each enum is defined once
//! here, with no lookup table in SQLite. A code is never reused: a retired
//! variant keeps its number and a new one takes the next number.
use crate::{Error, Result};

macro_rules! codes {
    ($(#[$meta:meta])* $name:ident { $($(#[$vmeta:meta])* $variant:ident = $code:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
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
    /// A mutating command, as the operation row records it.
    Command {
        ConnectionOffer = 1,
        ConnectionReplace = 2,
        ConnectionUpdate = 3,
        ConnectionEnd = 4,
        SessionInvite = 5,
        SessionAccept = 6,
        SessionReject = 7,
        SessionCancel = 8,
        SessionEnd = 9,
        SessionHandoff = 10,
        SessionConsult = 11,
        SessionConsultReturn = 12,
        SessionUpdate = 13,
        MessageSend = 14,
        ConversationParticipantAdd = 15,
        ConversationParticipantUpdate = 16,
        ConversationParticipantRemove = 17,
        ConversationHistoryShare = 18,
        ConversationClose = 19,
        ParticipantProvision = 20,
        NativeDataWrite = 21,
        NativeDtmfDelivery = 22,
        NativeStream = 23,
    }
}

codes! {
    /// The runtime capacity kind an operation holds (`capacity::Kind` in
    /// connect-session-runtime). Never stored: [`Command::capacity_kind`] is
    /// the one mapping, so a rehold after restart derives it from the row's
    /// command code.
    CapacityKind {
        Native = 1,
        Stream = 2,
        Operation = 3,
        DataWrite = 4,
        DtmfDelivery = 5,
    }
}

impl Command {
    /// The capacity kind of this command. Only `Native` operations carry a
    /// terminal reserve; every other kind stores NULL.
    pub fn capacity_kind(self) -> CapacityKind {
        match self {
            Self::ConnectionOffer | Self::ConnectionReplace => CapacityKind::Native,
            Self::NativeStream => CapacityKind::Stream,
            Self::NativeDataWrite => CapacityKind::DataWrite,
            Self::NativeDtmfDelivery => CapacityKind::DtmfDelivery,
            Self::ConnectionUpdate
            | Self::ConnectionEnd
            | Self::SessionInvite
            | Self::SessionAccept
            | Self::SessionReject
            | Self::SessionCancel
            | Self::SessionEnd
            | Self::SessionHandoff
            | Self::SessionConsult
            | Self::SessionConsultReturn
            | Self::SessionUpdate
            | Self::MessageSend
            | Self::ConversationParticipantAdd
            | Self::ConversationParticipantUpdate
            | Self::ConversationParticipantRemove
            | Self::ConversationHistoryShare
            | Self::ConversationClose
            | Self::ParticipantProvision => CapacityKind::Operation,
        }
    }
}

codes! {
    OperationState {
        Accepted = 1,
        /// An external attempt is about to be, or was, sent.
        Committing = 2,
        Succeeded = 3,
        /// With a [`FailureCode`]; `Interrupted` and `Expired` are written
        /// only by close-out.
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
        /// Close-out of an Accepted row past its deadline.
        Expired = 2,
        Refused = 3,
        Forbidden = 4,
        Conflict = 5,
        Invalid = 6,
        Unavailable = 7,
        ProviderFailed = 8,
        Timeout = 9,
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
