//! Integer keys. Every durable row is keyed by an INTEGER the single writer
//! assigns densely from an in-memory counter, seeded once at open from
//! `max(key)` (a b-tree edge read, not a scan). There is no AUTOINCREMENT
//! and no UUID column or index.
//!
//! Server-issued identities (conversation, session, invitation, effect, call,
//! journal event) have no text column: their external ID is the encoded key
//! ([`ConversationKey::external`], [`ConversationKey::from_external`]).
//! Client-supplied identities (tenant, principal) are interned through the
//! dictionaries writer; see `dictionaries.rs`.
//!
//! Keys made by this crate carry no rights: an external ID is sequential and
//! guessable, so callers check authorization before acting on one.
use crate::check;
use crate::Result;

macro_rules! server_key {
    ($(#[$meta:meta])* $name:ident, $prefix:literal) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(pub(crate) i64);

        impl $name {
            /// External ID prefix.
            pub const PREFIX: &'static str = $prefix;

            pub fn get(self) -> i64 {
                self.0
            }

            /// The server-issued external ID: the encoded key.
            pub fn external(self) -> String {
                check::encode($prefix, self.0)
            }

            /// Parse an external ID. Says nothing about whether the row
            /// exists; writers check the key against the keys they assigned.
            pub fn from_external(text: &str) -> Result<Self> {
                check::decode($prefix, text).map(Self)
            }
        }
    };
}

server_key!(
    /// A conversation (`durable_conversations`).
    ConversationKey,
    "cv_"
);
server_key!(
    /// A session (`durable_sessions`).
    SessionKey,
    "se_"
);
server_key!(
    /// An invitation (`durable_invitations`).
    InvitationKey,
    "iv_"
);
server_key!(
    /// An external attempt (`durable_external_effects`).
    EffectKey,
    "fx_"
);
server_key!(
    /// An answered call leg (`durable_call_answers`).
    CallKey,
    "cl_"
);
server_key!(
    /// An operation row (`durable_operations`).
    OpKey,
    "op_"
);

/// The external ID of a journal event: its encoded sequence.
pub fn event_id(seq: i64) -> String {
    check::encode("ev_", seq)
}

/// An interned tenant. Made only by [`crate::Tx::tenant`] or a read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TenantKey(pub(crate) i64);

impl TenantKey {
    pub fn get(self) -> i64 {
        self.0
    }
}

/// An interned principal (owner, participant or client identity) with its
/// tenant. Made only by [`crate::Tx::principal`] or a read, so the pair
/// cannot be misstated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PrincipalKey {
    pub(crate) key: i64,
    pub(crate) tenant: i64,
}

impl PrincipalKey {
    pub fn get(self) -> i64 {
        self.key
    }
    pub fn tenant(self) -> TenantKey {
        TenantKey(self.tenant)
    }
}

/// The highest key the writer has assigned in each keyspace.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Keys {
    pub tenant: i64,
    pub principal: i64,
    pub session: i64,
    pub conversation: i64,
    pub invitation: i64,
    pub op: i64,
    pub effect: i64,
    pub call: i64,
    pub seq: i64,
}
