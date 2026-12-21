//! Integer keys. Every durable row is keyed by an INTEGER; no write looks a
//! string up to find one.
//!
//! | Key | Assigned by |
//! |---|---|
//! | `tenant_k`, `principal_k` | provisioning ([`crate::Tx::provision_tenant`], [`crate::Tx::provision_principal`]), rare; carried in the runtime's credential binding |
//! | `conversation_k`, `session_k`, `call_k` | the runtime, from blocks of 2^20 it reserves durably ([`crate::blocks`]) |
//! | `op_k`, `effect_k`, `seq`, `invite_k` | this writer, densely, inside the transaction, from a counter seeded at open from `max(key)` |
//!
//! External IDs are a keyed permutation of the key ([`crate::IdCodec`]):
//! they cannot be enumerated, and a forged one decodes to a key that is not
//! live. No key carries rights: callers check authorization before acting.
use crate::codes::KeyKind;

/// A key whose external ID is issued by the server.
pub trait ServerKey: Copy {
    /// External ID prefix.
    const PREFIX: &'static str;
    /// Separates the permutations of different keyspaces, so the same
    /// integer encodes differently as a conversation and as a session.
    const TWEAK: u8;
    fn from_raw(key: i64) -> Self;
    fn raw(self) -> i64;
}

macro_rules! server_key {
    ($(#[$meta:meta])* $name:ident, $prefix:literal, $tweak:literal) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
        pub struct $name(pub(crate) i64);

        impl $name {
            pub fn get(self) -> i64 {
                self.0
            }
        }

        impl ServerKey for $name {
            const PREFIX: &'static str = $prefix;
            const TWEAK: u8 = $tweak;
            fn from_raw(key: i64) -> Self {
                Self(key)
            }
            fn raw(self) -> i64 {
                self.0
            }
        }
    };
}

macro_rules! runtime_key {
    ($name:ident) => {
        impl $name {
            /// A key the runtime took from a block it reserved
            /// ([`crate::KeyAllocator`]). Writers refuse a key outside
            /// every reserved block.
            pub fn new(key: i64) -> Self {
                Self(key)
            }
        }
    };
}

server_key!(
    /// A conversation in the directory, runtime-assigned.
    ConversationKey,
    "cv_",
    1
);
server_key!(
    /// A session in the directory, runtime-assigned.
    SessionKey,
    "se_",
    2
);
server_key!(
    /// An answered call leg (`durable_call_answers`), runtime-assigned.
    CallKey,
    "cl_",
    3
);
server_key!(
    /// An invitation in the directory.
    InvitationKey,
    "iv_",
    4
);
server_key!(
    /// An external attempt (`durable_external_effects`).
    EffectKey,
    "fx_",
    5
);
server_key!(
    /// An operation row (`durable_operations`): the receipt ID.
    OpKey,
    "op_",
    6
);
server_key!(
    /// A journal event's sequence: the event ID.
    EventKey,
    "ev_",
    7
);
runtime_key!(ConversationKey);
runtime_key!(SessionKey);
runtime_key!(CallKey);

impl EventKey {
    pub fn seq(seq: i64) -> Self {
        Self(seq)
    }
}

/// A provisioned tenant. The runtime holds it in the credential binding.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct TenantKey(pub(crate) i64);

impl TenantKey {
    /// The key provisioning returned, as the binding carries it.
    pub fn new(key: i64) -> Self {
        Self(key)
    }
    pub fn get(self) -> i64 {
        self.0
    }
}

/// A provisioned principal (owner, participant or client identity) with its
/// tenant, as the credential binding carries both.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct PrincipalKey {
    pub(crate) key: i64,
    pub(crate) tenant: i64,
}

impl PrincipalKey {
    /// The pair provisioning returned, as the binding carries it.
    pub fn new(tenant: TenantKey, key: i64) -> Self {
        Self {
            key,
            tenant: tenant.0,
        }
    }
    pub fn get(self) -> i64 {
        self.key
    }
    pub fn tenant(self) -> TenantKey {
        TenantKey(self.tenant)
    }
}

/// Bits of a runtime key below its block number: blocks of 2^20 keys.
pub const BLOCK_BITS: u32 = 20;
/// Keys per reserved block.
pub const BLOCK_KEYS: i64 = 1 << BLOCK_BITS;

/// The highest key the writer has assigned in each writer-owned keyspace,
/// and the highest block reserved in each runtime keyspace. Copied before a
/// job and restored when it rolls back, so keys stay dense.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Keys {
    pub tenant: i64,
    pub principal: i64,
    pub invitation: i64,
    pub op: i64,
    /// Skip legacy maintenance entirely above this key.
    pub legacy_high: i64,
    /// Transitional files share logical operation IDs with the Store ledger.
    pub shared_operations: bool,
    /// The purge ledger may name a key above the last physical row.
    pub operation_tail_removed: bool,
    /// Private handles may cross thread boundaries, never writer instances.
    pub writer: u64,
    pub effect: i64,
    /// Highest effect key allocated outside the movement journal. Restored
    /// with the writer's other counters on rollback and on cold activation.
    pub legacy_effect_high: i64,
    pub seq: i64,
    /// Dense immutable Session facts, restored with every savepoint.
    pub session_seq: i64,
    /// Whether this installation also allocates ordinary Store events.
    pub shared_journal: bool,
    /// Allocation bound for the current worker group, restored on ROLLBACK TO.
    pub ordinary_high: Option<i64>,
    /// Highest reserved block per [`KeyKind`] (index `code - 1`).
    pub blocks: [i64; 3],
}

impl Keys {
    pub(crate) fn block(&self, kind: KeyKind) -> i64 {
        self.blocks[kind.slot()]
    }
}

impl KeyKind {
    pub(crate) fn slot(self) -> usize {
        match self {
            KeyKind::Conversation => 0,
            KeyKind::Session => 1,
            KeyKind::Call => 2,
        }
    }
}
