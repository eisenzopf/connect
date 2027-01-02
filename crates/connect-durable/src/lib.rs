//! Durable results of Connect commands.
//!
//! Live call state lives in the in-memory session runtime
//! (`connect-session-runtime`, hosted by `connect-service`). This crate keeps
//! only what must survive a restart: an operation's accepted record and its
//! final outcome, journal facts, call records, external effects, sessions,
//! and conversation membership and invitations. The service turns the
//! runtime's durable intents into calls on [`Durable`]. This crate knows no
//! live state and depends on neither the runtime nor `connect-store`.
//!
//! # Schema v3 (normalized for carrier write rates)
//!
//! - INTEGER keys everywhere, and no string-to-key map on the write path
//!   ([`keys`]). Provisioning writes `tenant_k` and `principal_k`; the
//!   runtime passes them from its credential binding. The runtime assigns
//!   `conversation_k`, `session_k` and `call_k` from durable blocks of 2^20
//!   ([`blocks`]). This writer assigns `op_k`, `effect_k`, `seq` and
//!   `invite_k` densely inside the transaction.
//! - External IDs are a keyed 64-bit permutation of the key under the
//!   installation secret ([`IdCodec`]): not enumerable, and a forged ID
//!   decodes to a key that is not live.
//! - Fixed vocabularies are INTEGER codes defined once in Rust ([`codes`]),
//!   including the one capacity table derived from `budget.rs`.
//! - The journal is clustered by sequence ([`journal`]): an event row plus
//!   one `(conversation_k, seq)` index entry, and delivery rows keyed
//!   `(seq, recipient_k)` appended together. Per-period tables are dropped
//!   whole.
//! - The provider idempotency key is derived from the installation ID and
//!   `effect_k`; there is no unique index on it.
//! - The operation-ID unique index is a backstop behind the owner's
//!   in-memory window.
//! - No inline JSON in hot tables. A stored outcome payload goes to a side
//!   table only when present.

//! # Rules
//!
//! - One writer module per table. Nothing else issues SQL against it.
//! - No triggers, views, CHECK constraints or foreign-key enforcement. Every
//!   rule is a Rust check in the writer, each with a counter-test. Opening a
//!   file whose durable tables carry a trigger or view is refused.
//! - No caches of row contents and no polling: callers await a completion,
//!   and [`Durable::wait_outcome`] / [`Durable::wait_journal`] are woken by
//!   the commit that satisfies them. The only in-memory map is the
//!   per-tenant counts; membership writes check the revision with a
//!   conditional UPDATE, not a cached copy.
//! - One ordered worker thread, behind a bounded queue, with group commit
//!   ([`worker`]): queued jobs share one transaction and one fsync; each job
//!   has its own savepoint, completion and error. Media never calls this
//!   crate, and nothing here runs on a media thread.
//! - WAL with `synchronous=FULL`. Checkpoints run on a separate thread, off
//!   the write path. Retention and purge are separate small worker jobs.
//! - Results only. An operation row is Accepted, then final; Committing is
//!   written only immediately before an external attempt is sent.
//! - Restart recovery is decided by the runtime's pure recovery function.
//!   This crate hands the service plain rows ([`Reads::unfinished_operations`],
//!   [`Reads::unfinished_effects`]) and applies its decisions as conditional
//!   writes ([`Tx::close_operation`], [`Tx::close_effect_unknown`]).
//! - Terminal writes spend the reservation the runtime's capacity module
//!   made at admission: the writer has no capacity check and never refuses a
//!   terminal write for budget.
//! - Statements and VM steps are counted by SQLite's own hooks
//!   ([`Config::meter`]) and asserted per call in the tests.
//!
//! # Sharing the database file with connect-store
//!
//! During the transition both crates use the **same SQLite file**. This
//! crate's tables are all named `durable_*` and are written only by this
//! crate; connect-store never writes them and this crate never writes a
//! connect-store table. Each crate migrates its own tables: this crate
//! records its version in `durable_schema` and never touches
//! `PRAGMA user_version`. connect-store's writer-boundary schema check ignores
//! `durable_*` tables. Both use WAL with `synchronous=FULL`; the worker opens
//! write transactions with `BEGIN IMMEDIATE` and waits up to
//! [`Config::busy_timeout`] for the other writer, on its own thread.
//!
//! The journal: connect-store's `journal` table keeps its one writer until
//! the event readers move. A runtime operation's client entries are appended
//! by that writer (connect-store code) on this crate's write connection
//! inside the job that finishes or closes the operation
//! ([`Tx::append_transition_journal`], set up by [`Config::transition_journal`]), so
//! the outcome and its entries commit together; this crate's own code still
//! writes no connect-store table. When the first command family moves, the readers
//! move to `durable_journal_*` in the same change, the first durable `seq`
//! is seeded above the old journal's highest sequence (the first period's
//! `first_seq`) so client cursors stay monotonic, and the old table and its
//! writer are deleted.
//!
//! See `README.md` for the API walk-through.

#![forbid(unsafe_code)]

mod check;
#[cfg(feature = "fault-injection")]
pub mod fault;
mod meter;
mod schema;
#[cfg(feature = "test-support")]
pub mod statement_probe;
mod transition;
mod transition_capacity;
pub use transition::TransitionJournal;
pub use transition_capacity::{SessionCharge, SessionPromise, TransitionCapacity};

pub mod blocks;
pub mod call_records;
pub mod codes;
pub mod external_effects;
pub mod ids;
pub mod journal;
pub mod keys;
pub mod membership;
mod operation_source;
mod originals;
mod replacement_expiry;
pub use replacement_expiry::ExpiredReplacement;
mod movement;
pub mod movement_ledger;
pub use movement_ledger::device as device_ledger;
mod session_invitation_turn;
pub mod session_invitations;
mod session_invitees;
pub mod session_journal;
pub use movement::{JournalCut, JournalMark, JournalOrder, MovementTransaction};
mod session_receipt;
mod session_target;
mod stream_reconcile;
mod successor_publication;
pub use successor_publication::SuccessorPublication;
mod control_publication;
pub use control_publication::{ControlPublication, ControlSignal};
mod offer_dispatch;
pub use offer_dispatch::{
    offer_audience_digest, DeviceAcceptance, OfferDispatch, OfferPublication,
};
mod video_reservation;
pub use operation_source::{
    session_end_digest, OfferAuthority, OperationAuthority, OperationSource, ReplacementAuthority,
};
pub use video_reservation::VideoReservation;
pub mod operations;
pub mod provisioning;
pub mod worker;

pub use blocks::{KeyAllocator, KeyBlock};
pub use call_records::{AnsweredCall, CallAnswered, CallRecord};
pub use check::MAX_KEY_BYTES;
pub use codes::{
    Capacity, CapacityKind, Command, Direction, EffectState, EndReason, EventKind, FailureCode,
    InvitationState, KeyKind, OperationState, Provider, ReplacementTransport, ResourceKind, Role,
    SourceKind, CAPACITY,
};
pub use external_effects::{idempotency_key, EffectIntent, EffectRecord, Settlement};
pub use ids::IdCodec;
pub use journal::{
    Basis, JournalEvent, JournalRecord, Membership, Period, PeriodReport, Recipient, Resource,
    Source, TenantCounts,
};
pub use keys::{
    CallKey, ConversationKey, EffectKey, EventKey, InvitationKey, OpKey, PrincipalKey, ServerKey,
    SessionKey, TenantKey, BLOCK_BITS, BLOCK_KEYS,
};
pub use membership::{
    Invitation, Member, MemberWrite, Snapshot, MAX_MEMBERS, MAX_MEMBER_RECORDS,
    MAX_PENDING_INVITATIONS,
};
pub use operations::{
    Accept, AcceptIntent, Accepted, Attempt, Close, OperationLink, OperationRecord, Outcome,
    PurgeReport, Status, MAX_ATTEMPTS,
};
pub use schema::{
    installation_fingerprint, installation_verifier, InstallationVerifier, PERIOD_TABLES, TABLES,
};
pub use worker::{
    Config, Cost, Counters, Done, Durable, LiveSizes, Pending, Reads, Tx, WriteProgress,
};

/// Why a durable call did not complete. Messages carry no row contents.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// The intent itself is malformed.
    #[error("invalid durable intent: {0}")]
    Invalid(&'static str),
    /// The intent names a membership the recipient does not hold.
    #[error("durable intent refused: {0}")]
    Forbidden(&'static str),
    /// The intent contradicts what is stored.
    #[error("durable conflict: {0}")]
    Conflict(&'static str),
    /// The supplied owner, command and digest match a retired receipt.
    #[error("operation result gone")]
    Gone,
    #[error("durable record not found")]
    NotFound,
    /// A membership or invitation write named a base revision that is no
    /// longer the conversation's current one. The owner fences and reloads.
    #[error("durable conversation revision is stale (current {current})")]
    Stale { current: u64 },
    /// Admission did not fit the installation's journal or receipt budget.
    /// No acceptance was written. Retrying a busy writer cannot make room.
    #[error("insufficient journal or receipt capacity")]
    Capacity,
    /// Transient contention. The job was refused or its group provably
    /// rolled back after a sibling lost authority. No receipt was committed.
    #[error("durable writer is busy")]
    Busy,
    /// Another connection held the database for the whole busy timeout, so
    /// the transaction never began. Nothing ran and nothing was written.
    /// The holder's release is the event to wait for.
    #[error("durable database is held by another connection")]
    Contended,
    #[error("durable worker is closed")]
    Closed,
    #[error("durable storage failed")]
    Storage,
}

pub type Result<T> = std::result::Result<T, Error>;
