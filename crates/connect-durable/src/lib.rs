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
//! # Schema (normalized for carrier write rates)
//!
//! - INTEGER keys everywhere, assigned densely by the one writer from an
//!   in-memory counter seeded at open from `max(key)` ([`keys`]). No
//!   AUTOINCREMENT, no UUID column or index. Server-issued IDs are the
//!   encoded key.
//! - Fixed vocabularies are INTEGER codes defined once in Rust ([`codes`]).
//! - Client-supplied strings (tenant, principal) are interned in small
//!   dictionaries; the writer's map holds only pinned, live entries
//!   ([`dictionaries`]).
//! - The journal stores each fact once and one narrow `WITHOUT ROWID`
//!   delivery row per recipient ([`journal`]). The budget unit is the
//!   delivery row, counted in O(1) from each event's `delivery_total`.
//! - No inline JSON in hot tables. A stored outcome payload goes to a side
//!   table only when present.
//! - Append-only where the data is history (journal, call ends); an UPDATE
//!   only on a hot row (an operation finishing seconds after accept).
//!
//! # Rules
//!
//! - One writer module per table. Nothing else issues SQL against it.
//! - No triggers, views, CHECK constraints or foreign-key enforcement. Every
//!   rule is a Rust check in the writer, each with a counter-test. Opening a
//!   file whose durable tables carry a trigger or view is refused.
//! - No caches of row contents and no polling: callers await a completion,
//!   and [`Durable::wait_outcome`] / [`Durable::wait_journal`] are woken by
//!   the commit that satisfies them. The only in-memory maps hold live
//!   entries (pinned names, loaded conversations' revisions).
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
//! the event readers move. When the first command family moves, the readers
//! move to `durable_journal_*` in the same change, the first durable `seq`
//! is seeded above the old journal's highest sequence (a retention-ledger
//! row with that `through_seq`) so client cursors stay monotonic, and the old
//! table and its writer are deleted.
//!
//! See `README.md` for the API walk-through.

#![forbid(unsafe_code)]

mod check;
mod meter;
mod schema;

pub mod call_records;
pub mod codes;
pub mod dictionaries;
pub mod external_effects;
pub mod journal;
pub mod keys;
pub mod membership;
pub mod operations;
pub mod worker;

pub use call_records::{AnsweredCall, CallAnswered, CallRecord};
pub use check::MAX_KEY_BYTES;
pub use codes::{
    CapacityKind, Command, Direction, EffectState, EndReason, EventKind, FailureCode,
    InvitationState, OperationState, Provider, ResourceKind, Role, SourceKind,
};
pub use external_effects::{EffectIntent, EffectRecord, Settlement};
pub use journal::{
    Basis, JournalEvent, JournalRecord, Membership, Recipient, Resource, RetentionReport, Source,
};
pub use keys::{
    event_id, CallKey, ConversationKey, EffectKey, InvitationKey, OpKey, PrincipalKey, SessionKey,
    TenantKey,
};
pub use membership::{Invitation, Member, MemberWrite, Snapshot};
pub use operations::{
    Accept, AcceptIntent, Accepted, Close, OperationLink, OperationRecord, Outcome, PurgeReport,
};
pub use schema::TABLES;
pub use worker::{Config, Cost, Counters, Done, Durable, LiveSizes, Pending, Pin, Reads, Tx};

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
    #[error("durable record not found")]
    NotFound,
    /// A membership or invitation write named a base revision that is no
    /// longer the conversation's current one. The owner fences and reloads.
    #[error("durable conversation revision is stale (current {current})")]
    Stale { current: u64 },
    /// The queue is full and the caller asked not to wait.
    #[error("durable queue is full")]
    Busy,
    #[error("durable worker is closed")]
    Closed,
    #[error("durable storage failed")]
    Storage,
}

pub type Result<T> = std::result::Result<T, Error>;
