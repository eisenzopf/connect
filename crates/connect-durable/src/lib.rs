//! Durable results of Connect commands.
//!
//! Live call state lives in the in-memory session runtime
//! (`connect-session-runtime`, hosted by `connect-service`). This crate keeps
//! only what must survive a restart: an operation's accepted record and its
//! final outcome, journal entries, call records, and external effects. The
//! service turns the runtime's durable intents (accepted, answered, finished,
//! effect begin and settle) into calls on [`Durable`]. This crate knows no live
//! state and depends on neither the runtime nor `connect-store`.
//!
//! # Rules
//!
//! - One writer module per table ([`operations`], [`journal`],
//!   [`external_effects`], [`call_records`]; `schema` for `durable_schema`).
//!   Nothing else issues SQL against that table.
//! - No triggers, views or CHECK constraints. Every integrity and permission
//!   rule is a Rust check in the writer, each with a counter-test. Opening a
//!   file whose durable tables carry a trigger or view is refused.
//! - No caches in front of SQLite and no polling: callers await a completion,
//!   and [`Durable::wait_outcome`] / [`Durable::wait_journal`] are woken by the
//!   commit that satisfies them.
//! - A command's durable write is one short transaction on one ordered worker
//!   thread, behind a bounded queue. Media never calls this crate, and nothing
//!   here runs on a media thread.
//! - Results only. An operation row is Accepted, then final; Committing is
//!   written only immediately before an external attempt is sent, and
//!   `durable_external_effects` holds only attempts that leave the process.
//! - Restart recovery is decided by the runtime's pure recovery function, not
//!   here. This crate hands the service plain rows
//!   ([`Reads::unfinished_operations`], [`Reads::unfinished_effects`]: state,
//!   revision, owner epoch, deadline) and applies the decisions as conditional
//!   writes ([`Tx::close_operation`], [`Tx::close_effect_unknown`]). An
//!   Accepted row of a dead process closes Failed with code `interrupted`
//!   (`expired` past its deadline), a Committing row Unknown, a submitting
//!   attempt unknown; nothing is ever resubmitted.
//! - Statements and VM steps are counted by SQLite's own hooks
//!   ([`Config::meter`]) and asserted per call in the tests.
//!
//! # Sharing the database file with connect-store
//!
//! Decision: during the transition both crates use the **same SQLite file**.
//! This crate's tables are all named `durable_*` and are written only by this
//! crate; connect-store never writes them and this crate never writes a
//! connect-store table, so no table has two writers. Each crate migrates its
//! own tables: this crate records its version in `durable_schema` and never
//! touches `PRAGMA user_version`, which stays connect-store's. connect-store's
//! writer-boundary schema check ignores `durable_*` tables, so it neither
//! refuses the shared file nor generates its guard triggers on them. Both use
//! WAL with `synchronous=FULL`; the worker opens write transactions with
//! `BEGIN IMMEDIATE` and waits up to [`Config::busy_timeout`] for the other
//! writer, on its own thread.
//!
//! The journal: connect-store's `journal` table keeps its one writer
//! (`connect_store::journal_append`) until the event readers move. Its append
//! derives membership, epoch and revision from about ten connect-store tables
//! inside one INSERT and its table carries connect-store triggers, so it
//! cannot delegate here without those readers and tables moving with it. A
//! moved command writes only `durable_journal`, never both. When the first
//! command family moves, the journal readers (cursor, delivery, retention)
//! move to `durable_journal` in the same change, `durable_journal`'s
//! AUTOINCREMENT is seeded above the old journal's highest sequence so client
//! cursors stay monotonic, remaining old appends become calls to
//! [`Tx::append`] with the values connect-store derived passed as the entry's
//! [`journal::Basis`], and the old `journal` table, its triggers and
//! `journal_append` are deleted. From then on this crate is the only journal
//! writer.
//!
//! See `README.md` for the API walk-through.

#![forbid(unsafe_code)]

mod check;
mod meter;
mod schema;
mod worker;

pub mod call_records;
pub mod external_effects;
pub mod journal;
pub mod operations;

pub use call_records::{CallAnswered, CallRecord, Direction};
pub use external_effects::{EffectIntent, EffectRecord, EffectState, Settlement};
pub use journal::{Basis, JournalEntry, JournalRecord, Membership, Resource, Source};
pub use operations::{
    Accept, AcceptIntent, Accepted, Close, OperationKey, OperationLink, OperationRecord,
    OperationState, Outcome, EXPIRED, INTERRUPTED,
};
pub use schema::TABLES;
pub use worker::{Config, Cost, Done, Durable, Pending, Reads, Tx};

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
    /// The queue is full and the caller asked not to wait.
    #[error("durable queue is full")]
    Busy,
    #[error("durable worker is closed")]
    Closed,
    #[error("durable storage failed")]
    Storage,
}

pub type Result<T> = std::result::Result<T, Error>;
