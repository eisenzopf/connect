//! In-memory owner of live Connect Sessions.
//!
//! This crate implements the runtime half of
//! `docs/developer/connect-session-runtime-proposal.html`: a sharded directory
//! of generational Session slots, one bounded synchronous turn per Session at a
//! time, a typed move plan for device replacement and responsibility transfer,
//! per-track readiness slots, one guarded cut decision, exact authority
//! withdrawal, a per-owner receipt index and a deadline queue.
//!
//! It has no storage, clock, network or media dependency. Callers supply
//! monotonic ticks, dispatch the returned [`Effect`]s (durable writes go to the
//! Store worker, media work to the rvoip adapter) and feed completions back in
//! a later turn. Packets never enter this crate. [`Host`] routes effects so
//! that media work never waits behind a durable write.
#![cfg_attr(test, allow(clippy::unwrap_used))] // Panics are deliberate assertions in unit tests.

pub mod binding;
pub mod capacity;
pub mod connection;
mod directory;
pub mod handoff;
mod host;
pub mod idle;
mod ids;
pub mod membership;
mod model;
mod moves;
mod receipts;
pub mod recovery;
mod routes;
mod session;
mod slab;

/// The generated chart's names for the state and the effects of a private
/// consultation, for the owner that carries them out.
pub use connect_orchestration::{
    typed::{connection_selection::SessionConsultation, Refusal as RowRefusal},
    Effect as Command,
};

/// The lifecycle input to a move comes from the Session owner.
pub use connect_orchestration::typed::connection_selection::SessionEngagement;
#[cfg(any(test, feature = "test-support"))]
pub use directory::ResolveFault;
pub use directory::{
    ResidentCursor, Runtime, RuntimeError, RuntimeStats, SessionKey, SlotRef, WithdrawalStamp,
};
pub use host::{route, Dispatch, Host, Lane};
pub use ids::{ConnectionId, InvalidId, OriginalId, ParticipantId, SessionId, TenantId, TrackId};
pub use model::{ModelMismatch, RuntimeModel};
pub use moves::{
    CutAttempt, CutOutcome, CutPlan, CutRefusal, Disposition, DrainPolicy, MovePhase, MoveRequest,
    MoveVariant, ReadyOutcome, RetireReason, RoleScope, TimerKind,
};
pub use receipts::{Receipt, ReceiptState};
pub use routes::{RouteTable, RouteView};
pub use session::consultation::{
    Commit as ConsultationHandoff, Consult, Leg as ConsultationLeg, Report as ConsultationReport,
    Request as ConsultationRequest,
};
pub use session::{
    AdmitOutcome, Attachment, AttachmentState, DirectedEdgeWitness, Direction, Edge, Effect, Floor,
    MoveError, Negotiation, Permit, ProjectionEpoch, Session, SessionWork, TrackKey, Withdrawal,
};
#[cfg(any(test, feature = "store-projection"))]
pub use session::{DirectionObservation, ProjectedEdge};
