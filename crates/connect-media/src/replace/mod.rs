//! `connection.replace`: the interface between the replace owner (`Replacer`, connect-service)
//! and the replace media path, for the step-C split: C1 preparation
//! ([`preparation`]), C2 media ([`media_path`]), C3 allocation, start and
//! readiness ([`target`]), C4 telephone replacement ([`telephone`]).
//!
//! Contract (D6): the media path never reads or writes the Store. This crate
//! has no storage dependency, so the compiler enforces it.
//!
//! - **Inputs.** Everything the media files read from the Store today
//!   arrives in one [`ReplaceLive`] snapshot of plain runtime-owned values
//!   ([`live`]), filled by the owner and passed in. A missing field refuses
//!   ([`LiveRefusal::Missing`]); there is no fallback read.
//! - **Outputs.** What the media files write to the Store today they return
//!   as [`MediaEffect`] values or report later through [`MediaReports`]
//!   ([`effect`]). The owner applies them; only the durable variants
//!   ([`MediaEffect::is_durable`]: dial begin, cut begin, finish) go to the
//!   durable writer, beside the owner's accept. Media files never build
//!   operation records.
//! - **Leases.** The Store lease objects re-checked with `.current()` become
//!   owner-held generations ([`Lease`], [`LiveGenerations`]), checked
//!   against live state with [`ReplaceLive::current`].
//! - **Continuation (C1 ruling).** The continuation read is owned here:
//!   [`continuation()`] takes the snapshot and a [`Custody`] and returns a
//!   [`Continuation`]. C1–C4 call it; none of them edits it.
//! - **Events, no polling.** Readiness per track, role changes, cut
//!   results, target loss, Core becoming available after a busy refusal,
//!   the owner's deadline and route-credential revocation arrive as [`OwnerEvent`]s, delivered by the
//!   connect-service adapter from rvoip callbacks ([`OwnerEvents`]) and
//!   handled by [`ReplaceMedia::event`]. They replace the Store-driven
//!   path's 50 ms readiness tick, 100 ms role re-read with 25 ms sleeps and
//!   100–200 ms post-cut Store retry loops. The interface has no tick, sleep
//!   or retry API; a path waits for an event or the owner's deadline.
//! - **Control.** [`ParticipantControl`] is what the media path needs from
//!   rvoip participant control; connect-service implements it over rvoip
//!   (`session_runtime/replace_media_adapter.rs`). [`FakeParticipantControl`]
//!   replaces the test-support `Policy::new(store, 1)` in tests.
//!
//! Rulings (coordinator, 2026-12-13):
//!
//! 1. Telephone transfer switches with `Replacer`, per the SIP boundary
//!    entry, ruling (c). Its authorization is unchanged: the route credential
//!    must hold `sip_dial`, and `target_secret_ref` must equal the route
//!    reference (telephone_replacement/authority.rs:27-31, control.rs:73).
//!    Those inputs now come from [`ReplaceLive`] ([`live::LiveRoute`]) and
//!    `FreshAuthority` ([`live::LiveRoute::authorizes_transfer`]).
//! 2. Operation replies come from `Replacer::status` while the operation is
//!    live and from `DurableBinding::stored` otherwise. Media files never
//!    build records. The allocation SQL retry loop goes away; a concurrent
//!    allocation gets [`LiveRefusal::Stale`] or [`LiveRefusal::Busy`].

pub mod continuation;
pub mod control;
pub mod effect;
pub mod lease;
pub mod live;
pub mod media;

/// C2: replacement media (canonical_replacement/media.rs).
pub mod media_path;
/// C1: replacement preparation (canonical_replacement/preparation.rs).
pub mod preparation;
/// C3: allocation, start and readiness.
pub mod target;
/// E-b/E-a: the rvoip facts the C3 target path asks for (E-a implements).
pub mod target_control;
/// C4: telephone replacement.
pub mod telephone;

pub use self::continuation::{continuation, Continuation, Custody};
pub use connect_session_runtime::SlotRef;
pub use control::{
    Confirmation, ControlCall, ControlError, FakeParticipantControl, ParticipantControl, Plan,
    Revisions,
};
pub use effect::{
    Begun, EndpointSignal, FinishOutcome, FinishProblem, MediaEffect, MediaReports, OwnerEvent,
    OwnerEvents, StoredFailure,
};
pub use lease::{Lease, LeaseKind, LiveGenerations};
pub use live::{
    CurrentMembership, LiveRefusal, OwnerConnection, OwnerScope, OwnerSnapshot, ReplaceContext,
    ReplaceLive, TargetEndpoint, TargetSide,
};
pub use media::ReplaceMedia;
