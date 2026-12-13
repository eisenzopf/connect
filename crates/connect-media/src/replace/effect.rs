//! What the media path returns instead of writing the Store.
use crate::replace::lease::Lease;
use connect_session_runtime::{CutOutcome, SlotRef, TrackKey};

/// What the media path decided, instead of writing it to the Store. Each
/// variant names the Store write it replaces; replace-media-interface.md
/// maps them to file:line. `original` is the replace's original operation ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MediaEffect {
    // Preflight and candidate (canonical_replacement.rs).
    PreflightFailed {
        original: String,
        code: String,
    },
    CandidateClaimed {
        original: String,
    },
    CandidateRetirementBegun {
        original: String,
    },
    CandidateRetirementUncertain {
        original: String,
    },
    CandidateRetired {
        original: String,
    },
    // Preparation (C1).
    PreparationBegun {
        original: String,
    },
    PreparationUncertain {
        original: String,
    },
    PreparationAborted {
        original: String,
    },
    Prepared {
        original: String,
    },
    PreparationStopped {
        original: String,
    },
    /// Was `try_prepare_replacement_preparation` (register + prepare).
    ///
    /// Owner-only: applied to the owner's live state and never durable, per
    /// the D6 ruling.
    PreparationSnapshotRegistered {
        lease: Lease,
    },
    /// Was `begin_native_replacement_candidate_activation`.
    ///
    /// Owner-only: applied to the owner's live state and never durable, per
    /// the D6 ruling.
    CandidateActivationBegun {
        original: String,
    },
    /// Was `begin_native_replacement_scene_media_phase`.
    ///
    /// Owner-only: applied to the owner's live state and never durable, per
    /// the D6 ruling.
    MediaPhaseBegun {
        original: String,
        phase: String,
    },
    /// Was `record_native_replacement_media_phase`.
    ///
    /// Owner-only: applied to the owner's live state and never durable, per
    /// the D6 ruling.
    MediaPhaseRecorded {
        original: String,
        phase: String,
        ok: bool,
    },
    // Media (C2).
    /// Was `try_register_native_replacement_scene_snapshot` (enroll).
    SceneSnapshotRegistered {
        lease: Lease,
    },
    // Allocation, start, readiness (C3).
    AllocationBegun {
        lease: Lease,
    },
    AllocationUncertain {
        original: String,
    },
    Allocated {
        original: String,
    },
    AllocationStopped {
        original: String,
    },
    StartBegun {
        lease: Lease,
    },
    StartUncertain {
        original: String,
    },
    Started {
        original: String,
        peer_proof: bool,
    },
    StartedCandidateStopped {
        original: String,
    },
    UncertainStartStopped {
        original: String,
    },
    // Commit (canonical_replacement.rs, movement).
    CommitPrepared {
        original: String,
    },
    Committed {
        original: String,
    },
    CommitUncertain {
        original: String,
    },
    CommitNotSubmitted {
        original: String,
    },
    // Telephone replacement (C4).
    TelephonePhase {
        original: String,
        phase: String,
    },
    TelephoneResources {
        original: String,
        ok: bool,
    },
    TelephoneAllocated {
        original: String,
    },
    TelephoneSubmitted {
        original: String,
    },
    TelephoneUncertain {
        original: String,
    },
    TelephoneCommitUncertain {
        original: String,
    },
    TelephoneAbandoned {
        original: String,
    },
    TelephoneProgrammeStaged {
        original: String,
    },
    TelephoneProgrammeCommitted {
        original: String,
    },
    RoutePublicationPrepared {
        original: String,
        route_ref: String,
    },
    RoutePublicationCompleted {
        original: String,
        route_ref: String,
    },
    TelephoneConnectionCleanupSettled {
        original: String,
    },
    SipEstablishedInstalled {
        original: String,
    },
    PacketObserversRetained {
        original: String,
        until: i64,
    },
    // Progress notice (was `announce_operation_progress`).
    Progress {
        original: String,
        stage: String,
    },
}

/// Effects that complete after the call returned (a physical result).
pub trait MediaReports: Send + Sync + 'static {
    fn report(&self, slot: SlotRef, effects: Vec<MediaEffect>);
}

/// What happened outside the media path that it must react to, delivered
/// by the owner as an event (from rvoip callbacks via the connect-service
/// adapter). These replace the polling the Store-driven path did: the 50 ms
/// readiness tick, the 100 ms role re-read with 25 ms sleeps, and the
/// 100–200 ms Store retry loops after the cut. There is no tick, sleep or
/// retry API: a path that waits for one of these waits for its event or for
/// the owner's deadline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OwnerEvent {
    /// A track's readiness on a connection changed (was the readiness tick).
    ReadinessChanged {
        original: String,
        connection: String,
        track: TrackKey,
        ready: bool,
    },
    /// The participant's presence role changed (was the role re-read).
    RoleChanged {
        original: String,
        participant: String,
        role: String,
    },
    /// The physical result of a cut (was the post-cut Store retry loops).
    CutResult {
        original: String,
        route_generation: u64,
        outcome: CutOutcome,
    },
    /// The target connection is gone.
    TargetLost {
        original: String,
        connection: String,
    },
}

/// Where the adapter delivers owner events; the owner forwards each to
/// [`crate::replace::ReplaceMedia::event`] in the replace's turn.
pub trait OwnerEvents: Send + Sync + 'static {
    fn deliver(&self, slot: SlotRef, event: OwnerEvent);
}
