//! What the media path returns instead of writing the Store.
use crate::replace::lease::Lease;
use connect_session_runtime::{CutAttempt, CutOutcome, SlotRef, TrackKey};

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
    // Durable (connect-durable, through the single writer, in order). Only
    // these three and the owner's accept reach connect-durable; every other
    // variant is owner memory.
    /// Durable: `begin_effect` for an outbound dial, recorded with its
    /// Call-ID before the INVITE goes out. A restart that finds it without a
    /// finish closes the replace Unknown and tears the call down by this
    /// Call-ID; it never redials.
    DialBegun {
        original: String,
        revision: u64,
        call_id: String,
    },
    /// Durable: `begin_effect` for the physical cut, at this owner revision.
    CutBegun {
        attempt: CutAttempt,
        revision: u64,
    },
    /// Durable: the replace's one finish record.
    Finished {
        original: String,
        outcome: FinishOutcome,
    },
}

impl MediaEffect {
    /// Whether the owner hands this effect to connect-durable. Everything
    /// else is applied to owner memory only.
    pub fn is_durable(&self) -> bool {
        matches!(
            self,
            MediaEffect::DialBegun { .. }
                | MediaEffect::CutBegun { .. }
                | MediaEffect::Finished { .. }
        )
    }
}

/// How a replace finished, as the durable finish records it. Exactly one
/// per replace.
///
/// Every telephone (C4) `Durable` value maps to a [`MediaEffect`] with no
/// `Option`: `BeginDial` to [`MediaEffect::DialBegun`], `BeginCut` to
/// [`MediaEffect::CutBegun`], and every `Finish` (committed, cancelled,
/// interrupted, unknown, and failed with any problem) to
/// [`MediaEffect::Finished`]. All of them are [`MediaEffect::is_durable`],
/// so an owner applying them never drops a finish.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FinishOutcome {
    /// The cut published. `result_json` is the operation result the record
    /// carries (for a telephone replace, its movement and stream revision).
    Committed { result_json: String },
    /// The cut never began and this stage's outcome was not proven, so the
    /// replace did not apply. Any dialed call was torn down first.
    Failed {
        stage: String,
        problem: FinishProblem,
    },
    /// The cancel was decided before the cut began (connect-durable
    /// `Cancelled`). Any dialed call was torn down first.
    Cancelled,
    /// The server restarted before anything was dialed. Written only by
    /// restart close-out (durable `Close::Interrupted`), never by a finish.
    Interrupted,
    /// A dial or the cut began and its outcome is unknown. Written by
    /// restart close-out of a Committing row (durable `Close::Unknown`).
    Unknown,
}

/// Why a replace failed: connect-durable's failure codes (without
/// `Interrupted`, which is [`FinishOutcome::Interrupted`]) plus the C4
/// problems they cannot name. connect-protocol has no problem-code type, so
/// [`FinishProblem::code`] gives the wire string. The durable record keeps
/// the code as `{"problem": "<code>"}` in its outcome payload when the
/// stored failure ([`FinishProblem::stored_failure`]) does not already name
/// it (connect-service's replace finish mapping).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FinishProblem {
    /// The owner's deadline passed (durable `Expired`).
    Expired,
    Refused,
    Forbidden,
    Conflict,
    Invalid,
    Unavailable,
    ProviderFailed,
    Timeout,
    /// The route credential was revoked mid-replace. Stored as durable
    /// `Forbidden` with this code as the problem.
    CredentialRevoked,
    /// C4 `Unproven`: a definite failure whose cause is uncertain. The cut
    /// never began, so the replace did not apply (an outcome that may have
    /// applied is [`FinishOutcome::Unknown`] instead). Stored as durable
    /// `Unavailable`.
    Uncertain,
    /// The target connection went away before the cut. Stored as durable
    /// `Refused`.
    TargetLost,
    /// The cut was definitely not published. Stored as durable
    /// `ProviderFailed`.
    NotPublished,
}

impl FinishProblem {
    /// The problem code the operation record and its journal entry carry.
    pub fn code(self) -> &'static str {
        match self {
            FinishProblem::Expired => "expired",
            FinishProblem::Refused => "refused",
            FinishProblem::Forbidden => "forbidden",
            FinishProblem::Conflict => "conflict",
            FinishProblem::Invalid => "invalid",
            FinishProblem::Unavailable => "unavailable",
            FinishProblem::ProviderFailed => "provider-failed",
            FinishProblem::Timeout => "timeout",
            FinishProblem::CredentialRevoked => "credential-revoked",
            FinishProblem::Uncertain => "uncertain",
            FinishProblem::TargetLost => "target-lost",
            FinishProblem::NotPublished => "not-published",
        }
    }

    /// Every problem, for exhaustive mappings and tests.
    pub const ALL: [FinishProblem; 12] = [
        FinishProblem::Expired,
        FinishProblem::Refused,
        FinishProblem::Forbidden,
        FinishProblem::Conflict,
        FinishProblem::Invalid,
        FinishProblem::Unavailable,
        FinishProblem::ProviderFailed,
        FinishProblem::Timeout,
        FinishProblem::CredentialRevoked,
        FinishProblem::Uncertain,
        FinishProblem::TargetLost,
        FinishProblem::NotPublished,
    ];

    /// The problem a stored code names, the inverse of [`code`](Self::code).
    pub fn from_code(code: &str) -> Option<FinishProblem> {
        FinishProblem::ALL.into_iter().find(|p| p.code() == code)
    }

    /// The durable failure this problem is stored as. connect-service maps
    /// [`StoredFailure`] onto connect-durable's `FailureCode`.
    pub fn stored_failure(self) -> StoredFailure {
        match self {
            FinishProblem::Expired => StoredFailure::Expired,
            FinishProblem::Refused | FinishProblem::TargetLost => StoredFailure::Refused,
            FinishProblem::Forbidden | FinishProblem::CredentialRevoked => StoredFailure::Forbidden,
            FinishProblem::Conflict => StoredFailure::Conflict,
            FinishProblem::Invalid => StoredFailure::Invalid,
            FinishProblem::Unavailable | FinishProblem::Uncertain => StoredFailure::Unavailable,
            FinishProblem::ProviderFailed | FinishProblem::NotPublished => {
                StoredFailure::ProviderFailed
            }
            FinishProblem::Timeout => StoredFailure::Timeout,
        }
    }

    /// True when the stored failure alone names this problem, so the record
    /// needs no problem payload.
    pub fn named_by_stored_failure(self) -> bool {
        self.stored_failure().problem() == self
    }
}

/// connect-durable's `FailureCode` that a finish may write, mirrored here
/// so connect-media stays free of durable and store dependencies.
/// `Interrupted` is absent: only restart close-out writes it. connect-service
/// maps each variant to `FailureCode` with an exhaustive test.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StoredFailure {
    Expired,
    Refused,
    Forbidden,
    Conflict,
    Invalid,
    Unavailable,
    ProviderFailed,
    Timeout,
}

impl StoredFailure {
    /// Every variant, for exhaustive mappings and tests.
    pub const ALL: [StoredFailure; 8] = [
        StoredFailure::Expired,
        StoredFailure::Refused,
        StoredFailure::Forbidden,
        StoredFailure::Conflict,
        StoredFailure::Invalid,
        StoredFailure::Unavailable,
        StoredFailure::ProviderFailed,
        StoredFailure::Timeout,
    ];

    /// The problem a stored failure means when the record has no problem
    /// payload.
    pub fn problem(self) -> FinishProblem {
        match self {
            StoredFailure::Expired => FinishProblem::Expired,
            StoredFailure::Refused => FinishProblem::Refused,
            StoredFailure::Forbidden => FinishProblem::Forbidden,
            StoredFailure::Conflict => FinishProblem::Conflict,
            StoredFailure::Invalid => FinishProblem::Invalid,
            StoredFailure::Unavailable => FinishProblem::Unavailable,
            StoredFailure::ProviderFailed => FinishProblem::ProviderFailed,
            StoredFailure::Timeout => FinishProblem::Timeout,
        }
    }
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
    /// This is per-track readiness only; endpoint media signals (duplex I/O,
    /// decoder observed, remote audio delivered, confirmation changed) are
    /// separate events.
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
        attempt: CutAttempt,
        outcome: CutOutcome,
    },
    /// The target connection is gone.
    TargetLost {
        original: String,
        connection: String,
    },
    /// Core's metadata lock that refused a call as busy was released (was
    /// C1's 20 ms try-lock retry). The path retries that call once, with a
    /// fresh snapshot.
    CoreAvailable { original: String },
    /// The replace's deadline passed in the owner (was the path checking
    /// `expires_at` itself). A telephone leg cancels its dial or tears it
    /// down; nothing is retried.
    Deadline { original: String },
    /// The route credential was revoked (was the path's
    /// `Store::revalidate(&route.credential_id)`). A telephone leg stops
    /// before its next step.
    RouteRevoked {
        original: String,
        credential: String,
    },
    /// The endpoint under preparation reported a media signal changing (was
    /// C1's per-audio-tick duplex re-ask). `on` is the signal's current
    /// state: duplex I/O, the decoder observation and remote audio delivery
    /// can go false again; `ConfirmationChanged` is an edge and counts only
    /// when `on`.
    EndpointMedia {
        original: String,
        connection: String,
        signal: EndpointSignal,
        on: bool,
    },
    /// The durable begin record of a dial or cut ended. The path sends the
    /// INVITE or the cut only after `recorded` is true; when false nothing
    /// is sent and the step is not begun again (the owner never sends what a
    /// restart could not find).
    BeginRecorded {
        original: String,
        begun: Begun,
        recorded: bool,
    },
}

/// The step a durable begin record names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Begun {
    Dial { revision: u64, call_id: String },
    Cut { attempt: CutAttempt, revision: u64 },
}

impl Begun {
    /// The begin a durable effect asks for, if it is one.
    pub fn of(effect: &MediaEffect) -> Option<(&str, Begun)> {
        match effect {
            MediaEffect::DialBegun {
                original,
                revision,
                call_id,
            } => Some((
                original,
                Begun::Dial {
                    revision: *revision,
                    call_id: call_id.clone(),
                },
            )),
            MediaEffect::CutBegun { attempt, revision } => Some((
                attempt.original.as_str(),
                Begun::Cut {
                    attempt: attempt.clone(),
                    revision: *revision,
                },
            )),
            _ => None,
        }
    }
}

/// What the endpoint under preparation reported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndpointSignal {
    /// Core reports duplex I/O on the prepared endpoint.
    DuplexIo,
    /// The peer reported decoded media for this challenge.
    DecoderObserved,
    /// The receiver's guarded writer delivered real remote audio, so a
    /// preparation probe must stop competing with it.
    RemoteAudioDelivered,
    /// Core's endpoint confirmation for the media-observed event changed.
    ConfirmationChanged,
}

impl OwnerEvent {
    /// The replace this event is for.
    pub fn original(&self) -> &str {
        match self {
            OwnerEvent::CutResult { attempt, .. } => attempt.original.as_str(),
            OwnerEvent::ReadinessChanged { original, .. }
            | OwnerEvent::RoleChanged { original, .. }
            | OwnerEvent::TargetLost { original, .. }
            | OwnerEvent::CoreAvailable { original }
            | OwnerEvent::Deadline { original }
            | OwnerEvent::RouteRevoked { original, .. }
            | OwnerEvent::EndpointMedia { original, .. }
            | OwnerEvent::BeginRecorded { original, .. } => original,
        }
    }
}

/// Where the adapter delivers owner events; the owner forwards each to
/// [`crate::replace::ReplaceMedia::event`] in the replace's turn.
pub trait OwnerEvents: Send + Sync + 'static {
    fn deliver(&self, slot: SlotRef, event: OwnerEvent);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attempt() -> CutAttempt {
        CutAttempt {
            original: connect_session_runtime::OriginalId::new("op-1").unwrap(),
            route_generation: 2,
            sequence: 3,
        }
    }
    #[test]
    fn a_begin_record_names_only_dial_and_cut_begins() {
        let dial = MediaEffect::DialBegun {
            original: "op-1".into(),
            revision: 3,
            call_id: "call-1".into(),
        };
        assert_eq!(
            Begun::of(&dial),
            Some((
                "op-1",
                Begun::Dial {
                    revision: 3,
                    call_id: "call-1".into()
                }
            ))
        );
        let cut = MediaEffect::CutBegun {
            attempt: attempt(),
            revision: 4,
        };
        assert_eq!(
            Begun::of(&cut),
            Some((
                "op-1",
                Begun::Cut {
                    attempt: attempt(),
                    revision: 4
                }
            ))
        );
        let finished = MediaEffect::Finished {
            original: "op-1".into(),
            outcome: FinishOutcome::Cancelled,
        };
        assert_eq!(Begun::of(&finished), None);
        let event = OwnerEvent::BeginRecorded {
            original: "op-1".into(),
            begun: Begun::Cut {
                attempt: attempt(),
                revision: 4,
            },
            recorded: false,
        };
        assert_eq!(event.original(), "op-1");
    }

    #[test]
    fn only_dial_begin_cut_begin_and_finish_are_durable() {
        let o = || "op-1".to_owned();
        let durable = [
            MediaEffect::DialBegun {
                original: o(),
                revision: 3,
                call_id: "call-1".into(),
            },
            MediaEffect::CutBegun {
                attempt: attempt(),
                revision: 4,
            },
            MediaEffect::Finished {
                original: o(),
                outcome: FinishOutcome::Unknown,
            },
        ];
        assert!(durable.iter().all(MediaEffect::is_durable));
        let owner_only = [
            MediaEffect::MediaPhaseBegun {
                original: o(),
                phase: "attach".into(),
            },
            MediaEffect::CandidateActivationBegun { original: o() },
            MediaEffect::MediaPhaseRecorded {
                original: o(),
                phase: "attach".into(),
                ok: true,
            },
            MediaEffect::TelephonePhase {
                original: o(),
                phase: "attach".into(),
            },
        ];
        assert!(!owner_only.iter().any(MediaEffect::is_durable));
    }

    #[test]
    fn deadline_and_route_revocation_are_events_for_their_replace() {
        let deadline = OwnerEvent::Deadline {
            original: "op-1".into(),
        };
        let revoked = OwnerEvent::RouteRevoked {
            original: "op-2".into(),
            credential: "route-credential".into(),
        };
        assert_eq!(deadline.original(), "op-1");
        let available = OwnerEvent::CoreAvailable {
            original: "op-3".into(),
        };
        assert_eq!(available.original(), "op-3");
        assert_eq!(revoked.original(), "op-2");
        assert!(matches!(
            revoked,
            OwnerEvent::RouteRevoked { ref credential, .. } if credential == "route-credential"
        ));
    }

    #[test]
    fn every_finish_outcome_is_durable_and_every_problem_has_a_code() {
        let finished = |outcome| MediaEffect::Finished {
            original: "op-1".into(),
            outcome,
        };
        let failed = |problem| FinishOutcome::Failed {
            stage: "submission".into(),
            problem,
        };
        let problems = FinishProblem::ALL;
        let mut outcomes = vec![
            FinishOutcome::Committed {
                result_json: "{}".into(),
            },
            FinishOutcome::Cancelled,
            FinishOutcome::Interrupted,
            FinishOutcome::Unknown,
        ];
        outcomes.extend(problems.iter().map(|p| failed(*p)));
        for outcome in outcomes {
            // Exhaustive: a new variant must be added to this test.
            match &outcome {
                FinishOutcome::Committed { .. }
                | FinishOutcome::Failed { .. }
                | FinishOutcome::Cancelled
                | FinishOutcome::Interrupted
                | FinishOutcome::Unknown => {}
            }
            let effect = finished(outcome.clone());
            assert!(effect.is_durable(), "{outcome:?} must reach the writer");
            assert!(
                matches!(effect, MediaEffect::Finished { outcome: ref back, .. } if *back == outcome)
            );
        }
        let codes: std::collections::BTreeSet<_> = problems.iter().map(|p| p.code()).collect();
        assert_eq!(codes.len(), problems.len(), "codes are distinct");
        assert_eq!(FinishProblem::Uncertain.code(), "uncertain");
        assert_eq!(FinishProblem::TargetLost.code(), "target-lost");
        assert_eq!(FinishProblem::NotPublished.code(), "not-published");
        // Every C4 failure kind keeps its own code and a durable failure.
        for (problem, code, stored) in [
            (
                FinishProblem::Uncertain,
                "uncertain",
                StoredFailure::Unavailable,
            ),
            (FinishProblem::Expired, "expired", StoredFailure::Expired),
            (
                FinishProblem::CredentialRevoked,
                "credential-revoked",
                StoredFailure::Forbidden,
            ),
            (
                FinishProblem::TargetLost,
                "target-lost",
                StoredFailure::Refused,
            ),
            (
                FinishProblem::NotPublished,
                "not-published",
                StoredFailure::ProviderFailed,
            ),
        ] {
            assert_eq!((problem.code(), problem.stored_failure()), (code, stored));
            assert!(finished(failed(problem)).is_durable());
        }
        assert_eq!(FinishProblem::Expired.code(), "expired");
        assert_eq!(
            FinishProblem::CredentialRevoked.code(),
            "credential-revoked"
        );
        assert_eq!(FinishProblem::ProviderFailed.code(), "provider-failed");
        // Codes parse back, and exactly the four C4 problems need a payload.
        let mut needs_payload = Vec::new();
        for problem in FinishProblem::ALL {
            assert_eq!(FinishProblem::from_code(problem.code()), Some(problem));
            if !problem.named_by_stored_failure() {
                needs_payload.push(problem);
            }
        }
        assert_eq!(
            needs_payload,
            [
                FinishProblem::CredentialRevoked,
                FinishProblem::Uncertain,
                FinishProblem::TargetLost,
                FinishProblem::NotPublished,
            ]
        );
        assert_eq!(FinishProblem::from_code("interrupted"), None);
        for stored in StoredFailure::ALL {
            assert_eq!(stored.problem().stored_failure(), stored);
        }
    }
}
