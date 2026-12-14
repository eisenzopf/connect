//! C4: telephone replacement, the Store-free form of connect-service
//! `telephone_replacement`, taking [`ReplaceLive`] and returning decisions.
//!
//! A telephone replacement moves a participant's voice from a native device
//! onto a SIP call that this server dials. The connect-service adapter does the
//! rvoip and SIP work; this module decides, from the owner's [`ReplaceLive`]
//! snapshot and the adapter's observations, whether each step may run and what
//! it leaves behind. It reads no Store and calls no rvoip (this crate depends
//! on neither): every read is a parameter and every result is returned.
//!
//! Durable rule (2026-12-13): a telephone replace writes only these durable
//! records: the accept (made at admission, outside this module), the dial's
//! begin carrying the Call-ID, written before the INVITE goes out (the far end
//! may answer and the carrier can keep the leg up after a crash), the begin of
//! the physical cut if there is one, and the finish. Every other step's
//! progress is [`Progress`](crate::replace::telephone::Progress), which [`Progress::effects`](crate::replace::telephone::Progress::effects) turns into
//! [`MediaEffect`]s for the owner's memory; none of them is a durable write.
//! The durable records are queued as [`Durable`](crate::replace::telephone::Durable), taken with
//! [`Leg::take_durable`](crate::replace::telephone::Leg::take_durable), and handed over as the builder's durable effects
//! ([`Durable::effect`](crate::replace::telephone::Durable::effect): `DialBegun`, `CutBegun`, `Finished`), every one
//! of them durable. Problem codes are connect-media's `FinishProblem`. After a crash,
//! [`recover`](crate::replace::telephone::recover()) decides from those records alone: a begun dial with no finish
//! ends Unknown and is torn down by its recorded Call-ID, never redialed.
//!
//! The steps run once each, in order: allocation (a dormant SIP resource with a
//! pre-recorded Call-ID), submission (the INVITE), resources (the negotiated
//! audio stream, prepared muted), the private phases attach, activate and
//! readiness, then the commit. A step that has begun is never begun again:
//! an outcome the adapter cannot prove is recorded as uncertain and needs
//! reconciliation, never retried. Cut results and target loss arrive as
//! [`OwnerEvent`]s ([`Leg::event`](crate::replace::telephone::Leg::event)); nothing here polls.
//!
//! Until the cut begins the owner can end the replace: [`Leg::cancel`](crate::replace::telephone::Leg::cancel) (D1,
//! finishes Cancelled), the deadline (D2, Failed with problem `expired`) and
//! the route credential's revocation (Failed with `credential_revoked`).
//! A dialed call is torn down first and the finish waits until it is proven
//! gone; a call not proven gone finishes Unknown. The deadline and the
//! revocation arrive as [`OwnerEvent::Deadline`] and
//! [`OwnerEvent::RouteRevoked`]; nothing begins while a replace is ending.
//!
//! Ruling 1 / (c), 2026-12-13: telephone transfer switches with the replace
//! path (`Replacer::submit`). The route checks are unchanged from the Store
//! path: the route's credential must hold `sip_dial`
//! ([`LiveRoute::authorizes_transfer`](crate::replace::live::LiveRoute::authorizes_transfer)), and the target's secret reference must
//! name this route.
use crate::replace::effect::{Begun, FinishOutcome, FinishProblem, MediaEffect, OwnerEvent};
use crate::replace::lease::Lease;
use crate::replace::live::{LiveRefusal, LiveRoute, Preparation, ReplaceContext, ReplaceLive};
use connect_protocol::provisioning::EndpointTransport;
use connect_session_runtime::{CutAttempt, CutOutcome};
use std::collections::{BTreeMap, BTreeSet};

/// Why a decision refused: a [`LiveRefusal`], or an outcome that needs
/// reconciliation. No variant asks for a retry loop: `Stale` and `Busy` go
/// back to the owner, which hands in a fresh snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The owner's snapshot lacks a fact this step needs.
    Missing(&'static str),
    /// The snapshot's revision or a lease generation moved.
    Stale,
    /// Another step of this replacement holds the owner.
    Busy,
    /// Authority or order refuses the step.
    Forbidden,
    /// The replace's deadline has passed; reported as `expired`.
    Expired,
    /// The step began and its outcome is unknown: reconcile, never retry.
    ReconciliationRequired,
}

impl From<LiveRefusal> for Refusal {
    fn from(refusal: LiveRefusal) -> Self {
        match refusal {
            LiveRefusal::Missing(field) => Refusal::Missing(field),
            LiveRefusal::Stale => Refusal::Stale,
            LiveRefusal::Busy => Refusal::Busy,
            LiveRefusal::Forbidden => Refusal::Forbidden,
            LiveRefusal::Expired => Refusal::Expired,
        }
    }
}

mod authorization;
mod leg;

pub use authorization::{
    allocated_target, authorizes, control_authority, target, ControlFacts, ControlGrant,
    ControlScope, Member, Target,
};

// ---- the step machine ---------------------------------------------------

/// A private preparation phase.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Step {
    Attach,
    Activate,
    Readiness,
}

/// One once-only step of a telephone replacement, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Stage {
    Allocation,
    Submission,
    Resources,
    Phase(Step),
    Commit,
}

impl Stage {
    /// The step that must have applied before this one begins.
    fn after(self) -> Option<Stage> {
        match self {
            Stage::Allocation => None,
            Stage::Submission => Some(Stage::Allocation),
            Stage::Resources => Some(Stage::Submission),
            Stage::Phase(Step::Attach) => Some(Stage::Resources),
            Stage::Phase(Step::Activate) => Some(Stage::Phase(Step::Attach)),
            Stage::Phase(Step::Readiness) => Some(Stage::Phase(Step::Activate)),
            Stage::Commit => Some(Stage::Phase(Step::Readiness)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Begun,
    Applied,
    Uncertain,
}

/// The owner's turn facts for one step, beside the [`ReplaceLive`] snapshot
/// (whose `revision` is the revision the step is taken at).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Gate {
    /// The lease the step runs under (the telephone scene's). The owner
    /// revokes it when the operation is cancelled, expires or is committed
    /// elsewhere, so a non-current lease forbids the step.
    pub lease: Lease,
    /// The revision the replacement expects (its last owner step).
    pub expected_revision: u64,
    /// Another step of this replacement holds the owner turn.
    pub busy: bool,
}

/// The audio the Session accepts, for the resources check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Acceptance {
    pub codecs: BTreeSet<String>,
}

/// A reference the SIP stack reports for the activated call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalReference {
    pub kind: String,
    pub value: String,
}

/// The negotiated audio binding the adapter observed after preparing the
/// controller (configure, then mute).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResourcesObservation {
    pub bindings: usize,
    pub controller_revision: u64,
    pub codec: String,
    pub payload_type: Option<u8>,
    pub clock_rate_hz: u32,
    pub channels: u8,
    pub stream_id: String,
    pub stream_generation: u64,
}

/// A durable record, handed in order to the single durable writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Durable {
    /// begin_effect for the outbound dial, before the INVITE goes out.
    BeginDial {
        revision: u64,
        call_id: String,
    },
    /// begin_effect for the physical cut, at this owner revision.
    BeginCut {
        attempt: CutAttempt,
        revision: u64,
    },
    Finish(Finish),
}

impl Durable {
    /// This record as the builder's durable [`MediaEffect`]
    /// ([`MediaEffect::is_durable`] holds for every one of them).
    pub fn effect(&self, original: &str) -> MediaEffect {
        let original = original.to_owned();
        match self {
            Durable::BeginDial { revision, call_id } => MediaEffect::DialBegun {
                original,
                revision: *revision,
                call_id: call_id.clone(),
            },
            Durable::BeginCut { attempt, revision } => MediaEffect::CutBegun {
                attempt: attempt.clone(),
                revision: *revision,
            },
            Durable::Finish(finish) => MediaEffect::Finished {
                original,
                outcome: finish.outcome(),
            },
        }
    }
}

impl Finish {
    /// The builder's [`FinishOutcome`] for this finish.
    pub fn outcome(&self) -> FinishOutcome {
        match self {
            Finish::Committed {
                movement,
                stream_revision,
            } => FinishOutcome::Committed {
                result_json: movement.result_json(*stream_revision),
            },
            Finish::Failed { stage, problem } => FinishOutcome::Failed {
                stage: stage.name().to_owned(),
                problem: *problem,
            },
            Finish::Cancelled => FinishOutcome::Cancelled,
            Finish::Interrupted => FinishOutcome::Interrupted,
            Finish::Unknown => FinishOutcome::Unknown,
        }
    }
}

impl Movement {
    /// The committed operation result: the movement and the admitted
    /// stream revision.
    fn result_json(&self, stream_revision: u64) -> String {
        let confirmation = match &self.confirmation {
            Confirmation::MediaOnly => serde_json::json!({ "kind": "media_only" }),
            Confirmation::AnsweredDtmf { digits } => {
                serde_json::json!({ "kind": "answered_dtmf", "digits": digits })
            }
        };
        serde_json::json!({
            "operation_id": self.operation_id,
            "session_id": self.session_id,
            "participant_id": self.participant_id,
            "membership_epoch": self.membership_epoch,
            "source": self.source,
            "candidate": self.candidate,
            "retained": self.retained,
            "endpoint_id": self.endpoint_id,
            "device_id": self.device_id,
            "generation": self.generation,
            "participant_revision": self.participant_revision,
            "role": self.role,
            "confirmation": confirmation,
            "stream_revision": stream_revision,
        })
        .to_string()
    }
}

/// How the replace finished. Exactly one per replace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Finish {
    /// The cut published.
    Committed {
        movement: Box<Movement>,
        stream_revision: u64,
    },
    /// The cut never applied, so the replace did not apply: `stage` is the
    /// latest step begun (allocation if none), `problem` says why. Any
    /// dialed call was proven gone first.
    Failed {
        stage: Stage,
        problem: FinishProblem,
    },
    /// The submitter cancelled before the cut began (D1); any dialed call
    /// was proven gone first.
    Cancelled,
    /// The server restarted before anything was dialed.
    Interrupted,
    /// A dial or the cut began and its outcome is unknown (the dialed call
    /// could not be proven gone, or the cut's result is not known).
    Unknown,
}

/// How a replace that is tearing its dialed call down will finish once the
/// call is proven gone (otherwise it finishes Unknown).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Ending {
    stage: Stage,
    finish: EndAs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EndAs {
    Cancelled,
    Failed(FinishProblem),
}

impl Ending {
    fn finish(self) -> Finish {
        match self.finish {
            EndAs::Cancelled => Finish::Cancelled,
            EndAs::Failed(problem) => Finish::Failed {
                stage: self.stage,
                problem,
            },
        }
    }
}

/// Progress of one step, kept in owner memory only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Progress {
    /// The step's attempt is reserved at this owner revision.
    Begun {
        stage: Stage,
        revision: u64,
    },
    TelephoneAllocated {
        call_id: String,
    },
    TelephoneSubmitted {
        call_id: String,
    },
    TelephoneResources {
        codec: String,
        payload_type: u8,
        clock_rate_hz: u32,
        channels: u8,
        stream_id: String,
        stream_generation: u64,
        prepared_muted: bool,
    },
    TelephonePhase {
        step: Step,
        ready: bool,
    },
    /// The step began and its outcome is unknown.
    TelephoneUncertain {
        stage: Stage,
    },
    /// Cancel, deadline or revocation finished the replace at once: nothing
    /// was dialed, so nothing is torn down.
    Ended,
    /// Core reported the cut explicitly unpublished: the dialed call must be
    /// torn down before the replace finishes failed.
    CutUnpublished,
    /// A submitted call whose later preparation failed is abandoned.
    TelephoneAbandoned {
        call_id: String,
    },
    /// The final programme for the cut is staged (before the cut).
    TelephoneProgrammeStaged,
    /// The successor's durable appearance exists; publication may follow.
    RoutePublicationPrepared,
    /// The established route's grants are enrolled and acknowledged.
    RoutePublicationCompleted,
    /// The exact SIP connection generation is observed absent.
    TelephoneConnectionCleanupSettled {
        connection: String,
        generation: u64,
    },
}

/// What a cut moved, as Core reports it after publishing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Movement {
    pub operation_id: String,
    pub session_id: String,
    pub participant_id: String,
    pub membership_epoch: u64,
    pub source: String,
    pub candidate: String,
    pub retained: String,
    pub endpoint_id: String,
    pub device_id: String,
    pub generation: u64,
    pub participant_revision: u64,
    pub role: String,
    pub confirmation: Confirmation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Confirmation {
    MediaOnly,
    AnsweredDtmf { digits: String },
}

/// The role Core reports for the moved participant. Only an observer or a
/// named custom role can be recorded; anything else is not this movement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CutRole {
    Observer,
    Custom(String),
    Other,
}

/// The adapter's observation after the commit turn.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)] // built once per cut, never stored
pub enum CutObservation {
    /// The commit outcome is unknown (Core said uncertain, or the receiver
    /// revisions could not be read).
    Unknown { attempt: CutAttempt },
    Published {
        attempt: CutAttempt,
        /// Core's own irreversible commit bit for this original handle.
        core_committed: bool,
        role: CutRole,
        movement: Movement,
        /// The admitted connection's receiver revision, if Core reported it.
        admitted_stream_revision: Option<u64>,
    },
}

/// What the adapter must do after the established-route check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AfterCut {
    /// Establish the route and enroll its grants.
    Establish,
    /// End this SIP connection and settle its cleanup; reconcile.
    Retire,
}

/// One telephone replacement's step record. Kept by the owner beside the
/// replacement; it holds no store value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Leg {
    binding: Option<leg::Binding>,
    steps: BTreeMap<Stage, Status>,
    call_id: Option<String>,
    abandoned: bool,
    cut: CutRecord,
    durable: Vec<Durable>,
    finished: bool,
    /// How the replace ends once its dialed call is torn down.
    ending: Option<Ending>,
    /// Retain the exact begin until its write is acknowledged. Neither a
    /// stale revision nor a different Call-ID can authorize this dispatch.
    pending: Option<Begun>,
    invited: bool,
    cut_dispatched: bool,
}

/// What the adapter may send after a begin record's write ended
/// ([`Leg::recorded`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Dispatch {
    /// The DialBegun record committed: send this call's INVITE, once.
    Invite { call_id: String },
    /// The CutBegun record committed: stage and commit the cut, once.
    Cut,
    /// Nothing may be sent for this record.
    Nothing,
}

/// The durable records a restarted server finds for one telephone replace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recovered {
    /// The Call-ID of a begun dial, if any.
    pub dial: Option<String>,
    pub cut_begun: bool,
    pub finished: bool,
}

/// What recovery does. There is no dial here by construction: a recovered
/// replace is never redialed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recovery {
    /// The finish to write, if the replace had none.
    pub finish: Option<Finish>,
    /// Tear down this Call-ID (CANCEL if ringing, BYE if established).
    pub teardown: Option<String>,
}

/// Decide recovery from the durable records alone. A begun dial or cut
/// with no finish ends Unknown (re-held per D7) and the dial is torn down by
/// its recorded Call-ID; an accept with nothing begun ends Interrupted.
pub fn recover(found: &Recovered) -> Recovery {
    if found.finished {
        return Recovery {
            finish: None,
            teardown: None,
        };
    }
    let finish = if found.dial.is_some() || found.cut_begun {
        Finish::Unknown
    } else {
        Finish::Interrupted
    };
    Recovery {
        finish: Some(finish),
        teardown: found.dial.clone(),
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct CutRecord {
    attempt: Option<CutAttempt>,
    gate: Option<Gate>,
    target: Option<(String, u64)>,
    observed_publication: bool,
    staged: bool,
    published: bool,
    settled: bool,
}

impl Step {
    fn name(self) -> &'static str {
        match self {
            Step::Attach => "attach",
            Step::Activate => "activate",
            Step::Readiness => "readiness",
        }
    }
}

impl Stage {
    fn name(self) -> &'static str {
        match self {
            Stage::Allocation => "allocation",
            Stage::Submission => "submission",
            Stage::Resources => "resources",
            Stage::Phase(step) => step.name(),
            Stage::Commit => "commit",
        }
    }
}

impl Progress {
    /// The owner-memory effects of this progress, in the builder's
    /// [`MediaEffect`] vocabulary. None of them is a durable write: the
    /// durable records are [`Durable`]. `route_ref` names the route for the
    /// publication effects.
    pub fn effects(&self, original: &str, route_ref: &str) -> Vec<MediaEffect> {
        let original = original.to_owned();
        let route_ref = route_ref.to_owned();
        vec![match self {
            Progress::Begun { stage, .. } => MediaEffect::Progress {
                original,
                stage: format!("telephone.{}.begun", stage.name()),
            },
            Progress::TelephoneAllocated { .. } => MediaEffect::TelephoneAllocated { original },
            Progress::TelephoneSubmitted { .. } => MediaEffect::TelephoneSubmitted { original },
            Progress::TelephoneResources { .. } => {
                MediaEffect::TelephoneResources { original, ok: true }
            }
            Progress::TelephonePhase { step, .. } => MediaEffect::TelephonePhase {
                original,
                phase: step.name().to_owned(),
            },
            Progress::TelephoneUncertain {
                stage: Stage::Commit,
            } => MediaEffect::TelephoneCommitUncertain { original },
            Progress::TelephoneUncertain { .. } => MediaEffect::TelephoneUncertain { original },
            Progress::CutUnpublished => MediaEffect::CommitNotSubmitted { original },
            Progress::Ended => MediaEffect::Progress {
                original,
                stage: "telephone.ended".into(),
            },
            Progress::TelephoneAbandoned { .. } => MediaEffect::TelephoneAbandoned { original },
            Progress::TelephoneProgrammeStaged => {
                MediaEffect::TelephoneProgrammeStaged { original }
            }
            Progress::RoutePublicationPrepared => {
                return vec![
                    MediaEffect::TelephoneProgrammeCommitted {
                        original: original.clone(),
                    },
                    MediaEffect::RoutePublicationPrepared {
                        original,
                        route_ref,
                    },
                ]
            }
            Progress::RoutePublicationCompleted => MediaEffect::RoutePublicationCompleted {
                original,
                route_ref,
            },
            Progress::TelephoneConnectionCleanupSettled { .. } => {
                MediaEffect::TelephoneConnectionCleanupSettled { original }
            }
        }]
    }
}

#[cfg(test)]
mod tests;
