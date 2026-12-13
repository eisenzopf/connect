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
use connect_session_runtime::CutOutcome;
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

// ---- route authorization ------------------------------------------------

/// Ruling 1: the route authorizes a transfer only while its credential holds
/// `sip_dial`, has not expired, and the target's secret reference names this
/// route (the snapshot's route and context must agree on that reference).
pub fn authorizes(route: &LiveRoute, context: &ReplaceContext, now: i64) -> bool {
    route.authorizes_transfer_at(now) && context.target_secret_ref == route.target_secret_ref
}

/// The source's verified membership (was rvoip `Membership`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    pub identity_id: String,
    pub participant_id: String,
    pub epoch: u64,
}

/// What the adapter may bind the SIP endpoint to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    pub route_owner_id: String,
    pub member: Member,
    pub endpoint_id: String,
    pub device_id: String,
    pub destination: String,
}

/// The authority.rs checks on one preparation, as plain values.
fn resolve(
    preparation: &Preparation,
    current: bool,
    route: &LiveRoute,
    original: &Member,
    destination: &str,
    now: i64,
) -> Result<Target, Refusal> {
    let context = &preparation.context;
    let retained = &preparation.retained.target.session.actor.identity_id;
    if !authorizes(route, context, now)
        || !current
        || context.target_transport != EndpointTransport::Telephone
        || route.identity_id != context.target_route_owner_id
        || !route.permits_recipient(&context.identity_id)
        || !route.permits_recipient(retained)
        || original.identity_id != context.identity_id
        || original.participant_id != context.participant_id
        || original.epoch != context.membership_epoch
        || destination != route.destination(&context.target_address)
    {
        return Err(Refusal::Forbidden);
    }
    Ok(Target {
        route_owner_id: route.identity_id.clone(),
        member: original.clone(),
        endpoint_id: context.target_endpoint_id.clone(),
        device_id: context.target_device_id.clone(),
        destination: destination.to_owned(),
    })
}

/// Resolve the SIP target from the snapshot's preparation, while the
/// preparation lease is current. The selected credential must cover both the
/// logical endpoint owner and the retained recipient; no native or operator
/// credential is lent to SIP. Same checks as the Store path.
pub fn target(
    live: &ReplaceLive,
    preparation: &Lease,
    original: &Member,
    destination: &str,
    now: i64,
) -> Result<Target, Refusal> {
    let prepared = ReplaceLive::need(&live.preparation, "preparation")?;
    let route = ReplaceLive::need(&live.route, "route")?;
    resolve(
        prepared,
        live.current(preparation),
        route,
        original,
        destination,
        now,
    )
}

/// After allocation: the target, resolved from the replacement's own source
/// preparation and recorded destination, must still match the recorded
/// route actor and target member.
pub fn allocated_target(
    live: &ReplaceLive,
    preparation: &Lease,
    original: &Member,
    now: i64,
) -> Result<Target, Refusal> {
    let replacement = ReplaceLive::need(&live.telephone_replacement, "telephone_replacement")?;
    let route = ReplaceLive::need(&live.route, "route")?;
    let destination = ReplaceLive::need(
        &replacement.destination,
        "telephone_replacement.destination",
    )?;
    let t = resolve(
        &replacement.source,
        live.current(preparation),
        route,
        original,
        destination,
        now,
    )?;
    if t.route_owner_id != replacement.route_actor.identity_id
        || t.member.identity_id != replacement.target_member.identity_id
        || t.member.epoch != replacement.target_member.membership_epoch
    {
        return Err(Refusal::Forbidden);
    }
    Ok(t)
}

/// The participant-control scope Core presents for this replacement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlScope {
    pub stopping: bool,
    pub cancelled: bool,
    pub committed: bool,
    pub expired: bool,
    pub has_plan: bool,
    pub intent_matches: bool,
    pub conversation_id: String,
    pub session_id: String,
    pub same_operator_credential: bool,
}

/// The facts the control authority compares against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlFacts {
    pub conversation_id: String,
    pub session_id: String,
    pub target_principal_id: String,
    pub target_principal_expired: bool,
    pub source: Member,
    pub role: String,
    /// The source receives audio (the target may send it).
    pub source_receives_audio: bool,
    /// The source sends audio (the target may receive it).
    pub source_sends_audio: bool,
}

/// Audio rights the control lease grants the SIP target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ControlGrant {
    pub may_send_audio: bool,
    pub may_receive_audio: bool,
}

/// The participant-control authority check (control.rs on the Store path),
/// without any read: Core asks it under its own registry, so it must only
/// compare values the owner handed in.
pub fn control_authority(
    route: &LiveRoute,
    scope: &ControlScope,
    facts: &ControlFacts,
    context: &ReplaceContext,
    target: &Target,
) -> Result<ControlGrant, Refusal> {
    if scope.stopping
        || scope.cancelled
        || scope.committed
        || scope.expired
        || scope.has_plan
        || !scope.intent_matches
        || scope.conversation_id != facts.conversation_id
        || scope.session_id != facts.session_id
        || !scope.same_operator_credential
    {
        return Err(Refusal::Forbidden);
    }
    if target.route_owner_id != context.target_route_owner_id
        || facts.target_principal_id != target.route_owner_id
        || facts.target_principal_expired
        || target.member.identity_id != context.identity_id
        || target.member.participant_id != facts.source.participant_id
        || target.member.epoch != facts.source.epoch
        || target.endpoint_id != context.target_endpoint_id
        || target.device_id != context.target_device_id
        || target.destination != route.destination(&context.target_address)
        || context.target_secret_ref.as_deref() != Some(route.route_ref.as_str())
    {
        return Err(Refusal::Forbidden);
    }
    Ok(ControlGrant {
        may_send_audio: facts.role != "observer" && facts.source_receives_audio,
        may_receive_audio: facts.source_sends_audio,
    })
}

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
            Durable::BeginCut { revision } => MediaEffect::CutBegun {
                original,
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
    Unknown,
    Published {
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
    steps: BTreeMap<Stage, Status>,
    call_id: Option<String>,
    abandoned: bool,
    cut: CutRecord,
    durable: Vec<Durable>,
    finished: bool,
    /// How the replace ends once its dialed call is torn down.
    ending: Option<Ending>,
    /// The DialBegun record's write: `None` while it is being written.
    /// The INVITE goes out only once it is `Some(true)`.
    dial_record: Option<bool>,
    /// The CutBegun record's write; the cut is sent only once `Some(true)`.
    cut_record: Option<bool>,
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

impl Leg {
    pub fn status(&self, stage: Stage) -> Option<Status> {
        self.steps.get(&stage).copied()
    }

    pub fn call_id(&self) -> Option<&str> {
        self.call_id.as_deref()
    }

    /// The durable records decided since the last call, in order.
    #[must_use]
    pub fn take_durable(&mut self) -> Vec<Durable> {
        std::mem::take(&mut self.durable)
    }

    pub fn finished(&self) -> bool {
        self.finished
    }

    fn finish(&mut self, finish: Finish) {
        debug_assert!(!self.finished, "a replace finishes once");
        if !self.finished {
            self.finished = true;
            self.durable.push(Durable::Finish(finish));
        }
    }

    /// Reserve a step. Once begun, a step is never begun again, whatever
    /// its outcome. `Stale` and `Busy` change nothing: the owner retries with
    /// a fresh snapshot before any effect exists.
    pub fn begin(
        &mut self,
        live: &ReplaceLive,
        gate: &Gate,
        stage: Stage,
    ) -> Result<Progress, Refusal> {
        // A replace that is ending (cancel, deadline, revocation, an
        // unproven step, an unpublished cut) begins nothing more.
        if !live.current(&gate.lease) || self.finished || self.ending.is_some() {
            return Err(Refusal::Forbidden);
        }
        if gate.busy {
            return Err(Refusal::Busy);
        }
        if live.revision != gate.expected_revision {
            return Err(Refusal::Stale);
        }
        if self.steps.contains_key(&stage) {
            return Err(Refusal::Forbidden);
        }
        if let Some(prior) = stage.after() {
            if self.status(prior) != Some(Status::Applied) {
                return Err(Refusal::Forbidden);
            }
        }
        self.steps.insert(stage, Status::Begun);
        if stage == Stage::Submission {
            self.durable.push(Durable::BeginDial {
                revision: live.revision,
                call_id: self.call_id.clone().expect("allocation applied"),
            });
        }
        if stage == Stage::Commit {
            self.durable.push(Durable::BeginCut {
                revision: live.revision,
            });
        }
        Ok(Progress::Begun {
            stage,
            revision: live.revision,
        })
    }

    fn settle(&mut self, stage: Stage, status: Status) -> Result<(), Refusal> {
        match self.steps.get_mut(&stage) {
            Some(s @ Status::Begun) => {
                *s = status;
                Ok(())
            }
            _ => Err(Refusal::Forbidden),
        }
    }

    /// A begun step's outcome is unknown: record it, never retry.
    /// - Before the dial, the replace finishes failed.
    /// - After the dial and before the cut, the call must be torn down first
    ///   ([`Leg::abandon`], then [`Leg::torn_down`]), which finishes.
    /// - Once the cut began, the replace finishes unknown.
    pub fn uncertain(&mut self, stage: Stage) -> Result<Progress, Refusal> {
        self.settle(stage, Status::Uncertain)?;
        match stage {
            Stage::Allocation => self.finish(Finish::Failed {
                stage,
                problem: FinishProblem::Uncertain,
            }),
            Stage::Commit => self.finish(Finish::Unknown),
            _ => {
                self.ending = Some(Ending {
                    stage,
                    finish: EndAs::Failed(FinishProblem::Uncertain),
                })
            }
        }
        Ok(Progress::TelephoneUncertain { stage })
    }

    /// Core allocated the dormant SIP resource. It must be this
    /// replacement's connection and carry a pre-recorded SIP Call-ID.
    pub fn allocated(
        &mut self,
        replacement_matches: bool,
        call_reference: Option<&ExternalReference>,
    ) -> Result<Progress, Refusal> {
        let call_id = match call_reference {
            Some(r) if replacement_matches && r.kind == "sip.call-id" && !r.value.is_empty() => {
                r.value.clone()
            }
            _ => {
                self.uncertain(Stage::Allocation)?;
                return Err(Refusal::ReconciliationRequired);
            }
        };
        self.settle(Stage::Allocation, Status::Applied)?;
        self.call_id = Some(call_id.clone());
        Ok(Progress::TelephoneAllocated { call_id })
    }

    /// A begin record's write ended ([`OwnerEvent::BeginRecorded`]). The
    /// INVITE and the cut are sent only from here, and only when their
    /// record committed (DialBegun ruling):
    /// - a recorded dial returns [`Dispatch::Invite`], unless the replace is
    ///   already ending; then nothing was sent, the call is proven gone and
    ///   the replace finishes as its ending decided;
    /// - a dial whose record failed sends nothing and finishes failed at the
    ///   submission (`uncertain`): nothing went out, so nothing is torn down;
    /// - a recorded cut returns [`Dispatch::Cut`];
    /// - a cut whose record failed was never sent, so it did not publish:
    ///   the dialed call is torn down ([`Progress::TelephoneAbandoned`]) and
    ///   the replace finishes failed `not_published` at the commit once
    ///   [`Leg::torn_down`] reports.
    ///
    /// A record for a step that is not begun, a second record for the same
    /// step, or a dial record naming another Call-ID is refused.
    pub fn recorded(
        &mut self,
        begun: &Begun,
        recorded: bool,
    ) -> Result<(Dispatch, Option<Progress>), Refusal> {
        match begun {
            Begun::Dial { call_id, .. } => {
                // Begun, or marked uncertain by an ending that waits for
                // this record.
                if self.status(Stage::Submission).is_none()
                    || self.dial_record.is_some()
                    || self.call_id.as_deref() != Some(call_id.as_str())
                {
                    return Err(Refusal::Forbidden);
                }
                self.dial_record = Some(recorded);
                if recorded && self.ending.is_none() && !self.finished {
                    return Ok((
                        Dispatch::Invite {
                            call_id: call_id.clone(),
                        },
                        None,
                    ));
                }
                // Nothing was sent: the call never existed.
                self.dial_record = Some(false);
                let ending = self.ending.unwrap_or(Ending {
                    stage: Stage::Submission,
                    finish: EndAs::Failed(FinishProblem::Uncertain),
                });
                if let Some(s @ Status::Begun) = self.steps.get_mut(&Stage::Submission) {
                    *s = Status::Uncertain;
                }
                self.ending = Some(ending);
                self.abandoned = true;
                if !self.finished {
                    self.finish(ending.finish());
                }
                Ok((
                    Dispatch::Nothing,
                    Some(Progress::TelephoneUncertain {
                        stage: Stage::Submission,
                    }),
                ))
            }
            Begun::Cut { .. } => {
                if self.status(Stage::Commit) != Some(Status::Begun) || self.cut_record.is_some() {
                    return Err(Refusal::Forbidden);
                }
                self.cut_record = Some(recorded);
                if recorded {
                    return Ok((Dispatch::Cut, None));
                }
                self.settle(Stage::Commit, Status::Uncertain)?;
                self.ending = Some(Ending {
                    stage: Stage::Commit,
                    finish: EndAs::Failed(FinishProblem::NotPublished),
                });
                Ok((Dispatch::Nothing, Some(self.abandon()?)))
            }
        }
    }

    /// Whether this leg's INVITE was sent (its DialBegun record committed
    /// and the replace was not ending). A teardown by Call-ID is needed only
    /// then.
    pub fn invite_sent(&self) -> bool {
        self.dial_record == Some(true)
    }

    /// Whether the DialBegun record's write has not ended yet: nothing is
    /// sent until it does.
    pub fn dial_pending(&self) -> bool {
        self.status(Stage::Submission).is_some() && self.dial_record.is_none()
    }

    /// Core activated the call. Exactly one reference, the Call-ID recorded
    /// at allocation, proves the INVITE that was submitted is this one.
    /// Refused unless the DialBegun record committed: no INVITE can have
    /// been sent before it.
    pub fn submitted(&mut self, references: &[ExternalReference]) -> Result<Progress, Refusal> {
        if self.dial_record != Some(true) {
            return Err(Refusal::Forbidden);
        }
        let proven = matches!(
            (references, self.call_id.as_deref()),
            ([r], Some(id)) if r.kind == "sip.call-id" && r.value == id
        );
        if !proven {
            self.uncertain(Stage::Submission)?;
            return Err(Refusal::ReconciliationRequired);
        }
        self.settle(Stage::Submission, Status::Applied)?;
        Ok(Progress::TelephoneSubmitted {
            call_id: self.call_id.clone().expect("checked"),
        })
    }

    /// The negotiated audio stream was configured and muted. One binding,
    /// controller revision 2 (configure, then mute), a codec the Session
    /// accepts and a payload type.
    pub fn resources(
        &mut self,
        acceptance: &Acceptance,
        observed: &ResourcesObservation,
    ) -> Result<Progress, Refusal> {
        let codec = observed.codec.to_ascii_lowercase();
        let payload_type = match observed.payload_type {
            Some(pt)
                if observed.bindings == 1
                    && observed.controller_revision == 2
                    && acceptance.codecs.contains(&codec) =>
            {
                pt
            }
            _ => {
                self.uncertain(Stage::Resources)?;
                return Err(Refusal::ReconciliationRequired);
            }
        };
        self.settle(Stage::Resources, Status::Applied)?;
        Ok(Progress::TelephoneResources {
            codec,
            payload_type,
            clock_rate_hz: observed.clock_rate_hz,
            channels: observed.channels,
            stream_id: observed.stream_id.clone(),
            stream_generation: observed.stream_generation,
            prepared_muted: true,
        })
    }

    /// A private phase finished. Readiness applies only with duplex IO and
    /// an attributed endpoint confirmation; anything less is uncertain.
    pub fn phase(&mut self, step: Step, applied: bool) -> Result<Progress, Refusal> {
        let stage = Stage::Phase(step);
        if !applied {
            self.uncertain(stage)?;
            return Err(Refusal::ReconciliationRequired);
        }
        self.settle(stage, Status::Applied)?;
        Ok(Progress::TelephonePhase {
            step,
            ready: step == Step::Readiness,
        })
    }

    /// Whether readiness may begin: duplex IO and an attributed confirmation
    /// are both observed. Nothing begins on either alone.
    pub fn ready_to_confirm(duplex_io: bool, confirmed: bool) -> bool {
        duplex_io && confirmed
    }

    /// A dialed call whose step after the dial failed is torn down once, by
    /// its recorded Call-ID (CANCEL while ringing, BYE once established).
    pub fn abandon(&mut self) -> Result<Progress, Refusal> {
        if self.ending.is_none() || self.abandoned {
            return Err(Refusal::Forbidden);
        }
        self.abandoned = true;
        Ok(Progress::TelephoneAbandoned {
            call_id: self.call_id.clone().expect("dialed"),
        })
    }

    /// The adapter reports the abandoned call's teardown. A call proven gone
    /// finishes as the ending decided (failed with its problem, or
    /// cancelled); otherwise unknown.
    pub fn torn_down(&mut self, gone: bool) -> Result<(), Refusal> {
        let Some(ending) = self.ending.filter(|_| self.abandoned && !self.finished) else {
            return Err(Refusal::Forbidden);
        };
        self.finish(if gone {
            ending.finish()
        } else {
            Finish::Unknown
        });
        Ok(())
    }

    /// D1: the submitter cancels. Refused once the cut has begun (its result
    /// decides) or the replace is finished or already ending. With nothing
    /// dialed the replace finishes Cancelled now ([`Progress::Ended`]);
    /// otherwise it returns the teardown of the recorded Call-ID (CANCEL
    /// while ringing, BYE once established) and finishes Cancelled once
    /// [`Leg::torn_down`] proves the call gone, Unknown if not.
    pub fn cancel(&mut self) -> Result<Progress, Refusal> {
        self.end(EndAs::Cancelled)
    }

    /// D2, from [`OwnerEvent::Deadline`]: the route's deadline passed before
    /// the cut. Finishes Failed with
    /// problem `expired`, never Unknown, unless a dialed call cannot be
    /// proven gone. Same order and refusals as [`Leg::cancel`].
    fn deadline(&mut self) -> Result<Progress, Refusal> {
        self.end(EndAs::Failed(FinishProblem::Expired))
    }

    /// From [`OwnerEvent::RouteRevoked`]: the route credential was revoked
    /// before the cut. Finishes Failed with
    /// problem `credential_revoked`. Same order and refusals as
    /// [`Leg::cancel`].
    fn route_revoked(&mut self) -> Result<Progress, Refusal> {
        self.end(EndAs::Failed(FinishProblem::CredentialRevoked))
    }

    fn end(&mut self, finish: EndAs) -> Result<Progress, Refusal> {
        if self.finished || self.ending.is_some() || self.steps.contains_key(&Stage::Commit) {
            return Err(Refusal::Forbidden);
        }
        let stage = self
            .steps
            .keys()
            .next_back()
            .copied()
            .unwrap_or(Stage::Allocation);
        if let Some(s @ Status::Begun) = self.steps.get_mut(&stage) {
            *s = Status::Uncertain;
        }
        let ending = Ending { stage, finish };
        if !self.steps.contains_key(&Stage::Submission) {
            self.finish(ending.finish());
            return Ok(Progress::Ended);
        }
        self.ending = Some(ending);
        self.abandon()
    }

    pub fn abandoned(&self) -> bool {
        self.abandoned
    }

    // ---- the cut and after ----

    /// The final programme is staged while the commit has begun and has
    /// not settled.
    pub fn programme_staged(&mut self) -> Result<Progress, Refusal> {
        if self.status(Stage::Commit) != Some(Status::Begun)
            || self.cut.staged
            || self.cut_record != Some(true)
        {
            return Err(Refusal::Forbidden);
        }
        self.cut.staged = true;
        Ok(Progress::TelephoneProgrammeStaged)
    }

    /// The commit turn finished. A published cut is irreversible: the replace
    /// finishes committed (with its programme) and publication may follow.
    /// A cut whose outcome is unknown finishes unknown.
    pub fn cut(&mut self, observed: CutObservation) -> Result<Progress, Refusal> {
        // No cut is applied, or judged, before its CutBegun committed.
        if self.status(Stage::Commit) != Some(Status::Begun) || self.cut_record != Some(true) {
            return Err(Refusal::Forbidden);
        }
        let known = match observed {
            CutObservation::Published {
                core_committed: true,
                role,
                mut movement,
                admitted_stream_revision: Some(revision),
            } if self.cut.staged => match role {
                CutRole::Observer => {
                    movement.role = "observer".into();
                    Some((movement, revision))
                }
                CutRole::Custom(role) => {
                    movement.role = role;
                    Some((movement, revision))
                }
                CutRole::Other => None,
            },
            _ => None,
        };
        let Some((movement, stream_revision)) = known else {
            return self.uncertain(Stage::Commit);
        };
        self.settle(Stage::Commit, Status::Applied)?;
        self.finish(Finish::Committed {
            movement: Box::new(movement),
            stream_revision,
        });
        Ok(Progress::RoutePublicationPrepared)
    }

    /// After the cut's durable appearance exists: establish only while every
    /// retained native receiver confirmed the audience commit and the SIP
    /// connection is still the physical owner. Otherwise retire it; the
    /// irreversible cut is never undone and never redialed.
    pub fn after_cut(&self, audience_confirmed: bool, physical_current: bool) -> AfterCut {
        if self.status(Stage::Commit) == Some(Status::Applied)
            && audience_confirmed
            && physical_current
        {
            AfterCut::Establish
        } else {
            AfterCut::Retire
        }
    }

    /// The established route's grants are enrolled while its signal
    /// authority is current. Completed once.
    pub fn publication_completed(&mut self, signal_current: bool) -> Result<Progress, Refusal> {
        if self.status(Stage::Commit) != Some(Status::Applied)
            || self.cut.published
            || !signal_current
        {
            return Err(Refusal::Forbidden);
        }
        self.cut.published = true;
        Ok(Progress::RoutePublicationCompleted)
    }

    /// The SIP connection is observed gone: settled only for the exact
    /// connection and generation, only when the adapter reports it not live,
    /// and only once.
    pub fn connection_absent(
        &mut self,
        expected: (&str, u64),
        observed: (&str, u64),
        live: bool,
    ) -> Result<Progress, Refusal> {
        if expected != observed || live {
            return Err(Refusal::ReconciliationRequired);
        }
        if self.cut.settled {
            return Err(Refusal::Forbidden);
        }
        self.cut.settled = true;
        Ok(Progress::TelephoneConnectionCleanupSettled {
            connection: observed.0.to_owned(),
            generation: observed.1,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct CutRecord {
    staged: bool,
    published: bool,
    settled: bool,
}

impl Leg {
    /// React to an owner event for this replace; the only way the leg learns
    /// of cut results and target loss (no polling). Events for another
    /// original, or that no longer apply, change nothing.
    ///
    /// - `CutResult` while the commit has begun: `Uncertain` finishes Unknown;
    ///   `Unpublished` means the cut never applied, so the dialed call is torn
    ///   down ([`Leg::abandon`], [`Leg::torn_down`]) and the replace finishes
    ///   failed at the commit. `Published` changes nothing here: the adapter
    ///   follows with [`Leg::cut`], which carries Core's movement.
    /// - `TargetLost` for the replacement's candidate before the cut applied:
    ///   the SIP leg is gone, so nothing is left to tear down. Before the cut
    ///   began, the replace finishes failed at its latest step; once the cut
    ///   began, its outcome is unknown.
    pub fn event(
        &mut self,
        live: &ReplaceLive,
        event: &OwnerEvent,
    ) -> Result<Option<Progress>, Refusal> {
        match event {
            OwnerEvent::CutResult {
                original, outcome, ..
            } if *original == live.original
                && self.status(Stage::Commit) == Some(Status::Begun) =>
            {
                match outcome {
                    CutOutcome::Published => Ok(None),
                    CutOutcome::Uncertain => self.uncertain(Stage::Commit).map(Some),
                    CutOutcome::Unpublished => {
                        self.settle(Stage::Commit, Status::Uncertain)?;
                        self.ending = Some(Ending {
                            stage: Stage::Commit,
                            finish: EndAs::Failed(FinishProblem::NotPublished),
                        });
                        Ok(Some(Progress::CutUnpublished))
                    }
                }
            }
            OwnerEvent::TargetLost {
                original,
                connection,
            } if *original == live.original && !self.finished => {
                let replacement =
                    ReplaceLive::need(&live.telephone_replacement, "telephone_replacement")?;
                if replacement.candidate.as_deref() != Some(connection.as_str()) {
                    return Ok(None);
                }
                if self.status(Stage::Commit) == Some(Status::Begun) {
                    return self.uncertain(Stage::Commit).map(Some);
                }
                let pending = self.ending.map(|e| e.stage);
                let Some(stage) = pending.or(self.steps.keys().next_back().copied()) else {
                    return Ok(None);
                };
                if stage == Stage::Commit && pending.is_none() {
                    // The cut applied; cleanup settles through connection_absent.
                    return Ok(None);
                }
                if let Some(s @ Status::Begun) = self.steps.get_mut(&stage) {
                    *s = Status::Uncertain;
                }
                self.abandoned = true;
                // The leg is gone: a pending ending (cancel, deadline,
                // revocation, an unproven step) keeps its outcome.
                let ending = self.ending.unwrap_or(Ending {
                    stage,
                    finish: EndAs::Failed(FinishProblem::TargetLost),
                });
                self.finish(ending.finish());
                Ok(Some(Progress::TelephoneUncertain { stage }))
            }
            // The cut's result decides once it began, and a finished or
            // already ending replace has nothing left to stop.
            OwnerEvent::Deadline { original } if *original == live.original => {
                Ok(self.deadline().ok())
            }
            OwnerEvent::RouteRevoked {
                original,
                credential,
            } if *original == live.original => {
                let route = ReplaceLive::need(&live.route, "route")?;
                if *credential != route.credential_id {
                    return Ok(None);
                }
                Ok(self.route_revoked().ok())
            }
            _ => Ok(None),
        }
    }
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
