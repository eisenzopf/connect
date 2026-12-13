//! C1: the decisions of connect-service
//! `canonical_replacement/preparation.rs::prepare_replacement_media`, with no
//! I/O, no clock, no Store and no rvoip type.
//!
//! [`Preparation`](crate::replace::preparation::Preparation) is a step machine. The connect-service adapter performs
//! each [`Action`](crate::replace::preparation::Action) (a fresh owner snapshot, a Core call, a wait) and feeds the
//! result back: a snapshot through [`Preparation::read`](crate::replace::preparation::Preparation::read), everything else as a
//! [`Report`](crate::replace::preparation::Report) through [`Preparation::on`](crate::replace::preparation::Preparation::on).
//!
//! - **Reads.** The three scene reads are [`continuation()`] over the owner's
//!   [`ReplaceLive`], with the custody rule of `continuation_read_once`
//!   ([`Custody::of`]): only an activation that is not the muted singleton
//!   takes write custody. Once the preparation snapshot is registered, every
//!   later read also checks its [`Lease`] (was `.current()` on the admitted
//!   snapshot).
//! - **No durable writes.** The old phase writes
//!   (`begin_native_replacement_scene_media_phase`,
//!   `begin_native_replacement_candidate_activation`,
//!   `record_native_replacement_media_phase`, `try_prepare_replacement_preparation`)
//!   are live progress (D6): they leave as [`MediaEffect`]s inside
//!   [`Action::Live`](crate::replace::preparation::Action::Live), for the owner's memory only. For a replace only the
//!   accept, the begin of the physical cut and the finish are durable, and
//!   none of them is a preparation step, so [`Action::lane`](crate::replace::preparation::Action::lane) never answers
//!   [`Lane::Durable`](crate::replace::preparation::Lane::Durable).
//! - **No polling.** The one retry left is the muted activation waiting out
//!   Core's metadata try-lock before publication (old 20 ms retry, bounded by
//!   the deadline); the adapter waits and re-plans. The duplex wait is driven
//!   by the audio clock the adapter already runs ([`duplex_tick`](crate::replace::preparation::duplex_tick)).
//!
//! Crate-local types stand in front of the rvoip types the decisions used:
//!
//! | rvoip type (old file) | here |
//! |---|---|
//! | `ManagedAudioDeviceReplacementPlan::is_muted_endpoint_preparation` | [`Plan::muted_only`](crate::replace::preparation::Plan::muted_only) |
//! | `ParticipantControlError` + `is_core_metadata_busy` | [`ControlError`](crate::replace::preparation::ControlError) |
//! | `commit().revisions_for(controller)` per connection | [`Revisions`](crate::replace::preparation::Revisions) |
//! | `EndpointConfirmationObservation` | [`Confirmation`](crate::replace::preparation::Confirmation) |
//! | `NativeReplacementMediaPhase` | [`Phase`](crate::replace::preparation::Phase) |
//! | `NativeReplacementMediaAttempt::{applied, uncertain}` | [`Capture`](crate::replace::preparation::Capture) |
use crate::replace::continuation::{continuation, Custody};
use crate::replace::effect::MediaEffect;
use crate::replace::lease::Lease;
use crate::replace::live::{LiveRefusal, ReplaceLive};
use std::collections::BTreeMap;

/// The three media phases of a replacement's private preparation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Phase {
    Attach,
    Activate,
    Readiness,
}

impl Phase {
    /// The phase name the old Store rows used.
    pub fn name(self) -> &'static str {
        match self {
            Phase::Attach => "attach",
            Phase::Activate => "activate",
            Phase::Readiness => "readiness",
        }
    }
}

/// What a scene read is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadFor {
    Attach,
    /// The activation, under the plan Core just returned.
    Activate,
    /// The endpoint's media-observed signal.
    Signal,
}

/// The custody a preparation read takes: `continuation_read_once`'s rule,
/// where only an activation that is not the muted singleton mutates. (Commit
/// custody belongs to movement, not preparation.)
fn custody(purpose: ReadFor, plan: Option<Plan>) -> Custody {
    let mutation = matches!(
        (purpose, plan),
        (ReadFor::Activate, Some(Plan { muted_only: false }))
    );
    Custody::of(mutation, false)
}

/// A Core activation plan, reduced to the one fact preparation decides on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Plan {
    /// Core's strict muted-endpoint preparation singleton: advances only the
    /// dormant candidate and may be retried while Core's metadata is busy.
    pub muted_only: bool,
}

/// A refused Core call, reduced to what preparation decides on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlError {
    /// Core's metadata try-lock was busy. Before publication this is safe to
    /// retry with fresh authority.
    MetadataBusy,
    /// Anything else. The label is for diagnostics only.
    Refused(&'static str),
}

/// Revisions Core reported for each connection the activation committed:
/// (before, after) per runtime connection ID.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Revisions {
    pub by_connection: BTreeMap<String, (u64, u64)>,
}

/// The outcome of a phase, as the owner keeps it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Capture {
    /// Core applied the phase against the generation the begin reserved.
    Applied {
        expected: u64,
        /// Only for the activation. A muted (candidate-only) activation keeps
        /// before and after; a full one keeps only after.
        audience: Option<Audience>,
    },
    /// Core may or may not have applied it.
    Uncertain,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Audience {
    CandidateOnly(BTreeMap<String, (u64, u64)>),
    After(BTreeMap<String, u64>),
}

/// What the adapter does next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Take a fresh [`ReplaceLive`] from the owner and pass it to
    /// [`Preparation::read`] for this purpose. (`custody` says which scene
    /// read the snapshot must carry.)
    Read { purpose: ReadFor, custody: Custody },
    /// Apply to the owner's live state (memory only; never connect-durable),
    /// then report [`Report::Begun`] for a begin.
    Live(MediaEffect),
    /// Core: attach the staged replacement under the current read.
    CoreAttach,
    /// Core: plan the staged replacement's activation (no read held).
    PlanActivation,
    /// Core: run the plan from the last [`Report::Planned`].
    CoreActivate,
    /// Release every read, wait this long (bounded by the deadline), then
    /// plan the activation again.
    RetryActivationAfter { millis: u64 },
    /// First half of the straight-line middle: audience observation, public
    /// video reservation, private video and audio prerolls, and the owner's
    /// preparation lease. Report [`Report::Prerolled`].
    PrepareEndpoint,
    /// Second half: start the private lifecycle and prepare the endpoint
    /// decoder. Report [`Report::Prepared`].
    StartEndpoint,
    /// Start the duplex wait: drive [`duplex_tick`] on each audio clock tick
    /// and call [`Preparation::observe_now`] when it answers
    /// [`Tick::Observe`].
    AwaitDuplex,
    /// Core: capture and observe the media-observed endpoint event.
    CoreObserve,
    /// Public video cut, then managed movement. Preparation is done.
    Proceed,
    /// Stop with this refusal. Any capture owed was emitted before this.
    Fail(LiveRefusal),
}

/// Where the adapter sends an action.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    /// The session owner's memory: snapshots and live progress.
    Owner,
    /// Core media control (through the adapter's rvoip translation).
    Media,
    /// connect-durable. Preparation never asks for it.
    Durable,
    /// The adapter's own sequencing: waits, handing over, stopping.
    Adapter,
}

impl Action {
    pub fn lane(&self) -> Lane {
        match self {
            Action::Read { .. } | Action::Live(_) => Lane::Owner,
            Action::CoreAttach
            | Action::PlanActivation
            | Action::CoreActivate
            | Action::PrepareEndpoint
            | Action::StartEndpoint
            | Action::CoreObserve => Lane::Media,
            Action::RetryActivationAfter { .. }
            | Action::AwaitDuplex
            | Action::Proceed
            | Action::Fail(_) => Lane::Adapter,
        }
    }
}

/// What the adapter learned. Snapshot reads go through
/// [`Preparation::read`] instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Report {
    /// Core planned the activation (or refused to).
    Planned(Result<Plan, LiveRefusal>),
    /// The owner took the live begin for this phase; `expected` is the
    /// generation it reserved.
    Begun {
        phase: Phase,
        expected: u64,
    },
    /// The owner refused the begin.
    BeginRefused(Phase),
    CoreAttached(Result<(), ControlError>),
    CoreActivated(Result<Revisions, ControlError>),
    /// Core activated but a connection's revision tuple could not be read
    /// (old `muted-revision-*` refusals).
    RevisionsUnreadable,
    /// The bounded wait for a fresh activation ran out.
    RetryDeadline,
    /// The prerolls are in place and the owner issued this preparation lease
    /// (or they were refused).
    Prerolled(Result<Lease, LiveRefusal>),
    Prepared(Result<(), LiveRefusal>),
    Observed(Result<Confirmation, ControlError>),
}

/// The endpoint confirmation Core reports for the media-observed event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Confirmation {
    /// Nothing more is required: the endpoint decoded this challenge's media.
    NotRequired,
    /// Still pending; keep waiting.
    Pending,
}

/// A snapshot read, reduced to the step machine's input.
type ReadResult = Result<(), LiveRefusal>;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Stage {
    AttachRead,
    AttachBegin,
    AttachAdmit { expected: u64 },
    AttachCore { expected: u64 },
    ActivatePlan,
    ActivateRead { plan: Plan },
    ActivateBegin { plan: Plan },
    ActivateCore { plan: Plan, expected: u64 },
    RetryPlan { expected: u64 },
    RetryRead { plan: Plan, expected: u64 },
    Preroll,
    Prepare,
    Duplex,
    Observing,
    SignalRead,
    SignalBegin,
    Done,
    Failed(LiveRefusal),
}

#[derive(Clone)]
enum Input {
    Read(ReadFor, ReadResult),
    Report(Report),
}

/// One replacement's preparation. Feed it results in order; it returns the
/// next actions. A result that does not fit the current stage is a bug in the
/// adapter or a stale result, and fails the preparation with
/// [`LiveRefusal::Forbidden`] (no capture is invented).
#[derive(Clone, Debug)]
pub struct Preparation {
    original: String,
    stage: Stage,
    lease: Option<Lease>,
    activation: Option<Capture>,
}

impl Preparation {
    /// Starts at the attach admission of the replace `original`.
    pub fn new(original: impl Into<String>) -> Self {
        Self {
            original: original.into(),
            stage: Stage::AttachRead,
            lease: None,
            activation: None,
        }
    }

    /// The first action.
    pub fn start(&self) -> Vec<Action> {
        vec![read(ReadFor::Attach, None)]
    }

    pub fn finished(&self) -> bool {
        matches!(self.stage, Stage::Done | Stage::Failed(_))
    }

    /// The activation's capture once recorded: movement checks its audience.
    pub fn activation(&self) -> Option<&Capture> {
        self.activation.as_ref()
    }

    /// The owner's preparation lease, once registered.
    pub fn lease(&self) -> Option<&Lease> {
        self.lease.as_ref()
    }

    /// Feed the fresh owner snapshot an [`Action::Read`] asked for. `now` is
    /// Unix seconds: a continuation at or past its expiry is
    /// [`LiveRefusal::Stale`], as is a snapshot where the preparation lease
    /// is no longer current.
    pub fn read(&mut self, purpose: ReadFor, live: &ReplaceLive, now: i64) -> Vec<Action> {
        let custody = match self.wanted() {
            Some(Action::Read {
                purpose: wanted,
                custody,
            }) if wanted == purpose => custody,
            _ => return self.step(Input::Read(purpose, Err(LiveRefusal::Forbidden))),
        };
        let lease_current = self.lease.as_ref().is_none_or(|l| live.current(l));
        let result =
            continuation(live, custody).and_then(|c| admit(c.expires_at, lease_current, now));
        self.step(Input::Read(purpose, result))
    }

    /// Feed any other result.
    pub fn on(&mut self, report: Report) -> Vec<Action> {
        self.step(Input::Report(report))
    }

    /// The duplex wait wants the signal: call this when [`duplex_tick`]
    /// answers [`Tick::Observe`].
    pub fn observe_now(&self) -> Option<Action> {
        (self.stage == Stage::Duplex).then(|| read(ReadFor::Signal, None))
    }

    /// The read the current stage waits for, if any.
    fn wanted(&self) -> Option<Action> {
        match &self.stage {
            Stage::AttachRead | Stage::AttachAdmit { .. } => Some(read(ReadFor::Attach, None)),
            Stage::ActivateRead { plan } | Stage::RetryRead { plan, .. } => {
                Some(read(ReadFor::Activate, Some(*plan)))
            }
            Stage::Duplex | Stage::SignalRead => Some(read(ReadFor::Signal, None)),
            _ => None,
        }
    }

    fn step(&mut self, input: Input) -> Vec<Action> {
        use Input::{Read as Rd, Report as R};
        use Report as P;
        use Stage as S;
        let stage = std::mem::replace(&mut self.stage, S::Failed(LiveRefusal::Forbidden));
        let o = self.original.clone();
        let (next, actions) = match (stage, input) {
            // ---- attach -----------------------------------------------
            (S::AttachRead, Rd(ReadFor::Attach, Ok(()))) => {
                (S::AttachBegin, vec![begin(&o, Phase::Attach)])
            }
            (S::AttachRead, Rd(ReadFor::Attach, Err(e))) => fail(e, vec![]),
            (
                S::AttachBegin,
                R(P::Begun {
                    phase: Phase::Attach,
                    expected,
                }),
            ) => (
                // The reservation is held live; admission is taken again,
                // fresh, before the Core attach.
                S::AttachAdmit { expected },
                vec![read(ReadFor::Attach, None)],
            ),
            (S::AttachBegin, R(P::BeginRefused(Phase::Attach))) => {
                fail(LiveRefusal::Forbidden, vec![])
            }
            (S::AttachAdmit { expected }, Rd(ReadFor::Attach, Ok(()))) => {
                (S::AttachCore { expected }, vec![Action::CoreAttach])
            }
            // No Core attach was entered, but the attempt was reserved: keep
            // only its conservative capture.
            (S::AttachAdmit { .. }, Rd(ReadFor::Attach, Err(e))) => {
                fail(e, vec![record(&o, Phase::Attach, false)])
            }
            (S::AttachCore { .. }, R(P::CoreAttached(Ok(())))) => (
                S::ActivatePlan,
                vec![record(&o, Phase::Attach, true), Action::PlanActivation],
            ),
            (S::AttachCore { .. }, R(P::CoreAttached(Err(_)))) => fail(
                LiveRefusal::Forbidden,
                vec![record(&o, Phase::Attach, false)],
            ),

            // ---- activation -------------------------------------------
            (S::ActivatePlan, R(P::Planned(Ok(plan)))) => (
                S::ActivateRead { plan },
                vec![read(ReadFor::Activate, Some(plan))],
            ),
            (S::ActivatePlan, R(P::Planned(Err(e)))) => fail(e, vec![]),
            (S::ActivateRead { plan }, Rd(ReadFor::Activate, Ok(()))) => {
                let begin = if plan.muted_only {
                    Action::Live(MediaEffect::CandidateActivationBegun {
                        original: o.clone(),
                    })
                } else {
                    begin(&o, Phase::Activate)
                };
                (S::ActivateBegin { plan }, vec![begin])
            }
            (S::ActivateRead { .. }, Rd(ReadFor::Activate, Err(e))) => fail(e, vec![]),
            (
                S::ActivateBegin { plan },
                R(P::Begun {
                    phase: Phase::Activate,
                    expected,
                }),
            ) => (
                S::ActivateCore { plan, expected },
                vec![Action::CoreActivate],
            ),
            (S::ActivateBegin { .. }, R(P::BeginRefused(Phase::Activate))) => {
                fail(LiveRefusal::Forbidden, vec![])
            }
            (S::ActivateCore { plan, expected }, R(P::CoreActivated(Ok(revisions)))) => {
                self.activation = Some(Capture::Applied {
                    expected,
                    audience: Some(audience(plan, revisions)),
                });
                (
                    S::Preroll,
                    vec![record(&o, Phase::Activate, true), Action::PrepareEndpoint],
                )
            }
            (S::ActivateCore { .. }, R(P::RevisionsUnreadable)) => {
                self.activation_uncertain(LiveRefusal::Forbidden)
            }
            // Only the muted singleton may wait out Core's metadata lock: it
            // precedes publication, keeps the same attempt and releases every
            // read before waiting.
            (
                S::ActivateCore { plan, expected },
                R(P::CoreActivated(Err(ControlError::MetadataBusy))),
            ) if plan.muted_only => (
                S::RetryPlan { expected },
                vec![Action::RetryActivationAfter { millis: 20 }],
            ),
            (S::ActivateCore { .. }, R(P::CoreActivated(Err(_)))) => {
                self.activation_uncertain(LiveRefusal::Forbidden)
            }
            (S::RetryPlan { expected }, R(P::Planned(Ok(plan)))) if plan.muted_only => (
                S::RetryRead { plan, expected },
                vec![read(ReadFor::Activate, Some(plan))],
            ),
            // The fresh plan is no longer the muted singleton: never run it
            // under the muted attempt.
            (S::RetryPlan { .. }, R(P::Planned(Ok(_)))) => {
                self.activation_uncertain(LiveRefusal::Forbidden)
            }
            (S::RetryPlan { .. }, R(P::Planned(Err(e))))
            | (S::RetryRead { .. }, Rd(ReadFor::Activate, Err(e))) => self.activation_uncertain(e),
            (S::RetryRead { plan, expected }, Rd(ReadFor::Activate, Ok(()))) => (
                S::ActivateCore { plan, expected },
                vec![Action::CoreActivate],
            ),
            (S::RetryPlan { .. } | S::RetryRead { .. }, R(P::RetryDeadline)) => {
                self.activation_uncertain(LiveRefusal::Busy)
            }

            // ---- endpoint preparation and duplex ----------------------
            (S::Preroll, R(P::Prerolled(Ok(lease)))) => {
                self.lease = Some(lease.clone());
                (
                    S::Prepare,
                    vec![
                        Action::Live(MediaEffect::PreparationSnapshotRegistered { lease }),
                        Action::StartEndpoint,
                    ],
                )
            }
            (S::Preroll, R(P::Prerolled(Err(e)))) => fail(e, vec![]),
            (S::Prepare, R(P::Prepared(Ok(())))) => (S::Duplex, vec![Action::AwaitDuplex]),
            (S::Prepare, R(P::Prepared(Err(e)))) => fail(e, vec![]),
            (S::Duplex, Rd(ReadFor::Signal, Ok(()))) => (S::Observing, vec![Action::CoreObserve]),
            (S::Duplex, Rd(ReadFor::Signal, Err(e))) => fail(e, vec![]),
            (S::Observing, R(P::Observed(result))) => match observation(result) {
                Observation::KeepWaiting => (S::Duplex, vec![Action::AwaitDuplex]),
                Observation::Record => (S::SignalRead, vec![read(ReadFor::Signal, None)]),
                Observation::Refuse => fail(LiveRefusal::Forbidden, vec![]),
            },
            (S::SignalRead, Rd(ReadFor::Signal, Ok(()))) => {
                (S::SignalBegin, vec![begin(&o, Phase::Readiness)])
            }
            (S::SignalRead, Rd(ReadFor::Signal, Err(e))) => fail(e, vec![]),
            (
                S::SignalBegin,
                R(P::Begun {
                    phase: Phase::Readiness,
                    ..
                }),
            ) => (
                S::Done,
                vec![record(&o, Phase::Readiness, true), Action::Proceed],
            ),
            (S::SignalBegin, R(P::BeginRefused(Phase::Readiness))) => {
                fail(LiveRefusal::Forbidden, vec![])
            }

            // A result that does not fit: adapter bug or a stale result.
            (_, _) => fail(LiveRefusal::Forbidden, vec![]),
        };
        self.stage = next;
        actions
    }

    fn activation_uncertain(&mut self, refusal: LiveRefusal) -> (Stage, Vec<Action>) {
        self.activation = Some(Capture::Uncertain);
        fail(
            refusal,
            vec![record(&self.original, Phase::Activate, false)],
        )
    }
}

enum Observation {
    KeepWaiting,
    Record,
    Refuse,
}

fn observation(result: Result<Confirmation, ControlError>) -> Observation {
    match result {
        // Readiness uses try-locks while holding connection fences: release
        // and capture a fresh event on the next tick. Nothing was recorded.
        Err(ControlError::MetadataBusy) => Observation::KeepWaiting,
        Err(ControlError::Refused(_)) => Observation::Refuse,
        Ok(Confirmation::Pending) => Observation::KeepWaiting,
        Ok(Confirmation::NotRequired) => Observation::Record,
    }
}

fn audience(plan: Plan, revisions: Revisions) -> Audience {
    if plan.muted_only {
        Audience::CandidateOnly(revisions.by_connection)
    } else {
        Audience::After(
            revisions
                .by_connection
                .into_iter()
                .map(|(id, (_, after))| (id, after))
                .collect(),
        )
    }
}

/// A continuation is usable while it has not expired and the preparation
/// lease (once there is one) is still current.
fn admit(expires_at: i64, lease_current: bool, now: i64) -> ReadResult {
    if expires_at <= now || !lease_current {
        Err(LiveRefusal::Stale)
    } else {
        Ok(())
    }
}

fn read(purpose: ReadFor, plan: Option<Plan>) -> Action {
    Action::Read {
        purpose,
        custody: custody(purpose, plan),
    }
}

fn begin(original: &str, phase: Phase) -> Action {
    Action::Live(MediaEffect::MediaPhaseBegun {
        original: original.to_owned(),
        phase: phase.name().to_owned(),
    })
}

fn record(original: &str, phase: Phase, ok: bool) -> Action {
    Action::Live(MediaEffect::MediaPhaseRecorded {
        original: original.to_owned(),
        phase: phase.name().to_owned(),
        ok,
    })
}

fn fail(refusal: LiveRefusal, mut owed: Vec<Action>) -> (Stage, Vec<Action>) {
    owed.push(Action::Fail(refusal.clone()));
    (Stage::Failed(refusal), owed)
}

// ---- the duplex wait ------------------------------------------------------

/// What the adapter knows at one audio clock tick of the duplex wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DuplexInputs {
    /// Core reports duplex I/O on the prepared endpoint.
    pub duplex_io: bool,
    /// The peer reported decoded media for this challenge.
    pub decoder_observed: bool,
    /// The receiver's guarded writer already delivered real remote audio.
    pub remote_audio_delivered: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tick {
    /// Queue one purpose-scoped silence frame at this tick's RTP timestamp.
    Silence,
    /// Keep waiting; send nothing.
    Wait,
    /// Read and observe the media-observed signal.
    Observe,
}

/// Old loop body: while duplex I/O or the decoder report is missing, keep
/// purpose-scoped preparation audio flowing (a neutral probe), unless the
/// receiver's real remote mix already arrives, which a probe must never
/// compete with. Once both hold, observe.
pub fn duplex_tick(inputs: DuplexInputs) -> Tick {
    if !inputs.duplex_io || !inputs.decoder_observed {
        if inputs.remote_audio_delivered {
            Tick::Wait
        } else {
            Tick::Silence
        }
    } else {
        Tick::Observe
    }
}

#[cfg(test)]
mod tests;
