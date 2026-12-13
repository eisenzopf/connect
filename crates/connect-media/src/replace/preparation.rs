//! C1: the decisions of connect-service
//! `canonical_replacement/preparation.rs::prepare_replacement_media`, with no
//! I/O, no clock, no timer, no Store and no rvoip type.
//!
//! [`Preparation`](crate::replace::preparation::Preparation) is a step
//! machine. The connect-service adapter performs each
//! [`Action`](crate::replace::preparation::Action) (a fresh owner snapshot, a
//! Core call, a probe on or off) and feeds the result back: a snapshot through
//! [`Preparation::read`](crate::replace::preparation::Preparation::read), a
//! Core result as a [`Report`](crate::replace::preparation::Report) through
//! [`Preparation::on`](crate::replace::preparation::Preparation::on), and
//! anything that happened outside as an [`OwnerEvent`] through
//! [`Preparation::event`](crate::replace::preparation::Preparation::event).
//! An empty action list means: wait for the next event.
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
//!   [`Action::Live`](crate::replace::preparation::Action::Live), for the
//!   owner's memory only, and [`Action::lane`](crate::replace::preparation::Action::lane)
//!   never answers [`Lane::Durable`](crate::replace::preparation::Lane::Durable).
//! - **Events, no polling, no exceptions.** Both timer loops of the old path
//!   are gone. A Core step refused with [`ControlError::MetadataBusy`] waits
//!   for [`OwnerEvent::CoreAvailable`] (was the 20 ms retry). The duplex wait
//!   waits for [`OwnerEvent::EndpointMedia`] signals (was the per-audio-tick
//!   re-ask): it observes once duplex I/O and the decoder report are both in,
//!   and observes again only when the confirmation changes. Each signal
//!   carries its current state, so it can go false again (Core's
//!   `has_duplex_io` and the readiness gate's `observed` are current state,
//!   not latches): duplex media that goes away before Core confirms sends
//!   the machine back to the duplex wait. Core's `NotRequired` observation
//!   stays the authority for readiness.
//! - **Deadline.** The owner's [`OwnerEvent::Deadline`] ends every wait at
//!   once. If it lands while a Core call is outstanding, that result is
//!   still taken and recorded, and then nothing new starts: no Core call,
//!   read, begin or Proceed (D2: a deadline before the cut fails
//!   [`LiveRefusal::Expired`]). [`OwnerEvent::TargetLost`] stops the
//!   preparation the same way, failing [`LiveRefusal::Forbidden`]: the
//!   candidate connection is gone. The first stop decides the refusal.
//! - **Probe.** While the endpoint has not shown duplex media and no real
//!   remote audio arrives, the adapter keeps neutral preparation audio
//!   flowing ([`Action::Probe`](crate::replace::preparation::Action::Probe)
//!   on); it stops at once when real audio is delivered or both signals are
//!   in. That is a media stream on the adapter's audio clock, switched on
//!   and off by events, not a loop that re-asks anything.
use crate::replace::continuation::{continuation, Custody};
use crate::replace::control::{Confirmation, ControlError, Plan, Revisions};
use crate::replace::effect::{EndpointSignal, MediaEffect, OwnerEvent};
use crate::replace::lease::Lease;
use crate::replace::live::{LiveRefusal, ReplaceLive};
use std::collections::BTreeMap;

/// The three media phases of a replacement's private preparation (was
/// `NativeReplacementMediaPhase`).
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

/// The outcome of a phase, as the owner keeps it (was
/// `NativeReplacementMediaAttempt::{applied, uncertain}`).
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
    /// Core: attach the staged replacement under the current read
    /// (`ParticipantControl::attach`).
    CoreAttach,
    /// Core: plan the staged replacement's activation, no read held
    /// (`ParticipantControl::plan`).
    PlanActivation,
    /// Core: run the plan from the last [`Report::Planned`]
    /// (`ParticipantControl::activate`).
    CoreActivate,
    /// Audience observation, public video reservation, private video and
    /// audio prerolls (`ParticipantControl::preroll`), and the owner's
    /// preparation lease. Report [`Report::Prerolled`].
    PrepareEndpoint,
    /// Start the private lifecycle and prepare the endpoint decoder. Report
    /// [`Report::Prepared`].
    StartEndpoint,
    /// Turn the neutral preparation probe on or off.
    Probe { on: bool },
    /// Core: capture and observe the media-observed endpoint event
    /// (`ParticipantControl::observe`).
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
    /// The adapter's own sequencing: handing over, stopping.
    Adapter,
}

impl Action {
    /// Records what already happened (a phase record, the registered
    /// preparation lease), as opposed to starting something new. Only these
    /// survive a passed deadline.
    pub fn settles(&self) -> bool {
        matches!(
            self,
            Action::Live(
                MediaEffect::MediaPhaseRecorded { .. }
                    | MediaEffect::PreparationSnapshotRegistered { .. }
            )
        )
    }

    pub fn lane(&self) -> Lane {
        match self {
            Action::Read { .. } | Action::Live(_) => Lane::Owner,
            Action::CoreAttach
            | Action::PlanActivation
            | Action::CoreActivate
            | Action::PrepareEndpoint
            | Action::StartEndpoint
            | Action::Probe { .. }
            | Action::CoreObserve => Lane::Media,
            Action::Proceed | Action::Fail(_) => Lane::Adapter,
        }
    }
}

/// A Core or owner result. Snapshot reads go through [`Preparation::read`],
/// events through [`Preparation::event`].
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
    /// The prerolls are in place and the owner issued this preparation lease
    /// (or they were refused).
    Prerolled(Result<Lease, LiveRefusal>),
    Prepared(Result<(), LiveRefusal>),
    Observed(Result<Confirmation, ControlError>),
}

/// A snapshot read, reduced to the step machine's input.
type ReadResult = Result<(), LiveRefusal>;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Stage {
    AttachRead,
    AttachBegin,
    AttachAdmit {
        expected: u64,
    },
    AttachCore {
        expected: u64,
    },
    ActivatePlan,
    ActivateRead {
        plan: Plan,
    },
    ActivateBegin {
        plan: Plan,
    },
    ActivateCore {
        plan: Plan,
        expected: u64,
    },
    /// The muted activation was refused busy: wait for Core to be free.
    ActivateBusy {
        expected: u64,
    },
    RetryPlan {
        expected: u64,
    },
    RetryRead {
        plan: Plan,
        expected: u64,
    },
    Preroll,
    Prepare,
    /// Waiting for duplex I/O and the decoder report.
    Duplex,
    ObserveRead,
    Observing,
    /// Observed Pending: wait for the confirmation to change.
    ConfirmWait,
    /// Observation refused busy: wait for Core to be free.
    ObserveBusy,
    SignalRead,
    SignalBegin,
    Done,
    Failed(LiveRefusal),
}

impl Stage {
    /// Stages that wait for an event, not for a result.
    fn waits(&self) -> bool {
        matches!(
            self,
            Stage::ActivateBusy { .. } | Stage::Duplex | Stage::ConfirmWait | Stage::ObserveBusy
        )
    }
}

#[derive(Clone)]
enum Input {
    Read(ReadFor, ReadResult),
    Report(Report),
    CoreFree,
    Endpoint(EndpointSignal, bool),
    /// The deadline passed or the target was lost.
    Stop(LiveRefusal),
}

/// What the endpoint has shown so far (events, kept so none is lost).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Signals {
    duplex_io: bool,
    decoder_observed: bool,
    remote_audio: bool,
    /// The confirmation changed since the last observation was issued.
    confirmation_changed: bool,
    /// Core was freed since the last Core call that can be refused busy.
    core_free: bool,
}

impl Signals {
    fn duplex_ready(&self) -> bool {
        self.duplex_io && self.decoder_observed
    }
}

/// One replacement's preparation. Feed it results and events; it returns the
/// next actions. A result that does not fit the current stage is a bug in the
/// adapter or a stale result, and fails the preparation with
/// [`LiveRefusal::Forbidden`] (no capture is invented). An event that does not
/// concern the current stage is kept or ignored, never a failure.
#[derive(Clone, Debug)]
pub struct Preparation {
    original: String,
    stage: Stage,
    lease: Option<Lease>,
    activation: Option<Capture>,
    signals: Signals,
    probing: bool,
    /// Set by the first stop (the deadline, the target lost): from then on
    /// nothing new starts, and the preparation fails with this refusal.
    stopped: Option<LiveRefusal>,
}

impl Preparation {
    /// Starts at the attach admission of the replace `original`.
    pub fn new(original: impl Into<String>) -> Self {
        Self {
            original: original.into(),
            stage: Stage::AttachRead,
            lease: None,
            activation: None,
            signals: Signals::default(),
            probing: false,
            stopped: None,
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
    /// [`LiveRefusal::Expired`]; a snapshot where the preparation lease is no
    /// longer current (cancelled or revoked) is [`LiveRefusal::Stale`].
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

    /// Feed a Core or owner result.
    pub fn on(&mut self, report: Report) -> Vec<Action> {
        self.step(Input::Report(report))
    }

    /// Feed an owner event. Events for another replace, and kinds that
    /// preparation does not use, are ignored.
    pub fn event(&mut self, event: &OwnerEvent) -> Vec<Action> {
        if event.original() != self.original {
            return Vec::new();
        }
        match event {
            OwnerEvent::CoreAvailable { .. } => self.step(Input::CoreFree),
            OwnerEvent::EndpointMedia { signal, on, .. } => {
                self.step(Input::Endpoint(*signal, *on))
            }
            OwnerEvent::Deadline { .. } => self.step(Input::Stop(LiveRefusal::Expired)),
            // The candidate connection is gone: nothing can be prepared on
            // it any more.
            OwnerEvent::TargetLost { .. } => self.step(Input::Stop(LiveRefusal::Forbidden)),
            _ => Vec::new(),
        }
    }

    /// The read the current stage waits for, if any.
    fn wanted(&self) -> Option<Action> {
        match &self.stage {
            Stage::AttachRead | Stage::AttachAdmit { .. } => Some(read(ReadFor::Attach, None)),
            Stage::ActivateRead { plan } | Stage::RetryRead { plan, .. } => {
                Some(read(ReadFor::Activate, Some(*plan)))
            }
            Stage::ObserveRead | Stage::SignalRead => Some(read(ReadFor::Signal, None)),
            _ => None,
        }
    }

    fn step(&mut self, input: Input) -> Vec<Action> {
        let stage = std::mem::replace(&mut self.stage, Stage::Failed(LiveRefusal::Forbidden));
        let (next, mut actions) = match input {
            Input::Read(..) | Input::Report(_) => self.result(stage, input),
            Input::CoreFree => self.core_free(stage),
            Input::Endpoint(signal, on) => self.endpoint(stage, signal, on),
            Input::Stop(refusal) => self.stop(stage, refusal),
        };
        // Once stopped (the deadline passed, the target was lost), nothing
        // new starts: no Core call, no read, no begin, no wait and no Proceed
        // (D2: a deadline before the cut fails `expired`). The result that
        // was outstanding is still taken, so what Core applied is recorded
        // before the failure.
        let next = match self.stopped.clone() {
            Some(refusal)
                if !matches!(next, Stage::Failed(_)) && (next.waits() || !actions.is_empty()) =>
            {
                actions.retain(Action::settles);
                let (stage, owed) = self.halt(next, refusal);
                actions.extend(owed);
                stage
            }
            _ => next,
        };
        self.stage = next;
        self.probe(actions)
    }

    /// Prepends a probe switch when the stage or the signals changed what the
    /// probe should be doing.
    fn probe(&mut self, actions: Vec<Action>) -> Vec<Action> {
        let wanted = self.stage == Stage::Duplex
            && !self.signals.duplex_ready()
            && !self.signals.remote_audio;
        if wanted == self.probing {
            return actions;
        }
        self.probing = wanted;
        let mut all = vec![Action::Probe { on: wanted }];
        all.extend(actions);
        all
    }

    fn core_free(&mut self, stage: Stage) -> (Stage, Vec<Action>) {
        match stage {
            Stage::ActivateBusy { expected } => {
                (Stage::RetryPlan { expected }, vec![Action::PlanActivation])
            }
            Stage::ObserveBusy => self.duplex(),
            // Freed while a call is outstanding: keep it, so a busy answer
            // that crossed this event does not wait for a second one.
            other => {
                self.signals.core_free = true;
                (other, vec![])
            }
        }
    }

    fn endpoint(&mut self, stage: Stage, signal: EndpointSignal, on: bool) -> (Stage, Vec<Action>) {
        match signal {
            EndpointSignal::DuplexIo => self.signals.duplex_io = on,
            EndpointSignal::DecoderObserved => self.signals.decoder_observed = on,
            EndpointSignal::RemoteAudioDelivered => self.signals.remote_audio = on,
            // A change is an edge: only its arrival counts.
            EndpointSignal::ConfirmationChanged => self.signals.confirmation_changed |= on,
        }
        match stage {
            Stage::Duplex => self.duplex(),
            // Duplex media went away while waiting for the confirmation:
            // back to the duplex wait (and the probe).
            Stage::ConfirmWait if !self.signals.duplex_ready() => (Stage::Duplex, vec![]),
            Stage::ConfirmWait if self.signals.confirmation_changed => {
                (Stage::ObserveRead, vec![read(ReadFor::Signal, None)])
            }
            other => (other, vec![]),
        }
    }

    /// The deadline passed ([`LiveRefusal::Expired`]) or the target was lost
    /// ([`LiveRefusal::Forbidden`]). The first stop decides the refusal.
    fn stop(&mut self, stage: Stage, refusal: LiveRefusal) -> (Stage, Vec<Action>) {
        let refusal = self.stopped.get_or_insert(refusal).clone();
        match stage {
            // Re-planning or re-reading with no Core call outstanding: stop
            // now. (A waiting stage is stopped by the rule in `step`.)
            s @ (Stage::RetryPlan { .. } | Stage::RetryRead { .. }) => self.halt(s, refusal),
            // A result is outstanding: it is taken first (see `step`).
            other => (other, vec![]),
        }
    }

    /// Fails a stopped preparation in `stage` with `refusal`, with the
    /// capture it still owes: a phase that was begun and not recorded is
    /// recorded uncertain.
    fn halt(&mut self, stage: Stage, refusal: LiveRefusal) -> (Stage, Vec<Action>) {
        match stage {
            Stage::ActivateCore { .. }
            | Stage::ActivateBusy { .. }
            | Stage::RetryPlan { .. }
            | Stage::RetryRead { .. } => self.activation_uncertain(refusal),
            Stage::AttachAdmit { .. } | Stage::AttachCore { .. } => {
                fail(refusal, vec![record(&self.original, Phase::Attach, false)])
            }
            _ => fail(refusal, vec![]),
        }
    }

    /// The duplex wait: observe once duplex I/O and the decoder report are in.
    fn duplex(&mut self) -> (Stage, Vec<Action>) {
        if self.signals.duplex_ready() {
            (Stage::ObserveRead, vec![read(ReadFor::Signal, None)])
        } else {
            (Stage::Duplex, vec![])
        }
    }

    fn result(&mut self, stage: Stage, input: Input) -> (Stage, Vec<Action>) {
        use Input::{Read as Rd, Report as R};
        use Report as P;
        use Stage as S;
        let o = self.original.clone();
        match (stage, input) {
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
            ) => {
                self.signals.core_free = false;
                (
                    S::ActivateCore { plan, expected },
                    vec![Action::CoreActivate],
                )
            }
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
            // precedes publication and keeps the same attempt. It waits for
            // Core to be free, never for a timer.
            (
                S::ActivateCore { plan, expected },
                R(P::CoreActivated(Err(ControlError::MetadataBusy))),
            ) if plan.muted_only => {
                if std::mem::take(&mut self.signals.core_free) {
                    (S::RetryPlan { expected }, vec![Action::PlanActivation])
                } else {
                    (S::ActivateBusy { expected }, vec![])
                }
            }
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
            (S::RetryRead { plan, expected }, Rd(ReadFor::Activate, Ok(()))) => {
                self.signals.core_free = false;
                (
                    S::ActivateCore { plan, expected },
                    vec![Action::CoreActivate],
                )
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
            (S::Prepare, R(P::Prepared(Ok(())))) => self.duplex(),
            (S::Prepare, R(P::Prepared(Err(e)))) => fail(e, vec![]),
            // Duplex media went away while the read was out: wait again
            // rather than observe on stale readiness.
            (S::ObserveRead, Rd(ReadFor::Signal, Ok(()))) if !self.signals.duplex_ready() => {
                self.duplex()
            }
            (S::ObserveRead, Rd(ReadFor::Signal, Ok(()))) => {
                self.signals.confirmation_changed = false;
                self.signals.core_free = false;
                (S::Observing, vec![Action::CoreObserve])
            }
            (S::ObserveRead, Rd(ReadFor::Signal, Err(e))) => fail(e, vec![]),
            // Readiness uses try-locks while holding connection fences: on
            // busy, wait for Core to be free. Nothing was recorded.
            (S::Observing, R(P::Observed(Err(ControlError::MetadataBusy)))) => {
                if std::mem::take(&mut self.signals.core_free) {
                    self.duplex()
                } else {
                    (S::ObserveBusy, vec![])
                }
            }
            (S::Observing, R(P::Observed(Err(ControlError::Refused(_))))) => {
                fail(LiveRefusal::Forbidden, vec![])
            }
            (S::Observing, R(P::Observed(Ok(Confirmation::Pending)))) => {
                if !self.signals.duplex_ready() {
                    self.duplex()
                } else if self.signals.confirmation_changed {
                    (S::ObserveRead, vec![read(ReadFor::Signal, None)])
                } else {
                    (S::ConfirmWait, vec![])
                }
            }
            (S::Observing, R(P::Observed(Ok(Confirmation::NotRequired)))) => {
                (S::SignalRead, vec![read(ReadFor::Signal, None)])
            }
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
        }
    }

    fn activation_uncertain(&mut self, refusal: LiveRefusal) -> (Stage, Vec<Action>) {
        self.activation = Some(Capture::Uncertain);
        fail(
            refusal,
            vec![record(&self.original, Phase::Activate, false)],
        )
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

/// A continuation is usable while the preparation lease, once there is
/// one, is still current (else `Stale`: a cancel or revocation moved it) and
/// it has not expired (else `Expired`). The lease is checked first, as in C3,
/// so a replace that was cancelled and is also late reports the cancel.
fn admit(expires_at: i64, lease_current: bool, now: i64) -> ReadResult {
    if !lease_current {
        Err(LiveRefusal::Stale)
    } else if expires_at <= now {
        Err(LiveRefusal::Expired)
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

#[cfg(test)]
mod tests;
