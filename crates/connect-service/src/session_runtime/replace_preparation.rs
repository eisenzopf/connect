//! Runs C1's preparation step machine (`connect_media::replace::preparation`)
//! for one replace: snapshot reads and live progress on the owner lane, Core
//! calls on the media lane, results and owner events fed back.
//!
//! Register the one bounded event queue before attaching Core watchers.
//! A Core result has its own join handle, so callback pressure cannot lose
//! the completion of an in-flight call, including during cancellation.
use super::replace_participant_control::{EventReceiver, OwnerEventPump};
use connect_media::replace::preparation::{Action, Capture, Phase, Preparation, Report};
use connect_media::replace::{
    Lease, LiveRefusal, MediaEffect, OwnerEvent, ParticipantControl, Plan, ReplaceLive,
};
use connect_session_runtime::SlotRef;
use std::collections::VecDeque;
use std::sync::Arc;

/// The media-lane calls C1 makes beyond [`ParticipantControl`].
pub(crate) trait PreparationMedia: ParticipantControl {
    /// Start the private decoder preparation (C1 `StartEndpoint`).
    fn start_endpoint(&self, original: &str, connection: &str) -> Result<(), LiveRefusal>;
    /// Neutral preparation probe on or off.
    fn probe(&self, original: &str, connection: &str, on: bool);
    /// The owner's deadline passed: end outstanding waits of this replace.
    fn interrupt(&self, original: &str);
}

impl PreparationMedia for super::replace_participant_control::RvoipParticipantControl {
    fn start_endpoint(&self, original: &str, connection: &str) -> Result<(), LiveRefusal> {
        Self::start_endpoint(self, original, connection)
    }
    fn probe(&self, original: &str, connection: &str, on: bool) {
        Self::probe(self, original, connection, on)
    }
    fn interrupt(&self, original: &str) {
        Self::interrupt(self, original)
    }
}

/// The owner side of a preparation: memory only, never connect-durable.
pub(crate) trait PreparationOwner: Send + Sync + 'static {
    /// A fresh snapshot of the replace.
    fn snapshot(&self, original: &str) -> ReplaceLive;
    /// Unix seconds.
    fn now(&self) -> i64;
    /// Apply live progress. For a begin (`MediaPhaseBegun`,
    /// `CandidateActivationBegun`) answer the generation it reserved, or
    /// `None` when the owner refuses it.
    fn apply(&self, effect: MediaEffect) -> Option<u64>;
    /// Issue the replace's preparation lease once the prerolls are in place.
    fn preparation_lease(&self, original: &str) -> Result<Lease, LiveRefusal>;
}

/// How a preparation ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Settled {
    /// Readiness recorded: hand over to the public video cut and movement.
    Proceed {
        activation: Option<Capture>,
        lease: Option<Lease>,
    },
    Failed(LiveRefusal),
}

pub(crate) struct Pending {
    slot: SlotRef,
    pub(crate) events: OwnerEventPump,
    rx: EventReceiver,
}

impl Pending {
    pub(crate) fn new(slot: SlotRef) -> Self {
        let (events, rx) = OwnerEventPump::channel();
        Self { slot, events, rx }
    }

    pub(crate) fn start<M: PreparationMedia, O: PreparationOwner>(
        self,
        original: &str,
        connection: &str,
        media: Arc<M>,
        owner: Arc<O>,
    ) -> (PreparationHandle, tokio::task::JoinHandle<Settled>) {
        let handle = PreparationHandle {
            slot: self.slot,
            events: self.events,
        };
        let run = Run {
            original: original.to_owned(),
            connection: connection.to_owned(),
            slot: self.slot,
            media,
            owner,
            calls: tokio::task::JoinSet::new(),
            overflow: handle.events.overflow.clone(),
            plan: None,
        };
        (handle, tokio::spawn(run.run(self.rx)))
    }
}

#[derive(Clone)]
pub(crate) struct PreparationHandle {
    slot: SlotRef,
    events: OwnerEventPump,
}

impl PreparationHandle {
    pub(crate) fn event(&self, event: OwnerEvent) {
        self.events.send(self.slot, event);
    }
}

struct Run<M, O> {
    original: String,
    connection: String,
    slot: SlotRef,
    media: Arc<M>,
    owner: Arc<O>,
    calls: tokio::task::JoinSet<Report>,
    overflow: tokio_util::sync::CancellationToken,
    plan: Option<Plan>,
}

fn begun_phase(effect: &MediaEffect) -> Option<Phase> {
    match effect {
        MediaEffect::CandidateActivationBegun { .. } => Some(Phase::Activate),
        MediaEffect::MediaPhaseBegun { phase, .. } => match phase.as_str() {
            "attach" => Some(Phase::Attach),
            "activate" => Some(Phase::Activate),
            "readiness" => Some(Phase::Readiness),
            _ => None,
        },
        _ => None,
    }
}

impl<M: PreparationMedia, O: PreparationOwner> Run<M, O> {
    async fn run(mut self, mut rx: EventReceiver) -> Settled {
        let mut prep = Preparation::new(self.original.clone());
        let mut queue: VecDeque<Action> = prep.start().into();
        let settled = 'prepare: loop {
            if self.overflow.is_cancelled() {
                break Settled::Failed(LiveRefusal::Busy);
            }
            // A loss of readiness already queued behind a Core response
            // must take effect before the next action can consume it.
            while let Ok((slot, event)) = rx.try_recv() {
                if self.overflow.is_cancelled() {
                    break 'prepare Settled::Failed(LiveRefusal::Busy);
                }
                self.signal(&mut prep, &mut queue, slot, event);
            }
            if let Some(settled) = self.perform(&mut prep, &mut queue) {
                break settled;
            }
            tokio::select! {
                biased;
                _ = self.overflow.cancelled() => break Settled::Failed(LiveRefusal::Busy),
                result = self.calls.join_next(), if !self.calls.is_empty() => {
                    let Some(Ok(report)) = result else {
                        break Settled::Failed(LiveRefusal::Missing("Core completion"));
                    };
                    if let Report::Planned(Ok(plan)) = &report { self.plan = Some(*plan); }
                    queue.extend(prep.on(report));
                }
                signal = rx.recv() => {
                    let Some((slot, event)) = signal else {
                        break Settled::Failed(LiveRefusal::Missing("preparation input"));
                    };
                    self.signal(&mut prep, &mut queue, slot, event);
                }
            }
        };
        rx.close();
        if !self.calls.is_empty() {
            self.media.interrupt(&self.original);
            while self.calls.join_next().await.is_some() {}
        }
        // Never leave the probe running past the preparation.
        self.media.probe(&self.original, &self.connection, false);
        settled
    }

    fn signal(
        &self,
        prep: &mut Preparation,
        queue: &mut VecDeque<Action>,
        slot: SlotRef,
        event: OwnerEvent,
    ) {
        if slot != self.slot || event.original() != self.original {
            return;
        }
        if matches!(event, OwnerEvent::Deadline { .. }) {
            self.media.interrupt(&self.original);
        }
        let next = prep.event(&event);
        if next.iter().any(|a| matches!(a, Action::Fail(_))) {
            queue.clear();
        }
        queue.extend(next);
    }

    /// Performs queued actions until one needs an outside result.
    fn perform(&mut self, prep: &mut Preparation, queue: &mut VecDeque<Action>) -> Option<Settled> {
        while let Some(action) = queue.pop_front() {
            match action {
                Action::Read { purpose, .. } => {
                    let live = self.owner.snapshot(&self.original);
                    queue.extend(prep.read(purpose, &live, self.owner.now()));
                }
                Action::Live(effect) => {
                    let phase = begun_phase(&effect);
                    let reserved = self.owner.apply(effect);
                    if let Some(phase) = phase {
                        queue.extend(prep.on(match reserved {
                            Some(expected) => Report::Begun { phase, expected },
                            None => Report::BeginRefused(phase),
                        }));
                    }
                }
                Action::Probe { on } => self.media.probe(&self.original, &self.connection, on),
                Action::Proceed => {
                    return Some(Settled::Proceed {
                        activation: prep.activation().cloned(),
                        lease: prep.lease().cloned(),
                    })
                }
                Action::Fail(refusal) => return Some(Settled::Failed(refusal)),
                media => self.media_call(media),
            }
        }
        None
    }

    /// One Core call on the blocking pool; its report comes back as input.
    fn media_call(&mut self, action: Action) {
        let (media, owner) = (self.media.clone(), self.owner.clone());
        let (o, c, plan) = (self.original.clone(), self.connection.clone(), self.plan);
        self.calls.spawn_blocking(move || match action {
            Action::CoreAttach => Report::CoreAttached(media.attach(&o, &c)),
            Action::PlanActivation => Report::Planned(media.plan(&o, &c)),
            Action::CoreActivate => match plan {
                Some(plan) => Report::CoreActivated(media.activate(&o, &c, plan)),
                None => Report::RevisionsUnreadable,
            },
            Action::PrepareEndpoint => Report::Prerolled(
                media
                    .preroll(&o, &c)
                    .and_then(|()| owner.preparation_lease(&o)),
            ),
            Action::StartEndpoint => Report::Prepared(media.start_endpoint(&o, &c)),
            Action::CoreObserve => Report::Observed(media.observe(&o, &c)),
            _ => unreachable!("only Core actions enter the media lane"),
        });
    }
}

#[cfg(test)]
#[path = "replace_preparation_tests.rs"]
mod tests;
