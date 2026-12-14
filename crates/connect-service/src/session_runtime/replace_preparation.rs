//! Runs C1's preparation step machine (`connect_media::replace::preparation`)
//! for one replace: snapshot reads and live progress on the owner lane, Core
//! calls on the media lane, results and owner events fed back.
//!
//! The run waits only on its input channel. Core calls go to the blocking
//! pool and report back through the same channel, so neither the owner nor
//! the media lane waits on the other; owner events arrive through
//! [`PreparationHandle::event`] (the media path's `ReplaceMedia::event`
//! routes them here). There is no timer anywhere in the run: a busy Core
//! waits for `CoreAvailable`, the duplex wait for `EndpointMedia`, and the
//! owner's `Deadline` ends every wait.
// Wired when the replace media path is assembled (RvoipReplaceMedia).
#![cfg_attr(not(test), allow(dead_code))]
use connect_media::replace::preparation::{Action, Capture, Phase, Preparation, Report};
use connect_media::replace::{
    Lease, LiveRefusal, MediaEffect, OwnerEvent, ParticipantControl, Plan, ReplaceLive,
};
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

enum Input {
    Report(Report),
    Event(OwnerEvent),
}

/// Feeds a running preparation. Never blocks.
#[derive(Clone)]
pub(crate) struct PreparationHandle {
    tx: tokio::sync::mpsc::UnboundedSender<Input>,
}

impl PreparationHandle {
    pub(crate) fn event(&self, event: OwnerEvent) {
        let _ = self.tx.send(Input::Event(event));
    }
}

/// Starts the preparation of `original` on `connection`.
pub(crate) fn spawn<M: PreparationMedia, O: PreparationOwner>(
    original: &str,
    connection: &str,
    media: Arc<M>,
    owner: Arc<O>,
) -> (PreparationHandle, tokio::task::JoinHandle<Settled>) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let handle = PreparationHandle { tx: tx.clone() };
    let run = Run {
        original: original.to_owned(),
        connection: connection.to_owned(),
        media,
        owner,
        tx,
        plan: None,
    };
    (handle, tokio::spawn(run.run(rx)))
}

struct Run<M, O> {
    original: String,
    connection: String,
    media: Arc<M>,
    owner: Arc<O>,
    tx: tokio::sync::mpsc::UnboundedSender<Input>,
    /// The plan of the last `Planned`, for `CoreActivate`.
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
    async fn run(mut self, mut rx: tokio::sync::mpsc::UnboundedReceiver<Input>) -> Settled {
        let mut prep = Preparation::new(self.original.clone());
        let mut queue: VecDeque<Action> = prep.start().into();
        let settled = loop {
            if let Some(settled) = self.perform(&mut prep, &mut queue) {
                break settled;
            }
            match rx.recv().await {
                Some(Input::Report(report)) => {
                    if let Report::Planned(Ok(plan)) = &report {
                        self.plan = Some(*plan);
                    }
                    queue.extend(prep.on(report));
                }
                Some(Input::Event(event)) => {
                    if matches!(&event, OwnerEvent::Deadline { original } if *original == self.original)
                    {
                        self.media.interrupt(&self.original);
                    }
                    queue.extend(prep.event(&event));
                }
                None => break Settled::Failed(LiveRefusal::Missing("preparation input")),
            }
        };
        // Never leave the probe running past the preparation.
        self.media.probe(&self.original, &self.connection, false);
        settled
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
    fn media_call(&self, action: Action) {
        let (media, owner, tx) = (self.media.clone(), self.owner.clone(), self.tx.clone());
        let (o, c, plan) = (self.original.clone(), self.connection.clone(), self.plan);
        tokio::task::spawn_blocking(move || {
            let report = match action {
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
                _ => return,
            };
            let _ = tx.send(Input::Report(report));
        });
    }
}

#[cfg(test)]
#[path = "replace_preparation_tests.rs"]
mod tests;
