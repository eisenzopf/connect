//! Session-owned footprint of a single move. The generated table owns
//! dispatch, source states, guard order, assignments and effect selection.
//! MovePhase is a borrowed public view with the generation and deadline data
//! the chart deliberately leaves with its host.
use super::{MovePhase, RetireReason};
use crate::RuntimeModel;
use connect_orchestration::typed::{
    connection_selection::{
        self as chart, ConnectionSelection as Selection, Event, GuardValues, State,
    },
    Refusal, Step,
};

#[derive(Clone, Debug)]
pub(crate) struct Flow {
    state: State,
    phase: MovePhase,
    transition: &'static str,
}

/// Values supplied by the physical adapter or by a scheduler turn.
#[derive(Default)]
pub(crate) struct Witness {
    pub route_generation: u64,
    pub drain_until: Option<u64>,
    pub retired: Option<RetireReason>,
}

impl RuntimeModel {
    /// The constructor has already checked the active release. Never dispatch
    /// through the legacy interpreter, which can see retired V2 rules.
    pub(crate) fn begin(
        self,
        state: State,
        event: Event,
        guards: &GuardValues,
    ) -> Result<(Flow, Step), Refusal> {
        let (state, step) = chart::step(state, event, guards)?;
        let phase = match state.connection_selection {
            Selection::Reserving => MovePhase::Reserving,
            Selection::Preparing => MovePhase::Preparing,
            _ => return Err(Refusal::OutOfState),
        };
        Ok((
            Flow {
                state,
                phase,
                transition: step.id,
            },
            step,
        ))
    }
}

impl Flow {
    pub(crate) fn phase(&self) -> &MovePhase {
        &self.phase
    }

    /// Every region that this move holds, for a row that spans more than one.
    pub(crate) fn state(&self) -> State {
        self.state
    }

    pub(crate) fn transition(&self) -> &'static str {
        self.transition
    }

    pub(crate) fn selection(&self) -> Selection {
        self.state.connection_selection
    }

    pub(crate) fn awaiting_reservation(&self) -> bool {
        matches!(
            self.selection(),
            Selection::Reserving | Selection::CancellingReservation
        )
    }

    /// Commit an accepted step atomically. Failed guards leave the previous
    /// projection and deciding row untouched.
    pub(crate) fn advance(
        &mut self,
        event: Event,
        guards: GuardValues,
        data: Witness,
    ) -> Result<Step, Refusal> {
        let mut source = self.state;
        if event == Event::MovePublishRequest {
            // Connection transport is an observation of the bound candidate,
            // never a default assumption about a newly attached device.
            source.connection_transport = if guards.fact_required_tracks_matches_event_ready_tracks
            {
                chart::ConnectionTransport::Usable
            } else {
                chart::ConnectionTransport::Preparing
            };
        }
        let (next, step) = chart::step(source, event, &guards)?;
        let route_generation = data.route_generation;
        self.phase = match next.connection_selection {
            Selection::Reserving => MovePhase::Reserving,
            Selection::Preparing => MovePhase::Preparing,
            Selection::PublishPending => MovePhase::CutInFlight { route_generation },
            Selection::Uncertain => MovePhase::Uncertain { route_generation },
            Selection::Draining => MovePhase::Draining {
                route_generation,
                until: data.drain_until.ok_or(Refusal::OutOfState)?,
            },
            Selection::Successor => MovePhase::Alone {
                route_generation,
                retired: data.retired.ok_or(Refusal::OutOfState)?,
            },
            Selection::Incumbent | Selection::CancellingReservation => match event {
                // A late reservation answer can't change a terminal receipt.
                Event::MoveReserved | Event::MoveReserveRefused if self.phase.is_terminal() => {
                    self.phase.clone()
                }
                Event::MoveReserveRefused | Event::MovePreparationRefused => MovePhase::Refused,
                Event::MoveCancel | Event::MoveSessionEnded => MovePhase::Cancelled,
                Event::MoveReservationExpired | Event::MovePreparationExpired => MovePhase::Expired,
                Event::MoveTargetWithdrawn
                | Event::MoveReservationWithdrawn
                | Event::MovePreparationWithdrawn
                | Event::MoveCutUnpublishedWithdrawn => MovePhase::Revoked,
                _ => return Err(Refusal::OutOfState),
            },
        };
        self.state = next;
        self.transition = step.id;
        Ok(step)
    }
}
