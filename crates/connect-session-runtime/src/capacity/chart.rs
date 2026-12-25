//! The hold region belongs to the generated Session chart. Kind carries
//! its projection together with the quantity, stream stage and cancel bit
//! needed to price that hold. Recovery supplies its own already-decided Kind.
use super::{CapacityError, Kind, Phase, Refused, StreamStage};
use connect_orchestration::typed::{
    connection_selection::{step, CapacityHold as Hold, Event, GuardValues, State},
    Refusal,
};

fn hold(kind: Kind) -> Hold {
    match kind {
        Kind::Native { phase, .. } => match phase {
            Phase::InFlight { unknown: false, .. } => Hold::InFlight,
            Phase::InFlight { unknown: true, .. } => Hold::Unknown,
            Phase::Live => Hold::Live,
        },
        _ => Hold::Held,
    }
}

/// Only a fresh kind may claim a new reservation. A caller cannot present
/// a later phase or a spent cancel bit to bypass the admission budget.
pub(super) fn admit(kind: Kind, room: Result<(), Refused>) -> Result<(), Refused> {
    let invalid = Refused::Invalid(CapacityError::WrongPhase);
    let event = match kind {
        Kind::Native { reserve, .. } if kind == Kind::native(reserve) => Event::CapacityAdmitNative,
        Kind::Native { .. } => return Err(invalid),
        Kind::Stream { .. } if kind != Kind::stream() => return Err(invalid),
        _ => Event::CapacityAdmit,
    };
    let guards = GuardValues {
        fact_reserved_capacity: room.is_ok(),
        ..GuardValues::default()
    };
    match (step(State::default(), event, &guards), room) {
        (Ok((next, row)), Ok(())) if next.capacity_hold == hold(kind) && row.effects.is_empty() => {
            Ok(())
        }
        (Err(Refusal::GuardRejected("finiteCapacity")), Err(limit)) => Err(limit),
        _ => Err(invalid),
    }
}

fn advance(kind: Kind, event: Event, correlated: bool) -> Result<Hold, CapacityError> {
    let state = State {
        capacity_hold: hold(kind),
        ..State::default()
    };
    let guards = GuardValues {
        event_custody_matches_fact_custody: correlated,
        ..GuardValues::default()
    };
    match step(state, event, &guards) {
        Ok((next, row)) if row.effects.is_empty() => Ok(next.capacity_hold),
        _ => Err(CapacityError::WrongPhase),
    }
}

pub(super) fn release(kind: Kind, correlated: bool) -> bool {
    advance(kind, Event::CapacityReleaseKnown, correlated) == Ok(Hold::Absent)
}

#[derive(Clone, Copy)]
pub(super) enum Change {
    Uncertain,
    Live,
    CancelRequested,
    Advance(StreamStage),
}

impl Change {
    pub(super) fn apply(self, kind: Kind, correlated: bool) -> Result<Kind, CapacityError> {
        let event = match self {
            Self::Uncertain => Event::CapacityUncertain,
            Self::Live => Event::CapacityLiveStarted,
            Self::CancelRequested => Event::CapacityCancelRequested,
            Self::Advance(_) => Event::CapacityAdvance,
        };
        let next = advance(kind, event, correlated)?;
        let cancel = matches!(self, Self::CancelRequested);
        match (kind, next) {
            (Kind::Native { reserve, .. }, Hold::Live) => Ok(Kind::Native {
                reserve,
                phase: Phase::Live,
            }),
            (
                Kind::Native {
                    reserve,
                    phase:
                        Phase::InFlight {
                            cancel_requested, ..
                        },
                },
                Hold::InFlight | Hold::Unknown,
            ) => Ok(Kind::Native {
                reserve,
                phase: Phase::InFlight {
                    unknown: next == Hold::Unknown,
                    cancel_requested: cancel_requested || cancel,
                },
            }),
            (
                Kind::Stream {
                    stage,
                    cancel_requested,
                },
                Hold::Held,
            ) => Ok(Kind::Stream {
                stage: match self {
                    Self::Advance(to) if to >= stage => to,
                    Self::CancelRequested => stage,
                    _ => return Err(CapacityError::WrongPhase),
                },
                cancel_requested: cancel_requested || cancel,
            }),
            _ => Err(CapacityError::WrongPhase),
        }
    }
}
