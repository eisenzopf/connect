//! The two v3 presence regions are shared by the live owner and durable
//! recovery. Decode only effects supported by their respective adapters.
use super::{connection_selection as engagement, participant_appearance as appearance, Refusal};
use crate::Effect;
pub use appearance::ParticipantAppearance as Appearance;
pub use engagement::SessionEngagement as Engagement;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AppearanceChange {
    Joined,
    Left,
}

/// The physical owner binds the event to the incumbent attachment, its
/// generation and its current membership epoch before admitting a join.
pub fn appearance(
    state: Appearance,
    event: appearance::Event,
    inputs: &appearance::GuardValues,
) -> Result<AppearanceChange, Refusal> {
    let (next, step) = appearance::step(
        appearance::State {
            participant_appearance: state,
        },
        event,
        inputs,
    )?;
    match (next.participant_appearance, step.effects) {
        (Appearance::Connected, [Effect::JournalRecordJoined]) => Ok(AppearanceChange::Joined),
        (Appearance::Left, [Effect::JournalRecordLeft]) => Ok(AppearanceChange::Left),
        _ => Err(Refusal::OutOfState),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GraceChange {
    Arm,
    Resume,
    FenceAndJoin,
    RecordEnd,
}

/// An expiry fences and joins before its positive witness may record an end.
pub fn grace(
    state: Engagement,
    event: engagement::Event,
    inputs: &engagement::GuardValues,
) -> Result<GraceChange, Refusal> {
    grace_with_row(state, event, inputs).map(|(change, _)| change)
}

/// Return the same decision with the exact selected v3 transition identifier.
pub fn grace_with_row(
    state: Engagement,
    event: engagement::Event,
    inputs: &engagement::GuardValues,
) -> Result<(GraceChange, &'static str), Refusal> {
    let (next, step) = engagement::step(
        engagement::State {
            session_engagement: state,
            ..Default::default()
        },
        event,
        inputs,
    )?;
    match (next.session_engagement, step.effects) {
        (Engagement::Grace, [Effect::ExecutorArmGraceTimer]) => Ok(GraceChange::Arm),
        (Engagement::Active | Engagement::Negotiating, []) => Ok(GraceChange::Resume),
        (Engagement::Ending, [Effect::AuthorityFenceSession, Effect::ExecutorJoinSession]) => {
            Ok(GraceChange::FenceAndJoin)
        }
        (Engagement::Ended, [Effect::JournalRecordEndAndScheduleRecord]) => {
            Ok(GraceChange::RecordEnd)
        }
        _ => Err(Refusal::OutOfState),
    }
    .map(|change| (change, step.id))
}
