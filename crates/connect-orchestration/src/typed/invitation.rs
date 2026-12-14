//! Decode only the proposed invitation journal effects. The participant
//! stays invited until the original writer has an applied witness.
use super::{
    participant_appearance::{step, Event, GuardValues, ParticipantAppearance, State},
    Refusal,
};
use crate::Effect;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
    Accept,
    Reject,
    Cancel,
}

pub fn propose(
    appearance: ParticipantAppearance,
    event: Event,
    inputs: &GuardValues,
) -> Result<Decision, Refusal> {
    let state = State {
        participant_appearance: appearance,
    };
    let (next, row) = step(state, event, inputs)?;
    if next != state {
        return Err(Refusal::OutOfState);
    }
    match (event, row.effects) {
        (Event::SessionAccept, [Effect::JournalAcceptInvitation]) => Ok(Decision::Accept),
        (Event::SessionReject, [Effect::JournalRejectInvitation]) => Ok(Decision::Reject),
        (Event::SessionCancel, [Effect::JournalCancelInvitation]) => Ok(Decision::Cancel),
        _ => Err(Refusal::OutOfState),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_an_authorized_original_proposes_a_single_journal_effect() {
        for (event, decision) in [
            (Event::SessionAccept, Decision::Accept),
            (Event::SessionReject, Decision::Reject),
            (Event::SessionCancel, Decision::Cancel),
        ] {
            for owner in [false, true] {
                for original in [false, true] {
                    let inputs = GuardValues {
                        fact_current_authority: owner,
                        event_invite_matches_fact_invite: original,
                        ..Default::default()
                    };
                    for appearance in ParticipantAppearance::ALL.iter().copied() {
                        let result = propose(appearance, event, &inputs);
                        if owner && original && appearance == ParticipantAppearance::Invited {
                            assert_eq!(result, Ok(decision));
                        } else {
                            assert!(result.is_err(), "{appearance:?} {event:?}");
                        }
                    }
                }
            }
        }
    }
}
