//! Decode the ordered invitation effects of the generated v3 chart.
//! Reserving a journal entry does not authorize its delivery.
use super::{
    connection_selection as engagement,
    participant_appearance::{step, Event, GuardValues, ParticipantAppearance, State},
    Refusal,
};
use crate::Effect;

/// Decide a first or additional issue. The owner applies the returned
/// engagement only in the staged roster until the reservation is committed.
pub fn reserve(
    current: engagement::SessionEngagement,
    inputs: &engagement::GuardValues,
) -> Result<engagement::SessionEngagement, Refusal> {
    let (next, row) = engagement::step(
        engagement::State {
            session_engagement: current,
            ..Default::default()
        },
        engagement::Event::SessionInvite,
        inputs,
    )?;
    match row.effects {
        [Effect::JournalReserveInvitation] => Ok(next.session_engagement),
        _ => Err(Refusal::OutOfState),
    }
}

/// The original writer must have applied this exact issue. Check the
/// target's appearance from before the reservation, never its staged value.
pub fn deliver(previous: ParticipantAppearance, inputs: &GuardValues) -> Result<(), Refusal> {
    let (next, row) = step(
        State {
            participant_appearance: previous,
        },
        Event::InvitationReserved,
        inputs,
    )?;
    match (next.participant_appearance, row.effects) {
        (ParticipantAppearance::Invited, [Effect::AdapterDeliverInvitation]) => Ok(()),
        _ => Err(Refusal::OutOfState),
    }
}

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
    fn only_current_bounded_issues_reserve_from_the_declared_engagements() {
        use engagement::SessionEngagement as Engagement;
        for current in Engagement::ALL.iter().copied() {
            for authority in [false, true] {
                for revision in [None, Some(4), Some(5)] {
                    for capacity in [false, true] {
                        let inputs = engagement::GuardValues {
                            fact_current_authority: authority,
                            event_revision: revision,
                            fact_revision: Some(4),
                            fact_reserved_capacity: capacity,
                            ..Default::default()
                        };
                        let result = reserve(current, &inputs);
                        let next = match current {
                            Engagement::Absent => Some(Engagement::Inviting),
                            Engagement::Active => Some(Engagement::Active),
                            _ => None,
                        };
                        if authority && revision == Some(4) && capacity {
                            assert_eq!(result.ok(), next, "{current:?}");
                        } else {
                            assert!(result.is_err(), "{current:?} {revision:?}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn delivery_requires_a_matching_applied_issue_and_an_available_target() {
        use ParticipantAppearance::*;
        for current in ParticipantAppearance::ALL.iter().copied() {
            for correlated in [false, true] {
                for applied in [false, true] {
                    let inputs = GuardValues {
                        event_custody_matches_fact_custody: correlated,
                        event_applied_witness: applied,
                        ..Default::default()
                    };
                    assert_eq!(
                        deliver(current, &inputs).is_ok(),
                        correlated
                            && applied
                            && matches!(current, Absent | Left | Rejected | Cancelled),
                        "{current:?} {correlated} {applied}"
                    );
                }
            }
        }
    }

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
