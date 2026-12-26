//! The generated v3 chart selects the command family and ordered effects.
//! The caller has already validated the admission and reserved its footprint.
//! Never dispatch a physical effect just because an admission was accepted.
use super::*;
use crate::transitions::private_execution::standing::Standing;
use connect_orchestration::typed::{
    connection_selection::{
        step, Event, GuardValues, SessionConsultation as Floor, SessionEngagement, State,
    },
    Step,
};

pub(in crate::transitions) fn select(
    floor: Floor,
    event: Event,
    guards: GuardValues,
    effects: &[&str],
) -> Result<Step> {
    select_with(floor, event, &guards, effects)
}
fn select_with(
    floor: Floor,
    event: Event,
    guards: &GuardValues,
    effects: &[&str],
) -> Result<Step> {
    let state = State {
        session_consultation: floor,
        session_engagement: SessionEngagement::Active,
        ..State::default()
    };
    let (_, chosen) = step(state, event, guards).map_err(|_| Error::forbidden())?;
    if !chosen
        .effects
        .iter()
        .map(|e| e.id())
        .eq(effects.iter().copied())
    {
        return Err(Error::storage());
    }
    Ok(chosen)
}

/// Evaluate both fresh admissions and authenticated recovery against the
/// exact recorded facts and admission clock. This does not grant new IO.
/// `standing` is where the journal says the named consultation stands, and
/// whether its private audio was heard. It is asked before an admission is
/// saved. Replay passes `None`: an entry that is already in the journal must
/// open again.
pub(crate) fn admission(
    r: &TransitionRequest,
    a: &native_control::Admission,
    issuer: &str,
    now: i64,
    standing: Option<Standing>,
) -> Result<()> {
    let Standing {
        floor: named,
        heard,
    } = standing.unwrap_or(Standing {
        floor: Floor::Private,
        heard: true,
    });
    let retained = a.connections.contains_key(r.intent.retained());
    let sources = r
        .connection_id
        .as_ref()
        .is_none_or(|id| a.connections.contains_key(id));
    let linked = r
        .payload_extensions
        .get("consultation_record_id")
        .and_then(|x| x.as_str())
        .is_some_and(|id| !id.is_empty());
    let mut g = GuardValues {
        fact_current_authority: a
            .members
            .values()
            .any(|(id, epoch)| id == issuer && *epoch > 0),
        event_revision: Some(r.expected_revision),
        // The authority planner has compared this exact effective revision
        // with the Session, including the two-step configured join.
        fact_revision: Some(r.expected_revision),
        event_now: Some(now.try_into().map_err(|_| Error::storage())?),
        fact_prepare_deadline: Some(r.expires_at.try_into().map_err(|_| Error::storage())?),
        fact_allowed_overlap: retained && sources,
        fact_reserved_capacity: !a.members.is_empty() && retained,
        ..GuardValues::default()
    };
    match &r.intent {
        TransitionIntent::Consult {
            private_participants,
            ..
        } => {
            g.fact_private_scope = sources
                && private_participants
                    .iter()
                    .all(|id| a.members.contains_key(id));
            // A new original has no record yet.
            select(
                Floor::Public,
                Event::SessionConsultDurable,
                g,
                &["journal.reserveConsultation"],
            )?;
        }
        TransitionIntent::ConsultReturn {
            consultation_record_id,
            ..
        } => {
            g.fact_private_scope = retained && sources && !consultation_record_id.is_empty();
            select(
                named,
                Event::SessionConsultReturn,
                g,
                &["core.restoreExactGraph"],
            )?;
        }
        TransitionIntent::Handoff {
            source_participant,
            target_participant,
            ..
        } => {
            g.fact_transfer_scope = source_participant != target_participant
                && a.members.contains_key(source_participant)
                && a.members.contains_key(target_participant);
            g.fact_private_scope = linked && g.fact_transfer_scope;
            g.fact_private_audio_heard = linked && heard;
            let (floor, event) = if linked {
                (named, Event::SessionHandoffLinkedHeard)
            } else {
                (Floor::Public, Event::SessionHandoff)
            };
            let effects = ["journal.reserveMoveAndOutbox"];
            if let Err(refused) = select_with(floor, event, &g, &effects) {
                // The chart decides. This only names its reason: the same
                // request passes once the consultant has been heard.
                let waits_for_sound = linked && !heard && {
                    g.fact_private_audio_heard = true;
                    select_with(floor, event, &g, &effects).is_ok()
                };
                return Err(if waits_for_sound {
                    Error::new("not-ready", "The consulted person has not been heard yet")
                } else {
                    refused
                });
            }
        }
        TransitionIntent::Replace { .. } => return Err(Error::forbidden()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_dispatch_requires_its_exact_scope_and_ordered_effects() {
        for (event, linked, durable) in [
            (Event::SessionHandoff, false, true),
            (Event::SessionHandoffEphemeral, false, false),
            (Event::SessionHandoffLinkedHeard, true, true),
            (Event::SessionHandoffLinkedEphemeralHeard, true, false),
        ] {
            let floor = if linked {
                Floor::Private
            } else {
                Floor::Public
            };
            let g = || GuardValues {
                fact_current_authority: true,
                event_revision: Some(2),
                fact_revision: Some(2),
                event_now: Some(1),
                fact_prepare_deadline: Some(2),
                fact_allowed_overlap: true,
                fact_reserved_capacity: true,
                fact_transfer_scope: true,
                fact_private_scope: linked,
                fact_private_audio_heard: linked,
                ..GuardValues::default()
            };
            let effect = if durable {
                "journal.reserveMoveAndOutbox"
            } else {
                "adapter.preparePrivateCandidate"
            };
            assert!(select(floor, event, g(), &[effect]).is_ok());
            assert!(select(
                floor,
                event,
                GuardValues {
                    fact_allowed_overlap: false,
                    ..g()
                },
                &[effect]
            )
            .is_err());
            assert!(select(floor, event, g(), &["core.replaceWholeProgram"]).is_err());
            if linked {
                assert!(select(Floor::Public, event, g(), &[effect]).is_err());
                let silent = GuardValues {
                    fact_private_audio_heard: false,
                    ..g()
                };
                assert!(select(floor, event, silent, &[effect]).is_err());
            }
        }
    }
    #[test]
    fn late_reservation_cannot_restart_an_abandoned_candidate() {
        let proof = || GuardValues {
            event_custody_matches_fact_custody: true,
            event_applied_witness: true,
            fact_parties_present: true,
            fact_consultant_present: true,
            fact_not_remote_alone: true,
            ..GuardValues::default()
        };
        assert!(select(
            Floor::Abandoned,
            Event::ConsultReserved,
            proof(),
            &["executor.releaseOriginalReservation"]
        )
        .is_ok());
        assert!(select(
            Floor::Abandoned,
            Event::ConsultReserved,
            proof(),
            &["adapter.preparePrivateLeg"]
        )
        .is_err());
        assert!(select(
            Floor::Uncertain,
            Event::ConsultAppliedPartiesPresent,
            proof(),
            &["journal.recordConsult"]
        )
        .is_ok());
        assert!(select(
            Floor::Restoring,
            Event::ReturnAppliedWithAgent,
            proof(),
            &["adapter.joinPrivateCandidate", "journal.recordReturn"]
        )
        .is_ok());
        assert!(select(
            Floor::Restoring,
            Event::ReturnAppliedWithAgent,
            proof(),
            &["journal.recordReturn"]
        )
        .is_err());
        // Nobody may have left before either audience is recorded.
        for (floor, event, effects, missing) in [
            (
                Floor::Uncertain,
                Event::ConsultAppliedPartiesPresent,
                &["journal.recordConsult"][..],
                GuardValues {
                    fact_parties_present: false,
                    ..proof()
                },
            ),
            (
                Floor::Restoring,
                Event::ReturnAppliedWithAgent,
                &["adapter.joinPrivateCandidate", "journal.recordReturn"],
                GuardValues {
                    fact_consultant_present: false,
                    ..proof()
                },
            ),
            (
                Floor::Restoring,
                Event::ReturnAppliedWithAgent,
                &["adapter.joinPrivateCandidate", "journal.recordReturn"],
                GuardValues {
                    fact_not_remote_alone: false,
                    ..proof()
                },
            ),
        ] {
            assert!(select(floor, event, missing, effects).is_err());
        }
    }
}
