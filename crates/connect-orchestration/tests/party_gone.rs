#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! Rules for a person who is gone from a private consultation. The search runs
//! the generated step, as a server must, over every order of losses, device
//! moves and answers.
use std::collections::{HashSet, VecDeque};

use connect_orchestration::{
    typed::{
        connection_selection::{
            step, Event, GuardValues, SessionConsultation as Talk, SessionEngagement as Call, State,
        },
        Refusal,
    },
    Effect,
};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum Move {
    None,
    Running,
    Unknown,
}
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct Person {
    up: bool,
    device_move: Move,
    revoked: bool,
}
impl Person {
    fn gone(self) -> bool {
        self.revoked || (!self.up && self.device_move != Move::Running)
    }
    fn there(self) -> bool {
        !self.revoked && (self.up || self.device_move != Move::None)
    }
}
/// The agent, the consultant and the caller.
type People = [Person; 3];
const AGENT: usize = 0;
const CONSULTANT: usize = 1;
const CALLER: usize = 2;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct Scene {
    talk: Talk,
    ended: bool,
    people: People,
    /// Losses that are confirmed but not yet handled.
    reports: [bool; 3],
    held: bool,
    told: bool,
}

fn facts(scene: &Scene) -> GuardValues {
    let [agent, consultant, caller] = scene.people;
    let party = agent.gone() || consultant.gone();
    let alone = agent.gone() && caller.there();
    GuardValues {
        event_custody_matches_fact_custody: true,
        event_applied_witness: true,
        event_definitely_not_applied: true,
        fact_party_gone: party,
        fact_parties_present: !party,
        fact_anyone_gone: party || caller.gone(),
        fact_consultant_gone: consultant.gone(),
        fact_consultant_present: !consultant.gone(),
        fact_remote_alone: alone,
        fact_not_remote_alone: !alone,
        fact_hold_ended_here: scene.held && !scene.told,
        ..GuardValues::default()
    }
}

/// Run one input. Every row it reaches is checked for what it does.
fn run(scene: &Scene, event: Event) -> Option<Scene> {
    let from = State {
        session_consultation: scene.talk,
        session_engagement: Call::Active,
        ..State::default()
    };
    let (next, row) = match step(from, event, &facts(scene)) {
        Ok(done) => done,
        Err(Refusal::OutOfState | Refusal::GuardRejected(_)) => return None,
    };
    let to = next.session_consultation;
    let does = |effect: Effect| row.effects.contains(&effect);
    let now = facts(scene);
    let mut after = *scene;
    after.talk = to;
    after.ended = next.session_engagement == Call::Ending;
    after.held |= matches!(to, Talk::Private | Talk::Closing | Talk::Lifting);
    if does(Effect::NotifyRemoteAlone) {
        assert!(now.fact_remote_alone, "{}: {scene:?}", row.id);
        after.told = true;
    }
    if does(Effect::AdapterJoinPrivateCandidate) {
        assert!(now.fact_consultant_present, "{}: {scene:?}", row.id);
    }
    if to == Talk::Closing && scene.talk != Talk::Closing {
        assert!(now.fact_party_gone, "{}: {scene:?}", row.id);
        assert!(does(Effect::AuthorityFenceCandidate) && does(Effect::AdapterDiscardCandidate));
    }
    if does(Effect::CoreRestoreExactGraph) {
        assert_eq!(
            event,
            Event::ConsultCandidateIsolated,
            "{}: off hold too early",
            row.id
        );
        assert_eq!(to, Talk::Lifting, "{}: Core has not answered yet", row.id);
    }
    if scene.talk == Talk::Closing {
        assert_ne!(to, Talk::Public, "{}: off hold too early", row.id);
    }
    Some(after)
}

/// The one row that answers. Two answers, or none, are a fault.
fn answer(scene: &Scene, events: &[Event]) -> Scene {
    let found: Vec<_> = events.iter().filter_map(|e| run(scene, *e)).collect();
    assert_eq!(found.len(), 1, "{events:?} at {scene:?}");
    found[0]
}

fn world(scene: &Scene) -> Vec<(Scene, bool)> {
    let over = scene.talk == Talk::Public;
    let mut out = Vec::new();
    for who in [AGENT, CONSULTANT, CALLER] {
        let person = scene.people[who];
        let mut change = |next: Person, settled: bool| {
            let mut after = *scene;
            after.people[who] = next;
            after.reports[who] |= !over && next.gone();
            out.push((after, settled));
        };
        if !over && !person.revoked {
            change(
                Person {
                    revoked: true,
                    ..person
                },
                false,
            );
            if person.up {
                change(
                    Person {
                        up: false,
                        ..person
                    },
                    false,
                );
                if person.device_move == Move::None
                    && !matches!(scene.talk, Talk::Closing | Talk::Lifting)
                {
                    change(
                        Person {
                            device_move: Move::Running,
                            ..person
                        },
                        false,
                    );
                }
            }
        }
        if person.device_move != Move::None {
            if !person.revoked {
                change(
                    Person {
                        up: true,
                        device_move: Move::None,
                        ..person
                    },
                    true,
                );
            }
            change(
                Person {
                    device_move: Move::None,
                    ..person
                },
                true,
            );
        }
        if person.device_move == Move::Running {
            change(
                Person {
                    device_move: Move::Unknown,
                    ..person
                },
                true,
            );
        }
    }
    out
}

#[test]
fn nobody_stays_on_hold_or_is_left_alone_without_notice() {
    const APPLIED: &[Event] = &[
        Event::ConsultAppliedPartiesPresent,
        Event::ConsultAppliedPartyGone,
    ];
    const UNPUBLISHED: &[Event] = &[
        Event::ConsultHandoffUnpublishedPartiesPresent,
        Event::ConsultHandoffUnpublishedPartyGone,
    ];
    const REFUSED: &[Event] = &[
        Event::ReturnRefusedPartiesPresent,
        Event::ReturnRefusedPartyGone,
    ];
    const RETURNED: &[Event] = &[
        Event::ReturnAppliedWithAgent,
        Event::ReturnAppliedWithAgentConsultantGone,
        Event::ReturnAppliedRemoteAlone,
        Event::ReturnAppliedRemoteAloneConsultantGone,
    ];
    const HOLD_ENDED: &[Event] = &[Event::ConsultHoldEnded, Event::ConsultHoldEndedRemoteAlone];
    let here = Person {
        up: true,
        device_move: Move::None,
        revoked: false,
    };
    let start = Scene {
        talk: Talk::Publishing,
        ended: false,
        people: [here; 3],
        reports: [false; 3],
        held: false,
        told: false,
    };
    let mut seen = HashSet::from([start]);
    let mut queue = VecDeque::from([start]);
    while let Some(scene) = queue.pop_front() {
        let mut next = Vec::new();
        for (mut after, settled) in world(&scene) {
            if settled && scene.talk == Talk::Public {
                after = run(&after, Event::ConsultMoveSettledRemoteAlone).unwrap_or(after);
            }
            next.push(after);
        }
        for who in [AGENT, CONSULTANT, CALLER] {
            if scene.reports[who] {
                let mut heard = scene;
                heard.reports[who] = false;
                next.push(run(&heard, Event::ConsultPartyGone).unwrap_or(heard));
            }
        }
        match scene.talk {
            Talk::Publishing => next.push(answer(&scene, APPLIED)),
            Talk::Private => {
                // The commands themselves need authority. Only their states matter here.
                for talk in [Talk::Committing, Talk::Restoring] {
                    next.push(Scene { talk, ..scene });
                }
            }
            Talk::Committing => next.push(answer(&scene, UNPUBLISHED)),
            Talk::Restoring => {
                next.push(answer(&scene, REFUSED));
                next.push(answer(&scene, RETURNED));
            }
            Talk::Closing => {
                next.push(answer(&scene, &[Event::ConsultCandidateIsolated]));
                let failed = answer(&scene, &[Event::ConsultCandidateIsolationFailed]);
                assert!(failed.ended, "a failed shut-off must end the Session");
            }
            Talk::Lifting => {
                next.push(answer(&scene, HOLD_ENDED));
                let failed = answer(&scene, &[Event::ConsultHoldEndFailed]);
                assert!(failed.ended, "a failed restore must end the Session");
            }
            Talk::Public => {}
            other => panic!("unexpected {other:?}"),
        }
        let quiet = scene.reports == [false; 3]
            && scene.people.iter().all(|p| p.device_move != Move::Running);
        if quiet {
            let now = facts(&scene);
            assert!(
                !(scene.talk == Talk::Private && now.fact_party_gone),
                "on hold for ever: {scene:?}"
            );
            assert!(
                !(scene.talk == Talk::Public && now.fact_hold_ended_here && now.fact_remote_alone),
                "alone, not told: {scene:?}"
            );
        }
        for scene in next {
            if seen.insert(scene) {
                queue.push_back(scene);
            }
        }
    }
    assert!(seen.iter().any(|s| s.talk == Talk::Public && s.told));
}

fn at(talk: Talk) -> State {
    State {
        session_consultation: talk,
        session_engagement: Call::Active,
        ..State::default()
    }
}

/// Unanswered questions refuse. A caller that fills in nothing gets no row.
#[test]
fn a_question_nobody_answered_decides_nothing() {
    let silent = GuardValues {
        event_custody_matches_fact_custody: true,
        event_applied_witness: true,
        event_definitely_not_applied: true,
        ..GuardValues::default()
    };
    for (talk, event) in [
        (Talk::Reserving, Event::ConsultPartyGoneBeforeSwitch),
        (Talk::Preparing, Event::ConsultPartyGoneBeforeSwitch),
        (Talk::Publishing, Event::ConsultAppliedPartiesPresent),
        (Talk::Publishing, Event::ConsultAppliedPartyGone),
        (Talk::Private, Event::ConsultPartyGone),
        (
            Talk::Committing,
            Event::ConsultHandoffUnpublishedPartiesPresent,
        ),
        (Talk::Restoring, Event::ReturnRefusedPartiesPresent),
        (Talk::Restoring, Event::ReturnAppliedWithAgent),
        (Talk::Lifting, Event::ConsultHoldEnded),
        (Talk::Public, Event::ConsultMoveSettledRemoteAlone),
    ] {
        let refused = step(at(talk), event, &silent).unwrap_err();
        assert!(matches!(refused, Refusal::GuardRejected(_)), "{event:?}");
    }
}

/// No command starts anything beside a device that is still being shut off.
#[test]
fn closing_and_lifting_accept_no_command() {
    let everything = GuardValues {
        fact_current_authority: true,
        event_revision: Some(1),
        fact_revision: Some(1),
        fact_private_scope: true,
        fact_private_audio_heard: true,
        fact_reserved_capacity: true,
        fact_allowed_overlap: true,
        fact_transfer_scope: true,
        event_now: Some(0),
        fact_prepare_deadline: Some(1),
        ..GuardValues::default()
    };
    for event in [
        Event::SessionConsult,
        Event::SessionConsultDurable,
        Event::SessionConsultReturn,
        Event::SessionHandoffLinkedHeard,
        Event::SessionHandoffLinkedEphemeralHeard,
    ] {
        for talk in [Talk::Closing, Talk::Lifting] {
            let refused = step(at(talk), event, &everything).unwrap_err();
            assert_eq!(refused, Refusal::OutOfState, "{event:?} in {talk:?}");
        }
    }
}

#[test]
fn a_consultation_ends_before_its_switch_when_anyone_is_gone_or_the_store_refuses() {
    let gone = GuardValues {
        event_custody_matches_fact_custody: true,
        event_definitely_not_applied: true,
        fact_anyone_gone: true,
        ..GuardValues::default()
    };
    for (from, event, to) in [
        (
            Talk::Reserving,
            Event::ConsultPartyGoneBeforeSwitch,
            Talk::Abandoned,
        ),
        (
            Talk::Preparing,
            Event::ConsultPartyGoneBeforeSwitch,
            Talk::Public,
        ),
        (Talk::Reserving, Event::ConsultReserveRefused, Talk::Public),
    ] {
        let (next, _) = step(at(from), event, &gone).unwrap();
        assert_eq!(next.session_consultation, to);
    }
}

/// Public opens the Session for the next command, so Core must have nothing
/// left to do. A published handoff is the exception: its switch is already
/// applied, and its effect records that and is no second switch.
#[test]
fn no_row_says_public_while_core_still_has_work() {
    let list: serde_json::Value = serde_json::from_slice(include_bytes!(
        "../../../orchestration/superseded-v2-rows.json"
    ))
    .unwrap();
    let chart: serde_json::Value =
        serde_json::from_slice(include_bytes!("../../../orchestration/connect.yaml")).unwrap();
    let retired: HashSet<&str> = list["history_only"]
        .as_array()
        .unwrap()
        .iter()
        .chain(
            list["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| &row["id"]),
        )
        .map(|id| id.as_str().unwrap())
        .collect();
    let early: Vec<&str> = chart["transitions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["assign"]["Session.consultation"] == "public")
        .filter(|row| {
            let effects = row["emit"].as_array().unwrap();
            effects
                .iter()
                .any(|e| e.as_str().unwrap().starts_with("core."))
        })
        .map(|row| row["id"].as_str().unwrap())
        .filter(|id| !retired.contains(id))
        .collect();
    assert_eq!(early, ["ORCH-CONSULT/handoff-published"]);
}

/// Each answer has one place. A restore reported early can't end the hold, and
/// a second shut-off answer can't ask for a second restore. A revoked remote is
/// fenced in both states.
#[test]
fn the_shut_off_and_the_restore_keep_their_order() {
    let yes = GuardValues {
        event_custody_matches_fact_custody: true,
        event_applied_witness: true,
        fact_not_remote_alone: true,
        fact_remote_alone: true,
        ..GuardValues::default()
    };
    for (talk, event) in [
        (Talk::Closing, Event::ConsultHoldEnded),
        (Talk::Closing, Event::ConsultHoldEndedRemoteAlone),
        (Talk::Closing, Event::ConsultHoldEndFailed),
        (Talk::Lifting, Event::ConsultCandidateIsolated),
        (Talk::Lifting, Event::ConsultCandidateIsolationFailed),
    ] {
        let refused = step(at(talk), event, &yes).unwrap_err();
        assert_eq!(refused, Refusal::OutOfState, "{event:?} in {talk:?}");
    }
    for talk in [Talk::Closing, Talk::Lifting] {
        let (next, row) = step(at(talk), Event::ConsultRemoteFenced, &yes).unwrap();
        assert_eq!(next, at(talk));
        assert_eq!(row.effects, [Effect::AuthorityFenceConnection]);
    }
}

/// A colleague whom nobody has heard gets no call, but the customer can always
/// come back to the agent.
#[test]
fn a_silent_consultation_can_return_and_can_not_be_handed_off() {
    let silent = GuardValues {
        fact_current_authority: true,
        event_revision: Some(1),
        fact_revision: Some(1),
        fact_private_scope: true,
        fact_reserved_capacity: true,
        fact_allowed_overlap: true,
        fact_transfer_scope: true,
        event_now: Some(0),
        fact_prepare_deadline: Some(1),
        ..GuardValues::default()
    };
    let private = State {
        session_consultation: Talk::Private,
        session_engagement: Call::Active,
        ..State::default()
    };
    for event in [
        Event::SessionHandoffLinkedHeard,
        Event::SessionHandoffLinkedEphemeralHeard,
    ] {
        let refused = step(private, event, &silent).unwrap_err();
        assert_eq!(refused, Refusal::GuardRejected("privateAudioHeard"));
        let heard = GuardValues {
            fact_private_audio_heard: true,
            ..silent
        };
        let (next, _) = step(private, event, &heard).unwrap();
        assert_eq!(next.session_consultation, Talk::Committing);
    }
    let (next, _) = step(private, Event::SessionConsultReturn, &silent).unwrap();
    assert_eq!(next.session_consultation, Talk::Restoring);
}

/// Nobody can say who is connected after a switch that crashed half way.
#[test]
fn a_handoff_whose_switch_is_lost_ends_the_session_once() {
    let ours = GuardValues {
        event_custody_matches_fact_custody: true,
        ..GuardValues::default()
    };
    let event = Event::HandoffSwitchLost;
    for engagement in [Call::Inviting, Call::Negotiating, Call::Active, Call::Grace] {
        for talk in [Talk::Public, Talk::Committing] {
            let from = State {
                session_consultation: talk,
                session_engagement: engagement,
                ..State::default()
            };
            assert!(step(from, event, &GuardValues::default()).is_err());
            let (next, row) = step(from, event, &ours).unwrap();
            assert_eq!(next.session_engagement, Call::Ending);
            assert_eq!(next.session_consultation, talk);
            assert_eq!(
                row.effects,
                [Effect::AuthorityFenceSession, Effect::ExecutorJoinSession]
            );
            let again = step(next, event, &ours).unwrap_err();
            assert_eq!(again, Refusal::OutOfState);
        }
    }
}
