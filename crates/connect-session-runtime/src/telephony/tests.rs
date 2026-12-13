use super::*;

fn call(id: &str) -> CallId {
    CallId::new(id).unwrap()
}

fn original(id: &str) -> OriginalId {
    OriginalId::new(id).unwrap()
}

fn outbound(name: &str, parent: LegParent) -> LegSpec {
    LegSpec {
        connection: ConnectionId::new(format!("conn-{name}")).unwrap(),
        runtime_connection: RuntimeConnectionId::new(format!("core-{name}")).unwrap(),
        endpoint: EndpointId::new("phone-endpoint").unwrap(),
        participant: ParticipantId::new("phone-participant").unwrap(),
        call_id: call(name),
        parent,
        direction: Direction::Outbound,
        from_uri: "sip:connect@example.test".into(),
        to_uri: "tel:+14155550123".into(),
        deadline: 100,
    }
}

fn invitation(name: &str) -> LegSpec {
    outbound(
        name,
        LegParent::Invitation {
            original: original("invite-op"),
        },
    )
}

fn inbound(name: &str) -> LegSpec {
    LegSpec {
        direction: Direction::Inbound,
        parent: LegParent::Inbound,
        ..invitation(name)
    }
}

fn applied(report: Report) -> Effects {
    match report {
        Report::Applied(effects) => effects,
        other => panic!("expected applied, got {other:?}"),
    }
}

fn records(effects: &[TelephonyEffect]) -> Vec<&Record> {
    effects
        .iter()
        .filter_map(|e| match e {
            TelephonyEffect::Durable(r) => Some(r),
            _ => None,
        })
        .collect()
}

fn ended(effects: &[TelephonyEffect]) -> Option<EndCause> {
    effects.iter().find_map(|e| match e {
        TelephonyEffect::Ended { cause, .. } => Some(*cause),
        _ => None,
    })
}

fn invites(effects: &[TelephonyEffect]) -> usize {
    effects
        .iter()
        .filter(|e| matches!(e, TelephonyEffect::Invite { .. }))
        .count()
}

/// Place a leg and commit its effect: the INVITE is out.
fn signalling(legs: &mut SipLegs, spec: LegSpec) -> CallId {
    let id = spec.call_id.clone();
    legs.place(spec, 0).unwrap();
    assert_eq!(
        invites(&applied(legs.begun(id.as_str(), Begin::Committed, 1))),
        1
    );
    id
}

#[test]
fn the_invite_waits_for_its_committed_effect_and_is_sent_once() {
    let mut legs = SipLegs::new(8);
    let placed = legs.place(invitation("a"), 0).unwrap();
    assert_eq!(invites(&placed), 0, "nothing leaves before the commit");
    assert!(matches!(
        records(&placed)[..],
        [Record::EffectBegun { effect, provider, idempotency_key, .. }]
            if effect.as_str() == "sip-invite:a" && *provider == SIP_INVITE_PROVIDER
                && idempotency_key.as_str() == "a"
    ));
    assert!(placed
        .iter()
        .any(|e| matches!(e, TelephonyEffect::Schedule { at: 100, .. })));
    assert_eq!(legs.get("a").unwrap().phase, LegPhase::Reserving);
    let sent = applied(legs.begun("a", Begin::Committed, 1));
    assert_eq!(invites(&sent), 1);
    assert!(sent.iter().all(|e| e.lane() == Lane::Media));
    assert_eq!(legs.begun("a", Begin::Committed, 1), Report::Duplicate);
}

#[test]
fn a_refused_effect_sends_nothing_and_records_nothing() {
    let mut legs = SipLegs::new(8);
    legs.place(invitation("a"), 0).unwrap();
    let out = applied(legs.begun("a", Begin::Refused, 1));
    assert!(records(&out).is_empty());
    assert_eq!(
        ended(&out),
        Some(EndCause::Refused),
        "the caller learns now"
    );
    let view = legs.get("a").unwrap();
    assert_eq!(view.phase, LegPhase::Ended(EndCause::Refused));
    assert!(!view.call_ended && view.answer.is_none());
}

#[test]
fn a_stop_before_the_commit_is_held_then_settles_without_sending() {
    let mut legs = SipLegs::new(8);
    legs.place(invitation("a"), 0).unwrap();
    assert!(legs.hang_up("a", EndCause::Local).unwrap().is_empty());
    let out = applied(legs.begun("a", Begin::Committed, 1));
    assert_eq!(invites(&out), 0, "a held stop never sends the INVITE");
    assert!(matches!(
        records(&out)[..],
        [Record::EffectSettled {
            settlement: Settlement::Failed,
            ..
        }]
    ));
    assert_eq!(
        legs.get("a").unwrap().phase,
        LegPhase::Ended(EndCause::Local)
    );
}

#[test]
fn an_answered_leg_records_answer_and_end_once_and_a_running_call_writes_nothing() {
    let mut legs = SipLegs::new(8);
    signalling(&mut legs, invitation("a"));
    let answered = applied(legs.answered("a", "pcmu", 10));
    assert!(matches!(
        records(&answered)[..],
        [
            Record::EffectSettled {
                settlement: Settlement::Confirmed,
                ..
            },
            Record::CallAnswered {
                parent_call: None,
                direction: Direction::Outbound,
                answered_at: 10,
                ..
            }
        ]
    ));
    assert_eq!(legs.answered("a", "pcmu", 11), Report::Duplicate);
    assert!(applied(legs.connected("a", 12)).is_empty());
    assert_eq!(legs.connected("a", 13), Report::Duplicate);
    let bye = legs.hang_up("a", EndCause::Local).unwrap();
    assert!(matches!(
        bye[..],
        [TelephonyEffect::Hangup { answered: true, .. }]
    ));
    assert!(legs.hang_up("a", EndCause::Local).unwrap().is_empty());
    let ended = applied(legs.released("a", true, 20));
    assert!(matches!(
        records(&ended)[..],
        [Record::CallEnded {
            ended_at: 20,
            reason: EndCause::Local,
            ..
        }]
    ));
    assert_eq!(legs.released("a", true, 21), Report::Duplicate);
    assert_eq!(legs.remote_ended("a", 22), Report::Duplicate);
}

#[test]
fn a_peer_bye_during_admission_is_a_confirmed_absence() {
    // The old path left this unconfirmed and failed the server's drain.
    let mut legs = SipLegs::new(8);
    signalling(&mut legs, invitation("a"));
    applied(legs.answered("a", "pcmu", 10));
    // Media not admitted yet: the peer hangs up.
    let ended = applied(legs.remote_ended("a", 11));
    assert!(matches!(
        records(&ended)[..],
        [Record::CallEnded {
            reason: EndCause::Remote,
            ..
        }]
    ));
    assert!(ended
        .iter()
        .all(|e| !matches!(e, TelephonyEffect::Hangup { .. })));
    let view = legs.get("a").unwrap();
    assert_eq!(view.phase, LegPhase::Ended(EndCause::Remote));
    assert!(view.effect_settled && view.call_ended);
    assert_eq!(legs.stats().live, 0);
    // Late reports change nothing.
    assert_eq!(legs.connected("a", 12), Report::Stale);
    assert_eq!(legs.remote_ended("a", 13), Report::Duplicate);
}

#[test]
fn a_rejected_invite_settles_failed_once_and_never_records_a_call() {
    let mut legs = SipLegs::new(8);
    signalling(&mut legs, invitation("a"));
    let out = applied(legs.rejected("a", 486, 5));
    assert!(matches!(
        records(&out)[..],
        [Record::EffectSettled {
            settlement: Settlement::Failed,
            ..
        }]
    ));
    assert_eq!(
        legs.get("a").unwrap().phase,
        LegPhase::Ended(EndCause::Rejected(486))
    );
    assert_eq!(legs.rejected("a", 486, 6), Report::Stale);
}

#[test]
fn no_answer_cancels_once_and_a_200_crossing_the_cancel_is_recorded_then_ended() {
    let mut legs = SipLegs::new(8);
    signalling(&mut legs, invitation("a"));
    assert!(legs.expire("a", 99).is_empty(), "early wake is stale");
    let cancel = legs.expire("a", 100);
    assert!(matches!(
        cancel[..],
        [TelephonyEffect::Hangup {
            answered: false,
            ..
        }]
    ));
    assert!(legs.expire("a", 101).is_empty());
    let crossed = applied(legs.answered("a", "pcmu", 101));
    assert!(matches!(
        records(&crossed)[..],
        [
            Record::EffectSettled {
                settlement: Settlement::Confirmed,
                ..
            },
            Record::CallAnswered { .. }
        ]
    ));
    assert!(crossed
        .iter()
        .any(|e| matches!(e, TelephonyEffect::Hangup { answered: true, .. })));
    let ended = applied(legs.released("a", true, 102));
    assert!(matches!(
        records(&ended)[..],
        [Record::CallEnded {
            reason: EndCause::NoAnswer,
            ..
        }]
    ));
}

#[test]
fn an_unconfirmed_cancel_leaves_the_effect_for_recovery() {
    let mut legs = SipLegs::new(8);
    signalling(&mut legs, invitation("a"));
    legs.hang_up("a", EndCause::Shutdown).unwrap();
    let out = applied(legs.released("a", false, 5));
    assert!(records(&out).is_empty(), "unknown is closed at restart");
    let view = legs.get("a").unwrap();
    assert_eq!(view.phase, LegPhase::Ended(EndCause::Unknown));
    assert!(!view.effect_settled);
}

#[test]
fn a_487_after_our_cancel_keeps_the_stopping_cause() {
    let mut legs = SipLegs::new(8);
    signalling(&mut legs, invitation("a"));
    legs.hang_up("a", EndCause::Revoked).unwrap();
    let out = applied(legs.rejected("a", 487, 5));
    assert_eq!(records(&out).len(), 1);
    assert_eq!(
        legs.get("a").unwrap().phase,
        LegPhase::Ended(EndCause::Revoked)
    );
}

#[test]
fn a_consult_candidate_is_a_sip_leg_linked_to_its_parent_call() {
    let mut legs = SipLegs::new(8);
    let root = signalling(&mut legs, invitation("root"));
    applied(legs.answered("root", "pcmu", 10));
    let consult = original("consult-op");
    let candidate = outbound(
        "private",
        LegParent::Consultation {
            original: consult.clone(),
            parent_call: root.clone(),
        },
    );
    let placed = legs.place(candidate.clone(), 0).unwrap();
    assert!(matches!(
        records(&placed)[..],
        [Record::EffectBegun { original, .. }] if *original == consult
    ));
    assert_eq!(legs.candidate(&consult), Some(&candidate.connection));
    // One SIP candidate per consultation.
    let second = outbound(
        "private-2",
        LegParent::Consultation {
            original: consult.clone(),
            parent_call: root.clone(),
        },
    );
    assert_eq!(legs.place(second, 0), Err(LegError::Exists));
    applied(legs.begun("private", Begin::Committed, 11));
    let answered = applied(legs.answered("private", "pcmu", 12));
    assert!(matches!(
        records(&answered)[..],
        [_, Record::CallAnswered { parent_call: Some(parent), original: Some(o), .. }]
            if *parent == root && *o == consult
    ));
}

#[test]
fn inbound_admission_is_memory_only_and_absorbs_retransmits() {
    let mut legs = SipLegs::new(8);
    assert_eq!(legs.admit(inbound("in")).unwrap(), InboundAdmit::Admitted);
    assert_eq!(
        legs.admit(inbound("in")).unwrap(),
        InboundAdmit::Retransmit(ConnectionId::new("conn-in").unwrap())
    );
    let accept = legs.accept("in").unwrap();
    assert!(matches!(accept[..], [TelephonyEffect::Accept { .. }]));
    let answered = applied(legs.answered("in", "pcmu", 3));
    assert!(
        matches!(
            records(&answered)[..],
            [Record::CallAnswered {
                direction: Direction::Inbound,
                original: None,
                ..
            }]
        ),
        "no effect row and no operation for inbound"
    );
    let ended = applied(legs.remote_ended("in", 9));
    assert!(matches!(
        records(&ended)[..],
        [Record::CallEnded {
            reason: EndCause::Remote,
            ..
        }]
    ));
}

#[test]
fn an_unanswered_inbound_cancel_records_nothing() {
    let mut legs = SipLegs::new(8);
    legs.admit(inbound("in")).unwrap();
    let out = applied(legs.remote_ended("in", 2));
    assert!(records(&out).is_empty());
    assert_eq!(ended(&out), Some(EndCause::Remote));
}

#[test]
fn invalid_requests_are_refused_before_any_state() {
    let mut legs = SipLegs::new(8);
    let mut wrong = inbound("x");
    wrong.parent = LegParent::Invitation {
        original: original("op"),
    };
    assert_eq!(legs.admit(wrong), Err(LegError::InvalidRequest));
    assert_eq!(legs.place(inbound("y"), 0), Err(LegError::InvalidRequest));
    let mut late = invitation("z");
    late.deadline = 5;
    assert_eq!(legs.place(late, 5), Err(LegError::Expired));
    legs.place(invitation("a"), 0).unwrap();
    let mut same_connection = invitation("b");
    same_connection.connection = ConnectionId::new("conn-a").unwrap();
    assert_eq!(legs.place(same_connection, 0), Err(LegError::Exists));
    assert_eq!(legs.stats().resident, 1);
    assert_eq!(legs.answered("unknown", "pcmu", 1), Report::Stale);
}

#[test]
fn ended_legs_are_retained_up_to_the_bound_then_evicted() {
    let mut legs = SipLegs::new(2);
    for name in ["a", "b", "c"] {
        signalling(&mut legs, invitation(name));
        applied(legs.rejected(name, 404, 1));
    }
    assert_eq!(legs.stats().retained_terminal, 2);
    assert!(legs.get("a").is_none());
    assert!(legs
        .call_of(&ConnectionId::new("conn-a").unwrap())
        .is_none());
    assert_eq!(legs.rejected("a", 404, 2), Report::Stale);
}

#[test]
fn every_step_returns_a_bounded_number_of_effects_whatever_is_resident() {
    let mut legs = SipLegs::new(4096);
    for n in 0..2000 {
        let spec = invitation(&format!("bulk-{n}"));
        assert!(legs.place(spec, 0).unwrap().len() <= 2);
    }
    let out = applied(legs.begun("bulk-1999", Begin::Committed, 1));
    assert_eq!(out.len(), 1);
    assert_eq!(legs.stats().live, 2000);
}

#[test]
fn the_call_index_routes_a_call_id_to_its_session_in_one_lookup() {
    let mut index: CallIndex<u32> = CallIndex::new(2);
    let conn = ConnectionId::new("conn-a").unwrap();
    index.insert(call("a"), 7, conn.clone()).unwrap();
    index.insert(call("a"), 7, conn.clone()).unwrap();
    assert_eq!(
        index.insert(call("a"), 8, conn.clone()),
        Err(LegError::Exists)
    );
    assert_eq!(index.get("a"), Some(&(7, conn.clone())));
    index.insert(call("b"), 7, conn.clone()).unwrap();
    assert_eq!(
        index.insert(call("c"), 7, conn.clone()),
        Err(LegError::WrongState),
        "bounded"
    );
    assert_eq!(index.remove("a"), Some((7, conn)));
    assert_eq!(index.len(), 1);
}

#[test]
fn an_unknown_begin_sends_nothing_fails_the_attempt_now_and_leaves_the_row_for_recovery() {
    let mut legs = SipLegs::new(8);
    legs.place(invitation("a"), 0).unwrap();
    let out = applied(legs.begun("a", Begin::Unknown, 1));
    assert_eq!(invites(&out), 0);
    assert!(
        records(&out).is_empty(),
        "no settlement: recovery closes it"
    );
    assert_eq!(ended(&out), Some(EndCause::Unknown));
    assert!(out.iter().any(|e| e.lane() == Lane::Notice));
    let view = legs.get("a").unwrap();
    assert!(!view.effect_settled);
    assert_eq!(legs.stats().live, 0);
    assert_eq!(legs.begun("a", Begin::Committed, 2), Report::Duplicate);
}

#[test]
fn every_ending_tells_the_caller_once() {
    let mut legs = SipLegs::new(8);
    signalling(&mut legs, invitation("a"));
    applied(legs.answered("a", "pcmu", 2));
    let out = applied(legs.remote_ended("a", 3));
    assert_eq!(ended(&out), Some(EndCause::Remote));
    assert!(matches!(
        out.iter()
            .find(|e| matches!(e, TelephonyEffect::Ended { .. })),
        Some(TelephonyEffect::Ended {
            answered: true,
            original: Some(_),
            ..
        })
    ));
    assert_eq!(legs.remote_ended("a", 4), Report::Duplicate);
}
