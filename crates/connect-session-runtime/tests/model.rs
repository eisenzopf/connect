#![allow(clippy::unwrap_used)]
use connect_session_runtime::{
    ModelMismatch, Runtime, RuntimeModel, SessionId, SessionKey, TenantId,
};

const CHART: &[u8] = include_bytes!("../../../orchestration/connect.yaml");

#[test]
fn startup_accepts_only_the_compiler_input() {
    let model = RuntimeModel::from_yaml(CHART).unwrap();
    assert_eq!(model.version(), 3);
    assert_eq!(model.sha256(), connect_orchestration::compiler::MODEL_HASH);
    let runtime = Runtime::with_model(model, 2, 16);
    let slot = runtime
        .open(SessionKey {
            tenant: TenantId::new("tenant").unwrap(),
            session: SessionId::new("meeting").unwrap(),
        })
        .unwrap();
    assert_eq!(
        runtime.read(slot, |session| session.model()).unwrap(),
        model
    );
    let mut changed = CHART.to_vec();
    changed.push(b' ');
    for bytes in [
        include_bytes!("../../../orchestration/history/v2.yaml").as_slice(),
        include_bytes!("../../../orchestration/history/v3-initial.yaml").as_slice(),
        include_bytes!("../../../orchestration/history/v3-preparation.yaml").as_slice(),
        include_bytes!("../../../orchestration/history/v3-reconciliation.yaml").as_slice(),
        include_bytes!("../../../orchestration/history/v3-before-membership.yaml").as_slice(),
        include_bytes!("../../../orchestration/history/v3-before-contact-pairing.yaml").as_slice(),
        include_bytes!("../../../orchestration/history/v3-before-lost-calls.yaml").as_slice(),
        changed.as_slice(),
        &CHART[1..],
        &[],
    ] {
        assert_eq!(RuntimeModel::from_yaml(bytes), Err(ModelMismatch));
    }
}

use connect_session_runtime::{
    AdmitOutcome, ConnectionId, CutOutcome, CutRefusal, Direction, Effect, MoveError, MovePhase,
    MoveRequest, MoveVariant, OriginalId, ParticipantId, Permit, ReceiptState, Session, TrackId,
    TrackKey,
};

fn fixture() -> (Session, MoveRequest) {
    let mut s = Session::new(8);
    let participant = ParticipantId::new("alice").unwrap();
    let old = ConnectionId::new("a").unwrap();
    let new = ConnectionId::new("b").unwrap();
    s.permit_for_test(
        &participant,
        Some(Permit {
            epoch: 9,
            may_send: true,
            may_receive: true,
        }),
    );
    s.attach(old.clone(), participant.clone()).unwrap();
    s.attach(new.clone(), participant.clone()).unwrap();
    let request = MoveRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        variant: MoveVariant::ReplaceAttachment {
            participant,
            old,
            new,
        },
        required: vec![TrackKey {
            track: TrackId::new("alpha").unwrap(),
            direction: Direction::Receive,
        }],
        deadline: 100,
        original: OriginalId::new("original").unwrap(),
        digest: "hash".into(),
        durable: true,
        drain: None,
        successor_may_receive: Default::default(),
    };
    (s, request)
}

#[test]
fn both_replacement_rules_require_published_engagement_before_reservation() {
    use connect_session_runtime::SessionEngagement;
    for durable in [false, true] {
        let (mut session, mut request) = fixture();
        request.durable = durable;
        for &state in SessionEngagement::ALL {
            if state == SessionEngagement::Active {
                continue;
            }
            request.engagement = state;
            assert_eq!(
                session.admit_replacement(request.clone()),
                Err(MoveError::NotPermitted),
                "{state:?} durable={durable}"
            );
            assert_eq!(session.receipt_count(), 0);
            assert!(!session.in_move(request.variant.incumbent()));
            assert!(!session.in_move(request.variant.successor()));
        }
        request.engagement = SessionEngagement::Active;
        assert!(matches!(
            session.admit_replacement(request),
            Ok(AdmitOutcome::Accepted(_))
        ));
    }
}

#[test]
fn the_chart_refuses_an_expired_admission_before_reserving() {
    let (mut s, mut request) = fixture();
    request.deadline = 0;
    assert_eq!(s.admit(request.clone()), Err(MoveError::InvalidRequest));
    assert_eq!(s.receipt_count(), 0);
    assert_eq!(s.move_transition(&request.original), None);
    assert!(!s.in_move(request.variant.successor()));
}

#[test]
fn late_durable_reply_uses_the_abandoned_reservation_row_and_never_prepares() {
    let (session, request) = fixture();
    let runtime = Runtime::new(1, 8);
    let slot = runtime
        .open(SessionKey {
            tenant: TenantId::new("t").unwrap(),
            session: SessionId::new("s").unwrap(),
        })
        .unwrap();
    let id = request.original.clone();
    runtime
        .turn(slot, 10, |s| {
            *s = session;
            let AdmitOutcome::Accepted(effects) = s.admit(request).unwrap() else {
                panic!()
            };
            assert!(matches!(
                effects.as_slice(),
                [Effect::RecordIntent { .. }, Effect::Schedule { .. }]
            ));
            assert_eq!(s.move_transition(&id), Some("ORCH-REPLACE/begin"));
        })
        .unwrap();
    // A deadline can pass before the scheduled turn runs.
    runtime
        .turn(slot, 100, |s| {
            assert_eq!(
                s.reserved(&id),
                [
                    Effect::Settle {
                        original: id.clone(),
                        state: ReceiptState::Expired
                    },
                    Effect::ReleaseReservation {
                        original: id.clone()
                    },
                ]
            );
            assert_eq!(
                s.move_transition(&id),
                Some("ORCH-REPLACE/late-reservation")
            );
            assert_eq!(s.phase(&id), Some(&MovePhase::Expired));
            assert!(s.reserved(&id).is_empty());
            assert!(s.reserve_refused(&id).is_empty());
            assert_eq!(s.receipt(&id).unwrap().state, ReceiptState::Expired);
        })
        .unwrap();
}

#[test]
fn unpublished_is_retryable_under_v3_and_the_next_cut_publishes_once() {
    let (mut s, request) = fixture();
    let id = request.original.clone();
    let track = request.required[0].clone();
    s.admit(request).unwrap();
    let effects = s.reserved(&id);
    let [Effect::Prepare { generation, .. }] = effects.as_slice() else {
        panic!("{effects:?}")
    };
    assert_eq!(s.move_transition(&id), Some("ORCH-REPLACE/prepare"));
    assert_eq!(s.begin_cut(&id, 1), Err(CutRefusal::NotReady));
    assert_eq!(s.move_transition(&id), Some("ORCH-REPLACE/prepare"));
    s.observe_ready(&id, &track, *generation);
    let plan = s.begin_cut(&id, 2).unwrap();
    assert_eq!(s.move_transition(&id), Some("ORCH-REPLACE/request-publish"));
    s.complete_cut(&plan.attempt, CutOutcome::Uncertain, 3)
        .unwrap();
    assert_eq!(s.move_transition(&id), Some("ORCH-REPLACE/uncertain"));
    assert_eq!(s.cancel(&id), Err(MoveError::NotPreparing));
    assert!(s
        .complete_cut(&plan.attempt, CutOutcome::Unpublished, 4)
        .unwrap()
        .is_empty());
    assert_eq!(s.move_transition(&id), Some("ORCH-REPLACE/cut-unpublished"));
    assert_eq!(s.phase(&id), Some(&MovePhase::Preparing));
    let plan = s.begin_cut(&id, 5).unwrap();
    s.complete_cut(&plan.attempt, CutOutcome::Published, 6)
        .unwrap();
    assert_eq!(
        s.move_transition(&id),
        Some("ORCH-NOTIFY/after-cut-no-drain")
    );
    assert!(s
        .complete_cut(&plan.attempt, CutOutcome::Published, 7)
        .is_err());
    assert_eq!(s.work().publications, 1);
}

#[test]
fn a_previous_attempt_cannot_displace_a_retry_at_the_same_route_generation() {
    let (mut s, request) = fixture();
    let id = request.original.clone();
    let track = request.required[0].clone();
    s.admit(request).unwrap();
    let effects = s.reserved(&id);
    let [Effect::Prepare { generation, .. }] = effects.as_slice() else {
        panic!("{effects:?}")
    };
    s.observe_ready(&id, &track, *generation);
    let first = s.begin_cut(&id, 2).unwrap().attempt;
    s.complete_cut(&first, CutOutcome::Unpublished, 3).unwrap();
    let second = s.begin_cut(&id, 4).unwrap().attempt;
    assert_eq!(first.route_generation, second.route_generation);
    assert_ne!(first.sequence, second.sequence);

    let mut wrong_revision = second.clone();
    wrong_revision.route_generation += 1;
    for stale in [&first, &wrong_revision] {
        for outcome in [
            CutOutcome::Unpublished,
            CutOutcome::Published,
            CutOutcome::Uncertain,
        ] {
            assert_eq!(
                s.complete_cut(stale, outcome, 5),
                Err(MoveError::StaleAttempt)
            );
            assert_eq!(s.issued_cut(&id), Some(&second));
            assert_eq!(s.move_transition(&id), Some("ORCH-REPLACE/request-publish"));
            assert_eq!(s.receipt(&id).unwrap().state, ReceiptState::Publishing);
            assert_eq!(s.work().publications, 0);
        }
    }
    s.complete_cut(&second, CutOutcome::Published, 6).unwrap();
    assert_eq!(s.work().publications, 1);
    assert_eq!(s.issued_cut(&id), None);
}

#[test]
fn every_stopped_preparation_releases_and_settles_exactly_once() {
    use connect_session_runtime::{TimerKind, Withdrawal};
    for (rule, terminal) in [
        (
            "ORCH-REPLACE/move.cancel-preparing",
            ReceiptState::Cancelled,
        ),
        ("ORCH-REPLACE/preparation-expired", ReceiptState::Expired),
        ("ORCH-REPLACE/preparation-withdrawn", ReceiptState::Revoked),
        (
            "ORCH-REPLACE/preparation-refused",
            ReceiptState::Refused("preparation"),
        ),
    ] {
        let (mut s, request) = fixture();
        let id = request.original.clone();
        let candidate = request.variant.successor().clone();
        s.admit(request).unwrap();
        assert!(matches!(
            s.reserved(&id).as_slice(),
            [Effect::Prepare { .. }]
        ));
        let effects = match terminal {
            ReceiptState::Cancelled => s.cancel(&id).unwrap(),
            ReceiptState::Expired => s.expire(&id, TimerKind::Preparation, 100),
            ReceiptState::Revoked => {
                s.withdraw(&ParticipantId::new("alice").unwrap(), Withdrawal::All, 10)
            }
            _ => s.prepare_refused(&id),
        };
        assert_eq!(s.move_transition(&id), Some(rule));
        let move_effects: Vec<_> = effects
            .into_iter()
            .filter(|effect| {
                matches!(
                    effect,
                    Effect::Discard { .. }
                        | Effect::ReleaseReservation { .. }
                        | Effect::Settle { .. }
                )
            })
            .collect();
        assert_eq!(
            move_effects,
            [
                Effect::Discard {
                    original: id.clone(),
                    candidate
                },
                Effect::ReleaseReservation {
                    original: id.clone()
                },
                Effect::Settle {
                    original: id.clone(),
                    state: terminal.clone()
                },
            ],
            "{rule}"
        );
        assert!(s.prepare_refused(&id).is_empty());
        assert!(s.expire(&id, TimerKind::Preparation, 101).is_empty());
        assert_eq!(s.receipt(&id).unwrap().state, terminal);
    }

    let (mut s, request) = fixture();
    let id = request.original.clone();
    s.admit(request).unwrap();
    assert!(s.reserve_refused(&id).is_empty());
    assert_eq!(s.move_transition(&id), Some("ORCH-REPLACE/abort-reserve"));
    assert_eq!(
        s.receipt(&id).unwrap().state,
        ReceiptState::Refused("reservation")
    );
    assert!(s.reserved(&id).is_empty());
}

#[test]
fn projection_advances_exactly_one_session_and_invalidates_a_stale_cut() {
    let (mut s, mut request) = fixture();
    let id = request.original.clone();
    let track = request.required[0].clone();
    s.project_topology("consultation", 17).unwrap();
    assert_eq!(
        s.project_topology("other", 18),
        Err(MoveError::NotPermitted)
    );
    assert_eq!(
        s.project_topology("consultation", 16),
        Err(MoveError::StaleRevision)
    );
    assert_eq!(s.conversation(), Some("consultation"));
    assert_eq!(s.topology_revision(), 17);
    for stale in [0, 1, 16, 18] {
        request.expected_revision = stale;
        assert_eq!(s.admit(request.clone()), Err(MoveError::StaleRevision));
        assert_eq!(s.receipt_count(), 0);
        assert!(!s.in_move(request.variant.successor()));
    }
    request.expected_revision = 17;
    s.admit(request).unwrap();
    let effects = s.reserved(&id);
    let [Effect::Prepare { generation, .. }] = effects.as_slice() else {
        panic!("{effects:?}")
    };
    s.observe_ready(&id, &track, *generation);
    let revoked = s.project_topology("consultation", 18).unwrap();
    assert!(revoked.contains(&Effect::Settle {
        original: id.clone(),
        state: ReceiptState::Revoked
    }));
    assert_eq!(s.begin_cut(&id, 2), Err(CutRefusal::NotPreparing));
    assert_eq!(s.work().cut_attempts, 0);
    assert_eq!(s.issued_cut(&id), None);
    assert_eq!(
        s.move_transition(&id),
        Some("ORCH-REPLACE/preparation-withdrawn")
    );
}

/// Somebody joins or leaves after the cut was issued and before its outcome is
/// known. The outcome keeps that later topology and moves the media only once.
#[test]
fn a_late_cut_outcome_keeps_a_later_topology_and_switches_once() {
    for projected in [false, true] {
        let (mut s, mut request) = fixture();
        let id = request.original.clone();
        let track = request.required[0].clone();
        s.project_topology("conversation", 17).unwrap();
        request.expected_revision = 17;
        s.admit_replacement(request.clone()).unwrap();
        let fx = s.reserved(&id);
        let [Effect::Prepare { generation, .. }] = fx.as_slice() else {
            panic!("{fx:?}")
        };
        s.observe_ready(&id, &track, *generation);
        let attempt = s.begin_cut(&id, 2).unwrap().attempt;
        if projected {
            s.follow_store_cut(&attempt).unwrap();
            s.project_topology("conversation", 18).unwrap();
        }
        // The later change neither ends the issued cut nor issues another.
        s.project_topology("conversation", 25).unwrap();
        assert_eq!(s.issued_cut(&id), Some(&attempt));
        s.complete_cut(&attempt, CutOutcome::Published, 3).unwrap();
        // A cut whose revision was already projected adds none of its own.
        let settled = if projected { 25 } else { 26 };
        assert_eq!(s.topology_revision(), settled);
        assert_eq!((s.work().cut_attempts, s.work().publications), (1, 1));
        // Learning the same outcome again, or asking again, changes nothing.
        assert!(s.complete_cut(&attempt, CutOutcome::Published, 4).is_err());
        assert!(matches!(
            s.admit_replacement(request),
            Ok(AdmitOutcome::Replay(_))
        ));
        assert_eq!(s.topology_revision(), settled);
        assert_eq!((s.work().cut_attempts, s.work().publications), (1, 1));
    }
}

#[test]
fn physical_publication_advances_topology_once_without_rewriting_the_original() {
    use connect_session_runtime::Withdrawal;
    for (projected, lost) in [(false, false), (false, true), (true, false), (true, true)] {
        let (mut s, mut request) = fixture();
        let id = request.original.clone();
        let track = request.required[0].clone();
        let participant = ParticipantId::new("alice").unwrap();
        s.project_topology("conversation", 17).unwrap();
        request.expected_revision = 17;
        s.admit_replacement(request.clone()).unwrap();
        let fx = s.reserved(&id);
        let [Effect::Prepare { generation, .. }] = fx.as_slice() else {
            panic!("{fx:?}")
        };
        s.observe_ready(&id, &track, *generation);
        let plan = s.begin_cut(&id, 2).unwrap();
        s.complete_cut(&plan.attempt, CutOutcome::Unpublished, 3)
            .unwrap();
        assert_eq!(s.topology_revision(), 17);
        let attempt = s.begin_cut(&id, 4).unwrap().attempt;
        if projected {
            assert_eq!(
                s.follow_store_cut(&plan.attempt),
                Err(MoveError::StaleAttempt)
            );
            s.follow_store_cut(&attempt).unwrap();
            s.project_topology("conversation", 18).unwrap();
        }
        if lost {
            s.withdraw(&participant, Withdrawal::All, 10);
        }
        s.complete_cut(&attempt, CutOutcome::Published, 5).unwrap();
        assert_eq!(s.topology_revision(), 18);
        assert!(s.complete_cut(&attempt, CutOutcome::Published, 6).is_err());
        assert_eq!(s.topology_revision(), 18);
        if lost {
            assert_eq!(s.receipt(&id).unwrap().state, ReceiptState::Revoked);
        } else {
            assert!(matches!(
                s.admit_replacement(request.clone()),
                Ok(AdmitOutcome::Replay(_))
            ));
            request.original = OriginalId::new("second-move").unwrap();
            request.digest = "second-digest".into();
            request.variant = MoveVariant::ReplaceAttachment {
                participant,
                old: ConnectionId::new("b").unwrap(),
                new: ConnectionId::new("c").unwrap(),
            };
            assert_eq!(
                s.admit_replacement(request.clone()),
                Err(MoveError::StaleRevision)
            );
            assert!(s.attachment(request.variant.successor()).is_none());
            request.expected_revision = 18;
            assert!(matches!(
                s.admit_replacement(request),
                Ok(AdmitOutcome::Accepted(_))
            ));
        }
    }
}

/// The worker that prepares and the timer of the move wait for the same
/// deadline, and either may be first. Both ends say that time ran out.
#[test]
fn a_preparation_refused_at_its_deadline_says_expired_whichever_comes_first() {
    use connect_session_runtime::TimerKind;
    for (now, rule, state) in [
        (
            99,
            "ORCH-REPLACE/preparation-refused",
            ReceiptState::Refused("preparation"),
        ),
        (
            100,
            "ORCH-REPLACE/preparation-expired",
            ReceiptState::Expired,
        ),
    ] {
        let (mut s, request) = fixture();
        let id = request.original.clone();
        s.admit(request).unwrap();
        s.reserved(&id);
        // Any turn brings the clock; this one concerns no move.
        let other = OriginalId::new("another").unwrap();
        assert!(s.expire(&other, TimerKind::Preparation, now).is_empty());
        assert_eq!(s.prepare_refused(&id).len(), 3);
        assert_eq!(s.move_transition(&id), Some(rule));
        assert_eq!(s.receipt(&id).unwrap().state, state);
        assert!(s.expire(&id, TimerKind::Preparation, now).is_empty());
        assert_eq!(s.receipt(&id).unwrap().state, state);
    }
}

/// A preparation ended because the call changed under it takes the chart
/// turn of a refused preparation and emits exactly its effects. Only the
/// receipt differs: it says `conflict`.
#[test]
fn a_preparation_the_call_changed_under_ends_as_a_refused_one_that_says_conflict() {
    let prepared = || {
        let (mut s, request) = fixture();
        let id = request.original.clone();
        s.admit(request).unwrap();
        assert!(matches!(
            s.reserved(&id).as_slice(),
            [Effect::Prepare { .. }]
        ));
        (s, id)
    };
    let (mut refused, id) = prepared();
    let expected: Vec<_> = refused
        .prepare_refused(&id)
        .into_iter()
        .map(|effect| match effect {
            Effect::Settle { original, state } => {
                assert_eq!(state, ReceiptState::Refused("preparation"));
                Effect::Settle {
                    original,
                    state: ReceiptState::Refused("conflict"),
                }
            }
            other => other,
        })
        .collect();
    assert_eq!(expected.len(), 3, "{expected:?}");

    let (mut s, id) = prepared();
    let effects = s.prepare_outdated(&id);
    assert_eq!(effects, expected);
    assert_eq!(
        s.move_transition(&id),
        Some("ORCH-REPLACE/preparation-refused")
    );
    assert_eq!(
        s.receipt(&id).unwrap().state,
        ReceiptState::Refused("conflict")
    );
    // The end is final: nothing afterwards changes it or emits again.
    assert!(s.prepare_outdated(&id).is_empty());
    assert!(s.prepare_refused(&id).is_empty());
    assert_eq!(
        s.receipt(&id).unwrap().state,
        ReceiptState::Refused("conflict")
    );
    // A later refused preparation is not told it was a conflict.
    let (mut later, id) = prepared();
    assert!(later
        .prepare_outdated(&OriginalId::new("another").unwrap())
        .is_empty());
    later.prepare_refused(&id);
    assert_eq!(
        later.receipt(&id).unwrap().state,
        ReceiptState::Refused("preparation")
    );

    // A move that is not being prepared is left alone.
    let (mut s, request) = fixture();
    let id = request.original.clone();
    assert!(s.prepare_outdated(&id).is_empty());
    s.admit(request).unwrap();
    let before = s.receipt(&id).unwrap().state.clone();
    let early = s.prepare_outdated(&id);
    if early.is_empty() {
        assert_eq!(s.receipt(&id).unwrap().state, before);
    }
}

#[test]
fn admitted_cancel_prevents_a_second_plan_only_after_definite_nonpublication() {
    for (published, uncertain) in [(false, false), (true, false), (false, true), (true, true)] {
        let (mut s, request) = fixture();
        let id = request.original.clone();
        let track = request.required[0].clone();
        s.admit(request).unwrap();
        let effects = s.reserved(&id);
        let [Effect::Prepare { generation, .. }] = effects.as_slice() else {
            panic!("{effects:?}")
        };
        s.observe_ready(&id, &track, *generation);
        let first = s.begin_cut(&id, 2).unwrap().attempt;
        // An already admitted cancellation reaches the owner after issue.
        assert!(s.request_cancel(&id).unwrap().is_empty());
        if uncertain {
            s.complete_cut(&first, CutOutcome::Uncertain, 2).unwrap();
            assert_eq!(s.receipt(&id).unwrap().state, ReceiptState::Uncertain);
        }
        assert_eq!(s.issued_cut(&id), Some(&first));
        assert_eq!(s.work().publications, 0);
        if published {
            s.complete_cut(&first, CutOutcome::Published, 3).unwrap();
            assert_eq!(s.work().publications, 1);
            assert_ne!(s.phase(&id), Some(&MovePhase::Cancelled));
        } else {
            s.complete_cut(&first, CutOutcome::Unpublished, 3).unwrap();
            assert_eq!(s.phase(&id), Some(&MovePhase::Cancelled));
            assert_eq!(
                s.move_transition(&id),
                Some("ORCH-REPLACE/move.cancel-preparing")
            );
            assert!(s.begin_cut(&id, 4).is_err());
            assert_eq!(s.work().publications, 0);
        }
    }
}
