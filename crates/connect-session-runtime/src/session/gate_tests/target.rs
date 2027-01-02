use super::*;

fn reserved_target(drain: bool) -> (Session, OriginalId, ConnectionId) {
    let mut s = session();
    s.subscribe(e("a", "r")).unwrap();
    s.subscribe(e("r", "a")).unwrap();
    let target = c("phone");
    s.attach(target.clone(), p("agent")).unwrap();
    let id = o("move");
    s.admit(MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: s.topology_revision(),
        original: id.clone(),
        digest: "move".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("agent"),
            old: c("a"),
            new: target.clone(),
        },
        required: vec![TrackKey {
            track: TrackId::new("audio").unwrap(),
            direction: Direction::Receive,
        }],
        deadline: 100,
        drain: drain.then_some(crate::DrainPolicy { duration: 10 }),
        durable: true,
        successor_may_receive: BTreeSet::from([c("r")]),
    })
    .unwrap();
    (s, id, target)
}

fn cut(drain: bool) -> (Session, OriginalId, ConnectionId, CutAttempt) {
    let (mut s, id, target) = reserved_target(drain);
    let effects = s.reserved(&id);
    let [Effect::Prepare {
        generation,
        required,
        ..
    }] = effects.as_slice()
    else {
        panic!()
    };
    s.observe_ready(&id, &required[0], *generation);
    let attempt = s.begin_cut(&id, 1).unwrap().attempt;
    (s, id, target, attempt)
}

fn serving(s: &Session) {
    assert!(s.attachment(&c("a")).unwrap().sends);
    assert!(s.edges().any(|edge| *edge == e("a", "r")));
    assert!(s.edges().any(|edge| *edge == e("r", "a")));
}

#[test]
fn target_withdrawal_waits_for_the_exact_reservation_answer() {
    for committed in [false, true] {
        let (mut s, id, target) = reserved_target(false);
        let effects = s.withdraw_move_target(&id, &target);
        assert!(s.is_fenced(&target));
        assert_eq!(
            s.move_transition(&id),
            Some("ORCH-REPLACE/reservation-withdrawn")
        );
        assert!(!effects.iter().any(|e| matches!(
            e,
            Effect::Prepare { .. } | Effect::ReleaseReservation { .. }
        )));
        assert!(effects.contains(&Effect::Settle {
            original: id.clone(),
            state: ReceiptState::Revoked,
        }));
        if committed {
            assert_eq!(
                s.reserved(&id),
                [Effect::ReleaseReservation {
                    original: id.clone()
                }]
            );
        } else {
            assert!(s.reserve_refused(&id).is_empty());
        }
        assert!(s.reserved(&id).is_empty());
        assert_eq!(s.receipt(&id).unwrap().state, ReceiptState::Revoked);
        serving(&s);
    }
}

#[test]
fn target_withdrawal_requires_exact_original_and_stay_before_discard() {
    let (mut s, id, target) = reserved_target(false);
    s.reserved(&id);
    assert!(s.withdraw_move_target(&o("other"), &target).is_empty());
    assert!(s.withdraw_move_target(&id, &c("a")).is_empty());
    let stay = s.attachments[&target].stay;
    s.attachments.get_mut(&target).unwrap().stay += 1;
    assert!(s.withdraw_move_target(&id, &target).is_empty());
    s.attachments.get_mut(&target).unwrap().stay = stay;
    assert!(!s.is_fenced(&target));
    assert_eq!(s.phase(&id), Some(&MovePhase::Preparing));
    let effects = s.withdraw_move_target(&id, &target);
    assert_eq!(
        s.move_transition(&id),
        Some("ORCH-REPLACE/preparation-withdrawn")
    );
    assert!(effects.contains(&Effect::Discard {
        original: id.clone(),
        candidate: target.clone()
    }));
    assert!(effects.contains(&Effect::ReleaseReservation {
        original: id.clone()
    }));
    assert!(s.withdraw_move_target(&id, &target).is_empty());
    assert_eq!(s.receipt(&id).unwrap().state, ReceiptState::Revoked);
    serving(&s);
}

#[test]
fn target_withdrawal_preserves_the_incumbent_until_the_issued_cut_answers() {
    withdrawal_during_cut(false);
}

#[test]
fn admitted_cancel_does_not_mask_target_withdrawal_or_override_the_physical_answer() {
    withdrawal_during_cut(true);
}

fn withdrawal_during_cut(cancel: bool) {
    for already_unknown in [false, true] {
        for result in [CutOutcome::Published, CutOutcome::Unpublished] {
            let (mut s, id, target, attempt) = cut(false);
            let report = [Effect::Reconcile {
                attempt: attempt.clone(),
            }];
            if already_unknown {
                assert_eq!(
                    s.complete_cut(&attempt, CutOutcome::Uncertain, 2).unwrap(),
                    report
                );
            }
            if cancel {
                assert!(s.request_cancel(&id).unwrap().is_empty());
                assert!(s.request_cancel(&id).unwrap().is_empty());
                assert_eq!(s.issued_cut(&id), Some(&attempt));
            }
            let effects = s.withdraw_move_target(&id, &target);
            assert!(s.is_fenced(&target));
            assert_eq!(
                s.move_transition(&id),
                Some("ORCH-REPLACE/withdraw-during-cut-deferred")
            );
            assert_eq!(s.issued_cut(&id), Some(&attempt));
            assert!(!effects.iter().any(|e| matches!(
                e,
                Effect::Discard { .. } | Effect::Settle { .. } | Effect::Reconcile { .. }
            )));
            assert_eq!(
                s.receipt(&id).unwrap().state,
                if already_unknown {
                    ReceiptState::Uncertain
                } else {
                    ReceiptState::Publishing
                }
            );
            let mut stale = attempt.clone();
            stale.sequence += 1;
            assert_eq!(
                s.complete_cut(&stale, CutOutcome::Uncertain, 3),
                Err(MoveError::StaleAttempt)
            );
            if !already_unknown {
                assert_eq!(
                    s.complete_cut(&attempt, CutOutcome::Uncertain, 3).unwrap(),
                    report
                );
            }
            assert!(s.complete_cut(&attempt, CutOutcome::Uncertain, 4).is_err());
            serving(&s);
            let effects = s.complete_cut(&attempt, result, 5).unwrap();
            assert!(effects.contains(&Effect::Settle {
                original: id.clone(),
                state: ReceiptState::Revoked
            }));
            assert_eq!(
                s.attachment(&target).unwrap().state,
                AttachmentState::Retired
            );
            if result == CutOutcome::Published {
                assert_eq!(
                    s.attachment(&c("a")).unwrap().state,
                    AttachmentState::Retired
                );
            } else {
                serving(&s);
            }
        }
    }
}

#[test]
fn target_withdrawal_after_publication_preserves_receipt_and_old_drain_deadline() {
    for drain in [false, true] {
        let (mut s, id, target, attempt) = cut(drain);
        s.complete_cut(&attempt, CutOutcome::Published, 2).unwrap();
        let phase = s.phase(&id).unwrap().clone();
        let receipt = s.receipt(&id).unwrap().clone();
        let effects = s.withdraw_move_target(&id, &target);
        assert_eq!(
            s.move_transition(&id),
            Some("ORCH-REPLACE/withdraw-after-cut")
        );
        assert!(s.is_fenced(&target));
        assert_eq!(s.phase(&id), Some(&phase));
        assert_eq!(s.receipt(&id), Some(&receipt));
        assert!(!effects.iter().any(|e| matches!(
            e,
            Effect::Settle { .. } | Effect::Reconcile { .. } | Effect::RetireReceiver { .. }
        )));
        if drain {
            assert!(s.edges().any(|edge| *edge == e("r", "a")));
            assert!(s.expire(&id, TimerKind::Drain, 11).is_empty());
            assert!(!s.expire(&id, TimerKind::Drain, 12).is_empty());
        }
        assert_eq!(
            s.attachment(&c("a")).unwrap().state,
            AttachmentState::Retired
        );
    }
}
