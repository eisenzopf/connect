//! Physical outcomes arriving after a fence or another completed move.
use super::*;

#[test]
fn ending_while_publishing_closes_both_outcomes_permanently() {
    for outcome in [CutOutcome::Published, CutOutcome::Unpublished] {
        for uncertain in [false, true] {
            let mut s = two_party();
            prepared(&mut s, replace("move", Some(500)));
            let plan = s.begin_cut(&o("move"), 1).unwrap();
            if uncertain {
                s.complete_cut(&plan.attempt, CutOutcome::Uncertain, 2)
                    .unwrap();
            }
            s.end();
            assert_eq!(s.edges().count(), 0);
            let effects = s.complete_cut(&plan.attempt, outcome, 10).unwrap();
            assert_eq!(s.edges().count(), 0);
            for id in ["laptop", "phone", "bob"] {
                let attachment = s.attachment(&c(id)).unwrap();
                assert_eq!(attachment.state, AttachmentState::Retired);
                assert!(!attachment.sends);
            }
            assert_eq!(s.receipt(&o("move")).unwrap().state, ReceiptState::Revoked);
            assert!(!effects.iter().any(|e| matches!(e, Effect::Schedule { .. })));
            assert_eq!(s.attach(c("fresh"), p("bob")), Err(MoveError::NotPermitted));
        }
    }
}

#[test]
fn unrelated_fences_during_publication_never_reuse_a_generation() {
    let mut s = two_party();
    for name in ["carol", "diana"] {
        s.admit_attachment(c(name), p(name)).unwrap();
    }
    prepared(&mut s, replace("move", None));
    let plan = s.begin_cut(&o("move"), 1).unwrap();
    for name in ["carol", "diana"] {
        s.withdraw(&p(name), Withdrawal::All, 7);
    }
    let before = s.route_generation();
    assert!(before > plan.attempt.route_generation);
    s.complete_cut(&plan.attempt, CutOutcome::Published, 10)
        .unwrap();
    assert_eq!(s.route_generation(), before + 1);
    assert_eq!(
        s.receipt(&o("move")).unwrap().state,
        ReceiptState::Published {
            route_generation: before + 1
        }
    );
    assert!(s.attachment(&c("phone")).unwrap().sends);
    assert!(!s.attachment(&c("carol")).unwrap().sends);
}

#[test]
fn a_departed_counterparty_cannot_reappear_in_the_graph() {
    let mut s = two_party();
    prepared(&mut s, replace("move", None));
    let plan = s.begin_cut(&o("move"), 1).unwrap();
    s.detach(&c("bob"));
    assert_eq!(s.edges().count(), 0);
    s.complete_cut(&plan.attempt, CutOutcome::Published, 10)
        .unwrap();
    assert_eq!(s.edges().count(), 0);
}

fn overlapping() -> Session {
    let mut s = two_party();
    s.admit_attachment(c("desk"), p("bob")).unwrap();
    let mut b = replace("bobmove", None);
    b.variant = MoveVariant::ReplaceAttachment {
        participant: p("bob"),
        old: c("bob"),
        new: c("desk"),
    };
    b.successor_may_receive = [c("laptop"), c("phone")].into();
    let mut a = replace("move", None);
    a.successor_may_receive.insert(c("desk"));
    prepared(&mut s, a);
    prepared(&mut s, b);
    s
}

#[test]
fn opposite_moves_require_a_fresh_precondition_after_the_first_publication() {
    let mut s = overlapping();
    let first = s.begin_cut(&o("move"), 1).unwrap();
    for _ in 0..3 {
        assert_eq!(s.begin_cut(&o("bobmove"), 2), Err(CutRefusal::NotReady));
    }
    let wake = Effect::Runnable {
        original: o("bobmove"),
    };
    let pending = s
        .complete_cut(&first.attempt, CutOutcome::Uncertain, 3)
        .unwrap();
    assert!(!pending.contains(&wake));
    assert_eq!(s.begin_cut(&o("bobmove"), 4), Err(CutRefusal::NotReady));
    let effects = s
        .complete_cut(&first.attempt, CutOutcome::Published, 5)
        .unwrap();
    assert!(
        !effects.contains(&wake),
        "the original precondition cannot be silently advanced"
    );
    assert!(effects.contains(&Effect::Settle {
        original: o("bobmove"),
        state: ReceiptState::Revoked
    }));
    assert_eq!(s.begin_cut(&o("bobmove"), 6), Err(CutRefusal::NotPreparing));
    let mut fresh = replace("bob-retry", None);
    fresh.expected_revision = s.topology_revision();
    fresh.variant = MoveVariant::ReplaceAttachment {
        participant: p("bob"),
        old: c("bob"),
        new: c("desk"),
    };
    fresh.successor_may_receive = [c("phone")].into();
    prepared(&mut s, fresh);
    let second = s.begin_cut(&o("bob-retry"), 6).unwrap();
    assert!(second.attempt.route_generation > first.attempt.route_generation);
    s.complete_cut(&second.attempt, CutOutcome::Published, 7)
        .unwrap();
    let mut expected = vec![
        trip("phone", "desk", "audio"),
        trip("desk", "phone", "audio"),
        trip("phone", "desk", "video"),
        trip("desk", "phone", "video"),
    ];
    expected.sort();
    assert_eq!(edges(&s), expected);
}

#[test]
fn unpublished_releases_a_waiter_and_cancellation_unlinks_it() {
    for cancel in [true, false] {
        let mut s = overlapping();
        let first = s.begin_cut(&o("move"), 1).unwrap();
        assert_eq!(s.begin_cut(&o("bobmove"), 2), Err(CutRefusal::NotReady));
        if cancel {
            s.cancel(&o("bobmove")).unwrap();
        }
        let effects = s
            .complete_cut(&first.attempt, CutOutcome::Unpublished, 3)
            .unwrap();
        assert_eq!(
            effects.contains(&Effect::Runnable {
                original: o("bobmove")
            }),
            !cancel
        );
    }
}

#[test]
fn already_issued_disjoint_cuts_advance_public_topology_per_publication() {
    let mut s = two_party();
    s.admit_attachment(c("carol"), p("carol")).unwrap();
    s.admit_attachment(c("tablet"), p("carol")).unwrap();
    let mut other = replace("other", None);
    other.variant = MoveVariant::ReplaceAttachment {
        participant: p("carol"),
        old: c("carol"),
        new: c("tablet"),
    };
    other.successor_may_receive.clear();
    prepared(&mut s, replace("first", None));
    prepared(&mut s, other);
    let first = s.begin_cut(&o("first"), 1).unwrap();
    let other = s.begin_cut(&o("other"), 2).unwrap();
    s.complete_cut(&other.attempt, CutOutcome::Published, 3)
        .unwrap();
    assert_eq!(s.topology_revision(), 2);
    s.complete_cut(&first.attempt, CutOutcome::Published, 4)
        .unwrap();
    assert_eq!(s.topology_revision(), 3);
    assert_eq!(s.work().publications, 2);
}

fn negotiated_video_cut() -> (Session, CutAttempt) {
    let mut s = two_party();
    let generation = prepared(&mut s, replace("move", None));
    let negotiate = |s: &mut Session, candidate, generation| {
        s.negotiate_video_overlap(
            &o("move"),
            &candidate,
            generation,
            t("signed-B"),
            DrainPolicy { duration: 500 },
        )
    };
    assert_eq!(
        negotiate(&mut s, c("bob"), generation),
        Err(MoveError::InvalidRequest)
    );
    assert_eq!(
        negotiate(&mut s, c("phone"), generation + 1),
        Err(MoveError::InvalidRequest)
    );
    negotiate(&mut s, c("phone"), generation).unwrap();
    assert_eq!(
        negotiate(&mut s, c("phone"), generation),
        Err(MoveError::InvalidRequest)
    );
    let plan = s.begin_cut(&o("move"), 10).unwrap();
    assert_eq!(plan.remove, vec![e("bob", "laptop", "video")]);
    assert_eq!(
        s.edges().count(),
        4,
        "old duplex serves until physical publication"
    );
    let mut stale = plan.attempt.clone();
    stale.sequence += 1;
    assert!(!s.bind_video_drain(&stale, 510));
    assert!(
        !s.bind_video_drain(&plan.attempt, 511),
        "first bind cannot extend policy"
    );
    assert_eq!(
        s.complete_cut(&plan.attempt, CutOutcome::Published, 20),
        Err(MoveError::StaleAttempt)
    );
    assert!(s.bind_video_drain(&plan.attempt, 510));
    assert!(!s.bind_video_drain(&plan.attempt, 900));
    (s, plan.attempt)
}

#[test]
fn negotiated_video_overlap_requires_exact_publication_and_signed_presentation() {
    let (mut s, attempt) = negotiated_video_cut();
    let effects = s
        .complete_cut(&attempt, CutOutcome::Published, 309)
        .unwrap();
    assert!(effects.contains(&Effect::ArmDrain {
        original: o("move"),
        receiver: c("laptop"),
        until: 510,
    }));
    let mut actual = edges(&s);
    actual.sort();
    assert_eq!(
        actual,
        vec![
            trip("bob", "laptop", "audio"),
            trip("bob", "phone", "audio"),
            trip("bob", "phone", "video"),
            trip("phone", "bob", "audio"),
            trip("phone", "bob", "video"),
        ]
    );
    assert!(!s.attachment(&c("laptop")).unwrap().sends);
    assert!(s.presented(&o("move"), &[rx("signed-B")]).is_empty());
    let mut stale = attempt.clone();
    stale.sequence += 1;
    let takeover = RetireReason::Takeover;
    assert!(s
        .finish_video_drain(&stale, takeover, &[rx("signed-B")], 9999)
        .is_empty());
    for tracks in [
        vec![rx("video")],
        vec![tx("signed-B")],
        vec![rx("signed-B"), rx("signed-B")],
        vec![rx("signed-B"), rx("audio")],
    ] {
        assert!(s
            .finish_video_drain(&attempt, takeover, &tracks, 330)
            .is_empty());
    }
    assert_eq!(
        s.finish_video_drain(&attempt, takeover, &[rx("signed-B")], 331),
        vec![Effect::RetireReceiver {
            original: o("move"),
            receiver: c("laptop"),
            reason: takeover,
            removed: vec![e("bob", "laptop", "audio")],
        }]
    );
    assert!(s
        .finish_video_drain(&attempt, takeover, &[rx("signed-B")], 332)
        .is_empty());
}

#[test]
fn negotiated_video_delayed_projection_does_not_renew_or_revive_a_drain() {
    for reason in [
        RetireReason::Revoked,
        RetireReason::Ended,
        RetireReason::Deadline,
    ] {
        let (mut s, attempt) = negotiated_video_cut();
        let delayed = reason == RetireReason::Deadline;
        let mut effects = s
            .complete_cut(
                &attempt,
                CutOutcome::Published,
                if delayed { 511 } else { 20 },
            )
            .unwrap();
        if !delayed {
            effects.extend(s.finish_video_drain(&attempt, reason, &[], 21));
        }
        assert_eq!(
            effects
                .iter()
                .filter(|e| matches!(e, Effect::RetireReceiver { reason: r, .. } if *r == reason))
                .count(),
            1
        );
        assert!(
            matches!(s.phase(&o("move")), Some(MovePhase::Alone { retired, .. }) if *retired == reason)
        );
        assert!(!edges(&s).contains(&trip("bob", "laptop", "audio")));
        assert!(s
            .finish_video_drain(&attempt, RetireReason::Takeover, &[rx("signed-B")], 512)
            .is_empty());
    }
}
