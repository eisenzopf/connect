use super::*;
use connect_session_runtime::{
    AttachmentState, ConnectionId, CutOutcome, Direction, MoveRequest, MoveVariant, ParticipantId,
    ReceiptState, SessionEngagement, TrackId, TrackKey,
};
use tokio::time::{Duration, Instant};

#[tokio::test(start_paused = true)]
async fn target_release_before_or_after_first_poll_does_not_need_a_commit() {
    for physical_loss in [true, false] {
        for early in [true, false] {
            let socket = CancellationToken::new();
            let route = CancellationToken::new();
            let loss = if physical_loss { &socket } else { &route };
            let wait = target_loss(
                std::future::pending(),
                socket.clone(),
                Some(Box::pin(route.clone().cancelled_owned())),
            );
            tokio::pin!(wait);
            if !early {
                tokio::select! { biased;
                    _ = &mut wait => panic!("healthy target woke on time alone"),
                    _ = tokio::time::sleep(Duration::from_secs(10)) => {}
                }
            }
            let start = Instant::now();
            loss.cancel();
            tokio::select! { biased;
                result = &mut wait => assert_eq!(result, Loss::Refused),
                _ = tokio::task::yield_now() => panic!("lost removal"),
            }
            assert_eq!(start.elapsed(), Duration::ZERO);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn rtc_without_a_native_route_still_waits_for_its_own_physical_or_credentials() {
    let physical = CancellationToken::new();
    let revoked = CancellationToken::new();
    let wait = target_loss(revoked.cancelled(), physical.clone(), None);
    tokio::pin!(wait);
    tokio::select! { biased;
        _ = &mut wait => panic!("missing native route closed a WebRTC target"),
        _ = tokio::task::yield_now() => {}
    }
    revoked.cancel();
    physical.cancel();
    assert_eq!(wait.await, Loss::Withdrawn);
}

fn preparation() -> (
    Session,
    OriginalId,
    ConnectionId,
    ConnectionId,
    TrackKey,
    u64,
) {
    let mut session = Session::new(8);
    let participant = ParticipantId::new("alice").unwrap();
    let old = ConnectionId::new("incumbent").unwrap();
    let new = ConnectionId::new("candidate").unwrap();
    let _ = session.permit_for_test(
        &participant,
        Some(connect_session_runtime::Permit {
            epoch: 1,
            may_send: true,
            may_receive: true,
        }),
    );
    session.attach(old.clone(), participant.clone()).unwrap();
    session.attach(new.clone(), participant.clone()).unwrap();
    let track = TrackKey {
        track: TrackId::new("audio").unwrap(),
        direction: Direction::Receive,
    };
    let original = OriginalId::new("operation").unwrap();
    session
        .admit(MoveRequest {
            engagement: SessionEngagement::Active,
            expected_revision: 1,
            variant: MoveVariant::ReplaceAttachment {
                participant,
                old: old.clone(),
                new: new.clone(),
            },
            required: vec![track.clone()],
            deadline: 100,
            original: original.clone(),
            digest: "digest".into(),
            durable: true,
            drain: None,
            successor_may_receive: Default::default(),
        })
        .unwrap();
    let effects = session.reserved(&original);
    let [Effect::Prepare { generation, .. }] = effects.as_slice() else {
        panic!()
    };
    (session, original, old, new, track, *generation)
}

#[test]
fn loss_while_preparing_only_discards_the_candidate_and_settles_once() {
    for (loss, rule, state) in [
        (
            Loss::Refused,
            "ORCH-REPLACE/preparation-refused",
            ReceiptState::Refused("preparation"),
        ),
        (
            Loss::Withdrawn,
            "ORCH-REPLACE/preparation-withdrawn",
            ReceiptState::Revoked,
        ),
    ] {
        let (mut session, original, old, new, _, _) = preparation();
        let generation = session.attachment(&old).unwrap().generation;
        assert_eq!(
            loss.effects(&mut session, &original, &new),
            [
                Effect::Discard {
                    original: original.clone(),
                    candidate: new.clone()
                },
                Effect::ReleaseReservation {
                    original: original.clone()
                },
                Effect::Settle {
                    original: original.clone(),
                    state
                },
            ]
        );
        assert_eq!(session.move_transition(&original), Some(rule));
        assert!(Loss::Refused
            .effects(&mut session, &original, &new)
            .is_empty());
        let live = session.attachment(&old).unwrap();
        assert_eq!(live.generation, generation);
        assert_eq!(live.state, AttachmentState::Active);
    }
}

#[test]
fn a_revoked_phone_and_a_hangup_select_the_same_loss_regardless_of_wake_order() {
    for (initial, observed, at_turn, expected) in [
        (
            Loss::Refused,
            true,
            true,
            "ORCH-REPLACE/preparation-refused",
        ),
        (
            Loss::Refused,
            true,
            false,
            "ORCH-REPLACE/preparation-withdrawn",
        ),
        (
            Loss::Refused,
            false,
            false,
            "ORCH-REPLACE/preparation-withdrawn",
        ),
        (
            Loss::Withdrawn,
            false,
            false,
            "ORCH-REPLACE/preparation-withdrawn",
        ),
    ] {
        let (mut session, original, _, new, _, _) = preparation();
        let loss = initial.with_phone_authority(Some(observed));
        let effects =
            loss.with_phone_authority(Some(at_turn))
                .effects(&mut session, &original, &new);
        assert_eq!(session.move_transition(&original), Some(expected));
        assert!(
            matches!(&effects[..], [Effect::Discard { candidate, .. }, _, Effect::Settle { .. }] if candidate == &new)
        );
        assert!(Loss::Withdrawn
            .effects(&mut session, &original, &new)
            .is_empty());
    }
    assert_eq!(Loss::Refused.with_phone_authority(None), Loss::Refused);
    assert_eq!(
        Loss::TargetWithdrawn.with_phone_authority(Some(false)),
        Loss::TargetWithdrawn
    );
}

#[test]
fn a_phone_detaching_before_its_move_listener_reports_the_same_preparation_outcome() {
    use crate::canonical_media::owner_telephone::line::resolve_takeback_loss;
    for authorized in [true, false] {
        for listener_first in [true, false] {
            let (mut session, original, old, new, _, _) = preparation();
            let generation = session.attachment(&old).unwrap().generation;
            assert!(resolve_takeback_loss(
                &mut session,
                &original,
                &old,
                generation + 1,
                authorized
            )
            .is_empty());
            let listener = |s: &mut Session| {
                Loss::Refused
                    .with_phone_authority(Some(authorized))
                    .effects(s, &original, &new)
            };
            let mut effects = Vec::new();
            if listener_first {
                effects.extend(listener(&mut session));
            }
            effects.extend(resolve_takeback_loss(
                &mut session,
                &original,
                &old,
                generation,
                authorized,
            ));
            effects.extend(session.detach_device(&old));
            effects.extend(listener(&mut session));
            let (rule, state) = if authorized {
                (
                    "ORCH-REPLACE/preparation-refused",
                    ReceiptState::Refused("preparation"),
                )
            } else {
                ("ORCH-REPLACE/preparation-withdrawn", ReceiptState::Revoked)
            };
            assert_eq!(session.move_transition(&original), Some(rule));
            let settled: Vec<_> = effects
                .iter()
                .filter_map(|effect| match effect {
                    Effect::Settle {
                        original: id,
                        state,
                    } if id == &original => Some(state),
                    _ => None,
                })
                .collect();
            assert_eq!(settled, [&state]);
            assert_eq!(
                session.attachment(&old).unwrap().state,
                AttachmentState::Retired
            );
        }
    }
    let (mut session, original, old, _, track, generation) = preparation();
    let active = session.attachment(&old).unwrap().generation;
    session.observe_ready(&original, &track, generation);
    let cut = session.begin_cut(&original, 2).unwrap();
    assert!(resolve_takeback_loss(&mut session, &original, &old, active, true).is_empty());
    let _ = session.detach_device(&old);
    assert_eq!(session.issued_cut(&original), Some(&cut.attempt));
}

#[test]
fn late_target_loss_cannot_roll_back_an_issued_or_published_cut() {
    let (mut session, original, _, new, track, generation) = preparation();
    session.observe_ready(&original, &track, generation);
    let cut = session.begin_cut(&original, 2).unwrap();
    assert!(Loss::Refused
        .effects(&mut session, &original, &new)
        .is_empty());
    assert_eq!(session.issued_cut(&original), Some(&cut.attempt));
    session
        .complete_cut(&cut.attempt, CutOutcome::Published, 3)
        .unwrap();
    assert!(Loss::Withdrawn
        .effects(&mut session, &original, &new)
        .is_empty());
    assert_eq!(
        session.attachment(&new).unwrap().state,
        AttachmentState::Active
    );
}

#[tokio::test]
async fn target_loss_wakes_start_before_waiting_for_its_journal_observation() {
    let watch = Watch::default();
    let in_flight = watch.start_observation().await;
    let refused = watch.before_refusal();
    tokio::pin!(refused);
    tokio::select! {
        biased;
        _ = &mut refused => panic!("target loss bypassed the issued Start"),
        _ = watch.target_refused().cancelled() => {}
    }
    drop(in_flight);
    let released = refused.await;
    drop(released);
    // Cancellation is latched if the exact route disappeared before
    // the first activation poll. No clock tick or generic commit is needed.
    assert!(watch.target_refused().is_cancelled());
    let first = Watch::default();
    drop(first.before_refusal().await);
    let _start = first.start_observation().await;
    assert!(first.target_refused().is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn pre_cut_cancellation_waits_only_for_its_own_issued_start() {
    let watch = Watch::default();
    let other = Watch::default();
    assert!(!watch.observing_start());
    let issued = watch.start_observation().await;
    assert!(watch.observing_start());
    assert!(!other.observing_start());
    let cancelled = watch.before_refusal();
    tokio::pin!(cancelled);
    tokio::select! {
        biased;
        _ = &mut cancelled => panic!("cancel settlement overtook Start"),
        _ = watch.target_refused().cancelled() => {}
    }
    // The wake may precede the settlement waiter's next poll.
    drop(issued);
    drop(cancelled.await);
    assert!(!watch.observing_start());
    assert!(!other.target_refused().is_cancelled());
}

#[test]
fn only_the_exact_target_credential_finishes_the_reserved_move_once() {
    let (mut session, original, old, new, _, _) = preparation();
    assert!(Loss::TargetWithdrawn
        .effects(&mut session, &original, &old)
        .is_empty());
    assert!(!session.is_fenced(&old));
    let effects = Loss::TargetWithdrawn.effects(&mut session, &original, &new);
    assert_eq!(
        session.move_transition(&original),
        Some("ORCH-REPLACE/preparation-withdrawn")
    );
    assert!(session.is_fenced(&new));
    assert!(effects.contains(&Effect::Discard {
        original: original.clone(),
        candidate: new.clone()
    }));
    let writes: Vec<_> = effects
        .into_iter()
        .filter(|e| {
            matches!(
                e,
                Effect::ReleaseReservation { .. }
                    | Effect::Settle { .. }
                    | Effect::Reconcile { .. }
            )
        })
        .collect();
    assert_eq!(
        writes,
        [Effect::Settle {
            original: original.clone(),
            state: ReceiptState::Revoked
        }]
    );
    assert!(Loss::TargetWithdrawn
        .effects(&mut session, &original, &new)
        .is_empty());
    assert_eq!(
        session.attachment(&old).unwrap().state,
        AttachmentState::Active
    );
}

#[test]
fn target_credential_loss_joins_the_issued_cut_before_any_durable_answer() {
    let (mut session, original, old, new, track, generation) = preparation();
    session.observe_ready(&original, &track, generation);
    let cut = session.begin_cut(&original, 2).unwrap();
    let effects = Loss::TargetWithdrawn.effects(&mut session, &original, &new);
    assert!(!effects.iter().any(|e| matches!(
        e,
        Effect::ReleaseReservation { .. } | Effect::Settle { .. } | Effect::Reconcile { .. }
    )));
    assert_eq!(
        session.move_transition(&original),
        Some("ORCH-REPLACE/withdraw-during-cut-deferred")
    );
    assert!(session.is_fenced(&new));
    assert_eq!(
        session.attachment(&old).unwrap().state,
        AttachmentState::Active
    );
    let effects = session
        .complete_cut(&cut.attempt, CutOutcome::Unpublished, 3)
        .unwrap();
    assert!(effects.contains(&Effect::Settle {
        original: original.clone(),
        state: ReceiptState::Revoked
    }));
    assert_eq!(
        session.attachment(&old).unwrap().state,
        AttachmentState::Active
    );
}

#[tokio::test(start_paused = true)]
async fn a_consumed_or_blocked_setup_cannot_lose_independent_target_withdrawal() {
    for pending in [false, true] {
        let watch = Watch::default();
        let cancel = CancellationToken::new();
        let grant = CancellationToken::new();
        let setup = CancellationToken::new();
        let observing = observe_target(&watch.target_done, &cancel, grant.cancelled(), async {
            setup.cancel();
            if pending {
                std::future::pending::<()>().await;
            }
        });
        tokio::pin!(observing);
        tokio::select! { biased;
            _ = &mut observing => panic!("setup ended the target wait"),
            _ = setup.cancelled() => {},
        }
        watch.end_preparation();
        assert!(!watch.target_done.is_cancelled());
        grant.cancel();
        assert!(observing.await);
    }
    let watch = Watch::default();
    watch.finish();
    let cancel = CancellationToken::new();
    assert!(
        !observe_target(
            &watch.target_done,
            &cancel,
            std::future::pending(),
            std::future::pending()
        )
        .await
    );
}
