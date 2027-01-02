use super::*;

#[test]
fn readiness_cannot_overtake_the_original_deadline() {
    for now in [100, 101, u64::MAX] {
        let mut book = ConnectionBook::new(4);
        book.prepare(spec("1")).unwrap();
        let a = negotiating(&mut book, "1");
        let core = rid("core-1");
        applied(book.answered(&core, a, answer(1)));
        let effects = applied(book.ready(&core, a, ready_report(), now));
        assert!(
            matches!(effects.as_slice(), [ConnectionEffect::Abort {attempt,..}] if *attempt==a)
        );
        assert!(book.expire(&oid("op-1"), now).is_empty());
        assert_eq!(book.ready(&core, a, ready_report(), now), Observed::Stale);
        let end = applied(book.released(&core, a));
        assert!(matches!(
            durables(&end).as_slice(),
            [Durable::Finished {
                outcome: OfferOutcome::Expired,
                readiness: None,
                ..
            }]
        ));
        assert_eq!(book.released(&core, a), Observed::Stale);
        assert_eq!(book.stats().bound_attempts, 0);
    }
}

#[test]
fn a_delayed_acceptance_cannot_dispatch_a_revoked_or_expired_transport() {
    use std::cell::Cell;
    for revoked in [false, true] {
        let mut book = ConnectionBook::with_model(
            crate::RuntimeModel::compiled(),
            4,
            |current: &Cell<bool>, _, revision| OfferAuthority {
                binding: true,
                current: current.get(),
                capacity: true,
                expected_revision: Some(revision),
            },
        );
        book.prepare_bound(spec("1"), Cell::new(true)).unwrap();
        let offered = accepted(book.offer(request("1"), 0).unwrap());
        let original = oid("op-1");
        if revoked {
            book.binding(&cid("c-1")).unwrap().set(false);
            assert!(book.offer(request("1"), 1).is_err());
            assert!(book.cancel(&original).is_err());
        }
        let now = if revoked { 1 } else { 100 };
        let end = book.reserved(&original, ticket(&offered), now).unwrap();
        let expected = if revoked {
            OfferOutcome::Ended
        } else {
            OfferOutcome::Expired
        };
        assert!(
            matches!(end.as_slice(),[ConnectionEffect::Durable(Durable::Finished{outcome,readiness:None,..})] if *outcome==expected)
        );
        assert!(book
            .reserved(&original, ticket(&offered), now)
            .unwrap()
            .is_empty());
        assert!(book.expire(&original, 101).is_empty());
        assert_eq!(book.stats().bound_attempts, 0);
        assert_eq!(book.stats().live, 0);
    }
}

#[test]
fn live_binding_revision_and_quota_are_required_before_any_reservation() {
    use std::cell::Cell;
    let mut book = ConnectionBook::with_model(
        crate::RuntimeModel::compiled(),
        4,
        |facts: &Cell<OfferAuthority>, _, _| facts.get(),
    );
    let mut facts = OfferAuthority {
        current: true,
        binding: true,
        capacity: true,
        expected_revision: Some(0),
    };
    book.prepare_bound(spec("1"), Cell::new(facts)).unwrap();
    let key = cid("c-1");
    facts.expected_revision = Some(1);
    for bad in [
        OfferAuthority {
            binding: false,
            ..facts
        },
        OfferAuthority {
            current: false,
            ..facts
        },
        OfferAuthority {
            expected_revision: Some(2),
            ..facts
        },
        OfferAuthority {
            capacity: false,
            ..facts
        },
    ] {
        book.binding(&key).unwrap().set(bad);
        assert!(book.offer(request("1"), 0).is_err());
        assert!(book.get(&key).unwrap().offer.is_none());
    }
    book.binding(&key).unwrap().set(facts);
    let offered = accepted(book.offer(request("1"), 0).unwrap());
    let a = attempt_of(&book.reserved(&oid("op-1"), ticket(&offered), 1).unwrap());
    let core = rid("core-1");
    applied(book.answered(&core, a, answer(1)));
    book.binding(&key).unwrap().set(OfferAuthority {
        current: false,
        ..facts
    });
    assert_eq!(book.ready(&core, a, ready_report(), 5), Observed::Invalid);
    assert_ne!(book.get(&key).unwrap().fact.state, ConnectionState::Ready);
    assert!(matches!(
        book.retire(&key, RetireCause::Revoked).unwrap().as_slice(),
        [ConnectionEffect::Abort { .. }]
    ));
}

#[test]
fn an_old_refusal_never_discards_a_new_attempt_for_the_same_original() {
    let mut book = ConnectionBook::new(1);
    book.prepare(spec("1")).unwrap();
    let first = accepted(book.offer(request("1"), 0).unwrap());
    let op = oid("op-1");
    assert!(book
        .reservation_failed(&op, ticket(&first))
        .unwrap()
        .is_empty());
    let second = accepted(book.offer(request("1"), 1).unwrap());
    assert_ne!(ticket(&first), ticket(&second));
    assert_eq!(
        book.reservation_failed(&op, ticket(&first)),
        Err(ConnectionError::WrongState)
    );
    assert_eq!(
        book.reserved(&op, ticket(&first), 2),
        Err(ConnectionError::WrongState)
    );
    assert_eq!(book.status(&op).unwrap().phase, OfferPhase::Reserving);
    attempt_of(&book.reserved(&op, ticket(&second), 3).unwrap());
    assert!(book.reserved(&op, ticket(&second), 4).unwrap().is_empty());
}

#[test]
fn an_old_commit_never_starts_an_evicted_or_reopened_declaration() {
    let mut book = ConnectionBook::new(1);
    book.prepare(spec("1")).unwrap();
    let first = accepted(book.offer(request("1"), 0).unwrap());
    let op = oid("op-1");
    let a = attempt_of(&book.reserved(&op, ticket(&first), 1).unwrap());
    let core = rid("core-1");
    applied(book.answered(&core, a, answer(1)));
    applied(book.ready(&core, a, ready_report(), 3));
    book.retire(&cid("c-1"), RetireCause::Ended).unwrap();
    applied(book.released(&core, a));
    book.prepare(spec("2")).unwrap();
    book.retire(&cid("c-2"), RetireCause::Ended).unwrap();
    assert!(book.get(&cid("c-1")).is_none());
    for owner in [&mut book, &mut ConnectionBook::new(1)] {
        let mut newer = spec("1");
        newer.generation = 7;
        newer.membership_epoch = 6;
        owner.prepare(newer).unwrap();
        let second = accepted(owner.offer(request("1"), 7).unwrap());
        assert_eq!(
            owner.reserved(&op, ticket(&first), 8),
            Err(ConnectionError::WrongState)
        );
        assert_eq!(owner.stats().bound_attempts, 0);
        assert_eq!(owner.status(&op).unwrap().phase, OfferPhase::Reserving);
        assert!(matches!(
            owner.reserved(&op, ticket(&second), 9).unwrap().as_slice(),
            [ConnectionEffect::Negotiate { generation: 7, .. }]
        ));
    }
}

#[test]
fn readiness_requires_exact_track_bindings_and_replay_requires_current_authority() {
    use std::cell::Cell;
    let mut book = ConnectionBook::with_model(
        crate::RuntimeModel::compiled(),
        1,
        |valid: &Cell<bool>, _, revision| OfferAuthority {
            current: true,
            binding: valid.get(),
            capacity: true,
            expected_revision: Some(revision),
        },
    );
    book.prepare_bound(spec("1"), Cell::new(true)).unwrap();
    let first = accepted(book.offer(request("1"), 0).unwrap());
    let a = attempt_of(&book.reserved(&oid("op-1"), ticket(&first), 1).unwrap());
    let core = rid("core-1");
    applied(book.answered(&core, a, answer(1)));
    let key = cid("c-1");
    book.binding(&key).unwrap().set(false);
    assert_eq!(book.ready(&core, a, ready_report(), 2), Observed::Invalid);
    book.binding(&key).unwrap().set(true);
    let mut stale = ready_report();
    stale.streams[0].stream_generation += 1;
    let mut missing = ready_report();
    missing.streams.clear();
    let mut duplicate = ready_report();
    duplicate.streams.push(duplicate.streams[0].clone());
    for bad in [stale, missing, duplicate] {
        assert_eq!(book.ready(&core, a, bad, 2), Observed::Invalid);
    }
    applied(book.ready(&core, a, ready_report(), 3));
    let before = book.get(&key).unwrap();
    let mut changed = ready_report();
    changed.participant_revision += 1;
    assert_eq!(book.ready(&core, a, changed, 4), Observed::Invalid);
    let mut bad = ready_report();
    bad.stream_revision = 0;
    bad.participant_revision = 0;
    assert_eq!(book.ready(&core, a, bad, 4), Observed::Invalid);
    assert_eq!(book.ready(&core, a, ready_report(), 4), Observed::Duplicate);
    assert!(matches!(
        book.offer(request("1"), 4),
        Ok(OfferAdmit::Replay(_))
    ));
    book.binding(&key).unwrap().set(false);
    assert_eq!(
        book.offer(request("1"), 5),
        Err(ConnectionError::WrongState)
    );
    assert_eq!(book.get(&key).unwrap(), before);
}

fn bound_session() -> (crate::Session, u64) {
    let mut session = crate::Session::new(8);
    session.permit(
        &pid("alice"),
        Some(crate::Permit {
            epoch: 1,
            may_send: true,
            may_receive: true,
        }),
    );
    let generation = session.attach(cid("core-1"), pid("alice")).unwrap();
    (session, generation)
}

fn allowed() -> std::sync::Arc<dyn Fn(u64) -> OfferAuthority + Send + Sync> {
    std::sync::Arc::new(|revision| OfferAuthority {
        current: true,
        binding: true,
        expected_revision: Some(revision),
        capacity: true,
    })
}

#[test]
fn terminal_session_fences_media_but_preserves_each_offer_until_exact_release() {
    let (mut session, generation) = bound_session();
    let active = session
        .accepted_offer(spec("1"), request("1"), generation, allowed())
        .unwrap();
    session.answer_offer(&active, answer(1)).unwrap();
    session.ready_offer(&active, ready_report()).unwrap();
    let second_generation = session.attach(cid("core-2"), pid("alice")).unwrap();
    let pending = session
        .accepted_offer(spec("2"), request("2"), second_generation, allowed())
        .unwrap();
    let (mut other, foreign_generation) = bound_session();
    let foreign = other
        .accepted_offer(spec("1"), request("1"), foreign_generation, allowed())
        .unwrap();

    session.end();
    for id in ["core-1", "core-2"] {
        let attachment = session.attachment(&cid(id)).unwrap();
        assert_eq!(attachment.state, crate::AttachmentState::Retired);
        assert!(!attachment.sends);
    }
    assert!(session.answer_offer(&pending, answer(1)).is_err());
    assert!(
        !session.can_release(),
        "terminal command evicted bound offers"
    );
    assert_eq!(session.release_offer(&foreign), Observed::Stale);
    let retired = applied(session.release_offer(&active));
    assert!(matches!(
        durables(&retired)[..],
        [Durable::Retired {
            fact: ConnectionFact {
                generation: 2,
                revision: 3,
                state: ConnectionState::Retired,
                ..
            },
            ..
        }]
    ));
    assert!(
        !session.can_release(),
        "one pending negotiation still owns its ticket"
    );
    assert_eq!(session.release_offer(&active), Observed::Stale);
    assert!(!session.can_release());
    let abandoned = applied(session.release_offer(&pending));
    assert!(matches!(
        durables(&abandoned)[..],
        [Durable::Finished {
            fact: ConnectionFact {
                generation: 2,
                revision: 2,
                state: ConnectionState::Retired,
                ..
            },
            ..
        }]
    ));
    assert!(session.can_release());
    assert_eq!(session.release_offer(&pending), Observed::Stale);
    assert!(session.can_release());
}

/// The expired reconnect grace asks this deadline before it ends a Session.
#[test]
fn only_a_current_unexpired_offer_defers_reconnect_expiry() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    // The original's credentials and its physical binding are separate proofs.
    for lost in ["credentials", "binding", "deadline", "released"] {
        let (mut session, generation) = bound_session();
        assert_eq!(session.pending_offer_deadline(), None);
        let live = Arc::new((AtomicBool::new(true), AtomicBool::new(true)));
        let proof = live.clone();
        let offer = session
            .accepted_offer(
                spec("1"),
                request("1"),
                generation,
                Arc::new(move |revision| OfferAuthority {
                    current: proof.0.load(Ordering::Relaxed),
                    binding: proof.1.load(Ordering::Relaxed),
                    expected_revision: Some(revision),
                    capacity: true,
                }),
            )
            .unwrap();
        session.at(99);
        assert_eq!(session.pending_offer_deadline(), Some(100), "{lost}");
        match lost {
            "credentials" => live.0.store(false, Ordering::Relaxed),
            "binding" => live.1.store(false, Ordering::Relaxed),
            "deadline" => session.at(100),
            _ => drop(applied(session.release_offer(&offer))),
        }
        assert_eq!(session.pending_offer_deadline(), None, "{lost}");
    }
    // A Session restored by a later process holds no earlier negotiation.
    assert_eq!(bound_session().0.pending_offer_deadline(), None);
}

#[test]
fn session_turn_accepts_only_its_own_offer_before_the_deadline() {
    let (mut a, g) = bound_session();
    let (mut b, g2) = bound_session();
    assert!(a
        .accepted_offer(spec("1"), request("1"), g + 1, allowed())
        .is_err());
    let first = a
        .accepted_offer(spec("1"), request("1"), g, allowed())
        .unwrap();
    let second = b
        .accepted_offer(spec("1"), request("1"), g2, allowed())
        .unwrap();
    assert!(a.answer_offer(&second, answer(1)).is_err());
    assert_eq!(b.release_offer(&first), Observed::Stale);
    assert!(b.ready_offer(&second, ready_report()).is_err());
    b.answer_offer(&second, answer(1)).unwrap();
    b.at(99);
    assert!(matches!(
        b.ready_offer(&second, ready_report()),
        Ok(Durable::Finished {
            outcome: OfferOutcome::Completed,
            ..
        })
    ));
    let closed = applied(b.release_offer(&second));
    assert!(matches!(durables(&closed)[..], [Durable::Retired { .. }]));
    assert_eq!(b.release_offer(&second), Observed::Stale);
    a.answer_offer(&first, answer(1)).unwrap();
    a.at(100);
    assert!(a.ready_offer(&first, ready_report()).is_err());
    let expired = applied(a.release_offer(&first));
    assert!(matches!(
        durables(&expired)[..],
        [Durable::Finished {
            outcome: OfferOutcome::Expired,
            ..
        }]
    ));
}

#[test]
fn a_membership_change_or_retired_attachment_refuses_the_late_activation() {
    for revoke in [true, false] {
        let (mut s, g) = bound_session();
        let accepted = s
            .accepted_offer(spec("1"), request("1"), g, allowed())
            .unwrap();
        s.answer_offer(&accepted, answer(1)).unwrap();
        if revoke {
            s.permit(&pid("alice"), None);
        } else {
            s.detach(&cid("core-1"));
            let retired = s.attachment(&cid("core-1")).unwrap();
            assert_ne!(g, retired.generation);
            assert_eq!(retired.state, crate::AttachmentState::Retired);
            assert_eq!(
                s.attach(cid("core-1"), pid("alice")),
                Err(crate::MoveError::Conflict)
            );
        }
        assert!(s.ready_offer(&accepted, ready_report()).is_err());
        assert!(matches!(s.release_offer(&accepted), Observed::Applied(_)));
        assert_eq!(s.release_offer(&accepted), Observed::Stale);
    }
}

mod replacement;

#[test]
fn remote_driver_loss_is_local_to_one_ticket_and_requires_a_later_join() {
    let (mut session, generation) = bound_session();
    let first = session
        .accepted_offer(spec("1"), request("1"), generation, allowed())
        .unwrap();
    session.answer_offer(&first, answer(1)).unwrap();
    session.ready_offer(&first, ready_report()).unwrap();
    let other_generation = session.attach(cid("core-2"), pid("alice")).unwrap();
    let other = session
        .accepted_offer(spec("2"), request("2"), other_generation, allowed())
        .unwrap();
    let (mut foreign, fg) = bound_session();
    let wrong = foreign
        .accepted_offer(spec("1"), request("1"), fg, allowed())
        .unwrap();
    assert!(session.remote_offer_ended(&wrong, true).is_err());
    assert!(session.remote_offer_ended(&first, false).is_err());
    assert!(session.remote_offer_ended(&other, true).is_err());
    let edge = crate::Edge {
        source: cid("core-1"),
        receiver: cid("core-2"),
        track: crate::TrackId::new("audio").unwrap(),
    };
    assert!(session.subscribe(edge.clone()).unwrap());
    let effects = session.remote_offer_ended(&first, true).unwrap();
    assert!(effects.iter().any(|effect| matches!(effect,
        crate::Effect::FenceRoutes { removed, .. } if removed.contains(&edge))));
    assert!(session.is_fenced(&cid("core-1")));
    assert!(!session.is_fenced(&cid("core-2")));
    assert!(session.subscribe(edge).is_err());
    assert!(session.remote_offer_ended(&first, true).is_err());
    assert_eq!(session.release_offer(&wrong), Observed::Stale);
    let effects = applied(session.release_offer(&first));
    assert!(matches!(
        durables(&effects)[..],
        [Durable::Retired {
            cause: RetireCause::Lost,
            ..
        }]
    ));
    assert_eq!(session.release_offer(&first), Observed::Stale);
    session.answer_offer(&other, answer(1)).unwrap();
    session.ready_offer(&other, ready_report()).unwrap();
}
