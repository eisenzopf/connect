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
