//! Controlled Session registrations exercise Store admission with no external media.
use super::*;
#[test]
fn consultation_excludes_retained_remote_and_requires_an_explicit_primary_in_private_audience() {
    let f = Fixture::new();
    let extra = f.store.create_identity("other-consultant").unwrap().id;
    let revision = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .revision;
    let added = f
        .store
        .execute_membership(
            &f.keys[0],
            connect_protocol::membership::MembershipRequest {
                operation_id: "add-other-consultant".into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision,
                change: connect_protocol::membership::MembershipAction::Add {
                    identity_id: extra,
                    kind: connect_protocol::provisioning::IdentityKind::Human,
                    role: "consultant".into(),
                },
            },
        )
        .unwrap();
    let connect_protocol::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!()
    };
    f.republish();
    for (name, private) in [
        (
            "remote-in-private",
            vec![f.parts[0].clone(), f.parts[1].clone()],
        ),
        (
            "primary-not-private",
            vec![f.parts[2].clone(), participant.participant_id],
        ),
    ] {
        let mut request = f.request(name);
        request.connection_id = Some("conn-alice".into());
        let TransitionIntent::Consult {
            private_participants,
            ..
        } = &mut request.intent
        else {
            panic!()
        };
        *private_participants = private;
        assert_eq!(
            f.store
                .admit_transition(&f.keys[0], request)
                .unwrap_err()
                .code,
            "invalid-request"
        );
        f.assert_consultation(name, None);
    }
    let mut request = f.request("private-primary");
    request.connection_id = Some("conn-alice".into());
    assert_eq!(
        f.store.admit_transition(&f.keys[0], request).unwrap().state,
        OperationState::Accepted
    );
}
#[test]
fn consultation_cannot_treat_a_declared_ready_row_as_a_settled_native_retained_route() {
    // The offer has a settled journal result, but the Session owner has
    // not published the retained registration. No route can use it yet.
    let f = Fixture::with_observations(Limits::default(), false, |_, _| {});
    assert!(f.offers[1].current());
    assert_eq!(
        f.store
            .admit_transition(&f.keys[0], f.request("unconfirmed-ready"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    let c = f.store.connection().unwrap();
    assert!(!authority::retained_ready(&c, "conn-bob", "ready", &f.store).unwrap());
    assert!(!authority::retained_ready(&c, "conn-carol", "preparing", &f.store).unwrap());
    drop(c);
    f.assert_consultation("unconfirmed-ready", None);
}

#[test]
fn retirement_with_a_completed_registration_never_restores_the_retained_route() {
    let f = Fixture::new();
    let bob = &f.offers[1];
    assert!(bob.current());
    bob.retire();
    assert!(!bob.current());
    assert!(f.offers[0].current());
    assert_eq!(
        f.store
            .admit_transition(&f.keys[0], f.request("retired-bob"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    f.assert_consultation("retired-bob", None);
}

// Trace the exact admission connection. Include transaction controls, trigger
// programs and failed lookups. The callback never retains SQL arguments.
fn without_sql(c: &mut Connection, check: impl FnOnce(&Connection)) {
    thread_local! {
        static STATEMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
        static STEPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }
    c.trace(Some(|_| STATEMENTS.set(STATEMENTS.get() + 1)));
    c.progress_handler(
        1,
        Some(|| {
            STEPS.set(STEPS.get() + 1);
            false
        }),
    );
    STATEMENTS.set(0);
    STEPS.set(0);
    let start = std::time::Instant::now();
    check(c);
    let elapsed = start.elapsed();
    c.trace(None);
    c.progress_handler(0, None::<fn() -> bool>);
    let observed = (STATEMENTS.get(), STEPS.get());
    eprintln!(
        "mounted authority statements={} vm_progress={} elapsed={elapsed:?}",
        observed.0, observed.1
    );
    assert_eq!(observed, (0, 0));
}

#[test]
fn mounted_missing_connections_and_private_original_refuse_without_sql() {
    let f = Fixture::new();
    let mut c = f.store.connection().unwrap();
    let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
    // Establish the actor, directory, live primary and retained grant before
    // changing only the physical name or the Return's original.
    let mut request = f.request("check-admission");
    request.connection_id = Some("conn-alice".into());
    let actual = authority::admission(&c, &actor, &request, &f.store).unwrap();
    assert_eq!(actual.connections.get("conn-bob"), Some(&1));
    assert_eq!(actual.connections.get("conn-alice"), Some(&1));
    without_sql(&mut c, |c| {
        let check = |r: &TransitionRequest, expected: &str| {
            let result = authority::admission(c, &actor, r, &f.store);
            assert!(result.is_err_and(|e| e.code == expected));
        };
        let mut missing = request.clone();
        missing.connection_id = Some("missing-primary".into());
        check(&missing, "forbidden");
        let mut missing = request.clone();
        let TransitionIntent::Consult {
            retained_connid, ..
        } = &mut missing.intent
        else {
            panic!()
        };
        *retained_connid = "missing-remote".into();
        assert!(!authority::retained_ready(c, retained_connid, "ready", &f.store).unwrap());
        check(&missing, "forbidden");
        request.intent = TransitionIntent::Replace {
            endpoint_id: None,
            candidate_connid: Some("missing-candidate".into()),
            retained_connid: "conn-bob".into(),
            video: None,
        };
        check(&request, "forbidden");
        request.intent = TransitionIntent::ConsultReturn {
            consultation_record_id: "missing-private-original".into(),
            retained_connid: "conn-bob".into(),
        };
        // Whether a talk with that record exists is its state. The actor is no
        // party of one, so it learns nothing and is refused like any outsider.
        check(&request, "forbidden");
    });
}

#[test]
fn mounted_substituted_admission_and_decision_refuse_without_sql() {
    let f = Fixture::new();
    let original = f.admit("consult");
    let decision = f
        .store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel-consult".into(),
                target_operation_id: "consult".into(),
                reason: None,
            },
        )
        .unwrap();
    let mut c = f.store.connection().unwrap();
    let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
    let mut target = rows::by_record(&c, &original.record_id).unwrap();
    let mut link = rows::by_record(&c, &decision.record_id).unwrap();
    without_sql(&mut c, |c| {
        assert_eq!(
            authority::read_step(c, &actor, &link).unwrap().as_deref(),
            Some(original.record_id.as_str())
        );
        assert_eq!(authority::read_step(c, &actor, &target).unwrap(), None);
        target.record.record_id = "absent-original".into();
        link.record.record_id = "absent-decision".into();
        assert!(authority::read_step(c, &actor, &target).is_err_and(|e| e.code == "forbidden"));
        assert!(authority::read_step(c, &actor, &link).is_err_and(|e| e.code == "forbidden"));
        assert!(authority::local_result(c, &actor, &link).is_err_and(|e| e.code == "forbidden"));
    });
}

/// A consultation whose private audience never opens has no worker and no
/// effect. Nobody ends it before its own day is over. After that the first
/// reader finds it failed, and nothing was ever sent for it.
#[test]
fn an_accepted_consultation_that_never_opens_stays_accepted_for_a_day_and_then_fails() {
    use connect_protocol::transitions::MAX_OPERATION_TTL;
    let f = Fixture::new();
    let start = crate::now();
    let clock = crate::test_clock::Clock::at(start);
    let operator = f.store.revalidate(&f.keys[0]).unwrap();
    let long = f
        .store
        .issue(
            &operator.identity_id,
            Scope::operator(),
            start + MAX_OPERATION_TTL + 60,
        )
        .unwrap()
        .id;
    let mut request = f.request("never-opens");
    request.connection_id = Some("conn-alice".into());
    request.expires_at = start + MAX_OPERATION_TTL;
    let first = f.store.admit_transition(&long, request).unwrap();
    assert_eq!(first.state, OperationState::Accepted);
    let read = || {
        f.store
            .execute_operation_action(
                &long,
                OperationAction::Get {
                    operation_id: "never-opens".into(),
                },
            )
            .unwrap()
    };
    clock.set(start + MAX_OPERATION_TTL - 1);
    f.store.recover_transition_work(100).unwrap();
    let last = read();
    assert_eq!(
        (last.state, last.revision),
        (OperationState::Accepted, first.revision)
    );
    clock.set(start + MAX_OPERATION_TTL);
    let ended = read();
    assert_eq!(ended.record_id, first.record_id);
    assert_eq!(ended.state, OperationState::Failed);
    assert!(ended.effects.is_empty());
    assert_eq!(read(), ended);
}
