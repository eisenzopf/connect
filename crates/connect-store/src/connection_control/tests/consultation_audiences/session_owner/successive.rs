use super::*;

/// A completed handoff supplies only its exact speaking and retained Connections.
/// Keep those physical generations across the next consultation; enroll one new
/// candidate and retire only the first Observer's endpoint.
#[test]
fn rust_session_owner_successor_keeps_live_pair_and_private_content_floors() {
    assert!(successive(Challenge::Complete).is_none());
}

#[test]
fn rust_session_owner_successor_revocation_of_detached_initiator_fences_admission_and_recovery() {
    assert!(successive(Challenge::RevokeInitiator).is_none());
}

enum Challenge {
    Complete,
    RevokeInitiator,
    Restart,
    ReservedRetirement(RetirementPoint),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetirementPoint {
    Prepared,
    Cancelled,
    Started,
    Confirmed,
}

struct RestartCase {
    state: tempfile::TempDir,
    epoch: String,
    credential: String,
    first_owner_credential: String,
    command: TransitionCommand,
    record: String,
}

#[test]
fn rust_session_owner_unreserved_second_handoff_fails_after_its_runtime_dies() {
    use connect_protocol::transitions::{OperationAction, OperationState};
    let c = successive(Challenge::Restart).expect("H2 accepted before reservation");
    // All first-runtime guards, frozen origins, imports and watchers dropped on return.
    let path = c.state.path().join("state.sqlite3");
    // Reopen the preceding on-disk layout. Startup installs the additive index
    // under exclusive ownership before using it to recover this original.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute("DROP INDEX IF EXISTS unreserved_session_handoffs", [])
        .unwrap();
    let server = Store::open(&path, Limits::default()).unwrap();
    assert_ne!(server.runtime_epoch(), c.epoch);
    let read = OperationAction::Get {
        operation_id: c.command.operation_id.clone(),
    };
    let recovered = server
        .execute_operation_action(&c.credential, read.clone())
        .unwrap();
    assert_eq!(recovered.record_id, c.record);
    assert_eq!(
        recovered.state,
        OperationState::Failed,
        "a lost owner cannot resume this unreserved original"
    );
    assert!(recovered.effects.is_empty());
    assert_eq!(
        recovered.problem.as_ref().and_then(|p| p["code"].as_str()),
        Some("runtime-interrupted")
    );
    assert_eq!(server.recover_transition_work(1000).unwrap(), 0);
    let again = server
        .execute_operation_action(&c.credential, read)
        .unwrap();
    assert_eq!(
        (again.record_id, again.revision),
        (c.record, recovered.revision)
    );
}

fn successive(challenge: Challenge) -> Option<RestartCase> {
    let (f, _, _, first, legs) = owner_transfer_fixture();
    super::super::handoff_reads::add_policy(&f, 0);
    for (actor, needed) in [
        (0, vec!["operation.get"]),
        (
            2,
            vec![
                "session.consult",
                "session.observation",
                "operation.cancel",
                "operation.observe",
            ],
        ),
        (
            3,
            vec!["stream.subscribe", "session.handoff", "session.consult"],
        ),
    ] {
        let mut scope = f.store.revalidate(&f.keys[actor]).unwrap().scope;
        scope
            .operations
            .extend(needed.into_iter().map(str::to_owned));
        f.change_fixture()
            .execute(
                "UPDATE credentials SET operations=?2 WHERE id=?1",
                params![
                    &f.keys[actor],
                    serde_json::to_string(&scope.operations).unwrap()
                ],
            )
            .unwrap();
    }
    let _ = f.native_request_for(3, 600, "successor-device-enrollment");
    let writer = f.controlled_conversation_writer(3);
    {
        let db = f.store.connection_with_authority(&writer).unwrap();
        db.execute("UPDATE identities SET kind='human' WHERE id=(SELECT identity_id FROM participants WHERE participant_id=?1)", [&f.pids[3]]).unwrap();
        db.execute(
            "UPDATE participants SET kind='human' WHERE participant_id=?1",
            [&f.pids[3]],
        )
        .unwrap();
    }
    drop(writer);
    let (a, b, r) = (&legs[0], &legs[1], &legs[2]);
    let (_, old, command) = transfer(&f, first.record_id(), &legs, 0);
    let prior_record: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT record_id FROM operations WHERE operation_id=?1",
            [&command.operation_id],
            |v| v.get(0),
        )
        .unwrap();
    let predecessor = |session: &str, primary: &NativeMediaOrigin, retained: &NativeMediaOrigin| {
        let db = f.store.connection().unwrap();
        f.store
            .consultation_predecessor(
                &db,
                session,
                Some(primary.connection_id()),
                retained.connection_id(),
            )
            .unwrap()
            .map(|v| v.record)
    };
    assert_eq!(
        predecessor("session", b, r).as_deref(),
        Some(prior_record.as_str())
    );
    assert!(predecessor("session", a, r).is_none());
    assert!(predecessor("session", r, b).is_none());
    assert!(predecessor("different-session", b, r).is_none());
    let writer = f.controlled_conversation_writer(0);
    f.store
        .connection_with_authority(&writer)
        .unwrap()
        .execute(
            "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1",
            [a.connection_id()],
        )
        .unwrap();
    drop(writer);
    let revision = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT topology_revision FROM sessions WHERE id='session'",
            [],
            |v| v.get(0),
        )
        .unwrap();
    let next = TransitionCommand {
        operation_id: "successive-private".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(b.connection_id().into()),
        expected_revision: revision,
        intent: TransitionIntent::Consult {
            retained_connid: r.connection_id().into(),
            private_participants: vec![f.pids[2].clone(), f.pids[3].clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    f.store
        .admit_transition_command(&f.keys[2], next.clone())
        .unwrap();
    let origin = f
        .store
        .native_consultation_origin(&f.keys[2], next.clone())
        .unwrap();
    let d = candidate_for_actor(&f, &origin, true, "successor-consultant", 3);
    let read = f
        .store
        .try_native_consultation_read(&origin, r, &[b.clone(), d.clone()])
        .unwrap();
    assert_eq!(
        read.predecessor_handoff_record(),
        Some(prior_record.as_str())
    );
    assert!(read
        .media(b.connection_id(), Some(d.connection_id()))
        .is_some());
    assert!(read
        .media(d.connection_id(), Some(b.connection_id()))
        .is_some());
    assert!(read
        .media(r.connection_id(), Some(d.connection_id()))
        .is_none());
    assert!(read
        .media(a.connection_id(), Some(d.connection_id()))
        .is_none());
    let revision = |leg: &NativeMediaOrigin| -> u64 {
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT readiness_json->>'$.stream_revision' FROM connections WHERE id=?1",
                [leg.connection_id()],
                |v| v.get(0),
            )
            .unwrap()
    };
    let (primary, retained, candidate) = (
        b.runtime_connection_id(),
        r.runtime_connection_id(),
        d.runtime_connection_id(),
    );
    let plan = json!({"operation_id":origin.record_id(),"audience_revision":0,"private_connections":[primary,candidate],
        "receivers":{primary:[candidate],candidate:[primary],retained:[]},"activate_muted":candidate,
        "expected_receiver_revisions":{primary:revision(b),retained:revision(r),candidate:revision(&d)}});
    // The ordinary offer custodian watches this exact Presence snapshot across
    // proposal and activation. It never receives media authority from it.
    let observer = Arc::new(second_owner_primary(&f));
    let _observer_connections = observer.retain_packet_observers().unwrap();
    let watch = observer
        .try_register_native_connection_lifetime_snapshot(b.clone())
        .unwrap();
    let _watcher = observer.start_media_authorization_watcher().unwrap();
    let observe = || {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(1);
        loop {
            match watch.observe_original(b) {
                Ok(true) => break,
                Err(e) if e.code == "authority-busy" && std::time::Instant::now() < until => {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                other => panic!("original B lifetime was lost: {other:?}"),
            }
        }
    };
    observe();
    assert_eq!(watch.observe_original(&d).unwrap_err().code, "forbidden");
    let lease = f
        .store
        .prepare_native_consultation(read, plan.clone())
        .unwrap()
        .unwrap();
    let db = f.store.connection().unwrap();
    assert_eq!(
        crate::connection_control::private_consultation::replacement_lineage::floor(
            &db,
            b.connection_id()
        )
        .err()
        .unwrap()
        .code,
        "forbidden"
    );
    drop(db);
    assert!(f
        .store
        .try_native_connection_current(b)
        .expect("preparing C2 must preserve B's original physical lifetime"));
    observe();
    assert!(f.store.try_native_media_read(b, Some(a)).is_err());
    let mut rival = next;
    rival.operation_id = "competing-private".into();
    assert!(f.store.admit_transition_command(&f.keys[2], rival).is_err());
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, mut read) = f.store.begin_native_consultation(lease, read).unwrap();

    let seal = f
        .store
        .seal_native_private_consultation(&attempt, &read)
        .unwrap();
    let codecs =
        std::collections::BTreeSet::from([
            crate::EstablishedRtpFormat::new("audio", "opus").unwrap()
        ]);
    let footprint = crate::EstablishedRtpFootprint {
        target: codecs.clone(),
        source: Some(codecs),
    };
    let held_sql = f.store.connection().unwrap();
    for (target, source) in [(b, &d), (&d, b)] {
        let route = f
            .store
            .stage_native_private_audio(target, Some(source), &mut read, &seal, &footprint, |_| {
                Ok(())
            })
            .unwrap();
        assert!(route.admit().is_ok());
    }
    for forbidden in [a, r] {
        assert!(f
            .store
            .stage_native_private_audio(&d, Some(forbidden), &mut read, &seal, &footprint, |_| Ok(
                ()
            ))
            .is_err());
    }
    drop(held_sql);
    drop(read);
    assert_eq!(
        f.store
            .install_confirmed_native_private_audio(b, Some(&d), &seal, &footprint, |_| Ok(()))
            .err()
            .unwrap()
            .code,
        "forbidden",
        "a staged cut cannot renew as confirmed"
    );
    let revisions = plan["expected_receiver_revisions"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(id, v)| (id.clone(), json!(v.as_u64().unwrap() + 1)))
        .collect::<serde_json::Map<_, _>>();
    let observed = json!({"operation_id":origin.record_id(),"audience_revision":1,"receiver_revisions":revisions,
        "restored":false,"departed_connections":[],"participant_handoff":null,"participant_replacement":null});
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    assert!(f.store.try_native_connection_current(b).unwrap());
    observe();
    // Service promotes the confirmed reciprocal and unary private routes before
    // enrolling the next owner. Both members keep their exact physical origin.
    let unary = crate::EstablishedRtpFootprint {
        target: footprint.target.clone(),
        source: None,
    };
    let mut installed = Vec::new();
    for (target, source) in [(b, Some(&d)), (&d, Some(b)), (b, None), (&d, None)] {
        let formats = if source.is_some() { &footprint } else { &unary };
        let route = f
            .store
            .install_confirmed_native_private_audio(
                target,
                source.map(AsRef::as_ref),
                &seal,
                formats,
                |facts| {
                    assert_eq!(
                        facts.target().runtime_connection_id,
                        target.runtime_connection_id()
                    );
                    assert_eq!(
                        facts
                            .source()
                            .map(|view| view.runtime_connection_id.as_str()),
                        source.map(|src| src.runtime_connection_id())
                    );
                    Ok(())
                },
            )
            .expect("promote the confirmed second private consultation");
        installed.push(route);
    }
    for forbidden in [a, r] {
        assert_eq!(
            f.store
                .install_confirmed_native_private_audio(
                    &d,
                    Some(forbidden),
                    &seal,
                    &footprint,
                    |_| Ok(()),
                )
                .err()
                .unwrap()
                .code,
            "forbidden"
        );
    }
    let held_sql = f.store.connection().unwrap();
    assert!(installed.iter().all(|route| route.admit().is_ok()));
    drop(held_sql);
    if let Challenge::ReservedRetirement(started) = challenge {
        reserved_retirement(
            &f,
            origin.record_id(),
            [b.clone(), d.clone(), r.clone()],
            started,
        );
        return None;
    }
    if matches!(challenge, Challenge::Restart) {
        use connect_protocol::transitions::{OperationAction, OperationState};
        let chosen = [b.clone(), d.clone(), r.clone()];
        let owner = enroll(&f, "session", origin.record_id(), &chosen);
        let second = handoff_command(&f, origin.record_id(), &[b.clone(), r.clone(), d.clone()]);
        admit_owned_handoff_by(&f, &second, 2);
        let admin = Store::open_administration(f.store.path(), Limits::default()).unwrap();
        let borrowed = second_owner_primary(&f);
        assert_eq!(borrowed.runtime_epoch(), f.store.runtime_epoch());
        let mut record = None;
        for handle in [&f.store, &admin, &borrowed] {
            assert_eq!(handle.recover_transition_work(1000).unwrap(), 0);
            let row = handle
                .execute_operation_action(
                    &f.keys[2],
                    OperationAction::Get {
                        operation_id: second.operation_id.clone(),
                    },
                )
                .unwrap();
            assert_eq!(row.state, OperationState::Accepted);
            assert!(row.effects.is_empty() && !owner.published());
            assert!(record.get_or_insert(row.record_id.clone()) == &row.record_id);
        }
        return Some(RestartCase {
            epoch: f.store.runtime_epoch().to_owned(),
            credential: f.keys[2].clone(),
            first_owner_credential: f.keys[0].clone(),
            command: second,
            record: record.unwrap(),
            state: f._dir,
        });
    }
    if matches!(challenge, Challenge::RevokeInitiator) {
        let owner = enroll(
            &f,
            "session",
            origin.record_id(),
            &[b.clone(), d.clone(), r.clone()],
        );
        assert!(owner.eligible());
        let recovery = connect_protocol::transitions::OperationAction::Get {
            operation_id: command.operation_id.clone(),
        };
        assert!(f
            .store
            .execute_operation_action(&f.keys[0], recovery.clone())
            .unwrap()
            .result
            .is_some());
        let writer = f.controlled_conversation_writer(0);
        let db = f.store.connection_with_authority(&writer).unwrap();
        db.execute(
            "UPDATE participants SET active=0 WHERE participant_id=?1",
            [a.participant_id()],
        )
        .unwrap();
        drop(db);
        drop(writer);
        assert!(
            !owner.eligible(),
            "the detached initiator's removal must invalidate pending authority"
        );
        assert_eq!(
            f.store
                .execute_operation_action(&f.keys[0], recovery)
                .unwrap_err()
                .code,
            "forbidden"
        );
        let held = f.controlled_conversation_writer(2);
        f.store.connection_with_authority(&held).unwrap().execute(
            "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1 AND generation=?2",
            params![b.connection_id(),b.generation()]).unwrap();
        drop(held);
        assert!(f.store.try_native_connection_current(b).is_err());
        let until = std::time::Instant::now() + std::time::Duration::from_secs(1);
        loop {
            match watch.observe_original(b) {
                Err(e) if e.code == "forbidden" => break,
                Err(e) if e.code == "authority-busy" && std::time::Instant::now() < until => {
                    std::thread::sleep(std::time::Duration::from_millis(1))
                }
                value => panic!("retired B retained Presence custody: {value:?}"),
            }
        }
        return None;
    }
    let (new_owner, _, second_command) = transfer(
        &f,
        origin.record_id(),
        &[b.clone(), d.clone(), r.clone()],
        2,
    );
    assert!(new_owner.published());
    assert_eq!(
        f.store
            .install_confirmed_native_private_audio(b, Some(&d), &seal, &footprint, |_| Ok(()))
            .err()
            .unwrap()
            .code,
        "forbidden",
        "H2 supersedes its original private consultation"
    );
    observe();
    assert!(f.store.try_native_connection_current(&d).unwrap());
    assert!(f.store.try_native_connection_current(r).unwrap());
    assert!(old
        .with_cut(|| panic!("superseded original re-published"), |_: &()| true)
        .is_err());
    assert_eq!(f.count("native_handoffs"), 2);
    let db = f.store.connection().unwrap();
    let initiator_is_original: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM operation_members m JOIN operations o ON o.record_id=m.operation_record_id
          WHERE o.operation_id=?1 AND m.participant_id=?2 AND m.membership_epoch=?3)",
        params![second_command.operation_id, a.participant_id(), a.membership_epoch()], |r|r.get(0)).unwrap();
    assert!(
        initiator_is_original,
        "the Session initiator retains its authority scope after detaching"
    );
    let history = f
        .store
        .consultation_predecessor(&db, "session", Some(d.connection_id()), r.connection_id())
        .unwrap()
        .unwrap();
    let released: std::collections::BTreeSet<String> =
        serde_json::from_str(&history.released_holds).unwrap();
    assert_eq!(
        released,
        [first.record_id().to_owned(), origin.record_id().to_owned()]
            .into_iter()
            .collect()
    );
    let revision = db
        .query_row(
            "SELECT topology_revision FROM sessions WHERE id='session'",
            [],
            |v| v.get(0),
        )
        .unwrap();
    drop(db);
    let third = TransitionCommand {
        operation_id: "third-private".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(d.connection_id().into()),
        expected_revision: revision,
        intent: TransitionIntent::Consult {
            retained_connid: r.connection_id().into(),
            private_participants: vec![f.pids[3].clone(), f.pids[0].clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    f.store
        .admit_transition_command(&f.keys[3], third.clone())
        .unwrap();
    let mut rival = third;
    rival.operation_id = "contend-third".into();
    assert!(f.store.admit_transition_command(&f.keys[3], rival).is_err());
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM native_private_content_floors WHERE operation_record_id=?1",
                [first.record_id()],
                |v| v.get::<_, usize>(0)
            )
            .unwrap(),
        2
    );
    None
}

#[test]
fn rust_session_owner_reserved_stale_candidate_settles_only_the_exact_unstarted_effect() {
    assert!(successive(Challenge::ReservedRetirement(RetirementPoint::Prepared)).is_none());
}

#[test]
fn rust_session_owner_reserved_stale_candidate_preserves_a_started_effect() {
    assert!(successive(Challenge::ReservedRetirement(RetirementPoint::Started)).is_none());
}

#[test]
fn rust_session_owner_reserved_stale_candidate_preserves_a_cancelled_original() {
    assert!(successive(Challenge::ReservedRetirement(RetirementPoint::Cancelled)).is_none());
}

#[test]
fn rust_session_owner_reserved_stale_candidate_preserves_a_confirmed_original() {
    assert!(successive(Challenge::ReservedRetirement(RetirementPoint::Confirmed)).is_none());
}

fn reserved_retirement(
    f: &Fixture,
    consultation: &str,
    chosen: [Arc<NativeMediaOrigin>; 3],
    point: RetirementPoint,
) {
    use connect_protocol::transitions::{
        EffectState, OperationAction, OperationState, OutgoingDisposition,
    };
    let owner = enroll(f, "session", consultation, &chosen);
    let legs = [chosen[0].clone(), chosen[2].clone(), chosen[1].clone()];
    let command = handoff_command(f, consultation, &legs);
    admit_owned_handoff_by(f, &command, 2);
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(5));
    let origin = f
        .store
        .owned_native_handoff_origin(&f.keys[2], command.clone(), &wait)
        .unwrap();
    let plan = super::super::handoff_custody::plan(f, &legs, &origin, OutgoingDisposition::Observe);
    let authority = owner
        .planning_read(&f.store, &origin, &legs, &wait)
        .unwrap();
    let lease = f
        .store
        .prepare_owned_native_handoff(authority, plan.clone(), &owner)
        .unwrap()
        .unwrap();
    let (_, _, effect) = lease.attempt_binding();
    assert!(
        !f.store
            .refuse_retired_native_handoff_candidate(&lease)
            .unwrap(),
        "live candidate was refused"
    );
    if point == RetirementPoint::Cancelled {
        f.store
            .execute_operation_action(
                &f.keys[2],
                OperationAction::Cancel {
                    operation_id: "cancel-reserved-second-handoff".into(),
                    target_operation_id: command.operation_id.clone(),
                    reason: None,
                },
            )
            .unwrap();
    }
    if matches!(point, RetirementPoint::Started | RetirementPoint::Confirmed) {
        let attempt = loop {
            if let Some((attempt, read)) = f
                .store
                .try_begin_prepared_native_handoff(&lease, lease.expires_at(), &wait, || Ok(()))
                .unwrap()
            {
                drop(read);
                break attempt;
            }
            wait.pause().unwrap();
        };
        if point == RetirementPoint::Confirmed {
            let reservation = lease.session_owner_reservation().unwrap();
            reservation.with_cut(|| (), |_| true).unwrap();
            let observed = super::super::handoff_custody::observation(&legs, &origin, &plan);
            let metadata =
                crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
            let applied = attempt.applied(observed, metadata).unwrap();
            f.store.record_native_handoff_applied(&applied).unwrap();
            f.store.complete_native_handoff(&applied).unwrap().unwrap();
        }
    }
    let held = f.controlled_conversation_writer(3);
    let retired = f.store.connection_with_authority(&held).unwrap().execute(
        "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1 AND generation=?2 AND retired=0",
        params![chosen[1].connection_id(),chosen[1].generation()]).unwrap();
    assert_eq!(retired, 1);
    drop(held);
    // The generic preflight write may only fail an original before its reservation.
    assert!(!f
        .store
        .fail_native_handoff_preflight(&f.keys[2], command.clone(), "forbidden")
        .unwrap());
    let get = || {
        f.store
            .execute_operation_action(
                &f.keys[2],
                OperationAction::Get {
                    operation_id: command.operation_id.clone(),
                },
            )
            .unwrap()
    };
    assert_eq!(
        f.store
            .refuse_retired_native_handoff_candidate(&lease)
            .unwrap(),
        point == RetirementPoint::Prepared
    );
    let settled = get();
    assert!(
        !f.store
            .refuse_retired_native_handoff_candidate(&lease)
            .unwrap(),
        "same sealed result executed twice"
    );
    assert_eq!(get().revision, settled.revision);
    assert_eq!(settled.record_id, origin.record_id());
    assert_eq!(settled.effects.len(), 1);
    assert_eq!(settled.effects[0].id, effect);
    let (state, effect_state, attempts) = match point {
        RetirementPoint::Prepared => {
            assert_eq!(settled.problem.unwrap()["code"], "forbidden");
            (OperationState::Failed, EffectState::Cancelled, 0)
        }
        RetirementPoint::Cancelled => (OperationState::Cancelled, EffectState::Cancelled, 0),
        RetirementPoint::Started => (OperationState::Preparing, EffectState::Submitting, 1),
        RetirementPoint::Confirmed => (OperationState::Completed, EffectState::Confirmed, 1),
    };
    assert_eq!(settled.state, state);
    assert_eq!(
        (
            settled.effects[0].state,
            settled.effects[0].attempt,
            settled.effects[0].submission_generation
        ),
        (effect_state, attempts, attempts)
    );
    assert_eq!(owner.published(), point == RetirementPoint::Confirmed);
}

#[test]
fn rust_session_owner_unpinned_original_is_read_only_across_boot_status_and_replay() {
    use connect_protocol::transitions::{
        OperationAction, OperationState, UNSUPPORTED_ORCHESTRATION_MODEL,
    };

    let c = successive(Challenge::Restart).unwrap();
    let path = c.state.path().join("state.sqlite3");
    let db = rusqlite::Connection::open(&path).unwrap();
    let (raw, revision): (String, u64) = db
        .query_row(
            "SELECT b.data_json,o.revision FROM operations o JOIN operation_observations b
         ON b.source_event_id=o.record_id AND b.operation_record_id=o.record_id
         WHERE b.source='native-session-owner-admission' AND o.record_id=?1",
            [&c.record],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let pin: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(
        pin["model_version"],
        connect_orchestration::compiler::MODEL_VERSION
    );
    assert_eq!(
        pin["model_sha256"],
        connect_orchestration::compiler::MODEL_HASH
    );
    assert_eq!(pin["store_schema_version"], crate::SCHEMA_VERSION);
    // Reconstruct the actual pre-pin admission format on this disposable, offline
    // database. A real historical owner retained only the Session incarnation.
    let (hash, raw) =
        crate::transitions::digest(&json!({"incarnation":pin["incarnation"]})).unwrap();
    db.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER,
        false,
    )
    .unwrap();
    assert_eq!(db.execute("UPDATE operation_observations SET digest=?2,data_json=?3
        WHERE source='native-session-owner-admission' AND source_event_id=?1 AND operation_record_id=?1",
        params![&c.record,hash,raw]).unwrap(),1);
    drop(db);
    for _ in 0..2 {
        let store = Store::open(&path, Limits::default()).unwrap();
        assert_eq!(store.recover_transition_work(1).unwrap(), 0);
        let get = OperationAction::Get {
            operation_id: c.command.operation_id.clone(),
        };
        // H1's owner has a live credential and operation.get, but H2 belongs to a
        // different signer. Its unsupported model must not disclose its existence.
        assert!(store
            .revalidate(&c.first_owner_credential)
            .unwrap()
            .scope
            .operations
            .iter()
            .any(|op| op == "operation.get"));
        let denied = store
            .execute_operation_action(&c.first_owner_credential, get.clone())
            .unwrap_err();
        let absent = store
            .execute_operation_action(
                &c.first_owner_credential,
                OperationAction::Get {
                    operation_id: "absent-cross-model-original".into(),
                },
            )
            .unwrap_err();
        assert_eq!(denied.code, "forbidden");
        assert_eq!(denied.code, absent.code);
        assert_eq!(denied.to_string(), absent.to_string());
        assert!(!denied.to_string().contains(UNSUPPORTED_ORCHESTRATION_MODEL));
        for original in [
            store.execute_operation_action(&c.credential, get).unwrap(),
            store
                .admit_transition_command(&c.credential, c.command.clone())
                .unwrap(),
        ] {
            assert_eq!(original.record_id, c.record);
            assert_eq!(original.state, OperationState::Unknown);
            assert_eq!(original.revision, revision);
            assert!(original.effects.is_empty() && original.result.is_none());
            assert_eq!(
                original.problem.unwrap()["code"],
                UNSUPPORTED_ORCHESTRATION_MODEL
            );
        }
        assert_eq!(
            store
                .execute_operation_action(
                    &c.credential,
                    OperationAction::Cancel {
                        operation_id: "deny-unpinned-cancel".into(),
                        target_operation_id: c.command.operation_id.clone(),
                        reason: None
                    }
                )
                .unwrap_err()
                .code,
            UNSUPPORTED_ORCHESTRATION_MODEL
        );
        assert_eq!(
            store
                .native_session_owner_for_command(&c.credential, &c.command)
                .err()
                .unwrap()
                .code,
            UNSUPPORTED_ORCHESTRATION_MODEL
        );
        assert!(store
            .native_handoff_origin(&c.credential, c.command.clone())
            .is_err());
        assert_eq!(
            store
                .record_transition_evidence(
                    &c.credential,
                    &c.command.operation_id,
                    "unpinned-observation",
                    crate::transitions::EvidenceSource::LocalState,
                    connect_protocol::transitions::ReconcileOutcome::Failed,
                    None
                )
                .unwrap_err()
                .code,
            UNSUPPORTED_ORCHESTRATION_MODEL
        );
        assert!(store.connection().unwrap().execute("DELETE FROM operation_observations WHERE source='native-session-owner-admission' AND source_event_id=?1",[&c.record]).is_err());
        let current:(String,u64,bool,bool) = store.connection().unwrap().query_row(
            "SELECT state,revision,EXISTS(SELECT 1 FROM native_handoffs WHERE operation_record_id=?1),
            EXISTS(SELECT 1 FROM operations WHERE operation_id='deny-unpinned-cancel') FROM operations WHERE record_id=?1",
            [&c.record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        assert_eq!(current, ("accepted".into(), revision, false, false));
    }
}
