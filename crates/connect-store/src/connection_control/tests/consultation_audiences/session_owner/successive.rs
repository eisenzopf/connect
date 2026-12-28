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

/// The asking speaker's own Connection was once a private invitation. Only the
/// handoff that gave them the call makes them public, so their return depends
/// on it.
#[test]
fn rust_session_owner_successor_returns_to_the_caller_it_took_over() {
    assert!(successive(Challenge::Return).is_none());
}

enum Challenge {
    Complete,
    Return,
    RevokeInitiator,
    Restart,
    RestartUnpinned,
    ReservedRetirement(RetirementPoint),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetirementPoint {
    /// The candidate ends.
    Prepared,
    /// Only the caller ends.
    Caller,
    /// Only the current agent ends.
    Agent,
    /// The requester's grant is revoked. Nobody disconnects.
    Requester,
    Cancelled,
    Started,
    Confirmed,
}

struct RestartCase {
    state: tempfile::TempDir,
    saved: crate::connection_control::tests::native_stream_authority::signal_fixture::SavedSessions,
    admin: String,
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
    let server = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    assert_ne!(server.runtime_epoch(), c.epoch);
    let _host = server.restored_session_host_for_test(c.saved, &c.admin);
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
    // Both future consultants have to be human at provisioning. Changing
    // their kind after enrollment would no longer exercise the same grant.
    let f = Fixture::with_identity_kinds(
        vec!["audio".into(), "video".into()],
        [IdentityKind::Ai, IdentityKind::Human, IdentityKind::Human],
    );
    let (f, sources, intent, _) = consultation_reads::fixture_sources(f, true, 3);
    let (f, sources, candidate, first, controller) = prepare_private_fixture(f, sources, intent);
    let (receipt, ()) = establish(&f, &sources, &candidate, &first, |_, _, _, _, _| ());
    let (f, _, _, first, legs) =
        finish_first_consultation((f, sources, candidate, first, controller, receipt));
    f.engage_session();
    super::super::handoff_reads::add_policy(&f, 0);
    for (actor, needed) in [
        (0, vec!["operation.get"]),
        (
            2,
            vec![
                "session.consult",
                "session.consult.return",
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
        f.set_operations(&f.keys[actor], &scope.operations);
    }
    let _ = f.native_request_for(3, 600, "successor-device-enrollment");
    let (a, b, r) = (&legs[0], &legs[1], &legs[2]);
    let (_, old, command) = transfer(&f, first.record_id(), &legs, 0);
    let prior_record = f
        .store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Get {
                operation_id: command.operation_id.clone(),
            },
        )
        .unwrap()
        .record_id;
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
    f.retire_offer(a);
    let revision = runtime_session_on(&f.store.connection().unwrap(), "session")
        .session
        .topology_revision;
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
    let d = candidate_for_actor(&f, &origin, "successor-consultant", 3);
    // A read is valid for five seconds, so each use takes its own.
    let fresh_read = || {
        f.store
            .try_native_consultation_read(&origin, r, &[b.clone(), d.clone()])
            .unwrap()
    };
    let read = fresh_read();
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
    drop(read);
    let revision = |leg: &NativeMediaOrigin| -> u64 {
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT connect_observed_stream_v1(id,generation,observed_runtime_id,json_extract(readiness_json,'$.stream_revision')) FROM current_native_connections WHERE id=?1",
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
    // The lifetime watcher publishes asynchronously after authority release.
    // Arm its own notification before each read, using one absolute timeout.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let observe_until_settled = || {
        runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                loop {
                    let changed = watch.changes();
                    match watch.observe_original(b) {
                        Err(e) if e.code == "authority-busy" => changed.await,
                        result => break result,
                    }
                }
            })
            .await
            .expect("original B lifetime remained unsettled")
        })
    };
    let observe = || assert!(observe_until_settled().unwrap());
    observe();
    assert_eq!(watch.observe_original(&d).unwrap_err().code, "forbidden");
    let lease = f
        .store
        .prepare_native_consultation(fresh_read(), plan.clone())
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
    f.store.complete_native_consultation(&receipt).unwrap();
    assert!(f.store.try_native_connection_current(b).unwrap());
    assert!(
        !crate::transitions::private_execution::floor::returned_after(
            &f.store.connection().unwrap(),
            r.connection_id(),
            &prior_record
        )
        .unwrap(),
        "this private talk has not returned"
    );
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
    if matches!(challenge, Challenge::Return) {
        drop(installed);
        returned(&f, origin.record_id(), [b, r, &d]);
        assert!(
            crate::transitions::private_execution::floor::returned_after(
                &f.store.connection().unwrap(),
                r.connection_id(),
                &prior_record
            )
            .unwrap()
        );
        return None;
    }
    if let Challenge::ReservedRetirement(started) = challenge {
        reserved_retirement(
            &f,
            origin.record_id(),
            [b.clone(), d.clone(), r.clone()],
            started,
        );
        return None;
    }
    if matches!(challenge, Challenge::Restart | Challenge::RestartUnpinned) {
        use connect_protocol::transitions::{OperationAction, OperationState};
        let chosen = [b.clone(), d.clone(), r.clone()];
        let owner = enroll(&f, "session", origin.record_id(), &chosen);
        let second = handoff_command(&f, origin.record_id(), &[b.clone(), r.clone(), d.clone()]);
        let admit = || admit_owned_handoff_by(&f, &second, 2);
        let expected = if matches!(challenge, Challenge::RestartUnpinned) {
            crate::transitions::handoff_control::unpinned_fixture::admit(
                &second.operation_id,
                admit,
            );
            OperationState::Unknown
        } else {
            admit();
            OperationState::Accepted
        };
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
            assert_eq!(row.state, expected);
            assert!(row.effects.is_empty() && !owner.published());
            assert!(record.get_or_insert(row.record_id.clone()) == &row.record_id);
        }
        let epoch = f.store.runtime_epoch().to_owned();
        drop((
            admin,
            borrowed,
            f.offers,
            f.packet_scope,
            f.signal_writer,
            f.store,
        ));
        return Some(RestartCase {
            epoch,
            saved: f._session_host.unwrap().stop_for_restart(),
            admin: f.admin,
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
        assert_eq!(f.remove_member(0).participant_id, a.participant_id());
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
        // This fixture has no conversation owner to publish the roster without
        // the removed member. Its refusal ends the wait of those who remain.
        f.store.refuse_awaited_rosters(&f.cid, None).unwrap();
        f.retire_offer(b);
        assert!(f.store.try_native_connection_current(b).is_err());
        assert_eq!(observe_until_settled().unwrap_err().code, "forbidden");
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
        "SELECT EXISTS(SELECT 1 FROM handoff_members m JOIN handoff_operations o ON o.record_id=m.operation_record_id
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
    let revision = runtime_session_on(&db, "session").session.topology_revision;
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

/// Return the second talk. Its ports are the asking speaker, the caller and the
/// newly invited colleague.
fn returned(f: &Fixture, consultation: &str, ports: [&Arc<NativeMediaOrigin>; 3]) {
    use super::super::consultation_returns;
    let sources = ports.map(Arc::clone);
    let [speaker, caller, invited] = &sources;
    let command = TransitionCommand {
        operation_id: "return-successor".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(speaker.connection_id().into()),
        expected_revision: f.runtime_session().session.topology_revision,
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: consultation.into(),
            retained_connid: caller.connection_id().into(),
        },
        payload_extensions: Default::default(),
    };
    f.store
        .admit_transition_command(&f.keys[2], command.clone())
        .unwrap();
    let origin = f
        .store
        .native_consultation_return_origin(&f.keys[2], command)
        .unwrap();
    let plan = consultation_returns::return_plan(f, &origin, &sources);
    let read = f
        .store
        .try_native_return_read(&origin, &sources, &[])
        .unwrap();
    let lease = f
        .store
        .prepare_native_consultation_return(read, plan.clone())
        .unwrap()
        .unwrap();
    let read = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, held) = f
        .store
        .begin_native_consultation_return(lease, read)
        .unwrap();
    let audio =
        std::collections::BTreeSet::from([
            crate::EstablishedRtpFormat::new("audio", "opus").unwrap()
        ]);
    let route = |target: &Arc<NativeMediaOrigin>, source: Option<&Arc<NativeMediaOrigin>>| {
        crate::NativeEstablishedRouteRequest {
            target: target.clone(),
            footprint: crate::EstablishedRtpFootprint {
                target: audio.clone(),
                source: source.map(|_| audio.clone()),
            },
            source: source.cloned(),
        }
    };
    for refused in [route(speaker, Some(invited)), route(invited, Some(caller))] {
        assert!(f
            .store
            .stage_native_private_return_rtp(&held, vec![refused])
            .is_err());
    }
    let routes = f
        .store
        .stage_native_private_return_rtp(
            &held,
            vec![
                route(speaker, None),
                route(speaker, Some(caller)),
                route(caller, Some(speaker)),
            ],
        )
        .expect("the handoff made the asking speaker public")
        .into_iter()
        .map(|permit| permit.into_binding(()))
        .collect::<Vec<_>>();
    drop(held);
    let observed = consultation_returns::observation(&plan);
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    f.store
        .record_native_consultation_return_applied(&receipt)
        .unwrap();
    assert!(routes.iter().all(|route| route.admit().is_ok()));
}

#[test]
fn rust_session_owner_reserved_stale_candidate_settles_only_the_exact_unstarted_effect() {
    assert!(successive(Challenge::ReservedRetirement(RetirementPoint::Prepared)).is_none());
}

#[test]
fn rust_session_owner_reserved_handoff_ends_with_the_caller() {
    assert!(successive(Challenge::ReservedRetirement(RetirementPoint::Caller)).is_none());
}

#[test]
fn rust_session_owner_reserved_handoff_ends_with_the_current_agent() {
    assert!(successive(Challenge::ReservedRetirement(RetirementPoint::Agent)).is_none());
}

#[test]
fn rust_session_owner_reserved_handoff_ends_with_the_requesters_permission() {
    assert!(successive(Challenge::ReservedRetirement(RetirementPoint::Requester)).is_none());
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

/// A handoff that is reserved on the Session's owner and has not started.
pub(super) struct Reserved {
    /// The current agent, the caller and the candidate.
    pub(super) legs: [Arc<NativeMediaOrigin>; 3],
    pub(super) command: TransitionCommand,
    origin: crate::NativeHandoffOrigin,
    plan: Value,
    pub(super) lease: crate::NativeHandoffLease,
    owner: Arc<crate::NativeSessionOwner>,
}

impl Reserved {
    pub(super) fn new(
        f: &Fixture,
        consultation: &str,
        chosen: &[Arc<NativeMediaOrigin>; 3],
        requester: usize,
        wait: &crate::AuthorityWait,
    ) -> Self {
        let owner = enroll(f, "session", consultation, chosen);
        let legs = [chosen[0].clone(), chosen[2].clone(), chosen[1].clone()];
        let command = handoff_command(f, consultation, &legs);
        admit_owned_handoff_by(f, &command, requester);
        let origin = f
            .store
            .owned_native_handoff_origin(&f.keys[requester], command.clone(), wait)
            .unwrap();
        let disposition = connect_protocol::transitions::OutgoingDisposition::Observe;
        let plan = super::super::handoff_custody::plan_with(
            f,
            &legs,
            &origin,
            disposition,
            owner.receiver_revisions_for_test(),
            false,
        );
        let authority = owner.planning_read(&f.store, &origin, &legs, wait).unwrap();
        let lease = f
            .store
            .prepare_owned_native_handoff(authority, plan.clone(), &owner)
            .unwrap()
            .unwrap();
        Self {
            legs,
            command,
            origin,
            plan,
            lease,
            owner,
        }
    }
    pub(super) fn begin(
        &self,
        f: &Fixture,
        wait: &crate::AuthorityWait,
    ) -> crate::NativeHandoffAttempt {
        let signal = f.store.authority.release_signal();
        loop {
            let seen = signal.seen();
            if let Some((attempt, read)) = f
                .store
                .try_begin_prepared_native_handoff(
                    &self.lease,
                    self.lease.expires_at(),
                    wait,
                    || Ok(()),
                )
                .unwrap()
            {
                drop(read);
                return attempt;
            }
            wait.block(signal, seen).unwrap();
        }
    }
    /// The physical switch and its record.
    pub(super) fn confirm(&self, f: &Fixture, attempt: crate::NativeHandoffAttempt) {
        let reservation = self.lease.session_owner_reservation().unwrap();
        reservation.with_cut(|| (), |_| true).unwrap();
        let observed =
            super::super::handoff_custody::observation(&self.legs, &self.origin, &self.plan);
        let metadata =
            crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
        let applied = attempt.applied(observed, metadata).unwrap();
        f.store.record_native_handoff_applied(&applied).unwrap();
        f.store.complete_native_handoff(&applied).unwrap().unwrap();
    }
}

fn reserved_retirement(
    f: &Fixture,
    consultation: &str,
    chosen: [Arc<NativeMediaOrigin>; 3],
    point: RetirementPoint,
) {
    use connect_protocol::transitions::{EffectState, OperationAction, OperationState};
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(5));
    let reserved = Reserved::new(f, consultation, &chosen, 2, &wait);
    let Reserved {
        command,
        origin,
        lease,
        owner,
        ..
    } = &reserved;
    let (_, _, effect) = lease.attempt_binding();
    assert!(
        !f.store.refuse_withdrawn_native_handoff(lease).unwrap(),
        "an intact reservation was refused"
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
        let attempt = reserved.begin(f, &wait);
        if point == RetirementPoint::Confirmed {
            reserved.confirm(f, attempt);
        }
    }
    // The issued cut fences traffic until its physical outcome is known.
    let live = f.store.try_native_connection_current(&chosen[1]);
    if point == RetirementPoint::Started {
        assert_eq!(live.unwrap_err().code, "handoff-pending");
    } else {
        assert!(live.unwrap());
    }
    let mut key = f.keys[2].clone();
    if point == RetirementPoint::Requester {
        // A second grant of the same person can still read the original.
        let current = f.store.revalidate(&key).unwrap();
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("session.handoff".into());
        let fresh = f
            .store
            .issue(&current.identity_id, scope, crate::now() + 600)
            .unwrap()
            .id;
        let admin = f.store.revalidate(&f.admin).unwrap();
        f.store.revoke(&admin, &key).unwrap();
        key = fresh;
    } else {
        let ended = match point {
            RetirementPoint::Caller => &chosen[2],
            RetirementPoint::Agent => &chosen[0],
            _ => &chosen[1],
        };
        f.retire_offer(ended);
        match f.store.try_native_connection_current(ended) {
            Ok(live) => assert!(!live),
            Err(e) => assert!(matches!(e.code.as_str(), "forbidden" | "handoff-pending")),
        }
        // The generic preflight write may only fail an original before its reservation.
        assert!(!f
            .store
            .fail_native_handoff_preflight(&key, command.clone(), "forbidden")
            .unwrap());
    }
    let withdrawn = matches!(
        point,
        RetirementPoint::Prepared
            | RetirementPoint::Caller
            | RetirementPoint::Agent
            | RetirementPoint::Requester
    );
    let get = || {
        f.store
            .execute_operation_action(
                &key,
                OperationAction::Get {
                    operation_id: command.operation_id.clone(),
                },
            )
            .unwrap()
    };
    assert_eq!(
        f.store.refuse_withdrawn_native_handoff(lease).unwrap(),
        withdrawn
    );
    let settled = get();
    assert!(
        !f.store.refuse_withdrawn_native_handoff(lease).unwrap(),
        "same sealed result executed twice"
    );
    assert_eq!(get().revision, settled.revision);
    assert_eq!(settled.record_id, origin.record_id());
    assert_eq!(settled.effects.len(), 1);
    assert_eq!(settled.effects[0].id, effect);
    let (state, effect_state, attempts) = match point {
        _ if withdrawn => {
            assert_eq!(settled.problem.unwrap()["code"], "forbidden");
            (OperationState::Failed, EffectState::Cancelled, 0)
        }
        RetirementPoint::Cancelled => (OperationState::Cancelled, EffectState::Cancelled, 0),
        RetirementPoint::Started => (OperationState::Preparing, EffectState::Submitting, 1),
        _ => (OperationState::Completed, EffectState::Confirmed, 1),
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

    use crate::runtime_membership::topology::attempts::control;
    use connect_durable::session_journal::SUBJECT_NATIVE_CONTROL;

    let c = successive(Challenge::RestartUnpinned).unwrap();
    let path = c.state.path().join("state.sqlite3");
    // Read the original bytes from the closed installation. Both restarts must
    // keep this exact signed admission and its revision without appending a
    // cancellation, observation, or recovery decision.
    let facts = |db: &rusqlite::Connection| {
        let mut query = db.prepare(
            "SELECT seq,revision,body FROM durable_journal_facts WHERE subject_kind=?1 ORDER BY seq",
        ).unwrap();
        query
            .query_map([SUBJECT_NATIVE_CONTROL], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, u64>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let (sealed, revision) = {
        let db = rusqlite::Connection::open_with_flags(
            &path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let revision: u64 = db.query_row(
            "SELECT revision FROM durable_journal_facts WHERE subject_kind=?1 AND mutation_id=?2",
            params![SUBJECT_NATIVE_CONTROL, c.command.operation_id], |row| row.get(0),
        ).unwrap();
        assert_eq!(revision, 1);
        (facts(&db), revision)
    };
    let mut saved = c.saved;
    for _ in 0..2 {
        let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        assert_ne!(store.runtime_epoch(), c.epoch);
        let host = store.restored_session_host_for_test(saved, &c.admin);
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
        {
            let db = store.connection().unwrap();
            let original = control::row(&db, &c.record, true).unwrap().unwrap();
            assert!(original.unsupported_handoff_model);
            assert!(!original.native_handoff && !original.record.cancel_requested);
            assert_eq!(original.record.state, OperationState::Accepted);
            assert_eq!(original.record.revision, revision);
            assert_eq!(original.record.causal_event_ids.len(), 1);
            assert!(control::find(
                &db,
                &original.tenant,
                &original.owner,
                "deny-unpinned-cancel"
            )
            .unwrap()
            .is_none());
            let admission = control::admission(&db, &c.record).unwrap().unwrap();
            let (hash, raw) = admission.model.as_ref().unwrap();
            let binding: serde_json::Value = serde_json::from_str(raw).unwrap();
            let incarnation = binding["incarnation"].as_str().unwrap();
            assert!(!incarnation.is_empty());
            assert_eq!(binding, json!({"incarnation": incarnation}));
            assert_eq!(
                &crate::transitions::digest(&binding).unwrap(),
                &(hash.clone(), raw.clone())
            );
            // The installed admission projection is read-only. Match the
            // actual model before challenging its immutability.
            let projected: String = db.query_row(
                "SELECT data_json FROM handoff_admissions
                 WHERE source='native-session-owner-admission' AND source_event_id=?1 AND operation_record_id=?1",
                [&c.record], |r| r.get(0),
            ).unwrap();
            assert_eq!(&projected, raw);
            assert!(db.execute(
                "DELETE FROM handoff_admissions WHERE source='native-session-owner-admission' AND source_event_id=?1",
                [&c.record],
            ).is_err());
            assert_eq!(facts(&db), sealed);
        }
        drop(store);
        saved = host.stop_for_restart();
    }
}
