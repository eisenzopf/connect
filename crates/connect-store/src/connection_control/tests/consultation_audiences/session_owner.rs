//! Controlled Store authorities for two concurrently enrolled Sessions.
//! The receipts model adapter observations and make no physical-media claim.
use super::*;
use crate::changed_rows::Changed as _;
use connect_protocol::transitions::{HoldTreatment, TransitionCommand, TransitionIntent};
mod successive;

fn start_session(f: &Fixture, session: &str) {
    let send = |actor: usize, action, revision| {
        f.store
            .execute(
                &f.keys[actor],
                &Operation::SessionControl {
                    request: Request {
                        operation_id: format!("{session}-membership-{actor}"),
                        conversation_id: f.cid.clone(),
                        session_id: session.to_owned(),
                        by_participant: None,
                        expected_revision: revision,
                        action,
                    },
                },
            )
            .unwrap();
    };
    send(
        0,
        Action::Invite {
            participants: f.pids[1..].to_vec(),
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["opus"]}),
        },
        None,
    );
    for actor in 1..f.keys.len() {
        send(
            actor,
            Action::Accept {
                capabilities: json!({"audio":["opus"]}),
            },
            Some(actor as u64 - 1),
        );
    }
}

fn private_scene(
    f: &Fixture,
    session: &str,
    generation: &str,
    actors: [usize; 3],
) -> (String, Vec<Arc<NativeMediaOrigin>>) {
    let mut sources = Vec::new();
    for actor in actors {
        let mut request = f.request(actor, &format!("{session}-{generation}-leg-{actor}"));
        request.intent.session_id = session.to_owned();
        let signed = crate::PeerAuthorityRequest {
            credentials: vec![f.keys[actor].clone()],
            device: crate::PeerDeviceClaim {
                id: format!("device-{actor}"),
                kind: "desktop".into(),
                platform: "isolated-store-fixture".into(),
            },
            key_id: format!("native-key-{actor}"),
            algorithm: "EdDSA".into(),
            command: crate::PeerCommand::NativeConnectionOffer(request.intent),
        };
        sources.push(consultation_reads::ready_request(f, actor, signed));
    }
    let revision = runtime_session_on(&f.store.connection().unwrap(), session)
        .session
        .topology_revision;
    let command = TransitionCommand {
        operation_id: format!("{session}-{generation}-private"),
        conversation_id: f.cid.clone(),
        session_id: session.to_owned(),
        connection_id: Some(sources[0].connection_id().into()),
        expected_revision: revision,
        intent: TransitionIntent::Consult {
            retained_connid: sources[1].connection_id().into(),
            private_participants: vec![f.pids[actors[0]].clone(), f.pids[actors[2]].clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    f.store
        .admit_transition_command(&f.keys[actors[0]], command.clone())
        .unwrap();
    let origin = f
        .store
        .native_consultation_origin(&f.keys[actors[0]], command)
        .unwrap();
    let candidate = candidate_for_actor(
        f,
        &origin,
        &format!("{session}-{generation}-candidate"),
        actors[2],
    );
    let lease = prepare(f, &sources, &candidate, &origin);
    let plan = lease.plan().unwrap();
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    drop(read);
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
    let writer = f.controlled_conversation_writer(2);
    f.store
        .connection_with_authority(&writer)
        .unwrap()
        .execute(
            "UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id=?1",
            [sources[2].connection_id()],
        )
        .changed();
    (
        origin.record_id().into(),
        vec![sources[0].clone(), candidate, sources[1].clone()],
    )
}

fn enroll(
    f: &Fixture,
    session: &str,
    record: &str,
    sources: &[Arc<NativeMediaOrigin>],
) -> Arc<crate::NativeSessionOwner> {
    f.store
        .install_native_session_owner(
            session,
            record,
            sources[0].connection_id(),
            sources[1].connection_id(),
            sources[2].connection_id(),
            sources,
        )
        .unwrap();
    f.store.native_session_owner(session).unwrap()
}

#[test]
fn rust_session_owner_disjoint_session_writes_preserve_the_other_live_owner() {
    let (f, _, _, consultation, first_sources) = owner_transfer_fixture();
    let first = enroll(&f, "session", consultation.record_id(), &first_sources);
    let sibling = "sibling-session";
    start_session(&f, sibling);
    let (record, second_sources) = private_scene(&f, sibling, "first", [0, 1, 2]);
    let second = enroll(&f, sibling, &record, &second_sources);
    assert!(first.eligible() && second.eligible());
    assert_ne!(first.incarnation(), second.incarnation());
    assert_eq!(first.tenant(), second.tenant());
    assert!(Arc::ptr_eq(
        &first,
        &f.store.native_session_owner("session").unwrap()
    ));
    let writer = f.controlled_conversation_writer(2);
    let c = f.store.connection_with_authority(&writer).unwrap();
    c.execute("UPDATE connections SET readiness_json=json_set(readiness_json,'$.stream_revision',99) WHERE id=?1",
        [second_sources[1].connection_id()]).changed();
    drop(c);
    assert!(
        first.eligible(),
        "a disjoint connection invalidated the first Session owner"
    );
    assert!(
        !second.eligible(),
        "the selected owner survived an incompatible stream revision"
    );
}

#[test]
fn rust_session_owner_only_selected_rtp_ceiling_withdrawals_stop_publication() {
    let (f, second, reservation) = owner_with_committed_consultation(true);
    let second = second.unwrap();
    let held = f.controlled_conversation_writer(2);
    let change = |sql: &str| {
        second
            .connection_with_authority(&held)
            .unwrap()
            .execute(sql, [&f.pids[2]])
            .unwrap();
    };
    change("UPDATE session_presence_capabilities SET capabilities_json=json_insert(capabilities_json,'$.audio[#]','g.711-mu') WHERE session_id='session' AND participant_id=?1");
    change("UPDATE session_presence_capabilities SET capabilities_json=json_remove(capabilities_json,'$.audio[1]') WHERE session_id='session' AND participant_id=?1");
    assert!(
        reservation.current(),
        "changing an unused codec retired the captured handoff"
    );
    change("UPDATE session_presence_capabilities SET capabilities_json=json_remove(capabilities_json,'$.audio[0]') WHERE session_id='session' AND participant_id=?1");
    assert!(
        !reservation.current(),
        "an in-place codec withdrawal reached the old capture"
    );
    assert!(reservation
        .with_cut(
            || panic!("withdrawn codec reached publication"),
            |_: &()| true
        )
        .is_err());
}

fn handoff_command(
    f: &Fixture,
    record: &str,
    legs: &[Arc<NativeMediaOrigin>],
) -> TransitionCommand {
    use connect_protocol::transitions::{OutgoingDisposition, RoleScope};
    let revision = f.runtime_session().session.topology_revision;
    TransitionCommand {
        operation_id: format!("transfer-after-{record}"),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(legs[0].connection_id().into()),
        expected_revision: revision,
        intent: TransitionIntent::Handoff {
            source_participant: legs[0].participant_id().into(),
            target_participant: legs[2].participant_id().into(),
            retained_connid: legs[1].connection_id().into(),
            candidate_connid: Some(legs[2].connection_id().into()),
            outgoing: OutgoingDisposition::Observe,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: [
            ("policy_ref".into(), json!(legs[2].offer_record_id())),
            ("consultation_record_id".into(), json!(record)),
        ]
        .into_iter()
        .collect(),
    }
}

fn transfer(
    f: &Fixture,
    record: &str,
    chosen: &[Arc<NativeMediaOrigin>],
    actor: usize,
) -> (
    Arc<crate::NativeSessionOwner>,
    crate::NativeSessionReservation,
    TransitionCommand,
) {
    use connect_protocol::transitions::{OperationState, OutgoingDisposition};
    let owner = enroll(f, "session", record, chosen);
    let legs = [chosen[0].clone(), chosen[2].clone(), chosen[1].clone()];
    let command = handoff_command(f, record, &legs);
    admit_owned_handoff_by(f, &command, actor);
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(3));
    let origin = f
        .store
        .owned_native_handoff_origin(&f.keys[actor], command.clone(), &wait)
        .unwrap();
    let plan = super::super::handoff_custody::plan(f, &legs, &origin, OutgoingDisposition::Observe);
    let read = owner
        .planning_read(&f.store, &origin, &legs, &wait)
        .unwrap();
    let lease = f
        .store
        .prepare_owned_native_handoff(read, plan.clone(), &owner)
        .unwrap()
        .unwrap();
    let reservation = lease.session_owner_reservation().unwrap().clone();
    // The same prepared lease can encounter a busy pre-entry writer while
    // the physical-presence watcher refreshes its captured interval. Mirror the
    // server's retry boundary: one deadline, one dispatch, one durable attempt.
    let mut issued = 0;
    let (attempt, read) = loop {
        let turn = f
            .store
            .try_begin_prepared_native_handoff(&lease, lease.expires_at(), &wait, || {
                issued += 1;
                Ok(())
            })
            .unwrap();
        if let Some(started) = turn {
            break started;
        }
        assert_eq!(issued, 0);
        wait.pause().unwrap();
    };
    assert_eq!(issued, 1);
    drop(read);
    reservation.with_cut(|| (), |_| true).unwrap();
    let db = f.store.connection().unwrap();
    let premature = f.store.consultation_predecessor(
        &db,
        "session",
        Some(chosen[1].connection_id()),
        chosen[2].connection_id(),
    );
    assert_eq!(
        premature.err().unwrap().code,
        "forbidden",
        "a physical cut cannot replace a confirmed receipt"
    );
    drop(db);
    let observed = super::super::handoff_custody::observation(&legs, &origin, &plan);
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    f.store.record_native_handoff_applied(&receipt).unwrap();
    let settled = f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    assert_eq!(settled.state, OperationState::Completed);
    (owner, reservation, command)
}

/// Two completed consultation and handoff originals in one Session, with the
/// incoming member originating the return transfer. New physical attachments
/// are modeled by coordinated close and setup, as in the other Store fixtures.
#[test]
fn rust_session_owner_successive_consultations_fence_the_preceding_handoff_incarnation() {
    let (f, _, _, consultation, first_sources) = owner_transfer_fixture();
    super::super::handoff_reads::add_policy(&f, 0);
    // The incoming speaker originates the second consultation and later observes.
    let mut scope = f.store.revalidate(&f.keys[2]).unwrap().scope;
    scope
        .operations
        .extend(["session.consult".into(), "session.observation".into()]);
    f.change_fixture()
        .execute(
            "UPDATE credentials SET operations=?2 WHERE id=?1",
            params![
                &f.keys[2],
                serde_json::to_string(&scope.operations).unwrap()
            ],
        )
        .changed();
    let (first, old, first_command) = transfer(&f, consultation.record_id(), &first_sources, 0);
    {
        let held = f.controlled_conversation_writer(0);
        let mut db = f.store.connection_with_authority(&held).unwrap();
        let tx = db.transaction().unwrap();
        tx.execute("UPDATE native_connection_lifetimes SET retired=1 WHERE connection_id IN (SELECT id FROM connections WHERE session_id='session')",[]).changed();
        tx.execute("UPDATE connections SET state='retired',revision=revision+1 WHERE session_id='session' AND state IN ('active','ready')",[]).changed();
        tx.commit().unwrap();
    }
    let (second_record, second_sources) = private_scene(&f, "session", "return", [2, 1, 0]);
    let (second, _, _) = transfer(&f, &second_record, &second_sources, 2);
    assert_ne!(first.incarnation(), second.incarnation());
    assert!(first.published() && second.published());
    assert!(old
        .with_cut(
            || panic!("previous original republished through its successor"),
            |_: &()| true
        )
        .is_err());
    assert_eq!(
        f.store
            .native_session_owner_for_command(&f.keys[0], &first_command)
            .err()
            .unwrap()
            .code,
        "reconciliation-required"
    );
    assert_eq!(f.count("native_handoffs"), 2);
}
