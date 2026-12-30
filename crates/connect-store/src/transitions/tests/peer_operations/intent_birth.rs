//! Exact current source births; no Core/remote-media qualification is inferred.
use super::*;

fn endpoint(f: &Fixture, id: &str) -> TransitionCommand {
    let mut r = f.request(id);
    r.connection_id = Some("conn-alice".into());
    r.intent = TransitionIntent::Replace {
        retained_connid: "conn-bob".into(),
        endpoint_id: Some(replacement_endpoint(f)),
        candidate_connid: None,
        video: None,
    };
    transition_command(r)
}
fn read(f: &Fixture) -> Arc<crate::AuthorityGuardSet> {
    let scopes = {
        let c = f.store.connection().unwrap();
        crate::authority_admission::conversation_scopes(&c, &f.cid, AuthorityMode::Read).unwrap()
    };
    f.store
        .acquire_authority(&scopes, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap()
}

// Accepted intent replay requires the real replacement owner and two live
// Core connections. See connect-server/tests/behaviour/peer_operations.rs.

#[test]
fn intent_no_started_boundary_is_exactly_noop_but_actual_loss_requires_writer() {
    let f = Fixture::new();
    let command = endpoint(&f, "intent-noop-witness");
    {
        let c = f.store.connection().unwrap();
        assert!(!crate::session_reconnect::connected_now(&c, &f.store, &f.sid).unwrap());
        assert!(
            crate::session_participant_lifecycle::reconcile_is_unchanged(&c, &f.store, &f.sid)
                .unwrap()
        );
        let before = c.total_changes();
        crate::session_participant_lifecycle::reconcile(&c, &f.store, &f.cid, &f.sid, None)
            .unwrap();
        assert_eq!(c.total_changes(), before);
    }
    pending_appearance_change(&f, command, true);
}

pub(super) fn controller(f: &Fixture, command: &TransitionCommand) -> crate::RuntimeController {
    let TransitionIntent::Replace {
        endpoint_id: Some(id),
        ..
    } = &command.intent
    else {
        panic!()
    };
    let metadata = f.store.credential_metadata(&f.keys[0]).unwrap();
    crate::RuntimeController {
        source: f.offers[0].origin().clone().into(),
        retained: f.offers[1].origin().clone().into(),
        target: f.store.endpoint_directory().unwrap().verified(id).unwrap(),
        candidate: None,
        tenant: metadata.tenant_id,
        durable_keys: metadata.durable_keys.unwrap(),
        initiator: f.ids[0].clone(),
        retained_owner: f.ids[1].clone(),
    }
}

// The Session owner publishes loss and departure. No adapter SQL transaction
// can synthesize those facts. Hold the old audience until the actual writer
// queues, then check both the refusal and withdrawal of its old generation.
fn pending_appearance_change(f: &Fixture, command: TransitionCommand, loss: bool) {
    let mut signed = request(f, get("unused"));
    signed.command = PeerCommand::Transition(command.clone());
    let pair = controller(f, &command);
    let packet = read(f);
    let proof = f
        .store
        .admit_runtime_controller_peer(&signed, &AuthorityWait::new(Duration::from_secs(1)), &pair)
        .unwrap();
    let actor = f.store.revalidate(&f.keys[0]).unwrap();
    let generation = f
        .store
        .runtime_controller_membership(&actor, &command, &pair)
        .unwrap();
    assert!(generation.current() && proof.current());
    let mut roster = f
        ._session_host
        .as_ref()
        .unwrap()
        .roster_before_removal(&f.keys[0], &f.cid, &f.sid);
    roster.session.revision += 1;
    if loss {
        roster.reconnect_deadline = Some(chrono::Utc::now().timestamp_millis() + 30_000);
    } else {
        roster.session.topology_revision += 1;
        // Retain the departed Participant's historical identity and epoch.
        let member = roster
            .members
            .iter_mut()
            .find(|m| m.member.participant_id == f.parts[2])
            .unwrap();
        member.state = "removed".into();
        member.member.active = false;
    }
    let scope = AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap();
    std::thread::scope(|threads| {
        let (queued, observed) = std::sync::mpsc::channel();
        let pending = threads.spawn(move || {
            let _writer = crate::authority_fences::with_waited_lock_probe(
                move || queued.send(()).unwrap(),
                || {
                    f.store
                        .acquire_authority(&[scope], &AuthorityWait::new(Duration::from_secs(2)))
                },
            )
            .unwrap();
            f.offers[if loss { 1 } else { 2 }].retire();
            f.store.publish_runtime_roster(roster).unwrap();
        });
        observed.recv_timeout(Duration::from_secs(1)).unwrap();
        let refusal = f.store.admit_runtime_controller_peer(
            &signed,
            &AuthorityWait::new(Duration::from_millis(30)),
            &pair,
        );
        assert_eq!(refusal.unwrap_err().code, "authority-busy");
        assert!(generation.current() && proof.current());
        drop(proof);
        drop(packet);
        pending.join().unwrap();
    });
    assert!(!generation.current());
    assert!(!f.offers[if loss { 1 } else { 2 }].current());
    if loss {
        assert!(f
            .store
            .runtime_controller_membership(&actor, &command, &pair)
            .is_err());
    }
    let c = f.store.connection().unwrap();
    assert!(
        rows::find(&c, "tnt_default", &f.ids[0], &command.operation_id)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM operations WHERE operation_id=?1",
            [&command.operation_id],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
}

#[test]
fn intent_birth_permit_rejects_foreign_unit_forged_rows_and_unique_victims() {
    let f = Fixture::new();
    let command = endpoint(&f, "intent-permit-bound");
    let request = command.with_expiry(crate::now() + 300);
    let TransitionIntent::Replace {
        endpoint_id: Some(endpoint),
        ..
    } = &request.intent
    else {
        panic!()
    };
    let victim = f.admit("original-member-victim");
    let proof = read(&f);
    let (foreign, other) = {
        let other = Fixture::new();
        let foreign = read(&other);
        (foreign, other)
    };
    let record = "opr_intent_permit_bound";
    let mut c = f.store.connection().unwrap();
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    assert!(f
        .store
        .authority_writer_boundary
        .replacement_intent_birth(&f.store, &tx, &foreign, &f.keys[0], &request, record)
        .is_err());
    assert!(other
        .store
        .authority_writer_boundary
        .replacement_intent_birth(&other.store, &tx, &proof, &f.keys[0], &request, record)
        .is_err());
    let permit = f
        .store
        .authority_writer_boundary
        .replacement_intent_birth(&f.store, &tx, &proof, &f.keys[0], &request, record)
        .unwrap();
    // The mounted namespace rejects the forged root itself, before even
    // an exact matching member tuple can be smuggled under its permit.
    let refused = tx.execute("INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,command_type,conversation_id,session_id,connection_id,expected_revision,intent_json,state,created_at,updated_at,expires_at,ledger_version) VALUES(?1,'tnt_default',?2,'forged-root','0000000000000000000000000000000000000000000000000000000000000000','connection.replace',?3,?4,'conn-alice',0,'{}','accepted',?5,?5,?6,1)", params![record,f.ids[0],f.cid,f.sid,crate::now(),request.expires_at]).unwrap_err();
    assert!(refused
        .to_string()
        .contains("operation names have moved to the journal"));
    assert!(tx
        .execute(
            "INSERT INTO operation_members VALUES(?1,?2,?3,1)",
            params![record, f.parts[0], f.ids[0]]
        )
        .is_err());
    assert!(tx
        .execute(
            "INSERT INTO operation_endpoints VALUES(?1,?2,1)",
            params![record, endpoint]
        )
        .is_err());
    // An unrelated attempt cannot overwrite a frozen original, even by
    // presenting its actual membership tuples and exact record ID.
    let original = native_control::admission(&tx, &victim.record_id)
        .unwrap()
        .unwrap();
    assert_eq!(original.members.len(), 3);
    for (pid, (identity, epoch)) in &original.members {
        assert!(tx
            .execute(
                "INSERT OR REPLACE INTO operation_members VALUES(?1,?2,?3,?4)",
                params![victim.record_id, pid, identity, epoch]
            )
            .is_err());
    }
    for sql in [
        "UPDATE credentials SET revoked=1",
        "UPDATE current_native_connections SET generation=generation+1",
        "UPDATE durable_journal_facts SET subject_k=0",
    ] {
        assert!(
            tx.execute(sql, []).is_err(),
            "intent permit authorized unrelated mutation: {sql}"
        );
    }
    let current = native_control::admission(&tx, &victim.record_id)
        .unwrap()
        .unwrap();
    assert_eq!(current.members, original.members);
    assert_eq!(current.connections, original.connections);
    assert_eq!(current.endpoints, original.endpoints);
    assert_eq!(
        rows::by_record(&tx, &victim.record_id).unwrap().record,
        victim
    );
    drop(permit);
    tx.rollback().unwrap();
    drop(c);
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM operations WHERE record_id=?1",
                [record],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        0
    );
}

#[test]
fn intent_pending_departure_refuses_read_birth_even_without_a_started_boundary() {
    let f = Fixture::new();
    let command = endpoint(&f, "intent-pending-departure");
    pending_appearance_change(&f, command, false);
}

#[test]
fn intent_birth_never_uses_read_custody_to_bypass_current_credential_or_endpoint_refusal() {
    for revoke_credential in [false, true] {
        let f = Fixture::new();
        let command = endpoint(&f, "intent-current-refusal");
        let mut signed = request(&f, get("unused"));
        let TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            ..
        } = &command.intent
        else {
            panic!()
        };
        if revoke_credential {
            let admin = f.store.revalidate(&f.keys[1]).unwrap();
            f.store.revoke(&admin, &f.keys[0]).unwrap();
        } else {
            crate::provisioning::endpoint_fixture::withdraw(&f.store, &f.keys[0], endpoint);
        }
        signed.command = PeerCommand::Transition(command);
        let e = f
            .store
            .admit_peer_authority(&signed, &AuthorityWait::new(Duration::from_millis(50)))
            .unwrap_err();
        assert_eq!(
            e.code,
            if revoke_credential {
                "unauthorized"
            } else {
                "forbidden"
            }
        );
        assert_eq!(
            f.store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT COUNT(*) FROM operations WHERE operation_id='intent-current-refusal'",
                    [],
                    |r| r.get::<_, u64>(0)
                )
                .unwrap(),
            0
        );
    }
}
