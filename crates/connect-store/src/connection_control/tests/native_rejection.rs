//! Wire failure identity survives local refusal without claiming media/Connection.
use super::*;
use crate::{PeerAuthorityGuard, PeerAuthorityRequest, PeerCommand};
use connect_protocol::provisioning::EndpointTransport;
use connect_protocol::transitions::{OperationAction, OperationState};
fn rejected(f: &Fixture, stale: bool) -> (PeerAuthorityRequest, PeerAuthorityGuard) {
    let mut request = f.native_request(600);
    let PeerCommand::NativeConnectionOffer(wire) = &mut request.command else {
        panic!()
    };
    if stale {
        wire.expected_revision = Some(1)
    } else {
        wire.offer["streams_offered"][0]["kind"] = json!("video");
        wire.offer["streams_offered"][0]["codec_preferences"] = json!(["vp8"]);
    }
    let proof = f.admit(&request);
    (request, proof)
}
/// Wire refusals the journal holds: failed offers that never had a source.
/// The `current_native_*` views are what production reads; the plain tables
/// keep no row for a command the Session owner signed.
fn refusals(f: &Fixture) -> u64 {
    f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM current_native_operations
              WHERE command_type='connection.offer' AND state='failed'
                AND record_id NOT IN (SELECT operation_record_id FROM current_native_admissions)",
            [],
            |r| r.get(0),
        )
        .unwrap()
}
/// Refuse every later signed fact of this one kind, as a failed disk would.
fn outage(f: &Fixture, kind: i64) {
    f.store
        .connection()
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER fixture_outage BEFORE INSERT ON durable_journal_facts
              WHEN NEW.subject_kind={kind}
              BEGIN SELECT RAISE(ABORT,'controlled outage'); END;"
        ))
        .unwrap();
}
fn recover(f: &Fixture) {
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fixture_outage")
        .unwrap();
}
use connect_durable::session_journal::SUBJECT_NATIVE_COMMAND as COMMAND;
#[test]
fn native_preparation_refusals_keep_wire_failure_and_never_bind_or_allocate_a_connection() {
    for stale in [false, true] {
        let f = Fixture::new();
        let (request, proof) = rejected(&f, stale);
        let record = f
            .store
            .prepare_native_offer_with_peer(
                &f.keys[0],
                &proof,
                Some(connect_protocol::provisioning::EndpointTransport::Quic),
            )
            .unwrap();
        assert_eq!(
            (
                record.operation_id.as_str(),
                record.command_type.as_str(),
                record.state
            ),
            ("prepare-native", "connection.offer", OperationState::Failed)
        );
        assert_eq!(record.session_id.as_deref(), Some("session"));
        assert!(
            record.connection_id.is_none() && record.result.is_none() && record.effects.is_empty()
        );
        assert_eq!(record.expected_revision, Some(if stale { 1 } else { 0 }));
        assert_eq!(
            f.store
                .prepare_native_offer_with_peer(
                    &f.keys[0],
                    &proof,
                    Some(connect_protocol::provisioning::EndpointTransport::Quic)
                )
                .unwrap(),
            record
        );
        assert_eq!(
            f.store
                .execute_operation_action(
                    &f.keys[0],
                    OperationAction::Get {
                        operation_id: "prepare-native".into()
                    }
                )
                .unwrap(),
            record
        );
        assert!(f
            .store
            .begin_native_offer_with_peer(&f.keys[0], &proof)
            .unwrap()
            .is_none());
        assert_eq!(f.count("current_native_connections"), 0);
        assert_eq!(f.count("current_native_offers"), 0);
        assert_eq!(f.count("current_native_admissions"), 0);
        assert_eq!(refusals(&f), 1);
        assert_eq!(f.count("current_native_effects"), 0);
        let c = f.store.connection().unwrap();
        let (private,problem):(String,String)=c.query_row("SELECT connect_native_field_v1(record_id,'source'),problem_json FROM current_native_operations WHERE record_id=?1",[&record.record_id],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        assert_ne!(private, record.record_id);
        assert_eq!(
            serde_json::from_str::<connect_protocol::Error>(&problem)
                .unwrap()
                .code,
            if stale {
                "conflict"
            } else {
                "unsupported-media-profile"
            }
        );
        // The refusal is a signed fact. No row exists for SQL to reopen.
        assert_eq!(
            c.execute(
                "UPDATE operations SET state='accepted' WHERE record_id=?1",
                [&record.record_id]
            )
            .unwrap(),
            0
        );
        assert!(c.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,submission_generation) VALUES('forbidden-effect',?1,'native-media','prepare-native','none','submitting',1,1)",[&record.record_id]).is_err());
        drop(c);
        let mut changed = request;
        let PeerCommand::NativeConnectionOffer(wire) = &mut changed.command else {
            panic!()
        };
        wire.offer["extension"] = json!(true);
        let changed = f.admit(&changed);
        assert_eq!(
            f.store
                .prepare_native_offer_with_peer(
                    &f.keys[0],
                    &changed,
                    Some(connect_protocol::provisioning::EndpointTransport::Quic)
                )
                .unwrap_err()
                .code,
            "conflict"
        );
        assert_eq!(refusals(&f), 1);
    }
}
#[test]
fn native_rejection_storage_failure_rolls_back_wire_state_then_original_id_recovers() {
    let f = Fixture::new();
    let (_, proof) = rejected(&f, false);
    outage(&f, COMMAND);
    assert_eq!(
        f.store
            .prepare_native_offer_with_peer(
                &f.keys[0],
                &proof,
                Some(connect_protocol::provisioning::EndpointTransport::Quic)
            )
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    assert_eq!(refusals(&f), 0);
    assert_eq!(f.count("current_native_connections"), 0);
    let count: u64 = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM current_native_operations WHERE operation_id='prepare-native'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
    recover(&f);
    let record = f
        .store
        .prepare_native_offer_with_peer(
            &f.keys[0],
            &proof,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    assert_eq!(record.state, OperationState::Failed);
    assert_eq!(
        f.store
            .prepare_native_offer_with_peer(
                &f.keys[0],
                &proof,
                Some(connect_protocol::provisioning::EndpointTransport::Quic)
            )
            .unwrap(),
        record
    );
    assert_eq!(refusals(&f), 1);
}
#[test]
fn failed_wire_target_does_not_retarget_a_later_valid_slot_and_survives_reopen() {
    let f = Fixture::new();
    let (request, proof) = rejected(&f, false);
    let original = f
        .store
        .prepare_native_offer_with_peer(
            &f.keys[0],
            &proof,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    let mut valid = request.clone();
    let PeerCommand::NativeConnectionOffer(wire) = &mut valid.command else {
        panic!()
    };
    wire.operation_id = "later-valid-offer".into();
    wire.offer["streams_offered"][0]["kind"] = json!("audio");
    wire.offer["streams_offered"][0]["codec_preferences"] = json!(["opus"]);
    let next = f.admit(&valid);
    let accepted = f
        .store
        .prepare_native_offer_with_peer(
            &f.keys[0],
            &next,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    assert_eq!(accepted.state, OperationState::Accepted);
    assert_eq!(accepted.connection_id.as_deref(), Some("connection-native"));
    assert_eq!(
        f.store
            .prepare_native_offer_with_peer(
                &f.keys[0],
                &proof,
                Some(connect_protocol::provisioning::EndpointTransport::Quic)
            )
            .unwrap(),
        original
    );
    assert!(f
        .store
        .begin_native_offer_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
    let path = f.store.path().to_owned();
    let credential = f.keys[0].clone();
    drop(proof);
    drop(next);
    let Fixture {
        _dir,
        store,
        _session_host,
        offers,
        signal_writer,
        ..
    } = f;
    drop((offers, signal_writer, store));
    let saved = _session_host.unwrap().stop_for_restart();
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _host = store.restored_session_host_for_test(saved, &credential);
    // The later offer holds the name now, so the failed one is refused before
    // it can name that slot. Its own outcome is still the original.
    assert_eq!(
        store
            .admit_peer_authority(
                &request,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
            )
            .err()
            .unwrap()
            .code,
        "conflict"
    );
    let get = |operation: &str| {
        store
            .execute_operation_action(
                &credential,
                OperationAction::Get {
                    operation_id: operation.into(),
                },
            )
            .unwrap()
    };
    assert_eq!(get("prepare-native"), original);
    assert_eq!(get("later-valid-offer"), accepted);
    drop(get);
    drop(store);
    drop(_dir);
}

#[test]
fn native_failed_preparation_recovers_after_endpoint_retirement_without_expanding_read_authority() {
    let f = Fixture::new();
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let narrow = f
        .store
        .issue(
            &identity,
            Scope::collaboration(vec![identity.clone()]),
            crate::now() + 600,
        )
        .unwrap()
        .id;
    let (request, proof) = rejected(&f, false);
    // The private refusal commits; only its wire projection is lost.
    outage(&f, COMMAND);
    assert_eq!(
        f.store
            .prepare_native_offer_with_peer(
                &f.keys[0],
                &proof,
                Some(connect_protocol::provisioning::EndpointTransport::Quic)
            )
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    recover(&f);
    drop(proof);
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeEndpoint {
                operation_id: "retire-rejected-endpoint".into(),
                endpoint_id: f.endpoints[0].clone(),
                expected_revision: 1,
            },
        )
        .unwrap();
    let fresh = f.admit(&request);
    let failed = f
        .store
        .prepare_native_offer_with_peer(
            &f.keys[0],
            &fresh,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    assert_eq!(failed.state, OperationState::Failed);
    assert!(failed.connection_id.is_none());
    assert!(f
        .store
        .begin_native_offer_with_peer(&f.keys[0], &fresh)
        .unwrap()
        .is_none());
    assert_eq!(
        f.store
            .execute_operation_action(
                &narrow,
                OperationAction::Get {
                    operation_id: "prepare-native".into()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .execute_operation_action(
                &f.keys[1],
                OperationAction::Get {
                    operation_id: "prepare-native".into()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(f.count("current_native_connections"), 0);
    assert_eq!(f.count("current_native_effects"), 0);
}
#[test]
fn concurrent_native_refusals_have_one_private_receipt_and_one_wire_failure() {
    let f = Fixture::new();
    let (request, first) = rejected(&f, false);
    let second = f.admit(&request);
    let results = std::thread::scope(|scope| {
        let store = &f.store;
        let credential = &f.keys[0];
        let a = scope.spawn(move || {
            store.prepare_native_offer_with_peer(
                credential,
                &first,
                Some(connect_protocol::provisioning::EndpointTransport::Quic),
            )
        });
        let b = scope.spawn(move || {
            store.prepare_native_offer_with_peer(
                credential,
                &second,
                Some(connect_protocol::provisioning::EndpointTransport::Quic),
            )
        });
        [a.join().unwrap().unwrap(), b.join().unwrap().unwrap()]
    });
    assert_eq!(results[0], results[1]);
    assert_eq!(results[0].state, OperationState::Failed);
    assert_eq!(refusals(&f), 1);
    assert_eq!(f.count("current_native_connections"), 0);
    // One signed wire failure, from one committed private receipt.
    let c = f.store.connection().unwrap();
    let (wire, source): (u64, String) = c
        .query_row(
            "SELECT (SELECT COUNT(*) FROM durable_journal_facts WHERE subject_kind=?1),
                    connect_native_field_v1(?2,'source')",
            params![COMMAND, results[0].record_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(wire, 1);
    let crate::PeerCommand::NativeConnectionOffer(intent) = request.command else {
        panic!()
    };
    let private = connect_protocol::connection_control::PrepareRequest::new(intent, "x".into());
    let owner = crate::identity::actor_from_connection(&c, &f.keys[0]).unwrap();
    let saved =
        crate::operations::receipts::receipt(&c, &owner.identity_id, &private.preparation_id)
            .unwrap()
            .unwrap();
    assert!(saved.result.is_err());
    drop(c);
    let private = f
        .store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: private.preparation_id,
            },
        )
        .unwrap();
    assert_eq!(private.record_id, source);
    assert_eq!(private.state, OperationState::Failed);
}
#[test]
fn conflicting_native_creation_does_not_bind_a_failure_to_another_participants_existing_slot() {
    let f = Fixture::new();
    let request = f.native_request_for(1, 600, "native");
    let proof = f.admit(&request);
    let other = f
        .store
        .prepare_native_offer_with_peer(
            &f.keys[1],
            &proof,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    assert_eq!(other.state, OperationState::Accepted);
    drop(proof);
    // The Session owner reserves one name for one slot. An ordinary offer for
    // it is refused at admission, before any operation exists.
    let request = f.native_request(600);
    assert_eq!(
        f.store
            .admit_peer_authority(
                &request,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
            )
            .err()
            .unwrap()
            .code,
        "conflict"
    );
    assert_eq!(refusals(&f), 0);
    assert_eq!(f.count("current_native_connections"), 1);
    // A WebRTC offer still prepares in the ledger and keeps its own failure.
    let endpoint = native_wire::extra_endpoint_for_transport(&f, EndpointTransport::Webrtc);
    native_wire::verify_web_rtc(&f, &endpoint);
    let mut request = request;
    native_wire::as_web_rtc(&mut request);
    let proof = f.admit(&request);
    let failed = f
        .store
        .prepare_native_offer_with_peer(&f.keys[0], &proof, Some(EndpointTransport::Webrtc))
        .unwrap();
    assert_eq!(failed.state, OperationState::Failed);
    assert!(failed.connection_id.is_none());
    assert_eq!(f.count("current_native_connections"), 1);
    let owner: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT participant_id FROM current_native_connections WHERE id='connection-native'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(owner, f.pids[1]);
    assert!(f
        .store
        .begin_native_offer_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
}

/// Production plans a preflight refusal only for an offer the ledger still
/// prepares: a private or handoff one. An ordinary QUIC offer is refused by
/// the Session owner before any preparation exists.
fn planned(f: &mut Fixture) -> (PeerAuthorityRequest, String, String) {
    handoff_preparation::grant(f, 0);
    let request = handoff_preparation::request(f, 0);
    let PeerCommand::NativeConnectionOffer(intent) = &request.command else {
        panic!()
    };
    let (operation, connection) = (intent.operation_id.clone(), intent.connection_id.clone());
    (request, operation, connection)
}

#[test]
fn trusted_native_planner_can_refuse_only_an_unattempted_offer_and_rolls_back_failed_fanout() {
    use crate::NativeOfferPreflightRefusal as Refusal;
    for attempted in [false, true] {
        let mut f = Fixture::new();
        let (request, operation, connection) = planned(&mut f);
        let proof = f.admit(&request);
        f.store
            .prepare_native_offer_with_peer(
                &f.keys[0],
                &proof,
                Some(connect_protocol::provisioning::EndpointTransport::Quic),
            )
            .unwrap();
        let plan = f
            .store
            .plan_native_offer_preflight_refusal(&f.keys[0], &proof, Refusal::InvalidParameters)
            .unwrap();
        let different = f
            .store
            .plan_native_offer_preflight_refusal(&f.keys[0], &proof, Refusal::Capacity)
            .unwrap();
        let wait = || crate::AuthorityWait::new(std::time::Duration::from_secs(2));
        if attempted {
            f.store
                .begin_native_offer_with_peer(&f.keys[0], &proof)
                .unwrap()
                .unwrap();
            drop(proof);
            assert_eq!(
                f.store
                    .record_native_offer_preflight_refusal(&plan, &wait())
                    .unwrap_err()
                    .code,
                "forbidden"
            );
            let state = f
                .store
                .execute_operation_action(
                    &f.keys[0],
                    OperationAction::Get {
                        operation_id: operation.clone(),
                    },
                )
                .unwrap()
                .state;
            assert_eq!(state, OperationState::Preparing);
            assert_eq!(f.count("current_native_effects"), 1);
        } else {
            let before = Store::inspect_snapshot(f.store.path()).unwrap();
            let short = crate::AuthorityWait::new(std::time::Duration::from_millis(30));
            assert_eq!(
                f.store
                    .record_native_offer_preflight_refusal(&plan, &short)
                    .unwrap_err()
                    .code,
                "authority-busy"
            );
            assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
            drop(proof);
            outage(&f, COMMAND);
            assert_eq!(
                f.store
                    .record_native_offer_preflight_refusal(&plan, &wait())
                    .unwrap_err()
                    .code,
                "storage-unavailable"
            );
            let state = f
                .store
                .execute_operation_action(
                    &f.keys[0],
                    OperationAction::Get {
                        operation_id: operation.clone(),
                    },
                )
                .unwrap()
                .state;
            assert_eq!(state, OperationState::Accepted);
            let problem: Option<String> = f
                .store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT problem_json FROM current_native_operations WHERE operation_id=?1",
                    [&operation],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(problem.is_none());
            recover(&f);
            let failed = f
                .store
                .record_native_offer_preflight_refusal(&plan, &wait())
                .unwrap();
            assert_eq!(failed.state, OperationState::Failed);
            assert_eq!(
                f.store
                    .record_native_offer_preflight_refusal(&plan, &wait())
                    .unwrap(),
                failed
            );
            assert_eq!(
                f.store
                    .record_native_offer_preflight_refusal(&different, &wait())
                    .unwrap_err()
                    .code,
                "conflict"
            );
            assert_eq!(f.count("current_native_effects"), 0);
            let state: String = f
                .store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT state FROM current_native_connections WHERE id=?1",
                    [&connection],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(state, "retired");
        }
    }
}

#[test]
fn preflight_refusal_plan_keeps_its_original_runtime_and_cutoff() {
    let mut f = Fixture::new();
    let (request, _, _) = planned(&mut f);
    let mut proof = f.admit(&request);
    f.store
        .prepare_native_offer_with_peer(
            &f.keys[0],
            &proof,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    let cutoff = crate::now() + 2;
    proof.limit_expiry(cutoff).unwrap();
    let plan = f
        .store
        .plan_native_offer_preflight_refusal(
            &f.keys[0],
            &proof,
            crate::NativeOfferPreflightRefusal::InvalidParameters,
        )
        .unwrap();
    drop(proof);
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(4));
    let foreign = Fixture::new();
    assert_eq!(
        foreign
            .store
            .record_native_offer_preflight_refusal(&plan, &wait)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    while crate::now() < cutoff {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(
        f.store
            .record_native_offer_preflight_refusal(&plan, &wait)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert_eq!(f.count("current_native_effects"), 0);
}

#[test]
fn preflight_refusal_plan_rechecks_cancellation_and_credential_after_read_release() {
    for change in ["cancel", "revoke"] {
        let mut f = Fixture::new();
        let (request, operation, _) = planned(&mut f);
        let proof = f.admit(&request);
        f.store
            .prepare_native_offer_with_peer(
                &f.keys[0],
                &proof,
                Some(connect_protocol::provisioning::EndpointTransport::Quic),
            )
            .unwrap();
        let plan = f
            .store
            .plan_native_offer_preflight_refusal(
                &f.keys[0],
                &proof,
                crate::NativeOfferPreflightRefusal::InvalidParameters,
            )
            .unwrap();
        drop(proof);
        if change == "cancel" {
            f.store
                .execute_operation_action(
                    &f.admin,
                    OperationAction::Cancel {
                        operation_id: "cancel-planned-native-refusal".into(),
                        target_operation_id: operation,
                        reason: None,
                    },
                )
                .unwrap();
        } else {
            let admin = f.store.revalidate(&f.admin).unwrap();
            f.store.revoke(&admin, &f.keys[0]).unwrap();
        }
        let original = Store::inspect_snapshot(f.store.path()).unwrap();
        let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(2));
        let error = f
            .store
            .record_native_offer_preflight_refusal(&plan, &wait)
            .unwrap_err();
        assert!(
            matches!(error.code.as_str(), "forbidden" | "unauthorized"),
            "{change}: {error}"
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), original);
        assert_eq!(f.count("current_native_effects"), 0);
    }
}

/// "Connection name is already reserved" is told to somebody who may offer a
/// connection here. A credential without that right gets the same refusal
/// for a reserved name as for a name nobody ever used.
#[test]
fn a_credential_without_the_right_cannot_tell_a_reserved_connection_name_from_a_free_one() {
    let mut f = Fixture::new();
    let (request, operation, reserved) = planned(&mut f);
    let proof = f.admit(&request);
    f.store
        .prepare_native_offer_with_peer(&f.keys[0], &proof, Some(EndpointTransport::Quic))
        .unwrap();
    drop(proof);
    f.store
        .execute_operation_action(
            &f.admin,
            OperationAction::Cancel {
                operation_id: "cancel-reserved-name".into(),
                target_operation_id: operation,
                reason: None,
            },
        )
        .unwrap();
    let wait = || crate::AuthorityWait::new(std::time::Duration::from_secs(2));
    assert_eq!(
        f.store
            .admit_peer_authority(&request, &wait())
            .err()
            .unwrap()
            .code,
        "conflict",
        "the owner of the name is told that it is taken"
    );
    let identity = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations = vec!["conversation.get".into()];
    f.keys[1] = f
        .store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id;
    let mut foreign = f.native_request_for(1, 300, "foreign");
    let mut answers = Vec::new();
    for name in [reserved.as_str(), "a-name-nobody-used"] {
        let PeerCommand::NativeConnectionOffer(intent) = &mut foreign.command else {
            panic!()
        };
        intent.connection_id = name.into();
        intent.operation_id = format!("foreign-{name}");
        // The older Store admission, and the one the server uses for an offer.
        let older = f.store.admit_peer_authority(&foreign, &wait());
        let servers = f.store.admit_session_offer_peer(&foreign, &wait());
        for refused in [older, servers] {
            let error = refused.err().unwrap();
            answers.push((error.code, error.message));
        }
    }
    assert_eq!(answers.len(), 4);
    assert_eq!(answers[0].0, "forbidden", "{answers:?}");
    assert!(
        answers.iter().all(|answer| *answer == answers[0]),
        "the refusal names nothing: {answers:?}"
    );
}

#[test]
fn failed_native_rejection_member_is_original_history_under_read_never_an_existing_victim_or_io_grant(
) {
    let f = Fixture::new();
    let (_, proof) = rejected(&f, false);
    let scopes = [crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap()];
    let read = f.store.try_acquire_authority(&scopes).unwrap();
    let record = f
        .store
        .prepare_native_offer_with_peer(
            &f.keys[0],
            &proof,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    assert_eq!(record.state, OperationState::Failed);
    assert!(record.connection_id.is_none() && record.effects.is_empty());
    assert!(f.store.authority_covers(&read, &scopes));
    let other_identity = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let c = f.store.connection().unwrap();
    let original: (String, String, u64) = c.query_row("SELECT participant_id,identity_id,membership_epoch FROM current_native_members WHERE operation_record_id=?1", [&record.record_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(original.0, f.pids[0]);
    // The signed member is the only history. A raw row naming the same record,
    // the original member included, is refused and adds nothing beside it.
    assert!(c.execute("INSERT OR REPLACE INTO operation_members(operation_record_id,participant_id,identity_id,membership_epoch) VALUES(?1,?2,?3,?4)", params![record.record_id,original.0,original.1,original.2]).is_err());
    assert!(c.execute("INSERT INTO operation_members(operation_record_id,participant_id,identity_id,membership_epoch) VALUES(?1,?2,?3,1)", params![record.record_id,f.pids[1],other_identity]).is_err());
    let still: (String, String, u64) = c.query_row("SELECT participant_id,identity_id,membership_epoch FROM current_native_members WHERE operation_record_id=?1", [&record.record_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(still, original);
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM current_native_members WHERE operation_record_id=?1",
            [&record.record_id],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert!(c.execute("INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state) VALUES('no-rejected-io',?1,'native-media','rejected','none','submitting')", [&record.record_id]).is_err());
    drop(c);
    assert_eq!(f.count("current_native_connections"), 0);
    assert_eq!(f.count("current_native_admissions"), 0);
    assert_eq!(f.count("current_native_effects"), 0);
    assert!(f
        .store
        .begin_native_offer_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
    drop(proof);
    assert!(f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Write
        )
        .unwrap()])
        .is_err());
    drop(read);
    let writer = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Write,
        )
        .unwrap()])
        .unwrap();
    drop(writer);
}
