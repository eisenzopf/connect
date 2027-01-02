//! A real activated owner and credential, no assumed Core release here.
use super::*;
use crate::connection_control::tests::control_receipt::Attempt;
use crate::{AuthorityWait, PeerCommand, RuntimeConnectionCommand, RuntimeOffer};
use connect_protocol::native_streams::{Command, Intent};
use std::time::Duration;

fn enrolled(f: &Fixture, actor: &str, scope: Scope, id: &str) -> String {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use ring::signature::{Ed25519KeyPair, KeyPair};
    let credential = f.store.issue(actor, scope, crate::now() + 600).unwrap().id;
    let key = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: format!("issue-{id}"),
                identity_id: actor.into(),
                credential_id: credential.clone(),
                device_id: "device-1".into(),
                key_id: id.into(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(key.public_key().as_ref()),
                not_before: crate::now() - 1,
                expires_at: crate::now() + 600,
                expected_revision: None,
            },
        )
        .unwrap();
    let tenant = f.store.credential_metadata(&credential).unwrap().tenant_id;
    assert_eq!(
        f.store
            .resolve_peer_signing_key(&credential, &tenant, id, "EdDSA")
            .unwrap()
            .identity_id,
        actor
    );
    credential
}

fn grant(
    f: &Fixture,
    request: &crate::PeerAuthorityRequest,
    retained: Option<&RuntimeOffer>,
) -> crate::Result<Option<crate::PeerAuthorityGuard>> {
    f.store.admit_session_control_peer(
        request,
        &AuthorityWait::new(Duration::from_secs(1)),
        retained,
    )
}

#[tokio::test]
async fn end_requires_the_original_active_route_then_replays_only_the_exact_intent() {
    let mut f = Fixture::new();
    let actor = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    if !scope.operations.iter().any(|s| s == "connection.end") {
        scope.operations.push("connection.end".into());
    }
    for operation in ["stream.subscribe", "stream.unsubscribe"] {
        if !scope.operations.iter().any(|op| op == operation) {
            scope.operations.push(operation.into());
        }
    }
    f.keys[1] = f
        .store
        .issue(&actor, scope.clone(), crate::now() + 600)
        .unwrap()
        .id;
    let mut metadata = scope.clone();
    metadata.operations = vec!["connection.end".into()];
    let renewed = enrolled(&f, &actor, metadata.clone(), "renewed");
    metadata.recipients = vec![actor.clone()];
    let narrowed = enrolled(&f, &actor, metadata, "narrowed");
    scope.operations.retain(|s| s != "connection.end");
    let no_end = enrolled(&f, &actor, scope, "no-end");
    let db = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    f.store.bind_session_writer(&db).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let principal = f.durable_principal(&db, 1).await;
    let (lease, mut signed) = role_wake::activate_signed(&f, &db, principal, 1).await;
    let host = f.durable_principal(&db, 0).await;
    let (publisher, _) = role_wake::activate_signed(&f, &db, host, 0).await;
    let origin = lease.origin();
    let wire = Intent {
        command: Command::End,
        operation_id: "guest-end".into(),
        conversation_id: origin.conversation_id().into(),
        session_id: origin.session_id().into(),
        connection_id: origin.connection_id().into(),
        expected_revision: Some(1),
        by_participant: None,
        payload: serde_json::json!({"reason_code":1000,"reason":"finished"}),
    };
    signed.command = PeerCommand::NativeStream(wire.clone());
    let mut alternate = signed.clone();
    alternate.credentials = vec![renewed];
    alternate.key_id = "renewed".into();
    assert!(
        grant(&f, &alternate, None).is_err(),
        "metadata permission cannot dispatch physical End"
    );
    let mut changed = signed.clone();
    changed.command = PeerCommand::NativeStream(Intent {
        by_participant: Some(f.pids[0].clone()),
        payload: serde_json::json!({"reason_code":1000,"reason":"finished","by_participant":f.pids[0]}),
        ..wire.clone()
    });
    assert!(matches!(grant(&f, &changed, None),Err(e) if e.code=="forbidden"));
    changed.command = PeerCommand::NativeStream(Intent {
        expected_revision: Some(2),
        ..wire.clone()
    });
    let proof = grant(&f, &changed, None).unwrap().unwrap();
    let stale_revision = f.store.prepare_session_control(&proof).unwrap();
    assert!(
        !stale_revision.revision_matches(),
        "conflict after acceptance"
    );
    drop(proof);
    let current = grant(&f, &signed, None).unwrap().unwrap();
    assert_eq!(current.offer_record(), Some(origin.offer_record_id()));
    let prepared = f.store.prepare_session_control(&current).unwrap();
    assert!(prepared.revision_matches());
    assert!(Arc::ptr_eq(prepared.origin(), origin));
    assert!(stale_revision.check(&f.store, &current).is_err());
    assert!(prepared.expires_at() <= crate::now() + 30);
    for (source, kinds, code) in [
        (f.pids[0].as_str(), vec!["audio", "video"], None),
        (
            f.pids[0].as_str(),
            vec!["video"],
            Some("incompatible-capabilities"),
        ),
        ("not-in-this-session", vec!["audio"], Some("not-found")),
    ] {
        let mut request = signed.clone();
        request.command = PeerCommand::NativeStream(Intent {
            command: Command::Subscribe,
            payload: serde_json::json!({"subscriptions":[{"from_participant":source}]}),
            ..wire.clone()
        });
        let permission = grant(&f, &request, None).unwrap().unwrap();
        let plan = f.store.prepare_session_control(&permission).unwrap();
        let kinds: Vec<_> = kinds.into_iter().map(String::from).collect();
        let _held = f.store.connection().unwrap();
        let result = plan.validate_selection_sources(&f.store, &permission, None, &kinds);
        assert_eq!(result.as_ref().err().map(|e| e.code.as_str()), code);
        assert!(plan
            .validate_selection_sources(&f.store, &current, None, &kinds)
            .is_err());
    }
    let held = prepared.reserve(&f.store, &current).unwrap();
    assert!(matches!(prepared.reserve(&f.store,&current),Err(e) if e.code=="conflict"));
    drop(held);
    let mut original = RuntimeOffer {
        observed_generation: None,
        command: RuntimeConnectionCommand::End(prepared.audience().request_digest()),
        tenant: prepared.tenant().into(),
        owner: actor.clone(),
        durable_keys: prepared.keys(),
        operation: wire.operation_id.clone(),
        record: "end-only".into(),
        conversation: wire.conversation_id.clone(),
        session: wire.session_id.clone(),
        source: wire.connection_id.clone(),
        participant: origin.participant_id().into(),
        epoch: origin.membership_epoch(),
        accepted_revision: 1,
        audience: Some(prepared.audience().clone()),
    };
    for (command, payload) in [
        (
            Command::Subscribe,
            serde_json::json!({"subscriptions":[{"strm_id":"guest-audio"}]}),
        ),
        (
            Command::Unsubscribe,
            serde_json::json!({"strm_ids":["guest-audio"]}),
        ),
    ] {
        let mut request = signed.clone();
        let mut input = Intent {
            command,
            payload,
            ..wire.clone()
        };
        request.command = PeerCommand::NativeStream(input.clone());
        assert!(
            grant(&f, &request, Some(&original)).is_err(),
            "same ID cannot change commands"
        );
        input.operation_id = command.name().into();
        request.command = PeerCommand::NativeStream(input.clone());
        let proof = grant(&f, &request, None).unwrap().unwrap();
        let control = f.store.prepare_session_control(&proof).unwrap();
        {
            let _occupied = f.store.connection().unwrap();
            let (receiver, sources) = control.selection_reads(&f.store, &proof, None).unwrap();
            assert!(receiver.current());
            assert!(sources
                .iter()
                .any(|(s, r)| Arc::ptr_eq(s, publisher.origin()) && r.current()));
            assert!(control.selection_reads(&f.store, &current, None).is_err());
            assert!(prepared.selection_reads(&f.store, &current, None).is_err());
        }
        assert_eq!(control.intent(), &input);
        assert!(control.revision_matches());
        assert!(control.check(&f.store, &current).is_err());
        assert!(grant(&f, &request, Some(&original)).is_err());
        let hash = control.audience().request_digest();
        let subscription = RuntimeOffer {
            operation: input.operation_id.clone(),
            observed_generation: None,
            command: if command == Command::Subscribe {
                RuntimeConnectionCommand::Subscribe(hash)
            } else {
                RuntimeConnectionCommand::Unsubscribe(hash)
            },
            audience: Some(control.audience().clone()),
            ..original.clone()
        };
        #[cfg(feature = "test-support")]
        let resume = {
            let _held = f.store.connection().unwrap();
            f.store
                .with_conversation_readers_held_for_test(|| {
                    grant(&f, &request, Some(&subscription)).unwrap().unwrap()
                })
                .unwrap()
        };
        #[cfg(not(feature = "test-support"))]
        let resume = grant(&f, &request, Some(&subscription)).unwrap().unwrap();
        assert!(control
            .check_resumed(&f.store, &resume, &subscription)
            .is_err());
        assert!(grant(&f, &signed, Some(&subscription)).is_err());
        let mut slot = control.reserve(&f.store, &proof).unwrap();
        control
            .check_resumed(&f.store, &resume, &subscription)
            .unwrap();
        assert!(control.check(&f.store, &resume).is_err());
        assert!(control
            .check_resumed(&f.store, &proof, &subscription)
            .is_err());
        let second = f.store.prepare_session_control(&proof).unwrap();
        assert!(second
            .check_resumed(&f.store, &resume, &subscription)
            .is_err());
        assert!(control.selection_reads(&f.store, &resume, None).is_err());
        let (rx, sources) = control
            .selection_reads(&f.store, &resume, Some(&subscription))
            .unwrap();
        assert!(rx.current() && sources.iter().any(|(origin,read)| Arc::ptr_eq(origin,publisher.origin()) && read.current()));
        drop((rx, sources));
        let issued = Attempt::begin(&db, &control).await;
        assert!(issued.dispatch(&mut slot, &second).is_err());
        assert!(issued.dispatch(&mut slot, &prepared).is_err());
        let mut receipt = connect_protocol::native_streams::SelectionObservation {
            command_type: command,
            connection_id: wire.connection_id.clone(),
            connection_generation: origin.generation(),
            expected_revision: 1,
            stream_revision: if command == Command::Unsubscribe {
                2
            } else {
                1
            },
            resources_changed: false,
            stream_bindings: None,
        };
        let (aborted, mut lost) = issued.finish(&receipt, true).await;
        assert!(slot.publish(&control, &mut lost, &aborted).is_err());
        issued.dispatch(&mut slot, &control).unwrap();
        assert!(issued.dispatch(&mut slot, &control).is_err());
        assert!(
            slot.publish(&control, &mut lost, &aborted).is_err(),
            "rolled-back proof"
        );
        let (row, mut proof) = issued.finish(&receipt, false).await;
        assert!(
            slot.publish(&control, &mut lost, &aborted).is_err(),
            "retry cannot revive aborted proof"
        );
        let mut altered = row.clone();
        receipt.connection_generation += 1;
        altered.outcome = Some(serde_json::to_vec(&receipt).unwrap());
        assert!(slot.publish(&control, &mut proof, &altered).is_err());
        let mut other = row.clone();
        other.digest[0] ^= 1;
        assert!(slot.publish(&control, &mut proof, &other).is_err());
        assert!(slot.publish(&second, &mut proof, &row).is_err());
        slot.publish(&control, &mut proof, &row).unwrap();
        assert!(slot.publish(&control, &mut proof, &row).is_err());
        drop(slot);
        assert!(control
            .check_resumed(&f.store, &resume, &subscription)
            .is_err());
    }
    assert!(prepared.check(&f.store, &current).is_err(), "old revision");
    let updated = grant(&f, &changed, None).unwrap().unwrap();
    let two = f.store.prepare_session_control(&updated).unwrap();
    assert_eq!(two.stream_revision(), 2);
    let mut uncertain = two.reserve(&f.store, &updated).unwrap();
    let first = Attempt::begin(&db, &two).await;
    first.dispatch(&mut uncertain, &two).unwrap();
    drop(uncertain);
    // Nobody can say what this end did, so the person may ask for it again.
    // Only on this route, at its current revision and with its own permission.
    let again = f.store.prepare_session_control(&updated).unwrap();
    assert!(
        prepared.reserve(&f.store, &current).is_err(),
        "old revision"
    );
    assert!(
        again.reserve(&f.store, &current).is_err(),
        "other permission"
    );
    let mut next = again.reserve(&f.store, &updated).unwrap();
    for plan in [&two, &again] {
        assert!(first.dispatch(&mut next, plan).is_err(), "sent twice");
    }
    drop(next);
    lease.retire();
    assert!(again.reserve(&f.store, &updated).is_err(), "retired route");
    drop((again, updated));
    assert!(prepared.check(&f.store, &current).is_err());
    drop(current);
    assert!(grant(&f, &signed, None).unwrap().is_none());
    let replay = grant(&f, &signed, Some(&original)).unwrap().unwrap();
    assert_eq!(replay.offer_record(), Some("end-only"));
    assert!(f.store.prepare_session_control(&replay).is_err());
    drop(replay);
    let metadata = grant(&f, &alternate, Some(&original)).unwrap().unwrap();
    assert_eq!(metadata.offer_record(), Some("end-only"));
    assert!(f.store.prepare_session_control(&metadata).is_err());
    drop(metadata);
    alternate.credentials = vec![narrowed];
    assert!(
        grant(&f, &alternate, Some(&original)).is_err(),
        "a credential cannot borrow the original signing key"
    );
    alternate.key_id = "narrowed".into();
    assert!(
        grant(&f, &alternate, Some(&original)).is_err(),
        "original recipients are still required"
    );
    assert!(matches!(grant(&f,&changed,Some(&original)),Err(e) if e.code=="conflict"));
    let refuse = |request: &crate::PeerAuthorityRequest| {
        f.store.admit_session_control_conflict(
            request,
            &AuthorityWait::new(Duration::from_secs(1)),
            &original,
        )
    };
    let denial = refuse(&changed).unwrap();
    assert!(denial.current() && denial.rejected_session_control());
    assert_eq!(denial.offer_record(), None);
    assert!(f.store.prepare_session_control(&denial).is_err());
    drop(denial);
    assert!(
        refuse(&signed).is_err(),
        "an identical retry is not a conflict"
    );
    let mut hidden = changed.clone();
    hidden.credentials = alternate.credentials.clone();
    hidden.key_id = alternate.key_id.clone();
    #[cfg(feature = "test-support")]
    {
        let _held = f.store.connection().unwrap();
        f.store
            .with_conversation_readers_held_for_test(|| {
                let receipt = grant(&f, &signed, Some(&original)).unwrap().unwrap();
                assert_eq!(receipt.offer_record(), Some("end-only"));
                assert!(f.store.prepare_session_control(&receipt).is_err());
                drop(receipt);
                assert!(
                    matches!(grant(&f, &changed, Some(&original)), Err(e) if e.code == "conflict")
                );
                let rejected = refuse(&changed).unwrap();
                assert!(rejected.current() && rejected.rejected_session_control());
                assert!(rejected.offer_record().is_none());
                drop(rejected);
                assert!(refuse(&hidden).is_err_and(|e| e.code == "forbidden"));
            })
            .unwrap();
    }
    assert!(
        refuse(&hidden).is_err(),
        "a narrowed audience cannot learn a conflict"
    );
    original.command = RuntimeConnectionCommand::Offer;
    assert!(grant(&f, &signed, Some(&original)).is_err());
    original.command = RuntimeConnectionCommand::End(prepared.audience().request_digest());
    signed.credentials[0] = no_end;
    signed.key_id = "no-end".into();
    assert!(grant(&f, &signed, Some(&original)).is_err());
    drop(db);
}
