//! Controlled Store custody, not a claim of SIP/native physical delivery.
use super::*;
use crate::{NativeDtmfBatch, NativeDtmfGatewayRecipient, NativeDtmfRecipient};
use connect_durable::session_journal::SUBJECT_SIGNAL;
use connect_protocol::{
    native_dtmf::{SourceObservation, SubmissionDisposition as D},
    transitions::{OperationAction, OperationState},
};
use std::sync::Arc;

/// A signed source and a third person's signed listener, both registered with
/// the Session owner, and the second person's answered telephone.
struct Signal {
    f: Fixture,
    native: Arc<crate::NativeMediaOrigin>,
    phone: Arc<crate::InitialTelephoneMediaOrigin>,
    endpoint: String,
    request: PeerAuthorityRequest,
    lease: crate::NativeStreamLease,
    registrations: Vec<crate::SessionOfferLease>,
}
fn fixture() -> Signal {
    let (f, request, registrations, invite, endpoint) = signal_fixture::gateway_room();
    let phone = super::sip_signal::answered(&f, invite, endpoint.clone(), &f.keys[1], &f.admin);
    signal(f, request, Vec::from(registrations), phone, endpoint)
}
fn signal(
    f: Arc<Fixture>,
    mut request: PeerAuthorityRequest,
    registrations: Vec<crate::SessionOfferLease>,
    phone: Arc<crate::InitialTelephoneMediaOrigin>,
    endpoint: String,
) -> Signal {
    let f = Arc::try_unwrap(f).ok().unwrap();
    let native = registrations[0].origin().clone();
    request.command = PeerCommand::NativeStream(Intent {
        operation_id: "gateway-signal".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: native.connection_id().into(),
        expected_revision: None,
        by_participant: Some(f.pids[0].clone()),
        command: Command::Dtmf,
        payload: json!({"by_participant":f.pids[0],"digits":"12#","duration_ms":100,"method":"info","source":"sip-info"}),
    });
    let lease = prepare(&f, &request);
    Signal {
        f,
        native,
        phone,
        endpoint,
        request,
        lease,
        registrations,
    }
}
fn prepare(f: &Fixture, request: &PeerAuthorityRequest) -> crate::NativeStreamLease {
    let proof = f.admit(request);
    f.store.prepare_session_signal(&f.keys[0], &proof).unwrap()
}
// Each durable transition is one sealed private fact, in journal order.
fn evidence(s: &Signal, variant: &str) -> Vec<serde_json::Value> {
    super::dtmf_recipients::signal_facts(&s.f.store)
        .into_iter()
        .filter_map(|mut fact| fact.get_mut(variant).map(serde_json::Value::take))
        .collect()
}
fn candidates(s: &Signal) -> Vec<NativeDtmfGatewayRecipient> {
    vec![NativeDtmfGatewayRecipient {
        origin: crate::SipSignalOrigin::Initial(s.phone.clone()),
        registration_id: "original-sip-registration".into(),
    }]
}
fn observed(s: &Signal) -> SourceObservation {
    SourceObservation {
        envelope_id: "actual-native-observation".into(),
        received_at: chrono::Utc::now(),
        stream_revision: s.lease.expected_revision(),
        credential_revision: s.native.credential_epoch() + 1,
        signing_key_id: s.request.key_id.clone(),
        signing_algorithm: s.request.algorithm.clone(),
    }
}
fn freeze(s: &Signal) -> NativeDtmfBatch {
    let proof = s.f.admit(&s.request);
    let selected = s
        .f
        .store
        .select_native_dtmf_gateways_with_peer(&s.lease, s.native.clone(), candidates(s), &proof)
        .unwrap();
    assert_eq!(selected.len(), 1);
    s.f.store
        .prepare_native_mixed_dtmf_with_peer(
            &s.lease,
            s.native.clone(),
            vec![],
            selected,
            &proof,
            observed(s),
        )
        .unwrap()
}
fn reserve(s: &Signal, b: &NativeDtmfBatch) {
    let read =
        s.f.store
            .try_native_dtmf_gateway_read(&b.gateway_targets()[0])
            .unwrap();
    s.f.store
        .try_start_native_dtmf_gateway_write(&read, "original-sip-schedule")
        .unwrap();
}
fn observe(record: &connect_protocol::transitions::OperationRecord) {
    if let Some(path) = std::env::var_os("CONNECT_DTMF_GATEWAY_OBSERVATIONS") {
        use std::io::Write;
        let path = std::path::PathBuf::from(path);
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join(".local/gate-6");
        assert!(path.is_absolute() && path.starts_with(root));
        let mut bytes = serde_json::to_vec(record).unwrap();
        bytes.push(b'\n');
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
    }
}

#[test]
fn native_gateway_dtmf_freezes_actual_call_without_native_lifetime_or_idle_permission() {
    let s = fixture();
    let b = freeze(&s);
    assert!(b.targets().is_empty());
    assert_eq!(b.gateway_targets().len(), 1);
    let target = &b.gateway_targets()[0];
    assert_eq!(target.origin().sip_call_id(), s.phone.sip_call_id());
    assert_eq!(
        target.observation().envelope_id,
        "actual-native-observation"
    );
    assert_eq!(target.intent().payload["source"], "sip-info");
    let opened = evidence(&s, "Open");
    assert_eq!(opened.len(), 1);
    let targets = opened[0]["targets"].as_object().unwrap();
    assert_eq!(targets.keys().collect::<Vec<_>>(), [s.phone.record_id()]);
    let saved = &targets[s.phone.record_id()];
    assert_eq!(saved["kind"], "sip-initial");
    assert_eq!(saved["connection_id"], s.phone.connection_id());
    assert_eq!(saved["participant_id"], s.f.pids[1]);
    // The journal binds the actual call by an opaque tag, not by its name.
    use sha2::Digest as _;
    let call = sha2::Sha256::new()
        .chain_update(b"signal-binding-v1")
        .chain_update(s.phone.sip_call_id())
        .finalize();
    assert_eq!(saved["call_tag"], hex::encode(call));
    assert!(!opened[0].to_string().contains(s.phone.sip_call_id()));
    // A telephone recipient has no signed native registration to borrow.
    assert!(!s
        .registrations
        .iter()
        .any(|r| r.origin().offer_record_id() == s.phone.record_id()));
    // The frozen target is sealed. Change it only in a detached backup and
    // verify that recovery refuses each edit.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("changed-gateway.sqlite3");
    s.f.store.backup(&path).unwrap();
    let c = rusqlite::Connection::open(&path).unwrap();
    let ids = s.f.signal_writer.as_ref().unwrap().ids();
    let recover = || crate::session_signal::Index::recover(&c, ids, 1);
    assert!(recover().is_ok());
    for edit in ["changed", "removed"] {
        c.execute_batch("SAVEPOINT edited").unwrap();
        super::received_dtmf::alter_open(&c, |open| {
            let targets = open["targets"].as_object_mut().unwrap();
            if edit == "changed" {
                targets[s.phone.record_id()]["call_tag"] = json!("0".repeat(64));
            } else {
                targets.clear();
            }
        });
        assert!(recover().is_err(), "accepted a {edit} target");
        c.execute_batch("ROLLBACK TO edited; RELEASE edited")
            .unwrap();
    }
    assert!(recover().is_ok());
    let identity = s.f.store.revalidate(&s.f.keys[1]).unwrap().identity_id;
    assert!(s
        .f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::identity(
            &identity,
            crate::AuthorityMode::Write
        )
        .unwrap()])
        .is_ok());
    let proof = s.f.admit(&s.request);
    assert_eq!(
        s.f.store
            .prepare_native_mixed_dtmf_with_peer(
                &s.lease,
                s.native.clone(),
                vec![],
                candidates(&s),
                &proof,
                observed(&s)
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(evidence(&s, "Open").len(), 1);
}

#[test]
fn native_gateway_dtmf_reserves_one_schedule_and_reports_only_local_submission() {
    let s = fixture();
    let b = freeze(&s);
    let target = &b.gateway_targets()[0];
    assert!(s
        .f
        .store
        .try_record_native_dtmf_gateway_outcome(target, D::LocalSubmitted)
        .is_err());
    let read = s.f.store.try_native_dtmf_gateway_read(target).unwrap();
    assert_eq!(read.phone_member().participant_id, s.f.pids[1]);
    s.f.store
        .try_start_native_dtmf_gateway_write(&read, "original-sip-schedule")
        .unwrap();
    s.f.store
        .try_start_native_dtmf_gateway_write(&read, "original-sip-schedule")
        .unwrap();
    assert_eq!(
        s.f.store
            .try_start_native_dtmf_gateway_write(&read, "another-schedule")
            .unwrap_err()
            .code,
        "conflict"
    );
    drop(read);
    s.f.store
        .try_record_native_dtmf_gateway_outcome(target, D::LocalSubmitted)
        .unwrap();
    s.f.store
        .try_record_native_dtmf_gateway_outcome(target, D::LocalSubmitted)
        .unwrap();
    assert!(s
        .f
        .store
        .try_record_native_dtmf_gateway_outcome(target, D::OutcomeUnknown)
        .is_err());
    let done = s.f.store.finish_native_dtmf(&b).unwrap();
    observe(&done);
    assert_eq!(done.state, OperationState::Completed);
    let result = done.result.unwrap();
    assert_eq!(result["signal_source"], "uctp-native");
    assert_eq!(result["local_submission_only"], true);
    assert_eq!(
        result["recipients"][0]["connection_id"],
        s.phone.connection_id()
    );
    assert_eq!(result["recipients"][0]["frame_id"], "original-sip-schedule");
    assert!(s.f.store.try_native_dtmf_gateway_read(target).is_err());
}

#[test]
fn native_gateway_dtmf_mixed_batch_aggregates_every_native_and_sip_recipient() {
    let s = fixture();
    let third = s.registrations[1].origin().clone();
    let proof = s.f.admit(&s.request);
    let b =
        s.f.store
            .prepare_native_mixed_dtmf_with_peer(
                &s.lease,
                s.native.clone(),
                vec![NativeDtmfRecipient {
                    origin: third,
                    registration_id: "actual-native-target".into(),
                }],
                candidates(&s),
                &proof,
                observed(&s),
            )
            .unwrap();
    drop(proof);
    assert_eq!(b.targets().len(), 1);
    assert_eq!(b.gateway_targets().len(), 1);
    let read = s.f.store.try_native_dtmf_read(&b.targets()[0]).unwrap();
    s.f.store
        .try_start_native_dtmf_write(&read, "original-native-frame")
        .unwrap();
    drop(read);
    s.f.store
        .try_record_native_dtmf_outcome(&b.targets()[0], D::LocalSubmitted)
        .unwrap();
    assert!(s.f.store.finish_native_dtmf(&b).is_err());
    s.f.store
        .try_record_native_dtmf_gateway_outcome(&b.gateway_targets()[0], D::NotStarted)
        .unwrap();
    let done = s.f.store.finish_native_dtmf(&b).unwrap();
    observe(&done);
    assert_eq!(done.state, OperationState::Failed);
    let result = &done.problem.unwrap()["signal"];
    assert_eq!(result["recipients"].as_array().unwrap().len(), 2);
    assert_eq!(done.result, None);
}

#[test]
fn native_gateway_dtmf_queue_rechecks_independent_source_recipient_and_route_authority() {
    for fault in [
        "source-scope",
        "recipient-scope",
        "device",
        "endpoint",
        "route",
        "member",
        "source-key",
    ] {
        let s = fixture();
        let b = freeze(&s);
        drop(
            s.f.store
                .try_native_dtmf_gateway_read(&b.gateway_targets()[0])
                .unwrap(),
        );
        let provision = |command| {
            s.f.store.execute_provisioning(&s.f.admin, command).unwrap();
        };
        let operation_id = format!("withdraw-{fault}");
        match fault {
            "source-scope" => s.f.set_operations(&s.f.keys[0], &[]),
            "recipient-scope" => s.f.set_operations(&s.f.keys[1], &[]),
            "device" => provision(ProvisioningCommand::RevokeDevice {
                operation_id,
                device_id: "signal-phone-device".into(),
                expected_revision: 0,
            }),
            // The Endpoint stays usable. Only its revision moves.
            "endpoint" => provision(ProvisioningCommand::VerifyEndpoint {
                operation_id,
                endpoint_id: s.endpoint.clone(),
                expected_revision: 1,
                evidence_ref: "controlled-later-verification".into(),
            }),
            "route" => s.f.revoke_key(&s.f.admin),
            "member" => drop(s.f.remove_member(1)),
            "source-key" => provision(ProvisioningCommand::RevokeSigningKey {
                operation_id,
                key_id: "native-key-0".into(),
                expected_revision: 0,
            }),
            _ => unreachable!(),
        }
        assert!(
            s.f.store
                .try_native_dtmf_gateway_read(&b.gateway_targets()[0])
                .is_err(),
            "{fault}"
        );
        assert!(evidence(&s, "Start").is_empty());
    }
}

#[test]
fn native_gateway_dtmf_reservation_storage_failure_retries_metadata_without_another_attempt() {
    let s = fixture();
    let b = freeze(&s);
    let read =
        s.f.store
            .try_native_dtmf_gateway_read(&b.gateway_targets()[0])
            .unwrap();
    s.f.store
        .connection()
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER fail_gateway_attempt BEFORE INSERT ON durable_journal_facts
             WHEN NEW.subject_kind={SUBJECT_SIGNAL}
             BEGIN SELECT RAISE(ABORT,'storage fixture'); END;"
        ))
        .unwrap();
    assert!(s
        .f
        .store
        .try_start_native_dtmf_gateway_write(&read, "original-sip-schedule")
        .is_err());
    assert!(evidence(&s, "Start").is_empty());
    s.f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_gateway_attempt")
        .unwrap();
    s.f.store
        .try_start_native_dtmf_gateway_write(&read, "original-sip-schedule")
        .unwrap();
    s.f.store
        .try_start_native_dtmf_gateway_write(&read, "original-sip-schedule")
        .unwrap();
    let started = evidence(&s, "Start");
    assert_eq!(started.len(), 1);
    assert_eq!(started[0]["frame"], "original-sip-schedule");
    assert_eq!(started[0]["target"], s.phone.record_id());
}

#[test]
fn native_gateway_dtmf_captured_outcome_survives_revocation_without_new_signal_authority() {
    let s = fixture();
    let b = freeze(&s);
    reserve(&s, &b);
    s.f.revoke_key(&s.f.keys[1]);
    assert!(s
        .f
        .store
        .try_native_dtmf_gateway_read(&b.gateway_targets()[0])
        .is_err());
    s.f.store
        .try_record_native_dtmf_gateway_outcome(&b.gateway_targets()[0], D::LocalSubmitted)
        .unwrap();
    assert_eq!(
        s.f.store.finish_native_dtmf(&b).unwrap().state,
        OperationState::Completed
    );
}

#[test]
fn native_gateway_dtmf_restart_recovers_reserved_uncertainty_and_never_replays_a_schedule() {
    for attempted in [false, true] {
        let s = fixture();
        let b = freeze(&s);
        if attempted {
            reserve(&s, &b);
        }
        let path = s.f.store.path.clone();
        let key = s.f.keys[0].clone();
        drop(s.registrations);
        drop(s.f.signal_writer);
        drop(s.f.store);
        let successor =
            Store::open_owned_for_test(&path, connect_protocol::Limits::default()).unwrap();
        let _writer = signal_writer(&successor);
        let _owner = signal_fixture::restore(&successor, &s.f.signal_history);
        assert_eq!(successor.recover_native_dtmf(1).unwrap(), 1);
        assert_eq!(successor.recover_native_dtmf(1).unwrap(), 0);
        let status = successor
            .execute_operation_action(
                &key,
                OperationAction::Get {
                    operation_id: "gateway-signal".into(),
                },
            )
            .unwrap();
        observe(&status);
        assert_eq!(
            status.state,
            if attempted {
                OperationState::Unknown
            } else {
                // The lost schedule was never issued, so its custody ended
                // without a tone.
                OperationState::Interrupted
            }
        );
        assert_eq!(
            status.problem.as_ref().unwrap()["signal"]["recipients"][0]["disposition"],
            if attempted {
                "outcome_unknown"
            } else {
                "not_started"
            }
        );
        assert!(successor
            .try_native_dtmf_gateway_read(&b.gateway_targets()[0])
            .is_err());
        // The same signed command reads that result. It gets no new work.
        let proof = successor
            .admit_peer_authority(&s.request, &AuthorityWait::new(Duration::from_secs(1)))
            .unwrap();
        assert_eq!(
            successor.session_signal_record(&key, &proof).unwrap(),
            Some(status)
        );
        assert!(successor.prepare_session_signal(&key, &proof).is_err());
    }
}

#[test]
fn native_gateway_dtmf_selected_pair_does_not_require_unrelated_session_recipients() {
    // The telephone's own credentials name only the pair it was invited with.
    // The third person joins the Session later and appears in neither.
    let (f, invite, endpoint, register, join) = signal_fixture::gateway_pair_room();
    let identity = |key: &str| f.store.revalidate(key).unwrap().identity_id;
    let (source, phone, route) = (
        identity(&f.keys[0]),
        identity(&f.keys[1]),
        identity(&f.admin),
    );
    let issue = |owner: &str, recipients: &[&String]| {
        let mut scope = Scope::operator();
        scope.recipients = recipients.iter().map(|id| (*id).clone()).collect();
        f.store.issue(owner, scope, crate::now() + 600).unwrap().id
    };
    let credential = issue(&phone, &[&source, &phone]);
    let route = issue(&route, &[&source, &phone]);
    let call = super::sip_signal::answered(&f, invite, endpoint.clone(), &credential, &route);
    let (request, registration) = register();
    join();
    let third = f.store.revalidate(&f.keys[2]).unwrap();
    let session = f
        .store
        .session_view(&f.keys[2], &f.cid, "session")
        .expect("the third person is in the Session");
    assert_eq!(session.id, "session");
    for key in [&credential, &route] {
        assert!(!f
            .store
            .revalidate(key)
            .unwrap()
            .permits_recipient(&third.identity_id));
    }
    let s = signal(f, request, vec![registration], call, endpoint);
    let b = freeze(&s);
    assert_eq!(b.gateway_targets().len(), 1);
    assert!(s
        .f
        .store
        .try_native_dtmf_gateway_read(&b.gateway_targets()[0])
        .is_ok());
}

#[test]
fn native_gateway_dtmf_cancellation_closes_unstarted_work_without_a_schedule() {
    let s = fixture();
    let b = freeze(&s);
    s.f.store
        .execute_operation_action(
            &s.f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel-gateway-signal".into(),
                target_operation_id: "gateway-signal".into(),
                reason: None,
            },
        )
        .unwrap();
    assert!(s
        .f
        .store
        .try_native_dtmf_gateway_read(&b.gateway_targets()[0])
        .is_err());
    s.f.store
        .try_record_native_dtmf_gateway_outcome(&b.gateway_targets()[0], D::NotStarted)
        .unwrap();
    let done = s.f.store.finish_native_dtmf(&b).unwrap();
    observe(&done);
    assert_eq!(done.state, OperationState::Cancelled);
    assert!(done.problem.unwrap()["signal"]["recipients"][0]["frame_id"].is_null());
}

#[test]
fn native_gateway_dtmf_freeze_and_outcomes_preserve_the_shared_journal_reservation() {
    let mut s = fixture();
    // The signal owner reserves one operation receipt for the whole signal.
    // Its private facts are no journal deliveries.
    let saved = s.f.store.limits.operation_receipts;
    s.f.store.limits.operation_receipts = 0;
    let proof = s.f.admit(&s.request);
    assert_eq!(
        s.f.store
            .prepare_native_mixed_dtmf_with_peer(
                &s.lease,
                s.native.clone(),
                vec![],
                candidates(&s),
                &proof,
                observed(&s)
            )
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    drop(proof);
    assert!(evidence(&s, "Open").is_empty());
    s.f.store.limits.operation_receipts = saved;
    let b = freeze(&s);
    // At the exact limit a second signal is refused, and the first still
    // records its attempt and its outcome.
    s.f.store.limits.operation_receipts = 1;
    s.f.store.limits.journal_events = s.f.count("journal");
    let mut next = s.request.clone();
    let PeerCommand::NativeStream(wire) = &mut next.command else {
        unreachable!()
    };
    wire.operation_id = "gateway-over-capacity".into();
    let proof = s.f.admit(&next);
    let lease =
        s.f.store
            .prepare_session_signal(&s.f.keys[0], &proof)
            .unwrap();
    assert_eq!(
        s.f.store
            .prepare_native_mixed_dtmf_with_peer(
                &lease,
                s.native.clone(),
                vec![],
                candidates(&s),
                &proof,
                observed(&s)
            )
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    drop(proof);
    assert_eq!(evidence(&s, "Open").len(), 1);
    reserve(&s, &b);
    s.f.store
        .try_record_native_dtmf_gateway_outcome(&b.gateway_targets()[0], D::NotStarted)
        .unwrap();
    assert_eq!(
        s.f.store.finish_native_dtmf(&b).unwrap().state,
        OperationState::Failed
    );
}

#[test]
fn native_gateway_dtmf_duplicate_registration_across_families_rolls_back_the_whole_set() {
    let s = fixture();
    let native = s.registrations[1].origin().clone();
    let proof = s.f.admit(&s.request);
    assert_eq!(
        s.f.store
            .prepare_native_mixed_dtmf_with_peer(
                &s.lease,
                s.native.clone(),
                vec![NativeDtmfRecipient {
                    origin: native,
                    registration_id: "original-sip-registration".into()
                }],
                candidates(&s),
                &proof,
                observed(&s)
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    drop(proof);
    assert!(evidence(&s, "Open").is_empty());
    assert_eq!(freeze(&s).gateway_targets().len(), 1);
}
