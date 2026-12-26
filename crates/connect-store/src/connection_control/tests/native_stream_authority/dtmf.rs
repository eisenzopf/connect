//! Controlled durable source custody. No physical DTMF IO or playback is claimed.
use super::*;
use connect_protocol::transitions::{OperationAction, OperationState};

/// One signed source and one willing signed listener, both registered with
/// the Session owner. That owner alone admits, starts and settles a signal.
struct Signal {
    f: Fixture,
    request: PeerAuthorityRequest,
    registrations: [crate::SessionOfferLease; 2],
}

fn fixture() -> Signal {
    let (f, mut request, registrations) = signal_fixture::native_pair();
    name_signal(&mut request, "native-dtmf");
    Signal {
        f,
        request,
        registrations,
    }
}

impl Signal {
    fn wire(&mut self) -> &mut Intent {
        signal_wire(&mut self.request)
    }
    /// The first admission freezes the recipients and creates the operation.
    fn capture(&self) -> (crate::NativeStreamLease, crate::NativeDtmfBatch) {
        let proof = admit(&self.f, &self.request).unwrap();
        capture_signal_with_peer(&self.f, &self.request, &self.registrations, &proof)
    }
    fn replay(&self) -> connect_protocol::transitions::OperationRecord {
        self.replay_as(&self.request)
    }
    /// The same signed command again reads its receipt and is given no work.
    fn replay_as(
        &self,
        request: &PeerAuthorityRequest,
    ) -> connect_protocol::transitions::OperationRecord {
        let proof = admit(&self.f, request).unwrap();
        let saved = self
            .f
            .store
            .accept_native_stream_with_peer(&self.f.keys[0], &proof)
            .unwrap();
        assert!(self
            .f
            .store
            .begin_native_stream_with_peer(&self.f.keys[0], &proof)
            .unwrap()
            .is_none());
        saved
    }
    fn facts(&self, variant: &str) -> usize {
        dtmf_recipients::signal_facts(&self.f.store)
            .iter()
            .filter(|fact| fact.get(variant).is_some())
            .count()
    }
}

fn signal_wire(request: &mut PeerAuthorityRequest) -> &mut Intent {
    let PeerCommand::NativeStream(wire) = &mut request.command else {
        panic!("expected a signal")
    };
    wire
}

/// Turn the source's own offer request into one signal on that connection.
fn name_signal(request: &mut PeerAuthorityRequest, operation: &str) {
    let PeerCommand::NativeConnectionOffer(offer) = &request.command else {
        panic!("expected the source's offer")
    };
    request.command = PeerCommand::NativeStream(Intent {
        operation_id: operation.into(),
        conversation_id: offer.conversation_id.clone(),
        session_id: offer.session_id.clone(),
        connection_id: offer.connection_id.clone(),
        expected_revision: None,
        by_participant: None,
        command: Command::Dtmf,
        payload: json!({"digits":"12aB*#", "duration_ms":100, "method":"info", "future":{"keep":true}}),
    });
}
fn cancel_dtmf(f: &Fixture) -> connect_protocol::transitions::OperationRecord {
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel-native-dtmf".into(),
                target_operation_id: "native-dtmf".into(),
                reason: None,
            },
        )
        .unwrap()
}
fn status(f: &Fixture) -> connect_protocol::transitions::OperationRecord {
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: "native-dtmf".into(),
            },
        )
        .unwrap()
}

#[test]
fn native_dtmf_maximum_schedule_has_bounded_setup_margin_without_extending_original_source_or_replay(
) {
    for remaining in [7, 600] {
        let mut s = fixture();
        s.wire().payload = json!({"digits":"12345","duration_ms":5944,"method":"rfc4733"});
        let mut proof = admit(&s.f, &s.request).unwrap();
        proof.limit_expiry(crate::now() + remaining).unwrap();
        let original_expiry = proof.expires_at();
        let before = crate::now();
        let (lease, batch) = capture_signal_with_peer(&s.f, &s.request, &s.registrations, &proof);
        let after = crate::now();
        let record = batch.record().unwrap();
        let expires = record.expires_at.unwrap();
        assert_eq!(expires, lease.expires_at());
        assert!(
            ((before + 40).min(original_expiry)..=(after + 40).min(original_expiry))
                .contains(&expires)
        );
        drop(proof);
        // A later, longer admitted proof can read the original reservation;
        // replay must not grant it a new schedule or later expiry.
        // Cross a real clock boundary so renewing at replay time would be
        // observable even when the original source has plenty of time left.
        let boundary_deadline = std::time::Instant::now() + Duration::from_secs(2);
        while crate::now() <= after {
            assert!(std::time::Instant::now() < boundary_deadline);
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(s.replay(), record);
        assert_eq!(s.facts("Open"), 1);
    }
    let (f, request, _) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    let record = f
        .store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert_eq!(
        record.expires_at,
        Some((record.created_at + 30).min(proof.expires_at()))
    );
}

#[test]
fn native_dtmf_needs_its_named_signal_permission_and_a_current_completed_physical_parent() {
    let written = |f: &Fixture| {
        (
            f.count("operations"),
            f.count("journal"),
            f.count("operation_effects"),
            f.count("durable_journal_facts"),
        )
    };
    for (granted, completed) in [(false, true), (true, false)] {
        let (f, mut request, _source) = signal_fixture::withheld_source(granted, completed);
        name_signal(&mut request, "native-dtmf");
        let before = written(&f);
        assert_eq!(
            admit(&f, &request).unwrap_err().code,
            "forbidden",
            "granted {granted}, completed {completed}"
        );
        assert_eq!(written(&f), before);
    }
    // The same source with both facts is admitted, and reading it writes
    // nothing.
    let (f, mut request, _source) = signal_fixture::withheld_source(true, true);
    name_signal(&mut request, "native-dtmf");
    let before = written(&f);
    let proof = admit(&f, &request).unwrap();
    let source = f
        .store
        .project_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert_eq!(source.connection.connection.participant_id, f.pids[0]);
    assert_eq!(source.stream_revision, 1);
    assert_eq!(written(&f), before);
}

#[test]
fn native_dtmf_preserves_exact_intent_and_replay_never_creates_another_attempt() {
    let mut s = fixture();
    let (lease, batch) = s.capture();
    let accepted = batch.record().unwrap();
    // The recipients are frozen with the admission, so its one local effect
    // is reserved from the start. No frame has been attempted.
    assert_eq!(accepted.state, OperationState::Preparing);
    assert_eq!(accepted.command_type, "dtmf.send");
    assert_eq!(accepted.expected_revision, None);
    assert_eq!(accepted.effects.len(), 1);
    assert_eq!(accepted.effects[0].id, lease.effect_id());
    assert_eq!(s.replay(), accepted);
    // Only a keyed witness of the exact signed request is durable.
    let (body, digest): (Vec<u8>, Vec<u8>) =
        s.f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT body,digest FROM durable_journal_facts WHERE mutation_id='native-dtmf'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
    let sealed = std::str::from_utf8(&body[..body.len() - 32]).unwrap();
    for private in ["digits", "12aB*#", "future"] {
        assert!(!sealed.contains(private), "{private} was persisted");
    }
    let owner = s.f.store.revalidate(&s.f.keys[0]).unwrap().identity_id;
    let canonical = serde_jcs::to_vec(&("signed", "tnt_default", owner, &*s.wire())).unwrap();
    let expected =
        s.f.signal_writer
            .as_ref()
            .unwrap()
            .ids()
            .signal_witness(&canonical);
    assert_eq!(digest, expected);
    for (field, value) in [
        ("digits", json!("12AB*#")),
        ("duration_ms", json!(101)),
        ("method", json!("rfc4733")),
        ("future", json!({"keep":false})),
        ("expected_revision", json!(1)),
    ] {
        let mut changed = s.request.clone();
        let wire = signal_wire(&mut changed);
        if field == "expected_revision" {
            wire.expected_revision = value.as_u64();
        } else {
            wire.payload[field] = value;
        }
        assert_eq!(
            admit(&s.f, &changed).unwrap_err().code,
            "conflict",
            "{field}"
        );
    }
    assert_eq!(s.replay(), accepted);
    let target = &batch.targets()[0];
    let read = s.f.store.try_native_dtmf_read(target).unwrap();
    s.f.store
        .try_start_native_dtmf_write(&read, "original-frame")
        .unwrap();
    drop(read);
    let started = status(&s.f);
    assert_eq!(started.state, OperationState::Preparing);
    assert_eq!(started.effects.len(), 1);
    assert_eq!(started.effects[0].id, lease.effect_id());
    assert_eq!(s.replay(), started);
    let proof = admit(&s.f, &s.request).unwrap();
    assert!(s
        .f
        .store
        .prepare_session_signal(&s.f.keys[0], &proof)
        .and_then(|again| {
            s.f.store
                .refuse_session_signal(&again, s.registrations[0].origin(), &proof)
        })
        .is_err());
    drop(proof);
    assert_eq!(status(&s.f), started);
    assert_eq!((s.facts("Open"), s.facts("Start")), (1, 1));
    assert_eq!(s.f.count("messages"), 0);
}

#[test]
fn native_dtmf_stale_revision_fails_durably_before_any_signal_attempt() {
    let mut s = fixture();
    s.wire().expected_revision = Some(2);
    // The Session owner refuses a stale command before it creates the
    // operation. Every retry gets the same refusal and leaves nothing behind.
    for _ in 0..2 {
        let proof = admit(&s.f, &s.request).unwrap();
        assert_eq!(
            s.f.store
                .prepare_session_signal(&s.f.keys[0], &proof)
                .unwrap_err()
                .code,
            "conflict"
        );
        assert!(s
            .f
            .store
            .session_signal_record(&s.f.keys[0], &proof)
            .unwrap()
            .is_none());
        assert!(dtmf_recipients::signal_facts(&s.f.store).is_empty());
    }
    // The current revision admits the same command.
    s.wire().expected_revision = Some(1);
    let (_lease, batch) = s.capture();
    assert_eq!(batch.record().unwrap().expected_revision, Some(1));
    assert_eq!((s.facts("Open"), s.facts("Start")), (1, 0));
}

#[test]
fn native_dtmf_cancellation_preserves_the_actual_attempt_cutoff_and_reserved_identity() {
    use connect_protocol::native_dtmf::SubmissionDisposition as D;
    for started in [false, true] {
        let mut s = fixture();
        let (lease, batch) = s.capture();
        let target = &batch.targets()[0];
        let store = &s.f.store;
        let start = || {
            let read = store.try_native_dtmf_read(target)?;
            store.try_start_native_dtmf_write(&read, "original-frame")
        };
        if started {
            start().unwrap();
        }
        let decision = cancel_dtmf(&s.f);
        assert_eq!(cancel_dtmf(&s.f), decision);
        // The decision is the cutoff. Only the frame reserved before it can
        // still have reached the recipient.
        assert_eq!(start().unwrap_err().code, "forbidden");
        let open = status(&s.f);
        assert_eq!(open.state, OperationState::Preparing);
        assert!(open.cancel_requested);
        store
            .try_record_native_dtmf_outcome(
                target,
                if started {
                    D::OutcomeUnknown
                } else {
                    D::NotStarted
                },
            )
            .unwrap();
        let saved = status(&s.f);
        assert_eq!(
            saved.state,
            if started {
                OperationState::Unknown
            } else {
                OperationState::Cancelled
            }
        );
        assert!(saved.cancel_requested);
        assert_eq!(saved.effects[0].id, lease.effect_id());
        assert_eq!(
            saved.problem.as_ref().unwrap()["signal"]["recipients"][0]["frame_id"],
            json!(started.then_some("original-frame"))
        );
        assert_eq!(s.replay(), saved);
        assert_eq!(s.facts("Start"), usize::from(started));
        // Another command gets its own operation. It cannot take over or
        // settle the original one.
        s.wire().operation_id = "native-dtmf-next".into();
        let (next, other) = s.capture();
        assert_ne!(next.effect_id(), lease.effect_id());
        assert_eq!(other.record().unwrap().state, OperationState::Preparing);
        assert_eq!(status(&s.f), saved);
    }
}

fn capture_signal(
    f: &Fixture,
    request: &mut PeerAuthorityRequest,
    registrations: &[crate::SessionOfferLease; 2],
) -> (crate::NativeStreamLease, crate::NativeDtmfBatch) {
    capture_signal_named(f, request, registrations, "native-dtmf")
}

fn capture_signal_named(
    f: &Fixture,
    request: &mut PeerAuthorityRequest,
    registrations: &[crate::SessionOfferLease; 2],
    operation: &str,
) -> (crate::NativeStreamLease, crate::NativeDtmfBatch) {
    name_signal(request, operation);
    let proof = f.admit(request);
    capture_signal_with_peer(f, request, registrations, &proof)
}

pub(super) fn capture_signal_with_peer(
    f: &Fixture,
    request: &PeerAuthorityRequest,
    registrations: &[crate::SessionOfferLease; 2],
    proof: &crate::PeerAuthorityGuard,
) -> (crate::NativeStreamLease, crate::NativeDtmfBatch) {
    let (lease, batch) = try_capture_signal(f, request, registrations, proof);
    (lease, batch.unwrap())
}

fn try_capture_signal(
    f: &Fixture,
    request: &PeerAuthorityRequest,
    registrations: &[crate::SessionOfferLease; 2],
    proof: &crate::PeerAuthorityGuard,
) -> (crate::NativeStreamLease, Result<crate::NativeDtmfBatch>) {
    assert!(f
        .store
        .session_signal_record(&f.keys[0], proof)
        .unwrap()
        .is_none());
    let lease = f.store.prepare_session_signal(&f.keys[0], proof).unwrap();
    let source = registrations[0].origin();
    let selected = f
        .store
        .select_native_dtmf_recipients_with_peer(
            &lease,
            source,
            vec![crate::NativeDtmfRecipient {
                origin: registrations[1].origin().clone(),
                registration_id: "original-recipient".into(),
            }],
            proof,
        )
        .unwrap();
    assert_eq!(selected.len(), 1);
    let batch = f.store.prepare_native_dtmf_with_peer(
        &lease,
        source.clone(),
        selected,
        proof,
        connect_protocol::native_dtmf::SourceObservation {
            envelope_id: "signed-signal".into(),
            received_at: chrono::Utc::now(),
            stream_revision: lease.expected_revision(),
            credential_revision: source.credential_epoch() + 1,
            signing_key_id: request.key_id.clone(),
            signing_algorithm: request.algorithm.clone(),
        },
    );
    (lease, batch)
}

#[test]
fn signed_signal_get_bypasses_command_mutex_and_preserves_other_actors_same_name() {
    let (f, mut request, registrations) = signal_fixture::native_pair();
    // The second principal already completed a real connection.offer with
    // this mutation name. The first principal can use it independently.
    let PeerCommand::NativeConnectionOffer(other) =
        f.enrolled_request(1, "signal-recipient").command
    else {
        panic!("expected the recipient's enrolled offer")
    };
    let target = registrations[1].origin();
    assert_eq!(other.connection_id, target.connection_id());
    assert_eq!(target.session_offer_live(), Some(true));
    let (_lease, batch) =
        capture_signal_named(&f, &mut request, &registrations, &other.operation_id);
    let started = batch.record().unwrap();
    assert_eq!(started.operation_id, other.operation_id);
    assert_ne!(started.record_id, target.offer_record_id());
    let claim = crate::PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: started.operation_id.clone(),
        },
        conversation_id: started.conversation_id.clone(),
        session_id: started.session_id.clone(),
        connection_id: started.connection_id.clone(),
    };
    request.command = PeerCommand::Operation(claim.clone());
    let store = &f.store;
    let issuer = &f.keys[0];
    let recipient = &f.keys[1];
    let command = store.connection().unwrap();
    let before = command.total_changes();
    let (signed, http, foreign, own_offer) = std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let worker = scope.spawn(move || {
            let wait = AuthorityWait::new(Duration::from_secs(2));
            let signed = store
                .admit_peer_authority(&request, &wait)
                .and_then(|proof| {
                    store
                        .observe_operation_get(issuer, &claim, Some(&proof))
                        .map(|snapshot| snapshot.operation)
                });
            let http = store
                .observe_operation_get(issuer, &claim, None)
                .map(|snapshot| snapshot.operation);
            // A name hit alone neither discloses the signal nor shadows the
            // other principal's offer when its own status route is selected.
            let foreign = store.signal_get(recipient, &claim, None, None);
            let own_claim = crate::PeerOperationClaim {
                connection_id: Some(other.connection_id),
                ..claim
            };
            let own_offer = store.signal_get(recipient, &own_claim, None, None);
            tx.send((signed, http, foreign, own_offer)).unwrap();
        });
        let observed = rx.recv_timeout(Duration::from_secs(4));
        // A regression waiting on the command connection must fail cleanly.
        assert_eq!(command.total_changes(), before);
        drop(command);
        worker.join().unwrap();
        observed.expect("signal status waited on the held command connection")
    });
    assert_eq!(signed.unwrap(), started);
    assert_eq!(http.unwrap(), started);
    assert!(foreign.unwrap().is_none());
    assert!(own_offer.unwrap().is_none());
    assert_eq!(target.session_offer_live(), Some(true));
}

#[test]
fn signal_cancel_refuses_roster_loss_at_the_writer_for_signed_and_http_callers() {
    for signed in [false, true] {
        let (f, mut request, registrations) = signal_fixture::native_pair();
        let (_lease, batch) = capture_signal(&f, &mut request, &registrations);
        let started = batch.record().unwrap();
        assert!(!started.cancel_requested);
        let claim = crate::PeerOperationClaim {
            action: OperationAction::Cancel {
                operation_id: "withdraw-signal".into(),
                target_operation_id: started.operation_id.clone(),
                reason: None,
            },
            conversation_id: started.conversation_id.clone(),
            session_id: started.session_id.clone(),
            connection_id: None,
        };
        request.command = PeerCommand::Operation(claim.clone());
        let store = &f.store;
        let issuer = &f.keys[0];
        let sid = started.session_id.as_deref().unwrap();
        let result = std::thread::scope(|scope| {
            let (entered, ready) = std::sync::mpsc::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let caller = scope.spawn(move || {
                Store::before_signal_cancel_commit_for_test(move || {
                    entered.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(5)).unwrap();
                });
                if signed {
                    let proof = store.admit_peer_authority(
                        &request,
                        &AuthorityWait::new(Duration::from_secs(2)),
                    )?;
                    store.execute_operation_action_with_peer(issuer, claim.action, &proof)
                } else {
                    store.execute_operation_action_claim(issuer, claim)
                }
            });
            // The INSERT is staged. Withdraw the Rust generation without
            // invalidating the SQL credential or waiting on a file writer.
            ready.recv_timeout(Duration::from_secs(5)).unwrap();
            store.withdraw_runtime_roster(sid).unwrap();
            release.send(()).unwrap();
            caller.join().unwrap()
        });
        assert_eq!(result.unwrap_err().code, "forbidden");
        assert_eq!(batch.record().unwrap(), started);
        assert!(store.signal_candidate("withdraw-signal").unwrap().is_none());
        let count: i64 = store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE mutation_id='withdraw-signal'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }
}

#[test]
fn signed_signal_get_wake_expires_on_runtime_roster_withdrawal() {
    let (f, mut request, registrations) = signal_fixture::native_pair();
    let (_lease, batch) = capture_signal(&f, &mut request, &registrations);
    let started = batch.record().unwrap();
    assert_eq!(started.state, OperationState::Preparing);
    let claim = crate::PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: started.operation_id.clone(),
        },
        conversation_id: started.conversation_id.clone(),
        session_id: started.session_id.clone(),
        connection_id: started.connection_id.clone(),
    };
    request.command = PeerCommand::Operation(claim.clone());
    // A signal ID routes directly to a read snapshot. It cannot use a
    // legacy handoff row or grant the right to observe the result.
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(2));
    assert!(matches!(
        crate::transitions::OperationSql::get_metadata(
            &f.store,
            &f.keys[0],
            &started.operation_id,
            &wait
        )
        .unwrap(),
        crate::transitions::OperationSql::Snapshot { .. }
    ));
    let proof = f.admit(&request);
    let record = f
        .store
        .observe_operation_get(&f.keys[0], &claim, Some(&proof))
        .unwrap()
        .operation;
    assert_eq!(record, started);
    let wake = proof.operation_delivery(&record).unwrap();
    drop(proof);
    assert!(wake.current());
    // Only the in-memory roster changes. The signed credential stays valid.
    let before = f.store.connection().unwrap().total_changes();
    f.store
        .withdraw_runtime_roster(record.session_id.as_deref().unwrap())
        .unwrap();
    assert!(!wake.current());
    assert_eq!(f.store.connection().unwrap().total_changes(), before);
    assert!(admit(&f, &request).is_err());
}

#[test]
fn native_dtmf_successor_recovers_original_uncertainty_without_automatic_resubmission() {
    let (f, mut request, registrations) = signal_fixture::native_pair();
    let (lease, batch) = capture_signal(&f, &mut request, &registrations);
    // Lose custody after the exact frame reservation, before the observation.
    let read = f.store.try_native_dtmf_read(&batch.targets()[0]).unwrap();
    f.store
        .try_start_native_dtmf_write(&read, "original-frame")
        .unwrap();
    drop(read);
    let started = status(&f);
    assert_eq!(started.state, OperationState::Preparing);
    assert_eq!(started, batch.record().unwrap());
    let old_epoch = f.store.runtime_epoch().to_owned();
    let path = f.store.path.clone();
    let credential = f.keys[0].clone();
    drop(registrations);
    drop(f.signal_writer);
    drop(f.store);
    let successor = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _writer = signal_writer(&successor);
    let _owner = signal_fixture::restore(&successor, &f.signal_history);
    assert_ne!(old_epoch, successor.runtime_epoch());
    assert_eq!(successor.recover_native_dtmf(256).unwrap(), 1);
    assert_eq!(successor.recover_native_dtmf(256).unwrap(), 0);
    assert!(successor.try_native_dtmf_read(&batch.targets()[0]).is_err());
    let saved = successor
        .execute_operation_action(
            &credential,
            OperationAction::Get {
                operation_id: "native-dtmf".into(),
            },
        )
        .unwrap();
    assert_eq!(saved.state, OperationState::Unknown);
    assert_eq!(saved.record_id, started.record_id);
    assert_eq!(saved.expires_at, started.expires_at);
    assert_eq!(saved.effects[0].id, lease.effect_id());
    let receipt = &saved.problem.as_ref().unwrap()["signal"]["recipients"][0];
    assert_eq!(receipt["frame_id"], "original-frame");
    assert_eq!(receipt["disposition"], "outcome_unknown");
    let proof = successor
        .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    assert_eq!(
        successor
            .session_signal_record(&credential, &proof)
            .unwrap()
            .unwrap(),
        saved
    );
    assert!(successor
        .prepare_session_signal(&credential, &proof)
        .is_err());
    assert!(successor
        .validate_native_stream_attempt(&credential, &proof, &lease)
        .is_err());
    drop(proof);
    // A reopened writer must verify the original content, even after
    // recovery has closed the attempt and only its witness is available.
    let mut changed = request.clone();
    let PeerCommand::NativeStream(wire) = &mut changed.command else {
        panic!()
    };
    wire.payload["digits"] = json!("12AB*#");
    let before = successor.connection().unwrap().total_changes();
    assert_eq!(
        successor
            .admit_peer_authority(&changed, &AuthorityWait::new(Duration::from_secs(1)))
            .err()
            .unwrap()
            .code,
        "conflict"
    );
    assert_eq!(successor.connection().unwrap().total_changes(), before);
}

/// The tone was recorded, but the answer to its append was lost. The caller
/// is told that the outcome is unknown. Repeating the signed command finds
/// the original once it is recovered, and never makes a second attempt.
#[test]
fn a_tone_whose_append_answer_was_lost_is_found_again_and_never_sent_twice() {
    let (f, mut request, registrations) = signal_fixture::native_pair();
    name_signal(&mut request, "native-dtmf");
    f.store.lose_next_signal_receipt_for_test().unwrap();
    // The same command again, before recovery, cannot be recorded twice.
    for _ in 0..2 {
        let proof = f.admit(&request);
        let (_, lost) = try_capture_signal(&f, &request, &registrations, &proof);
        assert_eq!(lost.err().unwrap().code, "storage-unavailable");
    }
    let path = f.store.path.clone();
    let credential = f.keys[0].clone();
    drop(registrations);
    drop(f.signal_writer);
    drop(f.store);
    let successor = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _writer = signal_writer(&successor);
    let _owner = signal_fixture::restore(&successor, &f.signal_history);
    successor.recover_native_dtmf(256).unwrap();
    let proof = successor
        .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    let original = successor
        .session_signal_record(&credential, &proof)
        .unwrap()
        .expect("the original is not found");
    assert_eq!(original.operation_id, "native-dtmf");
    assert_ne!(original.state, OperationState::Completed);
    let recipient = &original.problem.as_ref().unwrap()["signal"]["recipients"][0];
    assert_eq!(recipient["disposition"], "not_started");
    assert!(successor
        .prepare_session_signal(&credential, &proof)
        .is_err());
    let facts = dtmf_recipients::signal_facts(&successor);
    let count = |kind: &str| facts.iter().filter(|f| f.get(kind).is_some()).count();
    assert_eq!((count("Open"), count("Start")), (1, 0));
}

#[test]
fn native_dtmf_definite_no_effect_failure_releases_control_without_a_delivery_claim() {
    let mut s = fixture();
    let proof = admit(&s.f, &s.request).unwrap();
    let lease =
        s.f.store
            .prepare_session_signal(&s.f.keys[0], &proof)
            .unwrap();
    // The service records this when no authorized recipient remains.
    let failed =
        s.f.store
            .refuse_session_signal(&lease, s.registrations[0].origin(), &proof)
            .unwrap();
    drop(proof);
    assert_eq!(failed.state, OperationState::Failed);
    assert!(failed.result.is_none());
    assert!(failed.effects.is_empty());
    let problem = failed.problem.as_ref().unwrap();
    assert_eq!(problem["code"], "not-recipient");
    assert_eq!(problem["signal"]["recipients"], json!([]));
    assert_eq!(s.replay(), failed);
    assert_eq!(status(&s.f), failed);
    s.wire().operation_id = "native-dtmf-replacement".into();
    let (_lease, batch) = s.capture();
    assert_eq!(batch.record().unwrap().state, OperationState::Preparing);
    assert_eq!(status(&s.f), failed);
}

#[test]
fn native_dtmf_attempt_cannot_be_completed_with_a_media_or_descriptor_receipt() {
    for kind in ["streams", "quality", "descriptor", "data"] {
        // The installed Session signal owner issues the only DTMF attempt.
        let issued = dtmf_recipients::fixture(true, 1);
        // The attempt has a public record once its recipients are frozen.
        let _batch = dtmf_recipients::freeze(&issued);
        let lease = issued.lease;
        let status = || {
            issued
                .f
                .store
                .execute_operation_action(
                    &issued.f.keys[0],
                    OperationAction::Get {
                        operation_id: "signal-recipients".into(),
                    },
                )
                .unwrap()
        };
        assert_eq!(status().state, OperationState::Preparing);
        let receipt = match kind {
            "streams" => lease.committed(2, true, None),
            "quality" => lease.quality_configured(400),
            "descriptor" => lease.advertisement_received(),
            _ => lease.queued(),
        };
        assert!(receipt.is_err(), "{kind}");
        assert_eq!(status().state, OperationState::Preparing, "{kind}");
        assert!(status().result.is_none(), "{kind}");
    }
}

#[test]
fn native_dtmf_acceptance_cannot_lend_old_authority_to_a_later_signal_attempt() {
    for loss in [
        "permission",
        "credential",
        "key",
        "device",
        "endpoint",
        "member",
        "lifetime",
    ] {
        let s = fixture();
        let (lease, batch) = s.capture();
        let accepted = batch.record().unwrap();
        let target = &batch.targets()[0];
        drop(s.f.store.try_native_dtmf_read(target).unwrap());
        // Each loss is the owner's own command. Actual transport/key-loss IO
        // belongs to the production integration tests, not this fixture.
        let provision = |command| {
            s.f.store.execute_provisioning(&s.f.admin, command).unwrap();
        };
        let operation_id = format!("withdraw-{loss}");
        match loss {
            "permission" => s.f.set_operations(
                &s.f.keys[0],
                &["connect:control".into(), "connection.offer".into()],
            ),
            "credential" => s.f.revoke_key(&s.f.keys[0]),
            "key" => provision(ProvisioningCommand::RevokeSigningKey {
                operation_id,
                key_id: s.request.key_id.clone(),
                expected_revision: 0,
            }),
            "device" => provision(ProvisioningCommand::RevokeDevice {
                operation_id,
                device_id: s.request.device.id.clone(),
                expected_revision: 0,
            }),
            "endpoint" => provision(ProvisioningCommand::RevokeEndpoint {
                operation_id,
                endpoint_id: s.f.endpoints[0].clone(),
                expected_revision: 1,
            }),
            "member" => drop(s.f.remove_member(0)),
            _ => s.registrations[0].retire(),
        }
        // Neither the accepted operation nor its lease can reach the frame.
        assert!(s.f.store.try_native_dtmf_read(target).is_err(), "{loss}");
        if let Ok(proof) = admit(&s.f, &s.request) {
            assert!(
                s.f.store
                    .validate_native_stream_attempt(&s.f.keys[0], &proof, &lease)
                    .is_err(),
                "{loss}"
            );
            assert!(
                !s.f.store
                    .begin_native_stream_with_peer(&s.f.keys[0], &proof)
                    .is_ok_and(|work| work.is_some()),
                "{loss}"
            );
        }
        assert_eq!(batch.record().unwrap(), accepted, "{loss}");
        assert_eq!((s.facts("Open"), s.facts("Start")), (1, 0), "{loss}");
    }
}

#[test]
fn native_dtmf_source_schema_rejects_malformed_sequences_even_without_rust_validation() {
    let mut s = fixture();
    let (_lease, batch) = s.capture();
    let original = batch.record().unwrap();
    let owner = s.f.store.revalidate(&s.f.keys[0]).unwrap().identity_id;
    let wire = s.wire().clone();
    let payloads = [
        json!({"digits":"1x", "duration_ms":100, "method":"info"}),
        json!({"digits":"1\u{0}x", "duration_ms":100, "method":"info"}),
        json!({"digits":"１２", "duration_ms":100, "method":"info"}),
        json!({"digits":"", "duration_ms":100, "method":"info"}),
        json!({"digits":"1".repeat(33), "duration_ms":100, "method":"info"}),
        json!({"digits":"1", "duration_ms":"100", "method":"info"}),
        json!({"digits":"1", "duration_ms":99, "method":"info"}),
        json!({"digits":"1", "duration_ms":100, "method":"inband"}),
        json!({"digits":"12345", "duration_ms":6000, "method":"rfc4733"}),
        json!({"digits":"1", "duration_ms":100, "method":"info", "future":"x".repeat(32768)}),
        wire.payload.clone(),
    ];
    let forge = |payload: &serde_json::Value| {
        let mut forged = wire.clone();
        forged.operation_id = "forged-dtmf".into();
        forged.payload = payload.clone();
        forged
    };
    // The Session owner has no SQL row to check. Its admission refuses each
    // malformed schedule, so none reaches the journal.
    for payload in &payloads[..payloads.len() - 1] {
        let mut request = s.request.clone();
        *signal_wire(&mut request) = forge(payload);
        assert!(admit(&s.f, &request).is_err());
    }
    assert_eq!(s.facts("Open"), 1);
    let witness = "0".repeat(64);
    let mut c = s.f.change_fixture();
    // The Session owner keeps the live operation in the sealed journal. The
    // older operation table stays installed and must still refuse a schedule.
    let mut insert = |intent: &str, digest: &str, frozen: bool| {
        let tx = c.transaction().unwrap();
        if !frozen {
            tx.execute_batch("DROP TRIGGER retired_operations_insert_v1")
                .unwrap();
        }
        let result = tx.execute("INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,command_type,conversation_id,session_id,connection_id,expected_revision,intent_json,state,created_at,updated_at,expires_at) VALUES('forged-dtmf-record','tnt_default',?1,'forged-dtmf',?2,'dtmf.send',?3,?4,?5,NULL,?6,'accepted',?7,?7,?8)", params![owner,digest,wire.conversation_id,wire.session_id,wire.connection_id,intent,original.created_at,original.expires_at]);
        tx.rollback().unwrap();
        result
    };
    // Operation names live in the journal, so this table takes no new row at
    // all. Lift only that guard, inside the rolled-back transaction, to show
    // that the content guard behind it still works on its own.
    let evidence = r#"{"witness":"dtmf-signed-v1"}"#;
    assert!(insert(evidence, &witness, true)
        .unwrap_err()
        .to_string()
        .contains("operation names have moved to the journal"));
    let admitted = insert(evidence, &witness, false);
    assert!(
        !matches!(&admitted, Err(e) if e.to_string().contains("protected evidence")),
        "{admitted:?}"
    );
    for payload in &payloads {
        let valid = *payload == wire.payload;
        let forged = forge(payload);
        // Whole-sequence validation runs on the live material. SQL must
        // reject even a well-formed sequence at its first write boundary.
        assert_eq!(forged.validate().is_ok(), valid);
        let intent = serde_json::to_string(&forged).unwrap();
        assert!(insert(&intent, &witness, true).is_err());
        let denied = insert(&intent, &witness, false).unwrap_err();
        assert!(
            denied
                .to_string()
                .contains("signal intent must contain only protected evidence"),
            "{denied}"
        );
    }
}
